#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
export GOWORK=off
postgres_image=postgres@sha256:07abc3f43c9395b0bdbbab36bc25ddb0e8d83cd4fcafb5fb7d6abe14ff156dd8
mysql_image=mysql@sha256:8c233bad33d520a7aae1c1e619c3a9775f4a1ba2d463d692fada04ec7f40be00
postgres=
mysql=

cleanup() {
	for container in "$postgres" "$mysql"; do
		if [ -n "$container" ]; then
			docker rm --force "$container" >/dev/null 2>&1 || true
		fi
	done
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

postgres=$(docker run --rm --detach --publish 127.0.0.1::5432 \
	--env POSTGRES_PASSWORD=workflow-test "$postgres_image")
mysql=$(docker run --rm --detach --publish 127.0.0.1::3306 \
	--env MYSQL_ROOT_PASSWORD=workflow-test --env MYSQL_ROOT_HOST=% "$mysql_image")

ready() {
	container=$1
	shift
	attempt=0
	until docker exec "$container" "$@" >/dev/null 2>&1; do
		attempt=$((attempt + 1))
		if [ "$attempt" -ge 60 ]; then
			docker logs "$container" >&2
			return 1
		fi
		sleep 1
	done
}

ready "$postgres" pg_isready -h 127.0.0.1 -U postgres -d postgres
ready "$mysql" mysql -h 127.0.0.1 -uroot -pworkflow-test -e 'SELECT 1'
WORKFLOW_TEST_POSTGRES_DSN="postgres://postgres:workflow-test@$(docker port "$postgres" 5432/tcp)/postgres?sslmode=disable"
WORKFLOW_TEST_MYSQL_DSN="root:workflow-test@tcp($(docker port "$mysql" 3306/tcp))/?timeout=5s&readTimeout=15s&writeTimeout=15s"
export WORKFLOW_TEST_POSTGRES_DSN WORKFLOW_TEST_MYSQL_DSN
export WORKFLOW_TEST_POSTGRES_CONTAINER="$postgres" WORKFLOW_TEST_MYSQL_CONTAINER="$mysql"

docker exec "$postgres" psql -U postgres -d postgres -At -c 'SHOW server_version'
docker exec "$mysql" mysql -uroot -pworkflow-test -N -e 'SELECT VERSION()' 2>/dev/null
for module in driver/postgres driver/mysql; do
	go -C "$module" vet -tags=integration ./...
	go -C "$module" test -race -count=1 -tags=integration ./...
done

go -C examples test -race -count=1 ./database
WORKFLOW_TEST_LOAD=1 go -C examples test -race -count=1 -v -run '^TestDatabaseLoad$' ./database
