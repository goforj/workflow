#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
export GOWORK=off
export WORKFLOW_SOAK_DURATION="${WORKFLOW_SOAK_DURATION:-10m}"
postgres_image=postgres@sha256:07abc3f43c9395b0bdbbab36bc25ddb0e8d83cd4fcafb5fb7d6abe14ff156dd8
redis_image=redis@sha256:6b645a37f49b0546582468706b32e71a8b7fbb5ba4583d0f9e27a8004716b738
postgres=
redis=

cleanup() {
	for container in "$redis" "$postgres"; do
		if [ -n "$container" ]; then
			docker rm --force --volumes "$container" >/dev/null 2>&1 || true
		fi
	done
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

postgres=$(docker run --detach --publish 127.0.0.1::5432 \
	--env POSTGRES_PASSWORD=workflow-soak "$postgres_image")
redis=$(docker run --detach --publish 127.0.0.1::6379 "$redis_image" redis-server --appendonly yes --appendfsync always)

attempt=0
until docker exec "$postgres" pg_isready -h 127.0.0.1 -U postgres -d postgres >/dev/null 2>&1 &&
	[ "$(docker exec "$redis" redis-cli ping 2>/dev/null)" = PONG ]; do
	sleep 1
	attempt=$((attempt + 1))
	if [ "$attempt" -ge 60 ]; then
		docker logs "$postgres" >&2
		docker logs "$redis" >&2
		exit 1
	fi
done

export WORKFLOW_TEST_POSTGRES_DSN="postgres://postgres:workflow-soak@$(docker port "$postgres" 5432/tcp)/postgres?sslmode=disable"
export WORKFLOW_TEST_REDIS_CONTAINER="$redis"
docker exec "$postgres" psql -U postgres -d postgres -At -c 'SHOW server_version'
docker exec "$redis" redis-server --version
go -C examples test -race -count=1 -timeout=0 -v -run '^TestWorkflowSoak$' ./database
