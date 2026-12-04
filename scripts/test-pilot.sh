#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
export GOWORK=off
image=postgres@sha256:07abc3f43c9395b0bdbbab36bc25ddb0e8d83cd4fcafb5fb7d6abe14ff156dd8
network=
primary=
standby=

cleanup() {
	for container in "$primary" "$standby"; do
		if [ -n "$container" ]; then
			docker rm --force --volumes "$container" >/dev/null 2>&1 || true
		fi
	done
	if [ -n "$network" ]; then
		docker network rm "$network" >/dev/null 2>&1 || true
	fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# This cluster uses a single synchronous standby so acknowledged writes survive promotion.
network=$(docker network create "workflow-pilot-$(date +%s)-$$")
primary=$(docker run --detach --network "$network" --network-alias primary --publish 127.0.0.1::5432 \
	--env POSTGRES_PASSWORD=workflow-pilot "$image" postgres -c synchronous_commit=remote_apply)

ready() {
	container=$1
	attempt=0
	until docker exec "$container" pg_isready -h 127.0.0.1 -U postgres -d postgres >/dev/null 2>&1; do
		attempt=$((attempt + 1))
		if [ "$attempt" -ge 60 ]; then
			docker logs "$container" >&2
			return 1
		fi
		sleep 1
	done
}

ready "$primary"
docker exec --user postgres "$primary" sh -eu -c '
	printf "%s\n" "host replication postgres all scram-sha-256" >> "$PGDATA/pg_hba.conf"
	pg_ctl -D "$PGDATA" reload >/dev/null
'

standby=$(docker run --detach --network "$network" --publish 127.0.0.1::5432 --user postgres \
	--env PGPASSWORD=workflow-pilot --entrypoint sh "$image" -eu -c '
		pg_basebackup -h primary -U postgres -D /tmp/workflow-standby -R -X stream
		exec postgres -D /tmp/workflow-standby -c listen_addresses="*"
	')
ready "$standby"

docker exec "$primary" psql -U postgres -d postgres -v ON_ERROR_STOP=1 -q -c "ALTER SYSTEM SET synchronous_standby_names = 'FIRST 1 (*)'"
docker exec "$primary" psql -U postgres -d postgres -v ON_ERROR_STOP=1 -Atq -c 'SELECT pg_reload_conf()' >/dev/null
attempt=0
until [ "$(docker exec "$primary" psql -U postgres -d postgres -Atq -c "SELECT count(*) FROM pg_stat_replication WHERE sync_state = 'sync'")" = 1 ]; do
	attempt=$((attempt + 1))
	if [ "$attempt" -ge 30 ]; then
		docker logs "$standby" >&2
		exit 1
	fi
	sleep 1
done

export WORKFLOW_PILOT_PRIMARY="$primary" WORKFLOW_PILOT_STANDBY="$standby"
export WORKFLOW_PILOT_PRIMARY_DSN="postgres://postgres:workflow-pilot@$(docker port "$primary" 5432/tcp)/postgres?sslmode=disable"
export WORKFLOW_PILOT_STANDBY_DSN="postgres://postgres:workflow-pilot@$(docker port "$standby" 5432/tcp)/postgres?sslmode=disable"
go -C examples test -race -count=1 -v -run '^TestPostgresApprovalPilot$' ./database
