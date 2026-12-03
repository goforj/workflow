#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
export GOWORK=off
go -C integration/temporalqueue mod tidy -diff
go -C integration/temporalqueue vet -tags=integration ./...
image=temporalio/temporal@sha256:2c344b4a39b4489fc6944db095f628f0c30659836faf11780a4dc435599e80e3
container=$(docker run --rm --detach --publish 127.0.0.1::7233 "$image" server start-dev --ip 0.0.0.0 --headless)
trap 'docker rm --force "$container" >/dev/null 2>&1 || true' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
TEMPORAL_ADDRESS=$(docker port "$container" 7233/tcp)
export TEMPORAL_ADDRESS

attempt=0
until docker exec "$container" temporal operator cluster health --address 127.0.0.1:7233 >/dev/null 2>&1; do
	attempt=$((attempt + 1))
	if [ "$attempt" -ge 40 ]; then
		docker logs "$container" >&2
		exit 1
	fi
	sleep 1
done

if ! go -C examples/temporal test -race -count=1 -tags=integration ./approval ||
	! go -C integration/temporalqueue test -race -count=1 -tags=integration ./...; then
	docker logs "$container" >&2
	exit 1
fi
check_example() {
	source_file=$1
	shift
	actual=$(go -C examples/temporal run -race ./approval "$@")
	expected=$(awk '/^\/\/ Output:$/ { output=1; next } output && /^\/\/ / { sub(/^\/\/ /, ""); print }' "$source_file")
	if [ "$actual" != "$expected" ]; then
		printf 'Temporal approval example output differs.\nExpected:\n%s\nActual:\n%s\n' "$expected" "$actual" >&2
		exit 1
	fi
	printf '%s\n' "$actual"
}

check_example examples/temporal/approval/main.go
check_example examples/temporal/approval/diagnose.go -diagnose
check_example examples/temporal/approval/recover.go -recover
