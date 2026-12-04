#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
export GOWORK=off
redis_image=redis@sha256:6b645a37f49b0546582468706b32e71a8b7fbb5ba4583d0f9e27a8004716b738
redis=$(docker run --detach --publish 127.0.0.1::6379 "$redis_image" redis-server --appendonly yes --appendfsync always)
trap 'docker rm --force --volumes "$redis" >/dev/null 2>&1 || true' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
attempt=0
until [ "$(docker exec "$redis" redis-cli ping 2>/dev/null)" = PONG ]; do
	sleep 1
	attempt=$((attempt + 1))
	if [ "$attempt" -ge 30 ]; then
		docker logs "$redis" >&2
		exit 1
	fi
done
docker exec "$redis" redis-server --version
export WORKFLOW_TEST_REDIS_CONTAINER="$redis" WORKFLOW_TEST_REDIS_ADDR="$(docker port "$redis" 6379/tcp)"
go -C examples test -race -count=1 -run '^TestRedisPublicationAndRedelivery$' ./database
