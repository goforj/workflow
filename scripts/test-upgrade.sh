#!/bin/sh
set -eu

repo=$(cd "$(dirname "$0")/.." && pwd)
export GOWORK=off
previous=$(git -C "$repo" rev-parse --verify --end-of-options "refs/tags/${1:?set VERSION to the prior tag}^{commit}")
candidate=$(git -C "$repo" rev-parse --verify --end-of-options "${2:-HEAD}^{commit}")
tmp=$(mktemp -d "${TMPDIR:-/tmp}/workflow-upgrade.XXXXXX")
pid=

cleanup() {
	if [ -n "$pid" ]; then
		kill "$pid" 2>/dev/null || true
		wait "$pid" 2>/dev/null || true
	fi
	rm -r "$tmp"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

build() {
	revision=$1
	name=$2
	mkdir "$tmp/$name"
	git -C "$repo" archive --output="$tmp/$name.tar" "$revision"
	tar -xf "$tmp/$name.tar" -C "$tmp/$name"
	go -C "$tmp/$name/examples" build -o "$tmp/$name-worker" ./database
}

start_worker() {
	"$tmp/$1-worker" work >>"$tmp/worker.log" 2>&1 &
	pid=$!
}

stop_worker() {
	kill "$pid"
	wait "$pid"
	pid=
}

await_status() {
	attempt=0
	while [ "$attempt" -lt 20 ]; do
		status=$("$tmp/$1-worker" inspect EXP-42)
		case "$status" in "$2"|"$2 ") return 0 ;; esac
		attempt=$((attempt + 1))
		sleep 1
	done
	cat "$tmp/worker.log" >&2
	printf 'Expected %s, got %s\n' "$2" "$status" >&2
	return 1
}

build "$previous" previous
build "$candidate" candidate
export WORKFLOW_SQL_DRIVER=sqlite WORKFLOW_SQL_DSN="$tmp/workflow.db"

"$tmp/previous-worker" start EXP-42
start_worker previous
await_status previous 'waiting first review'
stop_worker

"$tmp/candidate-worker" check-replay EXP-42
"$tmp/candidate-worker" review EXP-42 review-1 Priya
start_worker candidate
await_status candidate 'waiting second review'
stop_worker

"$tmp/previous-worker" review EXP-42 review-2 Alex
start_worker previous
await_status previous completed
stop_worker
test "$("$tmp/candidate-worker" result EXP-42)" = 'Approved by Priya, then Alex'
awk '/^Requested reviews for EXP-42$/ { requested++ } /^Exported EXP-42$/ { exported++ }
	END { exit !(requested == 1 && exported == 1) }' "$tmp/worker.log"
printf 'Upgrade and rollback preserved both reviews and each completed effect.\n'
