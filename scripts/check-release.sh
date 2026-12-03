#!/bin/sh
set -eu

repo_root=$(cd "$(dirname "$0")/.." && pwd)
version=${1:-}
"$repo_root/scripts/release-plan.sh" "$version" >/dev/null
target=$(mktemp -d "${TMPDIR:-/tmp}/workflow-release-check.XXXXXX")
trap 'rm -rf "$target"' EXIT HUP INT TERM
export GOWORK=off
export GOFLAGS=-modcacherw
export GOMODCACHE="$target/modcache"

verify_module() {
	selected=$(go list -m -f '{{.Version}}{{if .Replace}} (replaced){{end}}' "$1")
	if [ "$selected" != "$version" ]; then
		printf 'Expected %s at %s, selected %s\n' "$1" "$version" "$selected" >&2
		exit 1
	fi
}

cat > "$target/memory.go" <<'EOF_GO'
package main

import (
	"context"
	"log"

	"github.com/goforj/workflow"
)

// main verifies a core-only consumer can start and complete a run.
func main() {
	ctx := context.Background()
	e, err := workflow.New(workflow.NewMemoryStore(), workflow.Config{})
	if err != nil {
		log.Fatal(err)
	}
	if err := workflow.Register(e, "smoke", func(*workflow.Run, int) error { return nil }); err != nil {
		log.Fatal(err)
	}
	if err := e.Start(ctx, "smoke-1", "smoke", 1); err != nil {
		log.Fatal(err)
	}
	if err := e.Advance(ctx, "smoke-1"); err != nil {
		log.Fatal(err)
	}
	snapshot, err := e.Inspect(ctx, "smoke-1")
	if err != nil || snapshot.Status != workflow.Completed {
		log.Fatalf("smoke run = %+v, error = %v", snapshot, err)
	}
}
EOF_GO

for composition in core sqlite queue combined; do
	mkdir "$target/$composition"
	cd "$target/$composition"
	go mod init "example.com/workflow-release-check/$composition"
	go mod edit -go=1.26.0
	case "$composition" in
		core)
			go mod edit -require="github.com/goforj/workflow@$version"
			cp "$target/memory.go" main.go
			;;
		sqlite)
			go mod edit -require="github.com/goforj/workflow/driver/sqlite@$version"
			cp "$repo_root/examples/approval/main.go" main.go
			;;
		queue)
			go mod edit -require="github.com/goforj/workflow/adapter/queue@$version"
			cp "$repo_root/examples/queue/main.go" main.go
			;;
		combined)
			go mod edit -require="github.com/goforj/workflow/driver/sqlite@$version" \
				-require="github.com/goforj/workflow/adapter/queue@$version"
			mkdir approval queue
			cp "$repo_root/examples/approval/main.go" approval/main.go
			cp "$repo_root/examples/queue/main.go" queue/main.go
			;;
	esac
	go mod tidy
	if [ -n "$(go list -m -f '{{if .Replace}}{{.Path}}{{end}}' all | tr -d '[:space:]')" ]; then
		printf 'Unexpected module replacement in %s consumer\n' "$composition" >&2
		exit 1
	fi
	verify_module github.com/goforj/workflow
	case "$composition" in
		sqlite|combined) verify_module github.com/goforj/workflow/driver/sqlite ;;
	esac
	case "$composition" in
		queue|combined) verify_module github.com/goforj/workflow/adapter/queue ;;
	esac
	go mod verify
	if [ "$composition" = combined ]; then
		go run ./approval
		go run ./queue
	else
		go run .
	fi
	printf '%s consumer passed\n' "$composition"
done
