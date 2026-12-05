#!/bin/sh
set -eu

repo_root=$(cd "$(dirname "$0")/.." && pwd)
version=${1:-}
"$repo_root/scripts/release-plan.sh" "$version" >/dev/null
target=$(mktemp -d "${TMPDIR:-/tmp}/workflow-release-check.XXXXXX")
trap 'rm -rf "$target"' EXIT HUP INT TERM
export GOWORK=off
# Resolve the selected Go toolchain before isolating the module cache. Go's
# downloaded toolchains can have read-only directories even with -modcacherw.
go_root=$(go env GOROOT)
export PATH="$go_root/bin:$PATH"
export GOTOOLCHAIN=local
export GOFLAGS=-modcacherw
export GOMODCACHE="$target/modcache"

verify_module() {
	selected=$(go list -m -f '{{.Version}}{{if .Replace}} (replaced){{end}}' "$1")
	if [ "$selected" != "$version" ]; then
		printf 'Expected %s at %s, selected %s\n' "$1" "$version" "$selected" >&2
		exit 1
	fi
}

copy_temporal_example() {
	source_dir="$repo_root/examples/temporal/approval"
	cp "$source_dir/main.go" "$source_dir/definition.go" "$source_dir/diagnose.go" "$source_dir/recover.go" "$1"
}

copy_database_example() {
	source_dir="$repo_root/examples/database"
	cp "$source_dir/main.go" "$source_dir/approval.go" "$source_dir/operator.go" "$source_dir/store.go" "$source_dir/worker.go" "$1"
}

write_sql_consumer() {
	case "$1" in
		postgres) driver=pgx; sdk=github.com/jackc/pgx/v5/stdlib; dsn='postgres://user:pass@127.0.0.1/workflow?sslmode=disable' ;;
		mysql) driver=mysql; sdk=github.com/go-sql-driver/mysql; dsn='user:pass@tcp(127.0.0.1:3306)/workflow' ;;
	esac
	cat > main.go <<EOF
package main

import (
	"database/sql"

	"github.com/goforj/workflow"
	"github.com/goforj/workflow/driver/$1"
	_ "$sdk"
)

func main() {
	db, err := sql.Open("$driver", "$dsn")
	if err != nil { panic(err) }
	defer db.Close()
	store, err := $1.New(db)
	if err != nil { panic(err) }
	if _, err := workflow.New(store, workflow.Config{}); err != nil { panic(err) }
}
EOF
}

for composition in core sqlite postgres mysql queue temporal combined; do
	mkdir "$target/$composition"
	cd "$target/$composition"
	go mod init "example.com/workflow-release-check/$composition"
	case "$composition" in
		queue|combined) go mod edit -go=1.27.0 ;;
		*) go mod edit -go=1.26.0 ;;
	esac
	case "$composition" in
		core)
			go mod edit -require="github.com/goforj/workflow@$version"
			cp "$repo_root/examples/quickstart/main.go" main.go
			;;
		sqlite)
			go mod edit -require="github.com/goforj/workflow/driver/sqlite@$version"
			cp "$repo_root/examples/quickstart/approval/main.go" main.go
			;;
		postgres|mysql)
			go mod edit -require="github.com/goforj/workflow/driver/$composition@$version"
			write_sql_consumer "$composition"
			;;
		queue)
			go mod edit -require="github.com/goforj/workflow/adapter/queue@$version"
			cp "$repo_root/examples/queue/main.go" main.go
			;;
		temporal)
			go mod edit -require="github.com/goforj/workflow/driver/temporal@$version"
			copy_temporal_example .
			;;
		combined)
			go mod edit -require="github.com/goforj/workflow/driver/sqlite@$version" \
				-require="github.com/goforj/workflow/driver/postgres@$version" \
				-require="github.com/goforj/workflow/driver/mysql@$version" \
				-require="github.com/goforj/workflow/adapter/queue@$version" \
				-require="github.com/goforj/workflow/driver/temporal@$version"
			mkdir approval database queue temporal
			cp "$repo_root/examples/quickstart/approval/main.go" approval/main.go
			copy_database_example database/
			cp "$repo_root/examples/queue/main.go" queue/main.go
			copy_temporal_example temporal/
			;;
	esac
	go mod tidy
	if [ -n "$(go list -m -f '{{if .Replace}}{{.Path}}{{end}}' all | tr -d '[:space:]')" ]; then
		printf 'Unexpected module replacement in %s consumer\n' "$composition" >&2
		exit 1
	fi
	verify_module github.com/goforj/workflow
	if [ "$composition" = core ]; then
		modules=$(go list -m -f '{{.Path}}' all)
		expected=$(printf '%s\n' example.com/workflow-release-check/core github.com/goforj/workflow)
		if [ "$modules" != "$expected" ]; then
			printf 'Core consumer selected extra modules:\n%s\n' "$modules" >&2
			exit 1
		fi
	fi
	case "$composition" in
		sqlite|combined) verify_module github.com/goforj/workflow/driver/sqlite ;;
	esac
	case "$composition" in
		postgres|combined) verify_module github.com/goforj/workflow/driver/postgres ;;
	esac
	case "$composition" in
		mysql|combined) verify_module github.com/goforj/workflow/driver/mysql ;;
	esac
	case "$composition" in
		queue|combined) verify_module github.com/goforj/workflow/adapter/queue ;;
	esac
	case "$composition" in
		temporal|combined) verify_module github.com/goforj/workflow/driver/temporal ;;
	esac
	go mod verify
	case "$composition" in
		temporal)
			go build ./...
			;;
		combined)
			go build ./...
			go run ./approval
			go run ./database
			go run ./queue
			;;
		*)
			go run .
			;;
	esac
	printf '%s consumer passed\n' "$composition"
done
