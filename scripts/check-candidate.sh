#!/bin/sh
set -eu

repo=$(cd "$(dirname "$0")/.." && pwd)
version=${1:-}
revision=$(git -C "$repo" rev-parse --verify --end-of-options "${2:-HEAD}^{commit}")
commit_time=$(git -C "$repo" show -s --format=%cI "$revision")
target=$(mktemp -d "${TMPDIR:-/tmp}/workflow-candidate.XXXXXX")
trap 'rm -rf "$target"' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

git -C "$repo" archive --format=tar --output="$target/source.tar" "$revision"
mkdir "$target/source"
tar -xf "$target/source.tar" -C "$target/source"
sh "$target/source/scripts/release-plan.sh" "$version" >/dev/null

export GOWORK=off
go -C "$repo/docs" run ./candidateproxy "$repo" "$revision" "$target/source" "$target/proxy" "$version" "$commit_time"

printf 'Checking Workflow candidate %s from %s\n' "$version" "$revision"
export GOPROXY="file://$target/proxy,https://proxy.golang.org"
export GONOPROXY=none
export GONOSUMDB="github.com/goforj/workflow,github.com/goforj/workflow/*${GONOSUMDB:+,$GONOSUMDB}"
sh "$target/source/scripts/check-release.sh" "$version"
