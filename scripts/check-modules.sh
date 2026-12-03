#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
inventory=$(find . -name .git -prune -o -name go.mod -type f -print |
	sed -e 's|^\./||' -e 's|/go.mod$||' -e 's|^go.mod$|.|' | LC_ALL=C sort)
declared=$(awk '$1 == "published" || $1 == "tooling" || $1 == "integration" { print $2 }' scripts/module-manifest.txt | LC_ALL=C sort)
if [ "$inventory" != "$declared" ]; then
	printf 'Detected modules:\n%s\nManifest modules:\n%s\n' "$inventory" "$declared" >&2
	exit 1
fi
