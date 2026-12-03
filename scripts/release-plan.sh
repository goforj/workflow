#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
version=${1:-}
if ! printf '%s\n' "$version" | grep -Eq '^v(0|1)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z]+([.-][0-9A-Za-z]+)*)?$'; then
	printf 'Supply a v0 or v1 release version.\n' >&2
	exit 1
fi
scripts/check-modules.sh
awk -v version="$version" '$1 == "published" {
	if ($2 == ".") { print version }
	else { print $2 "/" version }
}' scripts/module-manifest.txt
