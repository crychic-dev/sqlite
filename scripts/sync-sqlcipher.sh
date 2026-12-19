#!/bin/sh
# SPDX-License-Identifier: MIT
#
# Copy sqlcipher.nix build outputs into the working tree and refresh
# engine/SQLITE.sha256.
#
# Usage:
#   out=$(nix build --no-link --print-out-paths .#)
#   scripts/sync-sqlcipher.sh "$out"
set -eu

if [ "$#" != 1 ] || [ ! -d "$1/engine" ] || [ ! -d "$1/internal/csqlite" ]; then
	echo "usage: $0 <sqlcipher.nix-out-dir>" >&2
	exit 2
fi

out=$1
cd "$(dirname "$0")/.."

cp "$out/engine/sqlite3.c" "$out/engine/sqlite3.h" "$out/engine/SQLCIPHER-LICENSE" engine/
chmod 0644 engine/sqlite3.c engine/sqlite3.h engine/SQLCIPHER-LICENSE

rm -f internal/csqlite/sqlite_*_amd64.s internal/csqlite/sqlite_*_arm64.s
cp "$out"/internal/csqlite/* internal/csqlite/
chmod 0644 internal/csqlite/*.s internal/csqlite/*.go

version=$(sed -n 's/^#define SQLITE_VERSION[[:space:]]*"\([^"]*\)"/\1/p' engine/sqlite3.h | head -n 1)
if [ -z "$version" ]; then
	echo "sync-sqlcipher.sh: could not read SQLITE_VERSION from engine/sqlite3.h" >&2
	exit 1
fi

if command -v sha256sum >/dev/null 2>&1; then
	sum() { sha256sum "$1" | cut -d' ' -f1; }
else
	sum() { shasum -a 256 "$1" | cut -d' ' -f1; }
fi

{
	printf 'version %s\n' "$version"
	for f in sqlite3.c sqlite3.h SQLCIPHER-LICENSE; do
		printf '%s  %s\n' "$(sum "engine/$f")" "$f"
	done
} > engine/SQLITE.sha256

sed -i "s/^version=.*/version=$version/" engine/vendor.sh
engine/vendor.sh --verify
