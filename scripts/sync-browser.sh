#!/bin/sh
# SPDX-License-Identifier: MIT
#
# Copy browser.nix build outputs, the engine of package browser, into the
# working tree.
#
# Usage:
#   out=$(nix build --no-link --print-out-paths .#browser)
#   scripts/sync-browser.sh "$out"
set -eu

if [ "$#" != 1 ] || [ ! -f "$1/sqlite3.js" ] || [ ! -f "$1/sqlite3.wasm" ]; then
	echo "usage: $0 <browser.nix-out-dir>" >&2
	exit 2
fi

out=$1
cd "$(dirname "$0")/.."

cp "$out/sqlite3.js" "$out/sqlite3.wasm" browser/
chmod 0644 browser/sqlite3.js browser/sqlite3.wasm
