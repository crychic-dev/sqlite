#!/bin/sh
# Copyright (c) 2026 The liustack/sqlite Authors.
# SPDX-License-Identifier: MIT
# Use of this source code is governed by the MIT license in LICENSE at the
# root of this repository.
#
# sqlcipher.nix regenerates the engine. fuzzdata.go reads SQLite's version here.
set -eu
version=3.54.1
year=2026

if [ "$#" != 1 ] || [ "$1" != --verify ]; then
 echo 'Use sqlcipher.nix to regenerate the engine and assembly together.' >&2
 exit 2
fi

here=$(cd "$(dirname "$0")" && pwd)
manifest=$here/SQLITE.sha256

if command -v sha256sum >/dev/null 2>&1; then sum() { sha256sum "$1" | cut -d' ' -f1; }
else sum() { shasum -a 256 "$1" | cut -d' ' -f1; }; fi

verify() {
	head -n 1 "$manifest" | grep -qx "version $version" || {
		echo "vendor.sh: $manifest is not for SQLite $version" >&2
		exit 1
	}
	bad=$(tail -n +2 "$manifest" | while read -r want file; do
		[ "$(sum "$here/$file")" = "$want" ] || echo "$file"
	done)
	if [ -n "$bad" ]; then
		echo "vendor.sh: $(echo $bad) differ from the pinned SQLCipher files for SQLite $version" >&2
		exit 1
	fi
	echo "verified SQLCipher files for SQLite $version"
}

verify
