#!/bin/sh
# Copyright (c) 2026 The liustack/sqlite Authors.
# SPDX-License-Identifier: MIT
# Use of this source code is governed by the MIT license in LICENSE at the
# root of this repository.
#
# go-versions.sh [VERSION...]: run the tests of the module with the Go
# releases the module lets build: the one of the go line of go.mod, and the
# newest patch release of each minor version from it up to the one
# internal/goversion/newer.go stops. A patch release does not change what the
# assembly leans on, so one for each minor version is enough. Or with the
# releases given (such as go1.27.1 or go1.28rc1). A release newer.go stops
# is built with -tags sqlite_anygo. The go command fetches each release
# (GOTOOLCHAIN), so it needs the network the first time. One line per release
# at the end. See docs/internals/testing.md.
#
# Environment:
#   GO_VERSIONS_LOGS  folder of the logs, one file per release (default .build/go-versions)
#   GO_VERSIONS_LIST  1: print the releases and stop
#   GO_VERSIONS_NEXT  1: print the newest release candidate or beta of the Go
#                     newer.go stops, if that Go is not released yet, and stop
#   GO_VERSIONS_TESTFLAGS  more flags for go test, such as -p 1
set -u

cd "$(dirname "$0")/.." || exit 2
logs=${GO_VERSIONS_LOGS:-.build/go-versions}
mkdir -p "$logs" || exit 2

stop=$(sed -n 's/^\/\/go:build go1\.\([0-9]*\) && !sqlite_anygo$/\1/p' internal/goversion/newer.go)
if [ -z "$stop" ]; then
	echo "go-versions.sh: no build line in internal/goversion/newer.go" >&2
	exit 2
fi
platform=$(go env GOHOSTOS)-$(go env GOHOSTARCH)

if [ "${GO_VERSIONS_NEXT:-}" = 1 ]; then
	# The toolchains of go1.$stop: none once it is released, else the newest
	# release candidate, else the newest beta.
	all=$(go list -m -versions golang.org/toolchain | tr ' ' '\n')
	if echo "$all" | grep -q "^v0\.0\.1-go1\.$stop\.[0-9]*\.$platform\$"; then
		exit 0
	fi
	for kind in rc beta; do
		next=$(echo "$all" | sed -n "s/^v0\.0\.1-\(go1\.$stop$kind\([0-9]*\)\)\.$platform\$/\2 \1/p" | sort -n | tail -1 | cut -d' ' -f2)
		if [ -n "$next" ]; then
			echo "$next"
			exit 0
		fi
	done
	exit 0
fi

if [ $# -gt 0 ]; then
	versions=$*
else
	low=$(sed -n 's/^go \(1\.[0-9]*\.[0-9]*\)$/\1/p' go.mod)
	if [ -z "$low" ]; then
		echo "go-versions.sh: no go line in go.mod" >&2
		exit 2
	fi
	lowminor=${low#1.}
	lowminor=${lowminor%%.*}
	lowpatch=${low##*.}
	# The toolchains the go command can fetch, as v0.0.1-go1.N.P.GOOS-GOARCH.
	versions=$(go list -m -versions golang.org/toolchain | tr ' ' '\n' |
		sed -n "s/^v0\.0\.1-go\(1\.[0-9]*\.[0-9]*\)\.$platform\$/\1/p" |
		awk -F. -v lm="$lowminor" -v lp="$lowpatch" -v stop="$stop" \
			'($2 > lm || ($2 == lm && $3 >= lp)) && $2 < stop {
			if (!($2 in top) || $3 > top[$2]) top[$2] = $3
		}
		END {
			print "go1." lm "." lp
			for (m in top) if (m != lm || top[m] != lp) print "go1." m "." top[m]
		}' |
		sort -t. -k2,2n -k3,3n)
	if [ -z "$versions" ]; then
		echo "go-versions.sh: found no Go release from $low up to go1.$stop for $platform" >&2
		exit 2
	fi
fi

if [ "${GO_VERSIONS_LIST:-}" = 1 ]; then
	echo "$versions"
	exit 0
fi

status=0
summary=
for v in $versions; do
	log=$logs/$v.log
	# A release newer.go stops is built with sqlite_anygo.
	tags=
	if [ "$(echo "$v" | sed -n 's/^go1\.\([0-9]*\).*/\1/p')" -ge "$stop" ]; then
		tags=sqlite_anygo
	fi
	(
		export GOTOOLCHAIN=$v GOFLAGS=${tags:+-tags=$tags}
		set -e
		go version
		test "$(go env GOVERSION)" = "$v"
		go build ./...
		go vet -asmdecl=false ./...
		# shellcheck disable=SC2086 # several flags
		go test -count=1 ${GO_VERSIONS_TESTFLAGS:-} ./...
	) >"$log" 2>&1
	if [ $? -eq 0 ]; then
		summary="$summary
ok    $v"
	else
		summary="$summary
FAIL  $v  ($log)"
		status=1
	fi
done
echo "$summary" | sed 1d
exit $status
