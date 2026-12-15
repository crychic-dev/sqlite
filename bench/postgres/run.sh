#!/bin/sh
# Copyright (c) 2026 The liustack/sqlite Authors.
# SPDX-License-Identifier: MIT
# Use of this source code is governed by the MIT license in LICENSE at the
# root of this repository.

# run.sh OUT ROUNDS TARGETS [FLAG...]: runs the benchmarks of this package
# ROUNDS times with the test binary postgres.test (go test -c), each round
# one run of every benchmark on every target of TARGETS (a list for
# PGBENCH), and appends what go test prints to OUT. Each round starts with
# the next target, so that other load on the machine falls on all of them
# alike. The FLAGs go to the test binary, for example -test.bench Insert.
# OUT.settings gets what TestSettings logs first.
set -eu
out=$1 rounds=$2 list=$3
shift 3
bin=$(dirname "$0")/postgres.test
PGBENCH=$list "$bin" -test.run '^TestSettings$' -test.v >"$out.settings"
i=0
while [ "$i" -lt "$rounds" ]; do
	echo "round $((i + 1)) of $rounds: $list, load $(cut -d' ' -f1-3 /proc/loadavg 2>/dev/null)" >&2
	PGBENCH=$list "$bin" -test.run '^$' -test.bench . -test.benchmem -test.count 1 "$@" >>"$out"
	# The first target goes last.
	list=$(echo "$list" | awk -F, '{ for (i = 2; i <= NF; i++) printf "%s,", $i; print $1 }')
	i=$((i + 1))
done
