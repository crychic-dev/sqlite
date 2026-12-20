#!/bin/sh
# Copyright (c) 2026 The liustack/sqlite Authors.
# SPDX-License-Identifier: MIT
# Use of this source code is governed by the MIT license in LICENSE at the
# root of this repository.

# prefetch.sh WORKDIR [ROUNDS [BENCHTIME]]: the table of docs/queue-and-changes/queue.md#prefetch.
# Runs BenchmarkConsume of package queue (built into WORKDIR, see run.sh) with
# Prefetch 0, 10, 100 and 1000, one after the other, and again for each round,
# so that drift of the machine falls on all four alike. median.sh gives the
# middle of the rounds.
W=$(cd "$1" && pwd) || exit 1
rounds=${2:-10} benchtime=${3:-3s}
export TMPDIR=$W/tmp
mkdir -p "$TMPDIR"
echo "start $(date -u +%Y-%m-%dT%H:%M:%SZ) $(nproc) cores, liustack/sqlite ${QUEUE_COMMIT:-}, $rounds rounds"
r=1
while [ "$r" -le "$rounds" ]; do
	for p in 0 10 100 1000; do
		echo "== prefetch=$p"
		QUEUE_BENCH_PREFETCH=$p "$W/queue.test" -test.run '^$' -test.bench BenchmarkConsume -test.benchtime "$benchtime" -test.count 1
	done
	r=$((r + 1))
done
echo "end $(date -u +%Y-%m-%dT%H:%M:%SZ)"
