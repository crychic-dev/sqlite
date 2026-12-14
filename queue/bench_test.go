// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package queue

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite"
)

// The benchmarks say how many messages of 100 bytes a second go through a
// queue in WAL mode:
//
//	go test -run '^$' -bench . -benchtime 3s ./queue
//
// QUEUE_BENCH_SYNC is the synchronous setting, full if not set, and
// QUEUE_BENCH_PREFETCH the Prefetch of each Consume, 0 if not set. The
// database is opened with sqlite.Open, as the docs do: its pool keeps a
// connection for each goroutine and worker.

var benchBody = make([]byte, 100)

func benchQueue(b *testing.B, opts ...Option) *Queue {
	b.Helper()
	mode := os.Getenv("QUEUE_BENCH_SYNC")
	if mode == "" {
		mode = "full"
	}
	db, err := sqlite.Open("file:" + filepath.ToSlash(filepath.Join(b.TempDir(), "q.db")) + "?_pragma=synchronous(" + mode + ")")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		waitRounds()
		db.Close()
	})
	q, err := New(b.Context(), db, "bench", opts...)
	if err != nil {
		b.Fatal(err)
	}
	return q
}

// fill publishes n messages in transactions of 1000.
func fill(b *testing.B, q *Queue, n int) {
	b.Helper()
	for n > 0 {
		func() {
			tx, err := q.db.Begin()
			if err != nil {
				b.Fatal(err)
			}
			defer tx.Rollback()
			for i := min(n, 1000); i > 0; i-- {
				if err := q.PublishTx(b.Context(), tx, benchBody); err != nil {
					b.Fatal(err)
				}
				n--
			}
			if err := tx.Commit(); err != nil {
				b.Fatal(err)
			}
		}()
	}
}

// publishAll publishes n messages with the given number of goroutines, each
// message a write of its own, until all are published or ctx ends. When a
// Publish fails, it calls failed. The benchmark waits for the goroutines,
// also when it fails.
func publishAll(ctx context.Context, b *testing.B, q *Queue, goroutines, n int, failed func()) *sync.WaitGroup {
	var next atomic.Int64
	var wg sync.WaitGroup
	for range goroutines {
		wg.Go(func() {
			for ctx.Err() == nil && next.Add(1) <= int64(n) {
				if err := q.Publish(ctx, benchBody); err != nil {
					if ctx.Err() == nil {
						b.Error(err)
						failed()
					}
					return
				}
			}
		})
	}
	b.Cleanup(wg.Wait)
	return &wg
}

// benchPrefetch is the Prefetch that QUEUE_BENCH_PREFETCH gives.
func benchPrefetch(b *testing.B) int {
	b.Helper()
	s := os.Getenv("QUEUE_BENCH_PREFETCH")
	if s == "" {
		return 0
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		b.Fatal(err)
	}
	return n
}

// consumeAll runs Consume with the given number of workers until n
// distinct messages are handled, or ctx ends, and returns once Consume
// returned: once the results are written.
func consumeAll(ctx context.Context, b *testing.B, q *Queue, workers, n int) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var seen sync.Map
	var left atomic.Int64
	left.Store(int64(n))
	err := q.Consume(ctx, func(_ context.Context, m *Message) error {
		if _, again := seen.LoadOrStore(m.ID, true); !again && left.Add(-1) == 0 {
			cancel()
		}
		return nil
	}, Workers(workers), Prefetch(benchPrefetch(b)))
	if err != context.Canceled {
		b.Fatal(err)
	}
}

// perSecond reports the messages a second, and fails the benchmark unless
// the table has want messages: b.N once published, none once handled.
func perSecond(b *testing.B, q *Queue, want int) {
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "msg/s")
	b.StopTimer()
	var n int
	if err := q.db.QueryRow(`SELECT count(*) FROM ` + q.table).Scan(&n); err != nil {
		b.Fatal(err)
	}
	if n != want && !b.Failed() {
		b.Fatalf("%d messages in the table, want %d", n, want)
	}
}

var benchGoroutines = []int{1, 16, 64}

// BenchmarkPublish: each goroutine publishes one message at a time.
func BenchmarkPublish(b *testing.B) {
	for _, g := range benchGoroutines {
		b.Run(fmt.Sprint("goroutines=", g), func(b *testing.B) {
			q := benchQueue(b)
			b.ResetTimer()
			publishAll(b.Context(), b, q, g, b.N, func() {}).Wait()
			perSecond(b, q, b.N)
		})
	}
}

// BenchmarkPublishTx: one goroutine publishes 1000 messages in each
// transaction.
func BenchmarkPublishTx(b *testing.B) {
	q := benchQueue(b)
	b.ResetTimer()
	fill(b, q, b.N)
	perSecond(b, q, b.N)
}

// BenchmarkPublishTxRetain: as BenchmarkPublishTx, to a queue that keeps
// its messages (Retain), whose messages are logged for Follow.
func BenchmarkPublishTxRetain(b *testing.B) {
	q := benchQueue(b, Retain(time.Hour))
	b.ResetTimer()
	fill(b, q, b.N)
	perSecond(b, q, b.N)
}

// BenchmarkConsume: the messages are there, and Consume takes and handles
// them with 1, 16 and 64 workers, each result a write of its own.
func BenchmarkConsume(b *testing.B) {
	for _, w := range benchGoroutines {
		b.Run(fmt.Sprint("workers=", w), func(b *testing.B) {
			q := benchQueue(b)
			fill(b, q, b.N)
			b.ResetTimer()
			consumeAll(b.Context(), b, q, w, b.N)
			perSecond(b, q, 0)
		})
	}
}

// BenchmarkThrough: as many goroutines publish as Consume has workers, at
// the same time, until every message went through.
func BenchmarkThrough(b *testing.B) {
	for _, g := range benchGoroutines {
		b.Run(fmt.Sprint("goroutines=", g), func(b *testing.B) {
			q := benchQueue(b)
			ctx, cancel := context.WithCancel(b.Context())
			defer cancel() // the publishers stop if Consume fails
			b.ResetTimer()
			publishing := publishAll(ctx, b, q, g, b.N, cancel)
			consumeAll(ctx, b, q, g, b.N)
			publishing.Wait()
			perSecond(b, q, 0)
		})
	}
}
