// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package queue

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/liustack/sqlite"
	"github.com/liustack/sqlite/internal/testrecord"
	"github.com/liustack/sqlite/internal/vfs"
)

// timed sets the waits of Consume for a test.
func timed(f func(*timing)) ConsumeOption {
	return consumeFunc(func(c *consumeConfig) { f(&c.t) })
}

// running is a Consume that runs in a goroutine of a test.
type running struct {
	ctx    context.Context
	cancel context.CancelFunc
	ended  chan struct{}
	err    error
	// at is when Consume returned, read once ended is closed.
	at time.Time
}

// consume runs s.Consume until the test stops it, or ends.
func consume(t *testing.T, s subscriber, h func(context.Context, *Message) error, opts ...ConsumeOption) *running {
	t.Helper()
	return runConsume(t, func(ctx context.Context) error { return s.Consume(ctx, h, opts...) })
}

// consumeDead runs s.ConsumeDead until the test stops it, or ends.
func consumeDead(t *testing.T, s subscriber, h func(context.Context, *Message) error, opts ...ConsumeOption) *running {
	t.Helper()
	return runConsume(t, func(ctx context.Context) error { return s.ConsumeDead(ctx, h, opts...) })
}

// runConsume runs f, a Consume, until the test stops it, or ends.
func runConsume(t *testing.T, f func(ctx context.Context) error) *running {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r := &running{ctx: ctx, cancel: cancel, ended: make(chan struct{})}
	go func() {
		r.err = f(ctx)
		r.at = time.Now()
		close(r.ended)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-r.ended:
		case <-time.After(30 * time.Second):
			t.Error("Consume did not return 30s after its context ended")
		}
	})
	return r
}

// wait gives what Consume returned, failing the test if it does not return
// within d: nil when it returned the error of its context once that ended,
// and nothing else.
func (r *running) wait(t *testing.T, d time.Duration) error {
	t.Helper()
	select {
	case <-r.ended:
		if r.ctx.Err() != nil && r.err == r.ctx.Err() {
			return nil
		}
		return r.err
	case <-time.After(d):
		t.Fatalf("Consume did not return within %v", d)
		return nil
	}
}

// stop ends the context of the Consume and gives what it returned.
func (r *running) stop(t *testing.T, d time.Duration) error {
	t.Helper()
	r.cancel()
	return r.wait(t, d)
}

// A blocker is the SQL function block() of a database opened by
// blockingDB: a statement that calls it waits there until release is
// closed, holding the write lock.
type blocker struct {
	in      chan struct{} // has a value once block() is called
	release chan struct{}
}

// blockingDB opens a database whose connections have block(), with the
// parameters params in its name.
func blockingDB(t *testing.T, params ...string) (*sql.DB, *blocker) {
	t.Helper()
	b := &blocker{in: make(chan struct{}, 1), release: make(chan struct{})}
	dsn := "file:" + filepath.ToSlash(filepath.Join(t.TempDir(), "q.db"))
	if len(params) > 0 {
		dsn += "?" + strings.Join(params, "&")
	}
	db, err := sqlite.Open(dsn,
		sqlite.WithFunction("block", 0, func([]driver.Value) (driver.Value, error) {
			select {
			case b.in <- struct{}{}:
			default:
			}
			<-b.release
			return nil, nil
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		waitRounds()
		db.Close()
	})
	t.Cleanup(func() {
		select {
		case <-b.release:
		default:
			close(b.release) // a test that failed before it did
		}
	})
	return db, b
}

// inBatchAfter has a write of the program and then the next writes of the
// queue run in one batch of group commit: a transaction holds the write
// lock while the write waits for it, and those of the queue that start
// within the next 200ms wait behind it. Once start has run, the
// transaction commits, and its connection runs the batch as it gives the
// lock back, in a goroutine of its own. It gives the error of the write of
// the program once it returns.
func inBatchAfter(t *testing.T, db *sql.DB, start func()) <-chan error {
	t.Helper()
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS counts (n INTEGER NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	wrote := make(chan error, 1)
	go func() {
		_, err := db.Exec(`INSERT INTO counts VALUES (1)`)
		wrote <- err
	}()
	time.Sleep(100 * time.Millisecond)
	start()
	time.Sleep(200 * time.Millisecond)
	committed := make(chan error, 1)
	go func() { committed <- tx.Commit() }()
	t.Cleanup(func() {
		if err := <-committed; err != nil {
			t.Error(err)
		}
	})
	return wrote
}

// eventually fails the test unless cond holds within d.
func eventually(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	end := time.Now().Add(d)
	for !cond() {
		if time.Now().After(end) {
			t.Fatalf("not within %v: %s", d, what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// recv gives the next value of ch, failing the test if none comes within
// 5 seconds.
func recv[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("not within 5s: %s", what)
		var zero T
		return zero
	}
}

// insert adds a message of the default subscription, as a process may
// leave it.
func insert(t *testing.T, db *sql.DB, queue string, state, attempt int, runAt time.Time, body string) int64 {
	t.Helper()
	return add(t, db, delivery{queue: queue, state: state, attempt: attempt, runAt: ms(runAt), publishedAt: ms(time.Now()), token: 7, body: []byte(body)})
}

// rowOf gives the delivery of message id, which has one, with the message.
func rowOf(t *testing.T, db *sql.DB, id int64) row {
	t.Helper()
	rs := rowsOf(t, db, defaultTable, "id = ?", id)
	if len(rs) != 1 {
		t.Fatalf("%d rows of id %d", len(rs), id)
	}
	return rs[0]
}

// The defaults are part of what the queue promises: the docs give them.
func TestConsumeDefaults(t *testing.T) {
	d := defaultTiming()
	l := defaultLimits()
	for _, c := range []struct {
		name       string
		have, want time.Duration
	}{
		{"MaxRun", defaultMaxRun, 30 * time.Minute},
		{"the longest backoff", maxBackoff, 24 * time.Hour},
		{"how long a key is kept once no subscription has the message", l.keepKey, 24 * time.Hour},
		{"how long a dead message is kept", l.deadFor, 30 * 24 * time.Hour},
		{"how long a message due waits to be taken before it is dead", l.stale, 7 * 24 * time.Hour},
		{"how often a process cleans up", l.every, time.Minute},
		{"the hold", d.lease, 30 * time.Second},
		{"the renewal of the holds", d.renew, 10 * time.Second},
		{"the poll", d.poll, time.Second},
		{"the wait for the handlers at shutdown", d.shutdown, 8 * time.Second},
		{"the wait for the handlers cancelled at shutdown", d.cancelled, time.Second},
		{"the wait for a handler cancelled at MaxRun", d.stuck, 30 * time.Second},
		{"the first wait before a statement that failed runs again", d.retryWait[0], 100 * time.Millisecond},
		{"the longest wait before a statement that failed runs again", d.retryWait[1], 5 * time.Second},
	} {
		if c.have != c.want {
			t.Errorf("%s: %v, want %v", c.name, c.have, c.want)
		}
	}
	if defaultWorkers != 10 || defaultMaxAttempts != 20 || maxError != 4096 {
		t.Errorf("Workers %d, MaxAttempts %d, the error kept %d bytes: want 10, 20, 4096", defaultWorkers, defaultMaxAttempts, maxError)
	}
	if defaultAheadBytes != 16<<20 {
		t.Errorf("the messages taken ahead hold %d bytes, want 16 MiB", defaultAheadBytes)
	}
	if l.maxDead != 10000 || l.batch != 1000 {
		t.Errorf("dead messages kept %d, rows a statement of cleanup changes %d: want 10000, 1000", l.maxDead, l.batch)
	}
	for n := 1; n <= 30; n++ {
		s := math.Pow(float64(n), 4)
		lo := min(time.Duration(0.9*s*float64(time.Second)), 24*time.Hour)
		hi := min(time.Duration(1.1*s*float64(time.Second)), 24*time.Hour)
		if b0, b1 := backoff(n, 0), backoff(n, 1); b0 < lo-time.Millisecond || b0 > lo+time.Millisecond || b1 < hi-time.Millisecond || b1 > hi+time.Millisecond {
			t.Errorf("backoff after attempt %d: %v to %v, want %v to %v", n, b0, b1, lo, hi)
		}
		for range 100 {
			if b := d.backoff(n); b < lo || b > hi {
				t.Errorf("backoff after attempt %d: %v, want %v to %v", n, b, lo, hi)
			}
		}
	}
	var sum time.Duration
	for n := 1; n < defaultMaxAttempts; n++ {
		sum += backoff(n, 0.5)
	}
	t.Logf("the waits of a message that always fails: %v (%.2f days)", sum, sum.Hours()/24)
}

// Options that are wrong, and a subscription that is not there, are errors
// at once.
func TestConsumeOptions(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	named := newQueue(t, db, "orders")
	subscribe(t, named, "email", "billing")
	h := func(context.Context, *Message) error { return nil }
	for _, c := range []struct {
		name string
		q    subscriber
		h    func(context.Context, *Message) error
		opts []ConsumeOption
		want string
	}{
		{"no handler", q, nil, nil, "no handler"},
		{"no worker", q, h, []ConsumeOption{Workers(0)}, "Workers(0)"},
		{"less than no prefetch", q, h, []ConsumeOption{Prefetch(-1)}, "Prefetch(-1)"},
		{"too much prefetch", q, h, []ConsumeOption{Prefetch(maxPrefetch + 1)}, "Prefetch(1001)"},
		{"no attempt", q, h, []ConsumeOption{MaxAttempts(0)}, "MaxAttempts(0)"},
		{"no run", q, h, []ConsumeOption{MaxRun(0)}, "MaxRun(0s)"},
		{"the default subscription of a queue with named ones", named, h, nil, `queue "orders" has named subscriptions, and its messages go to them: Subscribe or Subscription gives one to handle, of billing, email`},
	} {
		done := make(chan error, 1)
		go func() { done <- c.q.Consume(context.Background(), c.h, c.opts...) }()
		select {
		case err := <-done:
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("%s: %v, want an error with %q", c.name, err, c.want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s: Consume runs, want an error at once", c.name)
		}
	}
	for _, c := range []struct {
		q          *Queue
		name, want string
	}{
		{named, "sms", `queue "orders" has no subscription "sms", Subscribe makes it: it has billing, email`},
		{q, "email", `queue "jobs" has no subscription "email", Subscribe makes it: it has none`},
		{named, "", "Subscription with no name"},
	} {
		if _, err := c.q.Subscription(t.Context(), c.name); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("Subscription(%q): %v, want an error with %q", c.name, err, c.want)
		}
	}
}

// A message whose handler returns nil is handled once and deleted. The
// handler gets its ID, body, attempt and time of publishing. Consume then
// returns at once after its context ended (trials).
func TestConsume(t *testing.T) {
	trials(t, func(t *testing.T, tr *trial) {
		db := openDB(t)
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		before := time.Now()
		for _, b := range []string{"a", "b", "c"} {
			publish(t, q, b)
		}
		after := time.Now()
		var mu sync.Mutex
		var got []Message
		r := consume(t, q, func(ctx context.Context, m *Message) error {
			mu.Lock()
			got = append(got, *m)
			mu.Unlock()
			return nil
		})
		eventually(t, 5*time.Second, "the table is empty", func() bool { return count(t, db, `SELECT count(*) FROM `+view(defaultTable)) == 0 })
		start := time.Now()
		if err := r.stop(t, 5*time.Second); err != nil {
			t.Fatalf("Consume after its context ended: %v", err)
		}
		tr.late("Consume with no handler running returned after its context ended", start, time.Now(), 0, 100*time.Millisecond)
		slices.SortFunc(got, func(a, b Message) int { return int(a.ID - b.ID) })
		if len(got) != 3 {
			t.Fatalf("%d messages handled, want 3: %+v", len(got), got)
		}
		for i, m := range got {
			if m.ID != int64(i+1) || string(m.Body) != string(rune('a'+i)) || m.Attempt != 1 ||
				m.PublishedAt.Before(before.Truncate(time.Millisecond)) || m.PublishedAt.After(after) {
				t.Errorf("message %d: %+v", i, m)
			}
		}
	})
}

// Messages are taken oldest first: by when they come due, then by the order
// they were published.
func TestConsumeOrder(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	publish(t, q, "later", Delay(300*time.Millisecond))
	for _, b := range []string{"a", "b", "c"} {
		publish(t, q, b)
	}
	got := make(chan string, 4)
	consume(t, q, func(ctx context.Context, m *Message) error {
		got <- string(m.Body)
		return nil
	}, Workers(1))
	var order []string
	for range 4 {
		select {
		case b := <-got:
			order = append(order, b)
		case <-time.After(5 * time.Second):
			t.Fatalf("handled %v, then nothing", order)
		}
	}
	if !slices.Equal(order, []string{"a", "b", "c", "later"}) {
		t.Fatalf("handled %v, want a, b, c, later", order)
	}
}

// Consume holds no more messages than it has workers: it takes one only
// for a worker that is free, and runs at most that many handlers.
func TestConsumeWorkers(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	for i := range 5 {
		publish(t, q, fmt.Sprint(i))
	}
	var running, most atomic.Int32
	release := make(chan struct{})
	consume(t, q, func(ctx context.Context, m *Message) error {
		n := running.Add(1)
		defer running.Add(-1)
		for {
			m := most.Load()
			if n <= m || most.CompareAndSwap(m, n) {
				break
			}
		}
		<-release
		return nil
	}, Workers(2))
	eventually(t, 5*time.Second, "two handlers run", func() bool { return running.Load() == 2 })
	time.Sleep(100 * time.Millisecond)
	if n := count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = 1`); n != 2 {
		t.Fatalf("%d messages held with two workers busy, want 2", n)
	}
	close(release)
	eventually(t, 5*time.Second, "the table is empty", func() bool { return count(t, db, `SELECT count(*) FROM `+view(defaultTable)) == 0 })
	if most.Load() != 2 {
		t.Fatalf("%d handlers ran at once, want 2", most.Load())
	}
}

// A handled message with a key keeps the key for 24 hours after it is
// gone: the same key publishes nothing until then.
// A time past its bound is explained by the disk or a stall (trials).
func TestConsumeKeyed(t *testing.T) {
	trials(t, func(t *testing.T, tr *trial) {
		db := openDB(t)
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		publish(t, q, "x", Dedup("k"))
		handled := make(chan time.Time, 2)
		consume(t, q, func(ctx context.Context, m *Message) error {
			handled <- time.Now()
			return nil
		})
		at := recv(t, handled, "the message is handled")
		var freed int64
		eventually(t, 5*time.Second, "the key is kept", func() bool {
			var ok bool
			freed, ok = freedAt(t, db, "jobs", "k")
			return ok
		})
		if n := count(t, db, `SELECT count(*) FROM main.`+defaultTable); n != 0 {
			t.Fatalf("%d messages left once the message was handled", n)
		}
		// Kept from the write of the result, which follows the call.
		tr.late("the key was freed", at, time.UnixMilli(freed), -time.Second, time.Second)
	})
}

// A message whose handler fails comes again after the backoff of its
// attempt, with the error kept, until it was taken MaxAttempts times: then
// it is dead, with its last error. An attempt comes after a write of the
// failure and a take (trials).
func TestConsumeRetry(t *testing.T) {
	trials(t, func(t *testing.T, tr *trial) {
		db := openDB(t)
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		publish(t, q, "x")
		var mu sync.Mutex
		var calls []time.Time
		var attempts, backoffs []int
		consume(t, q, func(ctx context.Context, m *Message) error {
			mu.Lock()
			defer mu.Unlock()
			calls = append(calls, time.Now())
			attempts = append(attempts, m.Attempt)
			return fmt.Errorf("boom %d", m.Attempt)
		}, MaxAttempts(3), timed(func(t *timing) {
			t.backoff = func(n int) time.Duration {
				mu.Lock()
				backoffs = append(backoffs, n)
				mu.Unlock()
				return time.Duration(n) * 200 * time.Millisecond
			}
		}))
		eventually(t, 5*time.Second, "the first failure is written", func() bool {
			return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = 0 AND attempt = 1`) == 1
		})
		r := rowsOf(t, db, defaultTable, "1")[0]
		mu.Lock()
		first := calls[0]
		mu.Unlock()
		if r.err.String != "boom 1" || time.UnixMilli(r.runAt).Before(first.Add(200*time.Millisecond)) {
			t.Fatalf("after the first failure: %+v, want error boom 1 and run_at 200ms after", r)
		}
		eventually(t, 5*time.Second, "the message is dead", func() bool {
			return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = 3`) == 1
		})
		time.Sleep(300 * time.Millisecond)
		mu.Lock()
		defer mu.Unlock()
		if !slices.Equal(attempts, []int{1, 2, 3}) || !slices.Equal(backoffs, []int{1, 2}) {
			t.Fatalf("attempts %v with backoffs after %v, want 1, 2, 3 and 1, 2", attempts, backoffs)
		}
		for i := 1; i < len(calls); i++ {
			backoff := time.Duration(i) * 200 * time.Millisecond
			tr.late(fmt.Sprintf("attempt %d came", i+1), calls[i-1], calls[i], backoff, backoff+500*time.Millisecond)
		}
		r = rowsOf(t, db, defaultTable, "1")[0]
		var deadAt sql.NullInt64
		if err := db.QueryRow(`SELECT dead_at FROM `+view(defaultTable)+` WHERE id = ?`, r.id).Scan(&deadAt); err != nil {
			t.Fatal(err)
		}
		if r.attempt != 3 || r.err.String != "boom 3" || !deadAt.Valid || deadAt.Int64 < ms(calls[2]) {
			t.Fatalf("the dead message: %+v, dead at %v", r, deadAt)
		}
	})
}

// NoRetry makes the message dead at once, with its error.
func TestNoRetry(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	publish(t, q, "plain")
	publish(t, q, "wrapped")
	publish(t, q, "nil")
	var calls atomic.Int32
	consume(t, q, func(ctx context.Context, m *Message) error {
		calls.Add(1)
		switch string(m.Body) {
		case "plain":
			return NoRetry(errors.New("bad input"))
		case "wrapped":
			return fmt.Errorf("parse: %w", NoRetry(errors.New("bad input")))
		}
		return NoRetry(nil)
	})
	eventually(t, 5*time.Second, "three messages are dead", func() bool {
		return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = 3 AND attempt = 1 AND dead_at IS NOT NULL`) == 3
	})
	time.Sleep(100 * time.Millisecond)
	if calls.Load() != 3 {
		t.Fatalf("%d calls, want 3", calls.Load())
	}
	for i, want := range []string{"bad input", "parse: bad input", "queue: no retry"} {
		if r := rowsOf(t, db, defaultTable, "1")[i]; r.err.String != want {
			t.Errorf("message %s: error %q, want %q", r.body, r.err.String, want)
		}
	}
}

// RetryIn gives the message back until then, and the take does not count.
// A call comes after a write of the give-back and a take (trials).
func TestRetryIn(t *testing.T) {
	trials(t, func(t *testing.T, tr *trial) {
		db := openDB(t)
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		publish(t, q, "x")
		var mu sync.Mutex
		var calls []time.Time
		var attempts []int
		consume(t, q, func(ctx context.Context, m *Message) error {
			mu.Lock()
			defer mu.Unlock()
			calls = append(calls, time.Now())
			attempts = append(attempts, m.Attempt)
			if len(calls) < 3 {
				return fmt.Errorf("rate limited: %w", RetryIn(300*time.Millisecond))
			}
			return nil
		}, MaxAttempts(1))
		eventually(t, 5*time.Second, "the table is empty", func() bool { return count(t, db, `SELECT count(*) FROM `+view(defaultTable)) == 0 })
		mu.Lock()
		defer mu.Unlock()
		if !slices.Equal(attempts, []int{1, 1, 1}) {
			t.Fatalf("attempts %v, want 1, 1, 1", attempts)
		}
		for i := 1; i < len(calls); i++ {
			tr.late(fmt.Sprintf("call %d came", i+1), calls[i-1], calls[i], 300*time.Millisecond, 800*time.Millisecond)
		}
	})
}

// A handler that panics fails: the message comes again, and the row keeps
// the panic with its stack, cut to 4 KiB.
func TestConsumePanic(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	publish(t, q, "x")
	publish(t, q, "big")
	var attempts atomic.Int32
	consume(t, q, func(ctx context.Context, m *Message) error {
		if string(m.Body) == "big" {
			panic(strings.Repeat("é", 5000))
		}
		if attempts.Add(1) == 1 {
			panic("boom")
		}
		return nil
	}, MaxAttempts(2), timed(func(t *timing) { t.backoff = func(int) time.Duration { return 300 * time.Millisecond } }))
	eventually(t, 5*time.Second, "the panic is written", func() bool {
		return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE id = 1 AND state = 0 AND attempt = 1`) == 1
	})
	r := rowOf(t, db, 1)
	if !strings.HasPrefix(r.err.String, "panic: boom\n\n") || !strings.Contains(r.err.String, "TestConsumePanic") {
		t.Fatalf("the error of a panic: %q, want the panic and its stack", r.err.String)
	}
	eventually(t, 5*time.Second, "the message that panicked is handled", func() bool {
		return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE id = 1`) == 0
	})
	eventually(t, 5*time.Second, "the big panic is dead", func() bool {
		return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE id = 2 AND state = 3`) == 1
	})
	if e := rowOf(t, db, 2).err.String; len(e) > 4096 || len(e) < 4090 || !utf8.ValidString(e) || !strings.HasPrefix(e, "panic: éé") {
		t.Fatalf("the error of a big panic: %d bytes, valid UTF-8 %v, want 4 KiB at most", len(e), utf8.ValidString(e))
	}
}

// panicNilEnv, set, says the test binary runs TestConsumePanicNil with
// GODEBUG=panicnil=1.
const panicNilEnv = "QUEUE_TEST_PANICNIL"

// A handler that panics with nil fails, also where recover gives nil for
// it (GODEBUG=panicnil=1): it is a panic, never a handled message. The
// test runs itself again in a process of its own with that setting.
func TestConsumePanicNil(t *testing.T) {
	if os.Getenv(panicNilEnv) == "" {
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestConsumePanicNil$", "-test.count=1", "-test.v")
		cmd.Env = append(os.Environ(), "GODEBUG=panicnil=1", panicNilEnv+"=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("with GODEBUG=panicnil=1: %v\n%s", err, out)
		}
	}
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	publish(t, q, "x")
	consume(t, q, func(context.Context, *Message) error { panic(nil) }, MaxAttempts(1))
	eventually(t, 5*time.Second, "the message is dead", func() bool {
		return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE id = 1 AND state = 3`) == 1 ||
			count(t, db, `SELECT count(*) FROM `+defaultTable+` WHERE id = 1`) == 0
	})
	if n := count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE id = 1 AND state = 3`); n != 1 {
		t.Fatalf("the message that panicked with nil is not dead: it was taken as handled")
	}
	if r := rowOf(t, db, 1); !strings.HasPrefix(r.err.String, "panic: ") {
		t.Fatalf("the error of a panic with nil: %q, want the panic", r.err.String)
	}
}

// records is a slog.Handler that keeps the records.
type records struct {
	mu  sync.Mutex
	all []slog.Record
}

func (h *records) Enabled(context.Context, slog.Level) bool { return true }
func (h *records) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	h.all = append(h.all, r)
	h.mu.Unlock()
	return nil
}
func (h *records) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *records) WithGroup(string) slog.Handler      { return h }

// reports keeps what OnError gets.
type reports struct {
	mu  sync.Mutex
	all []error
}

// option is OnError with r.
func (r *reports) option() ConsumeOption { return OnError(r.add) }

func (r *reports) add(err error) {
	r.mu.Lock()
	r.all = append(r.all, err)
	r.mu.Unlock()
}

// wait waits up to 5 seconds for OnError to have got n errors, as it gets
// a *DatabaseError and a *StuckError in a goroutine of its own, and some
// *MessageError in a goroutine other than the one the test waits for.
func (r *reports) wait(t *testing.T, n int, what string) {
	t.Helper()
	eventually(t, 5*time.Second, what, func() bool { return len(r.errors()) >= n })
}

// errors gives what OnError got so far.
func (r *reports) errors() []error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.all)
}

// lines gives each *MessageError as what happened, its queue, subscription,
// ID and attempt, and the first line of its error, and each other error
// as its type.
func (r *reports) lines() []string {
	var out []string
	for _, err := range r.errors() {
		var m *MessageError
		if !errors.As(err, &m) {
			out = append(out, fmt.Sprintf("%T", err))
			continue
		}
		what := "failed"
		var p *PanicError
		switch {
		case m.NotGivenBack:
			what = "not given back"
		case m.NotWritten:
			what = "not written"
		case m.Dead:
			what = "dead"
		case errors.As(m.Err, &p):
			what = "panicked"
		}
		e := ""
		if m.Err != nil {
			e, _, _ = strings.Cut(m.Err.Error(), "\n")
		}
		if m.Dead != m.RetryAt.IsZero() && !m.NotWritten && !m.NotGivenBack {
			what += " (RetryAt wrong)"
		}
		out = append(out, fmt.Sprintf("%s queue=%s sub=%s id=%d attempt=%d error=%q", what, m.Queue, m.Sub, m.ID, m.Attempt, e))
	}
	return out
}

// With OnError, each failure, panic and death is a *MessageError. Without
// it, Consume writes nothing, not even to the default logger.
func TestConsumeOnError(t *testing.T) {
	rs := &reports{}
	def := &records{}
	old := slog.Default()
	slog.SetDefault(slog.New(def))
	defer slog.SetDefault(old)
	for _, reported := range []bool{true, false} {
		db := openDB(t)
		q := newQueue(t, db, "jobs")
		publish(t, q, "x")
		publish(t, q, "y")
		opts := []ConsumeOption{MaxAttempts(3), timed(func(t *timing) { t.backoff = func(int) time.Duration { return 10 * time.Millisecond } })}
		if reported {
			opts = append(opts, rs.option())
		}
		r := consume(t, q, func(ctx context.Context, m *Message) error {
			if string(m.Body) == "y" {
				return NoRetry(errors.New("bad"))
			}
			if m.Attempt == 2 {
				panic("boom")
			}
			return errors.New("failed")
		}, opts...)
		eventually(t, 5*time.Second, "both messages are dead", func() bool {
			return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = 3`) == 2
		})
		if err := r.stop(t, 5*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	got := rs.lines()
	slices.Sort(got)
	want := []string{
		`dead queue=jobs sub= id=1 attempt=3 error="failed"`,
		`dead queue=jobs sub= id=2 attempt=1 error="bad"`,
		`failed queue=jobs sub= id=1 attempt=1 error="failed"`,
		`panicked queue=jobs sub= id=1 attempt=2 error="panic: boom"`,
	}
	if !slices.Equal(got, want) {
		t.Fatalf("OnError got:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	for _, err := range rs.errors() {
		var p *PanicError
		if errors.As(err, &p) && (p.Value != "boom" || !strings.Contains(string(p.Stack), "TestConsumeOnError")) {
			t.Fatalf("the panic: %v with the stack\n%s\nwant boom and the stack of the handler", p.Value, p.Stack)
		}
	}
	if l := len(def.all); l != 0 {
		t.Fatalf("%d records in the default logger", l)
	}
}

// A message whose hold ended before it had a result, as when the process
// that took it died, is taken again, and the take counts: a message taken
// MaxAttempts times is dead, without going to a handler. A Consume waits
// for a hold to end as for a message to come due, not for the poll. The
// message comes after a sleep, a look and a take (trials).
func TestHoldEnded(t *testing.T) {
	trials(t, func(t *testing.T, tr *trial) {
		db := openDB(t)
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		now := time.Now()
		ended := insert(t, db, "jobs", stateTaken, 1, now.Add(-time.Millisecond), "ended")
		last := insert(t, db, "jobs", stateTaken, 3, now.Add(-time.Millisecond), "last")
		held := insert(t, db, "jobs", stateTaken, 1, now.Add(300*time.Millisecond), "held")
		type call struct {
			m  Message
			at time.Time
		}
		calls := make(chan call, 4)
		rs := &reports{}
		steps := &takeTrace{}
		consume(t, q, func(ctx context.Context, m *Message) error {
			calls <- call{*m, time.Now()}
			return nil
		}, MaxAttempts(3), rs.option(), steps.option())
		c := recv(t, calls, "a message is handled")
		if c.m.ID != ended || c.m.Attempt != 2 {
			t.Fatalf("first handled: %+v, want message %d at attempt 2", c.m, ended)
		}
		c = recv(t, calls, "a second message is handled")
		// The hold ends at the run_at the row has, in milliseconds: up to 1
		// ms before now+300ms, as the millisecond is rounded down.
		ends := time.UnixMilli(ms(now.Add(300 * time.Millisecond)))
		if c.m.ID != held || c.m.Attempt != 2 || c.at.Before(ends) {
			t.Fatalf("then handled: %+v %v after, want message %d at attempt 2 300ms after. Each step, from when it started: %s", c.m, c.at.Sub(now), held, steps.since(now))
		}
		tr.late(fmt.Sprintf("message %d handled again (each step, from when it started: %s)", held, steps.since(now)), now, c.at, 0, 600*time.Millisecond)
		r := rowOf(t, db, last)
		if r.state != stateDead || r.attempt != 3 || r.err.String != leaseEnded {
			t.Fatalf("the message taken for the last time: %+v, want it dead", r)
		}
		if l := rs.lines(); len(l) != 1 || !strings.HasPrefix(l[0], "dead ") || !strings.Contains(l[0], fmt.Sprintf("id=%d attempt=3", last)) {
			t.Fatalf("records: %q, want the death of message %d", l, last)
		}
		select {
		case c := <-calls:
			t.Fatalf("handled %+v too", c.m)
		case <-time.After(100 * time.Millisecond):
		}
	})
}

// A commit of this process wakes Consume at once, a message published with
// a delay is taken when it comes due, and a message that another process
// commits is taken at the next poll. Each comes after a take (trials).
func TestConsumeWakes(t *testing.T) {
	trials(t, func(t *testing.T, tr *trial) {
		db := openDB(t)
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		handled := make(chan time.Time, 1)
		consume(t, q, func(ctx context.Context, m *Message) error {
			handled <- time.Now()
			return nil
		})
		took := func(what string, after time.Time, lo, hi time.Duration) {
			t.Helper()
			select {
			case at := <-handled:
				tr.late(what+": handled", after, at, lo, hi)
			case <-time.After(5 * time.Second):
				t.Fatalf("%s: not handled", what)
			}
		}
		for i := range 3 {
			time.Sleep(time.Duration(100+200*i) * time.Millisecond) // Consume sleeps
			start := time.Now()
			publish(t, q, "now")
			took("published", start, 0, 300*time.Millisecond)
		}
		start := time.Now()
		publish(t, q, "later", Delay(400*time.Millisecond))
		took("published with a delay", start, 400*time.Millisecond, 700*time.Millisecond)
		// A row written without the signal, as from another process.
		time.Sleep(100 * time.Millisecond)
		start = time.Now()
		insert(t, db, "jobs", stateWaiting, 0, start, "other")
		took("from another process", start, 0, 1200*time.Millisecond)
	})
}

// Holds are renewed while handlers run: a message whose handler runs longer
// than the hold is not taken by another Consume. The holds last 500ms and
// are renewed each 100ms: a renewal has 300ms to commit before watchHold
// cancels the handlers, whose messages are then handled again, as Consume
// promises when the database is slow. A trial in which that came while the
// disk held the database runs again (trials).
func TestRenew(t *testing.T) {
	trials(t, renewTrial(0))
}

// A sync of the WAL longer than the time a renewal has cancels the
// handlers, which then run again, and the trial tells why.
func TestRenewSlowSync(t *testing.T) {
	tr := runTrial(t, renewTrial(700*time.Millisecond))
	if !tr.failed() || !tr.explained() {
		t.Fatalf("with a sync of 700ms:\n%s\nwant the handlers cancelled while the disk held the database", tr)
	}
	t.Logf("%s", tr)
}

// renewTrial gives a trial of TestRenew, with the first sync of the WAL
// after the handlers started slowSync long when it is not zero.
func renewTrial(slowSync time.Duration) func(t *testing.T, tr *trial) {
	return func(t *testing.T, tr *trial) {
		const lease, renew = 500 * time.Millisecond, 100 * time.Millisecond
		db := openDB(t)
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		for i := range 3 {
			publish(t, q, fmt.Sprint(i))
		}
		var mu sync.Mutex
		var cancels []time.Time
		var calls atomic.Int32
		h := func(ctx context.Context, m *Message) error {
			calls.Add(1)
			select {
			case <-time.After(1500 * time.Millisecond):
				return nil
			case <-ctx.Done():
				if errors.Is(context.Cause(ctx), errHoldNotRenewed) {
					mu.Lock()
					cancels = append(cancels, time.Now())
					mu.Unlock()
				}
				return ctx.Err()
			}
		}
		short := timed(func(t *timing) { t.lease, t.renew = lease, renew })
		first := consume(t, q, h, Workers(3), short)
		eventually(t, 5*time.Second, "three handlers run", func() bool { return calls.Load() == 3 })
		if slowSync > 0 {
			var path string
			if err := db.QueryRow(`SELECT file FROM pragma_database_list WHERE name = 'main'`).Scan(&path); err != nil {
				t.Fatal(err)
			}
			var slowed atomic.Bool
			vfs.SetFault(func(p string, op vfs.Op) int {
				if op == vfs.OpSync && p == path+"-wal" && slowed.CompareAndSwap(false, true) {
					time.Sleep(slowSync)
				}
				return vfs.OK
			})
			t.Cleanup(func() { vfs.SetFault(nil) })
		}
		// One statement took them.
		if n := count(t, db, `SELECT count(DISTINCT token) FROM `+view(defaultTable)+` WHERE state = 1`); n != 1 {
			t.Fatalf("the three messages were taken by %d takes, want 1", n)
		}
		second := consume(t, q, h, short)
		var failed string
		for end := time.Now().Add(5 * time.Second); count(t, db, `SELECT count(*) FROM `+view(defaultTable)) != 0; time.Sleep(5 * time.Millisecond) {
			if time.Now().After(end) {
				failed = fmt.Sprintf("not within 5s: the table is empty, %d calls", calls.Load())
				break
			}
		}
		if failed == "" && calls.Load() != 3 {
			failed = fmt.Sprintf("%d calls, want 3", calls.Load())
		}
		// The next trial runs alone.
		for _, r := range []*running{first, second} {
			if err := r.stop(t, 30*time.Second); err != nil {
				t.Fatal(err)
			}
		}
		if failed == "" {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if len(cancels) == 0 {
			tr.fail("%s", failed)
			return
		}
		slices.SortFunc(cancels, func(a, b time.Time) int { return a.Compare(b) })
		for i, c := range cancels {
			if i == 0 || c.Sub(cancels[i-1]) >= renew {
				tr.holdEnded(failed+": handlers were cancelled", c, lease, renew)
			}
		}
	}
}

// blocking is a handler that runs until its context ends, 3 seconds at
// most. It says when it starts, whether it runs, and the cause of the end
// of its context, nil when it did not end, and when it ended (end, read
// once the cause is).
type blocking struct {
	started chan struct{}
	cause   chan error
	end     time.Time
	running atomic.Bool
}

func newBlocking() *blocking {
	return &blocking{started: make(chan struct{}, 1), cause: make(chan error, 1)}
}

func (b *blocking) h(ctx context.Context, m *Message) error {
	b.running.Store(true)
	b.started <- struct{}{}
	select {
	case <-ctx.Done():
	case <-time.After(3 * time.Second):
	}
	b.running.Store(false)
	b.end = time.Now()
	b.cause <- context.Cause(ctx)
	return ctx.Err()
}

// shortHold has holds of 1s, renewed each 100ms: a renewal may come late
// by 800ms before a handler is cancelled for it.
var shortHold = timed(func(t *timing) { t.lease, t.renew = time.Second, 100*time.Millisecond })

// A handler whose message the queue's first subscriptions get while it
// runs has its context cancelled at the next renewal, with a cause that
// says so, before they take the message: a handler that stops then does
// not run it at once with theirs. So has a handler of dead messages. A
// renewal that waits on the disk past the hold cancels it for that
// instead (trials).
func TestHandOverCancels(t *testing.T) {
	for _, dead := range []bool{false, true} {
		t.Run(fmt.Sprint("dead=", dead), func(t *testing.T) {
			t.Parallel()
			trials(t, func(t *testing.T, tr *trial) {
				db := openDB(t)
				tr.watch(t, db)
				q := newQueue(t, db, "orders")
				run := consume
				if dead {
					insertDead(t, db, "orders", "", time.Now(), "m", "")
					run = consumeDead
				} else {
					publish(t, q, "m")
				}
				b := newBlocking()
				run(t, q, b.h, shortHold, Workers(1))
				recv(t, b.started, "the handler of the default subscription runs")
				time.Sleep(1200 * time.Millisecond) // past its first hold
				a := newQueue(t, db, "orders")
				subscribe(t, a, "a")
				overlap := make(chan bool, 1)
				run(t, subOf(t, a, "a"), func(ctx context.Context, m *Message) error {
					select {
					case overlap <- b.running.Load():
					default:
					}
					return nil
				}, shortHold)
				switch err := recv(t, b.cause, "the handler of the default subscription ends"); {
				case errors.Is(err, errHoldNotRenewed):
					tr.holdEnded("the handler of the default subscription was cancelled", b.end, time.Second, 100*time.Millisecond)
				case !errors.Is(err, errNotHeld):
					tr.fail("the context of the handler ended with %v, want %v", err, errNotHeld)
				}
				if recv(t, overlap, "a runs the message") {
					tr.fail("a ran the message while the handler of the default subscription ran it")
				}
			})
		})
	}
}

// Unsubscribe removes the messages that handlers of the subscription run:
// their contexts are cancelled, with a cause that says so.
func TestUnsubscribeCancels(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "orders")
	subscribe(t, q, "a")
	publish(t, q, "m")
	b := newBlocking()
	r := consume(t, subOf(t, q, "a"), b.h, shortHold)
	recv(t, b.started, "the handler runs")
	if err := unsubscribe(t.Context(), q, "a"); err != nil {
		t.Fatal(err)
	}
	if err := recv(t, b.cause, "the handler ends"); !errors.Is(err, errNotHeld) {
		t.Fatalf("the context of the handler ended with %v, want %v", err, errNotHeld)
	}
	if err := r.wait(t, 5*time.Second); !errors.Is(err, errRemoved) {
		t.Fatalf("Consume returned %v, want %v", err, errRemoved)
	}
}

// Delete deletes a dead message that a handler of dead messages runs, with
// a key or not: the context of the handler is cancelled, with a cause that
// says so.
func TestDeleteCancels(t *testing.T) {
	for _, key := range []string{"", "k"} {
		t.Run("key="+key, func(t *testing.T) {
			db := openDB(t)
			q := newQueue(t, db, "orders")
			id := insertDead(t, db, "orders", "", time.Now(), "m", key)
			b := newBlocking()
			consumeDead(t, q, b.h, shortHold)
			recv(t, b.started, "the handler runs")
			if n, err := q.Delete(t.Context(), []int64{id}); err != nil || n != 1 {
				t.Fatalf("deleted %d: %v, want 1", n, err)
			}
			if err := recv(t, b.cause, "the handler ends"); !errors.Is(err, errNotHeld) {
				t.Fatalf("the context of the handler ended with %v, want %v", err, errNotHeld)
			}
		})
	}
}

// refuseRenewals has each renewal of the holds fail until the test ends, as
// when the database fails, also one that would find no message held.
func refuseRenewals(t *testing.T) {
	f := func() error { return errors.New("renewal refused") }
	renewHook.Store(&f)
	t.Cleanup(func() { renewHook.Store(nil) })
}

// When its hold cannot be renewed, a handler has its context cancelled
// once the hold would end before the next renewal, with a cause that says
// so: before the hold ends, so that a handler that stops then is done
// before another Consume may take the message. A cancel that comes late
// is explained by the disk or a stall (trials).
func TestHoldNotRenewed(t *testing.T) {
	trials(t, func(t *testing.T, tr *trial) {
		db := openDB(t)
		tr.watch(t, db)
		q := newQueue(t, db, "orders")
		publish(t, q, "m")
		type end struct {
			cause error
			at    time.Time
		}
		started, ended := make(chan struct{}, 1), make(chan end, 1)
		consume(t, q, func(ctx context.Context, m *Message) error {
			started <- struct{}{}
			select {
			case <-ctx.Done():
			case <-time.After(3 * time.Second):
			}
			ended <- end{context.Cause(ctx), time.Now()}
			return ctx.Err()
		}, Workers(1), shortHold)
		recv(t, started, "the handler runs")
		refuseRenewals(t)
		time.Sleep(200 * time.Millisecond) // a renewal that ran as they began to fail is done
		runAt := time.UnixMilli(int64(count(t, db, `SELECT run_at FROM `+view(defaultTable)+` WHERE state = 1`)))
		e := recv(t, ended, "the handler ends")
		if !errors.Is(e.cause, errHoldNotRenewed) {
			t.Fatalf("the context of the handler ended with %v, want %v", e.cause, errHoldNotRenewed)
		}
		// Due a renewal (100ms) before the hold ends: half of it may pass.
		tr.by(fmt.Sprintf("the context of the handler ended %v before the hold,", runAt.Sub(e.at)), runAt.Add(-100*time.Millisecond), e.at, 50*time.Millisecond)
	})
}

// When the queue gets its first subscriptions while the hold of a message
// of the default subscription cannot be renewed, its handler still has its
// context cancelled before the subscriptions take the message.
func TestHandOverHoldNotRenewed(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "orders")
	publish(t, q, "m")
	b := newBlocking()
	consume(t, q, b.h, Workers(1), shortHold)
	recv(t, b.started, "the handler of the default subscription runs")
	refuseRenewals(t)
	a := newQueue(t, db, "orders")
	subscribe(t, a, "a")
	overlap := make(chan bool, 1)
	consume(t, subOf(t, a, "a"), func(ctx context.Context, m *Message) error {
		select {
		case overlap <- b.running.Load():
		default:
		}
		return nil
	}, shortHold)
	if err := recv(t, b.cause, "the handler of the default subscription ends"); !errors.Is(err, errHoldNotRenewed) {
		t.Fatalf("the context of the handler ended with %v, want %v", err, errHoldNotRenewed)
	}
	if recv(t, overlap, "a runs the message") {
		t.Fatal("a ran the message while the handler of the default subscription ran it")
	}
}

// The result of a handler whose message is no longer held for it is not
// written, and its record says so: not that the message comes again, and
// also when the handler handled it.
func TestNotHeldRecord(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint("fail=", fail), func(t *testing.T) {
			db := openDB(t)
			q := newQueue(t, db, "orders")
			id := insertDead(t, db, "orders", "", time.Now(), "m", "")
			b := newBlocking()
			rs := &reports{}
			r := consumeDead(t, q, func(ctx context.Context, m *Message) error {
				if err := b.h(ctx, m); fail {
					return err
				}
				return nil
			}, shortHold, rs.option())
			recv(t, b.started, "the handler runs")
			if n, err := q.Delete(t.Context(), []int64{id}); err != nil || n != 1 {
				t.Fatalf("deleted %d: %v, want 1", n, err)
			}
			recv(t, b.cause, "the handler ends")
			if err := r.stop(t, 5*time.Second); err != nil {
				t.Fatal(err)
			}
			e := ""
			if fail {
				e = context.Canceled.Error()
			}
			want := []string{fmt.Sprintf(`not written queue=orders sub= id=%d attempt=1 error=%q`, id, e)}
			if got := rs.lines(); !slices.Equal(got, want) {
				t.Fatalf("the records:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
		})
	}
}

// Renewals that fail are tried again, also with each worker busy, and the
// message is handled once one works. OnError gets one *DatabaseError of the
// two that failed, 10ms and 20ms apart, as they come within errorEvery,
// and Stats counts both.
func TestRenewRecovers(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	publish(t, q, "x")
	var renewals atomic.Int32
	f := func() error {
		if renewals.Add(1) <= 2 {
			return errors.New("renewal refused")
		}
		return nil
	}
	renewHook.Store(&f)
	t.Cleanup(func() { renewHook.Store(nil) })
	started := make(chan struct{}, 1)
	rs := &reports{}
	r := consume(t, q, func(ctx context.Context, m *Message) error {
		started <- struct{}{}
		select {
		case <-time.After(time.Second):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}, Workers(1), rs.option(), timed(func(t *timing) {
		t.renew, t.poll, t.shutdown = 50*time.Millisecond, 10*time.Millisecond, 0
		shortRetry(t)
	}))
	recv(t, started, "the handler runs")
	eventually(t, 5*time.Second, "the message is handled", func() bool {
		return count(t, db, `SELECT count(*) FROM `+view(defaultTable)) == 0
	})
	r.alive(t)
	if n := renewals.Load(); n < 3 {
		t.Fatalf("%d renewals, want 2 that failed and then one that worked", n)
	}
	if c := consumesOf(q); len(c) != 1 || c[0].Errors != 2 {
		t.Fatalf("the Consume: %+v, want 2 errors", c)
	}
	if err := r.stop(t, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	errs := databaseErrors(t, rs)
	if len(errs) != 1 || errs[0].Op != "renew" || errs[0].Skipped != 0 || errs[0].Err.Error() != "renewal refused" {
		t.Fatalf("OnError got %v, want the first renewal that failed", errs)
	}
}

// When a message is due by Go's clock and not by SQLite's, as when a
// program gives SQLite a clock of its own, Consume does not try to take it
// again and again: after a take that finds nothing it waits a little.
func TestTakeFindsNothing(t *testing.T) {
	var reads atomic.Int64
	db, err := sqlite.Open(filepath.Join(t.TempDir(), "q.db"),
		sqlite.WithFunction("unixepoch", 1, func([]driver.Value) (driver.Value, error) {
			reads.Add(1)
			return int64(0), nil
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		waitRounds()
		db.Close()
	})
	q := newQueue(t, db, "jobs")
	publish(t, q, "x")
	r := consume(t, q, func(context.Context, *Message) error { return nil })
	time.Sleep(500 * time.Millisecond)
	// A take reads the clock twice, and Consume waits 100ms after one that
	// found nothing.
	if n := reads.Load(); n > 30 {
		t.Fatalf("SQLite's clock was read %d times in 500ms", n)
	}
	if err := r.stop(t, 5*time.Second); err != nil {
		t.Fatal(err)
	}
}

// A Consume that stops while its take runs does not interrupt it: an
// interrupt would roll back the whole batch of group commit, and a write
// of the program that ran before the take in the batch would fail with
// SQLITE_ABORT_ROLLBACK. The take runs to its end, and what it took goes
// back at once, as if it was not taken: no message is lost or left held.
func TestStopDoesNotInterruptTake(t *testing.T) {
	db, b := blockingDB(t)
	q := newQueue(t, db, "jobs")
	publish(t, q, "m")
	if _, err := db.Exec(`CREATE TRIGGER taking AFTER UPDATE ON ` + deliveries + `
		WHEN OLD.state = 0 AND NEW.state = 1 BEGIN SELECT block(); END`); err != nil {
		t.Fatal(err)
	}
	var r *running
	wrote := inBatchAfter(t, db, func() {
		r = consume(t, q, func(context.Context, *Message) error {
			t.Error("a message was handled after Consume stopped")
			return nil
		})
	})
	recv(t, b.in, "the take runs")
	r.cancel()
	time.Sleep(100 * time.Millisecond) // an interrupt would have come
	close(b.release)
	if err := recv(t, wrote, "the write of the program returns"); err != nil {
		t.Fatalf("the write of the program, in a batch with the take: %v", err)
	}
	if err := r.wait(t, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	var state, attempt int
	if err := db.QueryRow(`SELECT state, attempt FROM `+view(defaultTable)).Scan(&state, &attempt); err != nil {
		t.Fatal(err)
	}
	if state != stateWaiting || attempt != 0 {
		t.Fatalf("the message is in state %d, attempt %d, want waiting (0), its take not counted", state, attempt)
	}
}

// SQLite's clock in this driver is Go's: the time a statement runs at lies
// between the times Go reads before and after it, to the millisecond.
func TestNowMS(t *testing.T) {
	db := openDB(t)
	for range 100 {
		before := time.Now().UnixMilli()
		var now int64
		if err := db.QueryRow(`SELECT ` + nowMS).Scan(&now); err != nil {
			t.Fatal(err)
		}
		after := time.Now().UnixMilli()
		if now < before || now > after {
			t.Fatalf("SQLite says %d, between %d and %d by Go", now, before, after)
		}
	}
}

// A hold lasts from when the take runs, not from when it began to wait: a
// take that waited for the write lock longer than the hold still holds its
// messages, and another Consume neither takes them nor makes them dead
// before the first gets them.
//
// The take that waited gives its message back, as its hold would end
// before a renewal (afterTake), and the next take runs the handler. A disk
// or a process too slow for the hold of the test (300ms) can make every take
// give it back: the failure tells what the Consumes did and what kept
// them waiting.
func TestTakeWaits(t *testing.T) {
	db := openDB(t)
	var rec testrecord.Record
	var file string
	if err := db.QueryRow(`SELECT file FROM pragma_database_list WHERE name = 'main'`).Scan(&file); err != nil {
		t.Fatal(err)
	}
	rec.IO(t, filepath.Dir(file))
	rec.Beat(t)
	q := newQueue(t, db, "jobs")
	publish(t, q, "x")
	tx, err := db.Begin() // holds the write lock
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	short := timed(func(t *timing) { t.lease, t.renew = 300*time.Millisecond, 100*time.Millisecond })
	handled := make(chan struct{}, 2)
	h := func(ctx context.Context, m *Message) error {
		rec.Add(time.Now(), time.Now(), "a handler runs message %d, attempt %d", m.ID, m.Attempt)
		handled <- struct{}{}
		return nil
	}
	traced := func(name string) ConsumeOption {
		return consumeFunc(func(c *consumeConfig) {
			c.trace = func(step string, start time.Time, d time.Duration) {
				// The pace of the renewals is left out, their statements kept.
				if step != "sleep" && step != "deadline" && step != "renew" {
					rec.Add(start, start.Add(d), "step %s of Consume %s", step, name)
				}
			}
		})
	}
	consume(t, q, h, short, MaxAttempts(1), traced("A"))
	consume(t, q, h, short, MaxAttempts(1), traced("B"))
	time.Sleep(800 * time.Millisecond) // both take and wait for the lock
	committed := time.Now()
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-handled:
	case <-time.After(5 * time.Second):
		rec.Pauses(committed)
		t.Fatalf("not within 5s: the message is handled. What happened from the commit that let the takes go on:\n%s", rec.During(committed, time.Now()))
	}
	eventually(t, 5*time.Second, "the table is empty", func() bool { return count(t, db, `SELECT count(*) FROM `+view(defaultTable)) == 0 })
	select {
	case <-handled:
		t.Fatal("the message was handled twice")
	case <-time.After(300 * time.Millisecond):
	}
}

// A renewal holds from when it runs, not from when it began to wait for the
// write lock.
func TestRenewWaits(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	publish(t, q, "x")
	lease := time.Second
	short := timed(func(t *timing) { t.lease, t.renew, t.shutdown = lease, 100*time.Millisecond, 0 })
	started := make(chan struct{}, 1)
	consume(t, q, func(ctx context.Context, m *Message) error {
		started <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}, short, Workers(1))
	recv(t, started, "the handler runs")
	tx, err := db.Begin() // holds the write lock
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	runAt := func() int64 {
		return int64(count(t, db, `SELECT run_at FROM `+view(defaultTable)+` WHERE state = 1`))
	}
	held := runAt()
	time.Sleep(500 * time.Millisecond) // longer than a renewal, shorter than the hold less one
	free := time.Now()
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var renewed int64
	eventually(t, 5*time.Second, "the hold is renewed", func() bool {
		renewed = runAt()
		return renewed != held
	})
	if want := free.Add(lease).UnixMilli(); renewed < want {
		t.Fatalf("renewed until %v, before %v: the lock was freed at %v", time.UnixMilli(renewed), time.UnixMilli(want), free)
	}
}

// takeTrace keeps how long each take of a Consume ran, and each read of
// what it took, for the message of a test that fails on a wait.
type takeTrace struct {
	mu    sync.Mutex
	steps []traceStep
}

type traceStep struct {
	step  string
	start time.Time
	d     time.Duration
}

// option gives the ConsumeOption that has a Consume tell tr.
func (tr *takeTrace) option() ConsumeOption {
	return consumeFunc(func(c *consumeConfig) {
		c.trace = func(step string, start time.Time, d time.Duration) {
			tr.mu.Lock()
			tr.steps = append(tr.steps, traceStep{step, start, d})
			tr.mu.Unlock()
		}
	})
}

// lastTake gives when the last statement of a take that started before t,
// or at the same reading of the clock, started, or the zero time.
func (tr *takeTrace) lastTake(t time.Time) time.Time {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	var last time.Time
	for _, s := range tr.steps {
		if s.step == "take" && !s.start.After(t) && s.start.After(last) {
			last = s.start
		}
	}
	return last
}

// A take whose start reads the same clock as the call of its handler still
// counts: on windows the clock moves in steps, and a take and its read can
// run within one.
func TestLastTakeSameTime(t *testing.T) {
	at := time.Now()
	tr := &takeTrace{steps: []traceStep{
		{"take", at.Add(-time.Second), 0},
		{"fetch", at, 0},
		{"take", at, 0},
		{"take", at.Add(time.Millisecond), 0},
	}}
	if got := tr.lastTake(at); !got.Equal(at) {
		t.Fatalf("lastTake: %v, want the take that started at %v", got, at)
	}
}

// since gives each step, when it started after t and how long it ran.
func (tr *takeTrace) since(t time.Time) string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	var out []string
	for _, s := range tr.steps {
		out = append(out, fmt.Sprintf("%s at %v for %v", s.step, s.start.Sub(t).Round(100*time.Microsecond), s.d.Round(100*time.Microsecond)))
	}
	return strings.Join(out, ", ")
}

func (tr *takeTrace) String() string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	var out []string
	for _, s := range tr.steps {
		out = append(out, fmt.Sprintf("%s %v", s.step, s.d.Round(10*time.Microsecond)))
	}
	return strings.Join(out, ", ")
}

// Past MaxRun, the context of a handler ends, the attempt is a failure, and
// the hold is not renewed: a handler that ignores its context keeps its
// worker, and its message is taken again once the hold ends. The hold of
// the first part is long, so that only MaxRun ends the contexts: with one
// of 300ms, a take and its read that ran more than 150ms would leave the
// handler less than MaxRun before watchHold cancels it. A failure says how
// long each take and each read ran. The message is taken again by a take,
// which waits on commits (trials).
func TestMaxRun(t *testing.T) {
	trials(t, func(t *testing.T, tr *trial) {
		db := openDB(t)
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		backoff := func(int) time.Duration { return 200 * time.Millisecond }
		long := timed(func(t *timing) { t.lease, t.renew, t.backoff = 10*time.Second, time.Second, backoff })
		short := timed(func(t *timing) { t.lease, t.renew, t.backoff = 300*time.Millisecond, 50*time.Millisecond, backoff })
		publish(t, q, "obeys")
		var mu sync.Mutex
		var causes []error
		takes := &takeTrace{}
		r := consume(t, q, func(ctx context.Context, m *Message) error {
			<-ctx.Done()
			mu.Lock()
			causes = append(causes, context.Cause(ctx))
			mu.Unlock()
			return ctx.Err()
		}, MaxRun(100*time.Millisecond), MaxAttempts(2), long, takes.option())
		eventually(t, 5*time.Second, "the message is dead", func() bool {
			return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = 3 AND attempt = 2`) == 1
		})
		if e := rowsOf(t, db, defaultTable, "1")[0].err.String; e != "queue: the handler ran past MaxRun (100ms): context deadline exceeded" {
			t.Fatalf("the error: %q. Takes: %v", e, takes)
		}
		mu.Lock()
		if len(causes) != 2 || !errors.Is(causes[0], errMaxRun) {
			t.Fatalf("the causes of the end of the contexts: %v. Takes: %v", causes, takes)
		}
		mu.Unlock()
		if err := r.stop(t, 5*time.Second); err != nil {
			t.Fatal(err)
		}

		// A handler that ignores its context.
		if _, err := db.Exec(`DELETE FROM ` + defaultTable); err != nil {
			t.Fatal(err)
		}
		publish(t, q, "ignores")
		release := make(chan struct{})
		defer close(release)
		type call struct {
			m  Message
			at time.Time
		}
		calls := make(chan call, 2)
		var running, most atomic.Int32
		takes = &takeTrace{}
		consume(t, q, func(ctx context.Context, m *Message) error {
			n := running.Add(1)
			defer running.Add(-1)
			if n > most.Load() {
				most.Store(n)
			}
			calls <- call{*m, time.Now()}
			if m.Attempt == 1 {
				<-release
			}
			return nil
		}, MaxRun(100*time.Millisecond), Workers(2), short, takes.option())
		first := recv(t, calls, "the message is taken")
		second := recv(t, calls, "the message is taken again")
		// The hold was renewed until MaxRun, and ended up to 300ms after. It
		// counts from when the statement of the take runs: from when it
		// started at the earliest, before the take committed and the handler
		// was called.
		taken := takes.lastTake(first.at)
		if second.m.Attempt != 2 {
			t.Fatalf("taken again at attempt %d, want 2. Takes: %v", second.m.Attempt, takes)
		}
		tr.late(fmt.Sprintf("taken again after the first take started (takes: %v)", takes), taken, second.at, 300*time.Millisecond, 800*time.Millisecond)
		eventually(t, 5*time.Second, "the message is handled", func() bool { return count(t, db, `SELECT count(*) FROM `+view(defaultTable)) == 0 })
		if running.Load() != 1 || most.Load() != 2 {
			t.Fatalf("%d handlers run, %d at most, want 1 and 2", running.Load(), most.Load())
		}
	})
}

// When each worker is held by a handler past MaxRun that does not return,
// Consume does not return: it takes nothing until one returns, and then
// goes on. OnError, even a slow one, hears of each handler stuck, and of
// each that returned, and sqlite.Stats counts the workers stuck.
func TestConsumeStuck(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	publish(t, q, "a")
	publish(t, q, "b")
	release := map[string]chan struct{}{"a": make(chan struct{}), "b": make(chan struct{})}
	defer close(release["b"])
	var started atomic.Int32
	handled := make(chan string, 4)
	rs := &reports{}
	// A slow OnError, as a log on a slow disk: Consume goes on while it runs.
	slow := OnError(func(err error) {
		time.Sleep(20 * time.Millisecond)
		rs.add(err)
	})
	r := consume(t, q, func(ctx context.Context, m *Message) error {
		started.Add(1)
		if c := release[string(m.Body)]; c != nil {
			<-c
		}
		handled <- string(m.Body)
		return nil
	}, Workers(2), MaxRun(100*time.Millisecond), slow, timed(func(t *timing) {
		t.stuck, t.poll = 200*time.Millisecond, 20*time.Millisecond
	}))
	eventually(t, 5*time.Second, "both workers count as stuck", func() bool {
		s := consumesOf(q)
		return len(s) == 1 && s[0].Stuck == 2 && s[0].Workers == 2
	})
	publish(t, q, "c")
	time.Sleep(300 * time.Millisecond)
	r.alive(t)
	if n := started.Load(); n != 2 {
		t.Fatalf("%d handlers started with each worker stuck, want 2", n)
	}
	close(release["a"])
	if got := recv(t, handled, "a returns"); got != "a" {
		t.Fatalf("handled %q, want a", got)
	}
	if got := recv(t, handled, "c is handled once a worker is free"); got != "c" {
		t.Fatalf("handled %q, want c", got)
	}
	eventually(t, 5*time.Second, "one worker counts as stuck", func() bool { return consumesOf(q)[0].Stuck == 1 })
	r.alive(t)
	// A *StuckError comes in a goroutine of its own: that a returned may
	// come after c is handled and the worker no longer counts as stuck.
	errs := rs.errors()
	for end := time.Now().Add(5 * time.Second); len(errs) < 3 && time.Now().Before(end); errs = rs.errors() {
		time.Sleep(5 * time.Millisecond)
	}
	var got []string
	for _, err := range errs {
		var s *StuckError
		if !errors.As(err, &s) {
			t.Fatalf("OnError got %v", err)
		}
		got = append(got, fmt.Sprintf("%d %v", s.ID, s.Returned))
	}
	slices.Sort(got)
	if want := []string{"1 false", "1 true", "2 false"}; !slices.Equal(got, want) {
		t.Fatalf("OnError got %q (ID, returned), want %q", got, want)
	}
}

// At shutdown, Consume takes nothing new and gives the handlers time to
// return. A result that comes in that time is written. Then the handlers
// are cancelled: the messages of those that return are given back at once,
// with the take not counted, and those of the handlers that do not return
// stay held until their holds end. Consume returns once the results are
// written, after commits (trials).
func TestShutdown(t *testing.T) { trials(t, shutdownTrial(0, 0)) }

// A sync of the WAL of 2.5s in a write as Consume stops makes the trial of
// TestShutdown fail, and the slow sync explains it: when it is a write of
// a result, and when it is a renewal that began 700ms before, so that the
// holds end before Consume could write the results or the shutdown
// cancelled the handlers.
func TestShutdownSlowSync(t *testing.T) {
	for _, ahead := range []time.Duration{0, 700 * time.Millisecond} {
		t.Run(ahead.String(), func(t *testing.T) {
			tr := runTrial(t, shutdownTrial(2500*time.Millisecond, ahead))
			if !tr.failed() || !tr.explained() {
				t.Fatalf("with a sync of 2.5s from %v before Consume stops:\n%s\nwant Consume late while the disk held the database", ahead, tr)
			}
			t.Logf("%s", tr)
		})
	}
}

// shutdownTrial gives a trial of TestShutdown. When slow is not zero, the
// first sync of the WAL from ahead before Consume stops takes slow.
func shutdownTrial(slow, ahead time.Duration) func(t *testing.T, tr *trial) {
	return func(t *testing.T, tr *trial) {
		db := openDB(t)
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		var stopping atomic.Bool
		if slow > 0 {
			slowWALSync(t, db, &stopping, slow)
		}
		ids := map[string]int64{}
		for _, b := range []string{"done", "fails", "obeys", "ignores"} {
			publish(t, q, b)
			ids[b] = int64(len(ids) + 1)
		}
		stopped := make(chan struct{})
		release, late := make(chan struct{}), make(chan struct{})
		free := sync.OnceFunc(func() { close(release) })
		t.Cleanup(free)
		var started atomic.Int32
		const lease, renew = time.Second, 100 * time.Millisecond
		opts := []ConsumeOption{Workers(4), timed(func(t *timing) {
			t.shutdown, t.cancelled = 300*time.Millisecond, 200*time.Millisecond
			t.lease, t.renew = lease, renew
			t.backoff = func(int) time.Duration { return time.Hour }
		})}
		a := consume(t, q, func(ctx context.Context, m *Message) error {
			started.Add(1)
			switch string(m.Body) {
			case "done":
				<-stopped
				time.Sleep(50 * time.Millisecond)
				return nil
			case "fails":
				<-stopped
				time.Sleep(50 * time.Millisecond)
				return errors.New("failed")
			case "obeys":
				<-ctx.Done()
				return ctx.Err()
			}
			<-release
			defer close(late)
			return nil
		}, opts...)
		eventually(t, 5*time.Second, "four handlers run", func() bool { return started.Load() == 4 })
		stopping.Store(true)
		time.Sleep(ahead)
		stop := time.Now()
		a.cancel()
		close(stopped)
		publish(t, q, "new")
		ids["new"] = 5
		if err := a.wait(t, 5*time.Second); err != nil {
			t.Fatalf("Consume at shutdown: %v", err)
		}
		returned := time.Now()
		tr.late("Consume returned after its context ended (300ms for the handlers, 200ms for those cancelled)", stop, returned, 500*time.Millisecond, time.Second)
		// wrong fails the test with msg, unless the hold of a message ended
		// as Consume stopped: its result is then not written, or watchHold
		// cancelled its handler before the shutdown did. That takes renewals
		// held back for all of a lease but two renewals, from a lease before
		// the context ended, when the holds were last set, to the return.
		wrong := func(msg string) {
			t.Helper()
			from := stop.Add(-lease)
			lost, seen := tr.held(from, returned)
			if lost < lease-2*renew {
				t.Fatal(msg)
			}
			tr.add(trialFail{fmt.Sprintf("%s, as a hold could not be renewed: in the %v from a lease before the context of Consume ended to its return, the disk held the database or the process could not run for %v: %s", msg, returned.Sub(from), lost.Round(time.Millisecond), seen), true})
		}
		if n := count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE id = ?`, ids["done"]); n != 0 {
			wrong("the message handled at shutdown is still there")
			return
		}
		if r := rowOf(t, db, ids["fails"]); r.state != stateWaiting || r.attempt != 1 || r.err.String != "failed" {
			wrong(fmt.Sprintf("the message that failed at shutdown: %+v", r))
			return
		}
		if r := rowOf(t, db, ids["obeys"]); r.state != stateWaiting || r.attempt != 0 || time.UnixMilli(r.runAt).After(returned) {
			wrong(fmt.Sprintf("the message given back: %+v, want it waiting now with no attempt", r))
			return
		}
		ignored := rowOf(t, db, ids["ignores"])
		holdEnds := time.UnixMilli(ignored.runAt)
		if ignored.state != stateTaken || ignored.attempt != 1 {
			wrong(fmt.Sprintf("the message of the handler that does not return: %+v, want it held", ignored))
			return
		}
		// Held for most of a second after Consume returned: the last renewal
		// set the hold a lease from when it ran.
		tr.late("Consume returned after the last renewal of the hold of the handler that does not return", holdEnds.Add(-lease), returned, 0, lease-500*time.Millisecond)
		if r := rowOf(t, db, ids["new"]); r.state != stateWaiting || r.attempt != 0 {
			t.Fatalf("the message published at shutdown: %+v, want it not taken", r)
		}
		// What the handler returns once Consume returned is not written.
		free()
		recv(t, late, "the handler that does not return returns")
		time.Sleep(100 * time.Millisecond)
		if r := rowOf(t, db, ids["ignores"]); r.state != stateTaken || r.runAt != ignored.runAt {
			t.Fatalf("after its handler returned nil once Consume returned: %+v, want it held as before", r)
		}

		type call struct {
			body string
			at   time.Time
		}
		calls := make(chan call, 4)
		takes := &takeTrace{}
		again := time.Now()
		consume(t, q, func(ctx context.Context, m *Message) error {
			calls <- call{string(m.Body), time.Now()}
			return nil
		}, append(opts, takes.option())...)
		got := map[string]time.Time{}
		for range 3 {
			select {
			case c := <-calls:
				got[c.body] = c.at
			case <-time.After(5 * time.Second):
				t.Fatalf("handled %v, then nothing", got)
			}
		}
		// From when the next Consume starts: the checks and the sleep above
		// are the test's own. A hold or a backoff would keep it a second or
		// an hour.
		tr.late(fmt.Sprintf("the message given back was taken (%v after the first Consume returned, each step from when the next started: %s)", got["obeys"].Sub(returned), takes.since(again)), again, got["obeys"], 0, 200*time.Millisecond)
		if got["ignores"].Before(holdEnds) {
			t.Errorf("the message of the handler that does not return was taken %v before its hold ended", holdEnds.Sub(got["ignores"]))
		}
		if _, ok := got["new"]; !ok {
			t.Errorf("handled %v, want obeys, ignores and new", got)
		}
	}
}

// slowWALSync has the first sync of the WAL of db once on is set take d.
func slowWALSync(t *testing.T, db *sql.DB, on *atomic.Bool, d time.Duration) {
	t.Helper()
	var path string
	if err := db.QueryRow(`SELECT file FROM pragma_database_list WHERE name = 'main'`).Scan(&path); err != nil {
		t.Fatal(err)
	}
	var once atomic.Bool
	vfs.SetFault(func(p string, op vfs.Op) int {
		if op == vfs.OpSync && p == path+"-wal" && on.Load() && once.CompareAndSwap(false, true) {
			time.Sleep(d)
		}
		return vfs.OK
	})
	t.Cleanup(func() { vfs.SetFault(nil) })
}

// When the database is closed, Consume returns at once (trials), and
// cancels the handlers that run.
func TestConsumeClosed(t *testing.T) {
	trials(t, func(t *testing.T, tr *trial) {
		db := openDB(t)
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		publish(t, q, "x")
		cancelled := make(chan error, 1)
		r := consume(t, q, func(ctx context.Context, m *Message) error {
			<-ctx.Done()
			cancelled <- context.Cause(ctx)
			return ctx.Err()
		})
		eventually(t, 5*time.Second, "the message is taken", func() bool {
			return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = 1`) == 1
		})
		start := time.Now()
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		err := r.wait(t, 5*time.Second)
		if err == nil || !strings.Contains(err.Error(), "database is closed") {
			t.Fatalf("Consume when the database is closed: %v", err)
		}
		tr.late("Consume returned after the database was closed", start, time.Now(), 0, 1500*time.Millisecond)
		select {
		case cause := <-cancelled:
			if !errors.Is(cause, errClosed) {
				t.Fatalf("the handler was cancelled by %v", cause)
			}
		case <-time.After(time.Second):
			t.Fatal("the handler was not cancelled")
		}
		if err := q.Consume(t.Context(), func(context.Context, *Message) error { return nil }); err == nil || !strings.Contains(err.Error(), "database is closed") {
			t.Fatalf("Consume on a closed database: %v", err)
		}
	})
}

// failWrites makes each write of the table of messages fail, as on a full
// disk, until the func it gives is called. Reads still work.
func failWrites(t *testing.T, db *sql.DB) (works func()) {
	t.Helper()
	for _, w := range []string{"UPDATE", "DELETE"} {
		if _, err := db.Exec(`CREATE TRIGGER fail_` + w + ` BEFORE ` + w + ` ON ` + deliveries + ` BEGIN SELECT RAISE(ABORT, 'disk is full'); END`); err != nil {
			t.Fatal(err)
		}
	}
	return func() {
		t.Helper()
		for _, w := range []string{"UPDATE", "DELETE"} {
			if _, err := db.Exec(`DROP TRIGGER fail_` + w); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// databaseErrors gives the *DatabaseError that rs got, and fails the test
// on any other error.
func databaseErrors(t *testing.T, rs *reports) []*DatabaseError {
	t.Helper()
	var out []*DatabaseError
	for _, err := range rs.errors() {
		var e *DatabaseError
		if !errors.As(err, &e) {
			t.Fatalf("OnError got %v", err)
		}
		out = append(out, e)
	}
	return out
}

// When the database fails, Consume does not return, however long it
// fails: it tries again, the result of a handler that returned too, and
// goes on once the database works. Each message is handled once, the one
// whose result waited too: its hold was not over. OnError hears once of
// each kind of statement that failed, as they fail for less than
// errorEvery, the result among them. sqlite.Stats shows the
// last error, when it came and how many statements failed, and keeps them
// once the database works.
// A time past its bound is explained by the disk or a stall (trials).
func TestConsumeFails(t *testing.T) {
	trials(t, func(t *testing.T, tr *trial) {
		path := filepath.Join(t.TempDir(), "q.db")
		db := openPath(t, path)
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		publish(t, q, "first")
		var works func()
		failing := make(chan struct{})
		var mu sync.Mutex
		handled := map[string]int{}
		rs := &reports{}
		r := consume(t, q, func(ctx context.Context, m *Message) error {
			if string(m.Body) == "first" {
				works = failWrites(t, db)
				close(failing)
			}
			mu.Lock()
			handled[string(m.Body)]++
			mu.Unlock()
			return nil
		}, Workers(2), rs.option(), timed(func(t *timing) {
			shortRetry(t)
		}))
		recv(t, failing, "the first message is handled, and the database fails")
		for i := range 10 {
			publish(t, q, strconv.Itoa(i))
		}
		time.Sleep(1500 * time.Millisecond)
		r.alive(t)
		c := reportedConsume(t, path)
		// The result is tried each 50ms at most: 1.5 seconds make more than 10.
		if c.LastError == nil || !strings.Contains(c.LastError.Error(), "disk is full") ||
			c.Errors < 10 || c.Workers != 2 || c.StuckWorkers != 0 {
			t.Fatalf("sqlite.Stats of the Consume: %+v, want it failing for more than a second", c)
		}
		tr.late("sqlite.Stats was read after the last error it shows:", c.LastErrorAt, time.Now(), 0, 500*time.Millisecond)
		if b, err := json.Marshal(c); err != nil || !strings.Contains(string(b), `"LastError":"`) || !strings.Contains(string(b), "disk is full") {
			t.Fatalf("sqlite.Stats of the Consume in JSON: %s, %v, want LastError as its text", b, err)
		}
		if s, err := q.Stats(t.Context()); err != nil || len(s) != 1 || s[0].Held != 1 || s[0].Waiting != 10 {
			t.Fatalf("Stats: %+v, %v, want the first held, its result not written, and the others waiting", s, err)
		}
		works()
		eventually(t, 5*time.Second, "each message is handled", func() bool {
			return count(t, db, `SELECT count(*) FROM `+view(defaultTable)) == 0
		})
		r.alive(t)
		mu.Lock()
		for b, n := range handled {
			if n != 1 {
				t.Errorf("%s handled %d times, want once", b, n)
			}
		}
		if len(handled) != 11 {
			t.Errorf("%d messages handled, want 11", len(handled))
		}
		mu.Unlock()
		// The last error stays, and no more come.
		after := consumesOf(q)[0]
		time.Sleep(200 * time.Millisecond)
		if c := consumesOf(q)[0]; c.LastError == nil || !strings.Contains(c.LastError.Error(), "disk is full") ||
			c.Errors != after.Errors || !c.LastErrorAt.Equal(after.LastErrorAt) || after.Errors < 10 {
			t.Fatalf("the Consume once the database works: %+v, then %+v, want the last error kept and no new one", after, c)
		}
		if err := r.stop(t, 5*time.Second); err != nil {
			t.Fatal(err)
		}
		var ops []string
		for _, e := range databaseErrors(t, rs) {
			if !strings.Contains(e.Err.Error(), "disk is full") || e.Skipped != 0 || slices.Contains(ops, e.Op) {
				t.Fatalf("OnError got %v, want one of each kind of statement that failed", rs.errors())
			}
			ops = append(ops, e.Op)
		}
		if !slices.Contains(ops, "result") {
			t.Fatalf("OnError got %v, want the result that failed among them", rs.errors())
		}
	})
}

// Consume handles its own subscription only.
func TestConsumeSub(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "orders")
	subscribe(t, q, "email", "billing")
	other := newQueue(t, db, "other")
	publish(t, q, "1")
	publish(t, q, "2")
	publish(t, other, "x")
	var mu sync.Mutex
	var got []string
	consume(t, subOf(t, q, "email"), func(ctx context.Context, m *Message) error {
		mu.Lock()
		got = append(got, string(m.Body))
		mu.Unlock()
		return nil
	})
	eventually(t, 5*time.Second, "the messages of email are handled", func() bool {
		return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE sub = 'email'`) == 0
	})
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	slices.Sort(got)
	if !slices.Equal(got, []string{"1", "2"}) {
		t.Fatalf("handled %v, want 1 and 2", got)
	}
	if n := count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = 0 AND attempt = 0`); n != 3 {
		t.Fatalf("%d messages of the others waiting, want 3", n)
	}
}

// What a handler returns once its context was cancelled decides its message
// as at any other time, but for the cause. At shutdown, an error gives the
// message back at once and RetryIn after its wait, with the take not
// counted. Past MaxRun, they are a failure. Either way nil handles it,
// NoRetry makes it dead, and a panic is a failure.
func TestCancelledResults(t *testing.T) {
	results := map[string]func() error{
		"nil":      func() error { return nil },
		"error":    func() error { return errors.New("stopped") },
		"no retry": func() error { return NoRetry(errors.New("bad")) },
		"retry in": func() error { return RetryIn(time.Hour) },
		"panic":    func() error { panic("boom") },
	}
	const gone = -1
	type want struct {
		state, attempt int
		err            string // how the error starts
		later          bool   // it comes again in an hour, not at once
	}
	for _, c := range []struct {
		name   string
		maxRun bool
		want   map[string]want
	}{
		{"shutdown", false, map[string]want{
			"nil":      {gone, 0, "", false},
			"error":    {stateWaiting, 0, "", false},
			"no retry": {stateDead, 1, "bad", false},
			"retry in": {stateWaiting, 0, "", true},
			"panic":    {stateWaiting, 1, "panic: boom\n\n", true},
		}},
		{"MaxRun", true, map[string]want{
			"nil":      {gone, 0, "", false},
			"error":    {stateWaiting, 1, "queue: the handler ran past MaxRun (100ms): stopped", true},
			"no retry": {stateDead, 1, "bad", false},
			"retry in": {stateWaiting, 1, "queue: the handler ran past MaxRun (100ms): queue: retry in 1h0m0s", true},
			"panic":    {stateWaiting, 1, "queue: the handler ran past MaxRun (100ms): panic: boom\n\n", true},
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			db := openDB(t)
			q := newQueue(t, db, "jobs")
			names := slices.Sorted(maps.Keys(results))
			for _, n := range names {
				publish(t, q, n)
			}
			var started atomic.Int32
			opts := []ConsumeOption{Workers(len(names)), timed(func(t *timing) {
				t.shutdown, t.cancelled = 100*time.Millisecond, time.Second
				t.backoff = func(int) time.Duration { return time.Hour }
			})}
			if c.maxRun {
				opts = append(opts, MaxRun(100*time.Millisecond))
			}
			r := consume(t, q, func(ctx context.Context, m *Message) error {
				started.Add(1)
				<-ctx.Done()
				return results[string(m.Body)]()
			}, opts...)
			eventually(t, 5*time.Second, "each handler runs", func() bool { return int(started.Load()) == len(names) })
			if c.maxRun {
				eventually(t, 5*time.Second, "each message has a result", func() bool {
					return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = 1`) == 0
				})
			} else if err := r.stop(t, 5*time.Second); err != nil {
				t.Fatal(err)
			}
			for i, n := range names {
				w := c.want[n]
				rs := rowsOf(t, db, defaultTable, "id = ?", i+1)
				switch {
				case w.state == gone && len(rs) != 0:
					t.Errorf("%s: %+v, want it handled", n, rs[0])
				case w.state == gone:
				case len(rs) != 1 || rs[0].state != w.state || rs[0].attempt != w.attempt || !strings.HasPrefix(rs[0].err.String, w.err):
					t.Errorf("%s: %+v, want state %d, attempt %d and an error that starts %q", n, rs, w.state, w.attempt, w.err)
				case w.state == stateWaiting && (rs[0].runAt > ms(time.Now().Add(30*time.Minute))) != w.later:
					t.Errorf("%s: comes again at %v, in an hour %v", n, time.UnixMilli(rs[0].runAt), w.later)
				}
			}
		})
	}
}

// When the subscriptions cannot be read as Consume starts, it tries again as
// for any failure of the database, however long it fails, and goes on once
// the database works. OnError hears of it as it begins and as it ends, and
// the Consume is in sqlite.Stats meanwhile.
func TestConsumeStartFails(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	publish(t, q, "x")
	rename := func(from, to string) {
		t.Helper()
		if _, err := db.Exec(`ALTER TABLE ` + from + ` RENAME TO ` + to); err != nil {
			t.Fatal(err)
		}
	}
	handled := make(chan struct{}, 1)
	rs := &reports{}
	rename(defaultTable+"_subs", "hidden")
	r := consume(t, q, func(ctx context.Context, m *Message) error {
		handled <- struct{}{}
		return nil
	}, rs.option(), timed(func(t *timing) {
		shortRetry(t)
	}))
	time.Sleep(time.Second)
	r.alive(t)
	if c := consumesOf(q); len(c) != 1 || c[0].Errors == 0 || c[0].LastError == nil || !strings.Contains(c[0].LastError.Error(), "no such table") {
		t.Fatalf("the Consume as it starts: %+v, want it failing", c)
	}
	rename("hidden", defaultTable+"_subs")
	recv(t, handled, "the message is handled once the database works")
	if err := r.stop(t, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	// The reads failed for a second, each 50ms at most: OnError got the
	// first, and none of the others within errorEvery.
	errs := databaseErrors(t, rs)
	if len(errs) != 1 || errs[0].Op != "read" || errs[0].Skipped != 0 || !strings.Contains(errs[0].Err.Error(), "no such table") {
		t.Fatalf("OnError got %v, want the first read that failed", errs)
	}
	if c := consumesOf(q); len(c) != 0 {
		t.Fatalf("Consumes once Consume returned: %+v", c)
	}
}

// A take that waits for the write lock as ctx ends does not run, and
// Consume does not wait for it: it returns at once (trials), while a
// transaction of the program holds the lock for longer. The message was
// never taken.
func TestConsumeEndsTaking(t *testing.T) {
	trials(t, func(t *testing.T, tr *trial) {
		db := openDB(t, "_pragma=busy_timeout(10000)")
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		publish(t, q, "x")
		tx, err := db.Begin() // holds the write lock
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		r := consume(t, q, func(context.Context, *Message) error {
			t.Error("a message was handled after Consume stopped")
			return nil
		})
		time.Sleep(300 * time.Millisecond) // the take waits for the lock
		start := time.Now()
		if err := r.stop(t, 5*time.Second); err != nil {
			t.Fatal(err)
		}
		tr.late("Consume returned after its context ended, with its take waiting for the write lock,", start, time.Now(), 0, time.Second)
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		var state, attempt int
		if err := db.QueryRow(`SELECT state, attempt FROM `+view(defaultTable)).Scan(&state, &attempt); err != nil {
			t.Fatal(err)
		}
		if state != stateWaiting || attempt != 0 {
			t.Fatalf("the message is in state %d, attempt %d, want waiting (0), never taken", state, attempt)
		}
	})
}

// A take that waits in a batch of group commit as ctx ends, behind a write
// of the program that calls a Go function that does not return, does not
// run, and Consume returns at once (trials). The write of the program
// commits once the function returns, and the message was never taken.
func TestStopLeavesTakeInBatch(t *testing.T) {
	trials(t, func(t *testing.T, tr *trial) {
		db, b := blockingDB(t)
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		publish(t, q, "m")
		if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS counts (n INTEGER NOT NULL)`); err != nil {
			t.Fatal(err)
		}
		tx, err := db.Begin() // holds the write lock
		if err != nil {
			t.Fatal(err)
		}
		wrote := make(chan error, 1)
		go func() {
			_, err := db.Exec(`INSERT INTO counts VALUES (ifnull(block(), 1))`)
			wrote <- err
		}()
		time.Sleep(100 * time.Millisecond) // the write of the program waits first
		r := consume(t, q, func(context.Context, *Message) error {
			t.Error("a message was handled after Consume stopped")
			return nil
		})
		time.Sleep(200 * time.Millisecond) // the take waits behind it
		committed := make(chan error, 1)
		go func() { committed <- tx.Commit() }() // runs the batch
		recv(t, b.in, "the write of the program runs")
		start := time.Now()
		if err := r.stop(t, 5*time.Second); err != nil {
			t.Fatal(err)
		}
		tr.late("Consume returned after its context ended, with its take waiting behind a Go function,", start, time.Now(), 0, time.Second)
		close(b.release)
		if err := recv(t, wrote, "the write of the program returns"); err != nil {
			t.Fatalf("the write of the program: %v", err)
		}
		if err := recv(t, committed, "the transaction commits"); err != nil {
			t.Fatal(err)
		}
		var state, attempt int
		if err := db.QueryRow(`SELECT state, attempt FROM `+view(defaultTable)).Scan(&state, &attempt); err != nil {
			t.Fatal(err)
		}
		if state != stateWaiting || attempt != 0 {
			t.Fatalf("the message is in state %d, attempt %d, want waiting (0), never taken", state, attempt)
		}
	})
}

// With every connection of the pool taken, a write of Consume waits for
// one up to the busy timeout and fails then, as when the database fails:
// it does not wait for ever, although nothing interrupts a statement of the
// queue once it runs. Consume tells OnError, tries again, and writes the
// result once a connection is free.
func TestWriteWaitsForConnection(t *testing.T) {
	db := openDB(t, "_pragma=busy_timeout(200)")
	q := newQueue(t, db, "jobs", limited(func(l *limits) { l.every = time.Hour }))
	// No round of cleanup in the test: one that waited for a connection
	// would fail, and could be told first.
	q.cl.wait()
	if done, ok := q.cl.claim(time.Hour, true); ok {
		q.cl.end(done)
	}
	db.SetMaxOpenConns(2)
	publish(t, q, "x")
	started, ret := make(chan struct{}), make(chan struct{})
	rs := &reports{}
	r := consume(t, q, func(context.Context, *Message) error {
		close(started)
		<-ret
		return nil
	}, Workers(1), rs.option(), timed(shortRetry))
	recv(t, started, "the handler runs")
	var conns []*sql.Conn
	for range 2 {
		c, err := db.Conn(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, c)
	}
	close(ret) // its result waits for a connection
	eventually(t, 5*time.Second, "OnError hears of the wait that ended", func() bool { return len(rs.errors()) > 0 })
	if errs := databaseErrors(t, rs); errs[0].Op != "result" || !errors.Is(errs[0], context.DeadlineExceeded) {
		t.Fatalf("OnError got %v, want the error of a wait for a connection that ended", errs[0])
	}
	time.Sleep(500 * time.Millisecond)
	r.alive(t)
	for _, c := range conns {
		c.Close()
	}
	eventually(t, 10*time.Second, "the result is written", func() bool {
		return count(t, db, `SELECT count(*) FROM `+view(defaultTable)) == 0
	})
}

// Once ctx ended, Consume does not wait for a connection to look for
// messages either (trials).
func TestConsumeEndsLooking(t *testing.T) {
	trials(t, func(t *testing.T, tr *trial) {
		db := openDB(t)
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		db.SetMaxOpenConns(1)
		r := consume(t, q, func(context.Context, *Message) error { return nil },
			timed(func(t *timing) { t.poll = 50 * time.Millisecond }))
		time.Sleep(100 * time.Millisecond) // Consume started and looks each poll
		tx, err := db.Begin()              // holds the one connection
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		time.Sleep(200 * time.Millisecond) // Consume waits for the connection
		start := time.Now()
		if err := r.stop(t, 10*time.Second); err != nil {
			t.Fatal(err)
		}
		tr.late("Consume returned after its context ended", start, time.Now(), 0, time.Second)
	})
}

// A handler that returns while Consume waits for a connection to see
// whether the database was closed does not count as stuck, also when its
// MaxRun has passed meanwhile.
func TestStuckAfterPing(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	db.SetMaxOpenConns(1)
	publish(t, q, "x")
	held, ret, free := make(chan struct{}), make(chan struct{}), make(chan struct{})
	r := consume(t, q, func(ctx context.Context, m *Message) error {
		conn, err := db.Conn(context.Background()) // the one connection
		if err != nil {
			return err
		}
		go func() {
			<-free
			conn.Close()
		}()
		close(held)
		<-ret
		return nil
	}, Workers(1), MaxRun(180*time.Millisecond), timed(func(t *timing) {
		t.stuck, t.poll, t.lease, t.renew = 20*time.Millisecond, 300*time.Millisecond, 2*time.Hour, time.Hour
	}))
	recv(t, held, "the handler holds the connection")
	eventually(t, time.Second, "Consume waits for the connection", func() bool { return db.Stats().WaitCount > 0 })
	close(ret)
	time.Sleep(240 * time.Millisecond) // past MaxRun and stuck
	close(free)
	eventually(t, 5*time.Second, "the message is handled, or Consume returns", func() bool {
		select {
		case <-r.ended:
			return true
		default:
			return count(t, db, `SELECT count(*) FROM `+view(defaultTable)) == 0
		}
	})
	if err := r.stop(t, 5*time.Second); err != nil {
		t.Fatalf("Consume returned %v with its handler returned", err)
	}
}

// When the database is closed while each worker is busy, Consume returns
// within a poll (trials) and cancels the handlers: also when each handler
// ran past MaxRun, so that there is no hold to renew, and when each worker
// counts as stuck.
func TestConsumeClosedBusy(t *testing.T) {
	for _, c := range []struct {
		name   string
		stuck  bool
		counts time.Duration // the wait before a handler counts as stuck
	}{{"busy", false, 0}, {"past MaxRun", true, time.Hour}, {"stuck", true, 10 * time.Millisecond}} {
		stuck := c.stuck
		t.Run(c.name, func(t *testing.T) {
			trials(t, func(t *testing.T, tr *trial) {
				db := openDB(t)
				tr.watch(t, db)
				q := newQueue(t, db, "jobs")
				publish(t, q, "x")
				release := make(chan struct{})
				defer close(release)
				cancelled := make(chan error, 1)
				steps := &takeTrace{}
				opts := []ConsumeOption{Workers(1), steps.option()}
				if stuck {
					opts = append(opts, MaxRun(50*time.Millisecond), timed(func(t *timing) { t.stuck = c.counts }))
				}
				r := consume(t, q, func(ctx context.Context, m *Message) error {
					if !stuck {
						<-ctx.Done()
						cancelled <- context.Cause(ctx)
					}
					<-release
					return nil
				}, opts...)
				eventually(t, 5*time.Second, "the message is taken", func() bool {
					return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = 1`) == 1
				})
				time.Sleep(100 * time.Millisecond) // past MaxRun
				start := time.Now()
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				closed := time.Now()
				err := r.wait(t, 5*time.Second)
				if err == nil || !strings.Contains(err.Error(), "database is closed") {
					t.Fatalf("Consume when the database is closed: %v", err)
				}
				// Its own return: DB.Close goes on after it marks the database
				// closed, with the checkpoint of the last connection, the
				// delete of the WAL and the close of the -shm, which no timer
				// of Consume bounds.
				if tr.late("Consume returned after the database was closed (within a poll)", start, r.at, 0, 1500*time.Millisecond) {
					// What took the time: a wait of Consume, or the process,
					// whose stalls the trial lists.
					t.Logf("DB.Close took %v. The steps of Consume, from the close: %s", closed.Sub(start), steps.since(start))
				}
				if !stuck {
					if cause := recv(t, cancelled, "the handler is cancelled"); !errors.Is(cause, errClosed) {
						t.Fatalf("the handler was cancelled by %v", cause)
					}
				}
			})
		})
	}
}

// A result that cannot be written is tried again until it is, while the
// holds are renewed: the message is not taken again, and is handled once.
// OnError gets the first failure of the result and none of the others,
// which come within errorEvery, and sqlite.Stats counts each. The message
// comes again only once a hold that could not be renewed in time ended
// (trials).
func TestResultNotWritten(t *testing.T) {
	trials(t, func(t *testing.T, tr *trial) {
		db := openDB(t)
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		if _, err := db.Exec(`CREATE TRIGGER fail BEFORE DELETE ON ` + deliveries + ` BEGIN SELECT RAISE(ABORT, 'disk is full'); END`); err != nil {
			t.Fatal(err)
		}
		publish(t, q, "x")
		type call struct {
			attempt int
			at      time.Time
		}
		calls := make(chan call, 8)
		rs := &reports{}
		const lease, renew = 300 * time.Millisecond, 50 * time.Millisecond
		r := consume(t, q, func(ctx context.Context, m *Message) error {
			calls <- call{m.Attempt, time.Now()}
			return nil
		}, Workers(2), rs.option(), timed(func(t *timing) {
			t.lease, t.renew, t.shutdown = lease, renew, 100*time.Millisecond
			shortRetry(t)
		}))
		if c := recv(t, calls, "the first attempt"); c.attempt != 1 {
			t.Fatalf("attempt %d, want 1", c.attempt)
		}
		// again tells of a second attempt, which came as the message was
		// taken again once its hold ended.
		again := func(c call) {
			tr.holdEnded(fmt.Sprintf("attempt %d, want none after the first", c.attempt), c.at, lease, renew)
		}
		time.Sleep(time.Second) // more than three holds
		r.alive(t)
		if n := count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = 1 AND attempt = 1`); n != 1 {
			// The take of a second attempt commits before its handler runs.
			select {
			case c := <-calls:
				again(c)
			case <-time.After(5 * time.Second):
				tr.fail("%d messages held at attempt 1, want the message whose result waits", n)
			}
			return
		}
		if _, err := db.Exec(`DROP TRIGGER fail`); err != nil {
			t.Fatal(err)
		}
		eventually(t, 5*time.Second, "the result is written", func() bool {
			return count(t, db, `SELECT count(*) FROM `+view(defaultTable)) == 0
		})
		select {
		case c := <-calls:
			again(c)
			return
		default:
		}
		// The result failed for a second, each 50ms at most: OnError got the
		// first, and none of the others within errorEvery.
		rs.wait(t, 1, "OnError gets the first result that failed")
		time.Sleep(200 * time.Millisecond)
		if errs := databaseErrors(t, rs); len(errs) != 1 || errs[0].Op != "result" || errs[0].Skipped != 0 {
			t.Fatalf("OnError got %v, want the first result that failed", errs)
		}
		if c := consumesOf(q); len(c) != 1 || c[0].Errors < 10 {
			t.Fatalf("the Consume: %+v, want 10 errors or more", c)
		}
	})
}

// A handler that calls runtime.Goexit, as t.Fatal does, fails as one that
// panics: the row keeps where it stopped, and its worker is free again.
func TestConsumeGoexit(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	publish(t, q, "x")
	attempts := make(chan int, 2)
	consume(t, q, func(ctx context.Context, m *Message) error {
		attempts <- m.Attempt
		if m.Attempt == 1 {
			runtime.Goexit()
		}
		return nil
	}, Workers(1), timed(func(t *timing) { t.backoff = func(int) time.Duration { return 300 * time.Millisecond } }))
	if a := recv(t, attempts, "the first attempt"); a != 1 {
		t.Fatalf("attempt %d, want 1", a)
	}
	eventually(t, 5*time.Second, "the failure is written", func() bool {
		return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = 0 AND attempt = 1`) == 1
	})
	if e := rowsOf(t, db, defaultTable, "1")[0].err.String; !strings.HasPrefix(e, "queue: the handler called runtime.Goexit\n\n") || !strings.Contains(e, "TestConsumeGoexit") {
		t.Fatalf("the error: %q, want runtime.Goexit and the stack", e)
	}
	if a := recv(t, attempts, "the second attempt"); a != 2 {
		t.Fatalf("attempt %d, want 2", a)
	}
	eventually(t, 5*time.Second, "the table is empty", func() bool { return count(t, db, `SELECT count(*) FROM `+view(defaultTable)) == 0 })
}

// A MaxRun as long as a Duration goes does not make a worker that is busy
// count as stuck.
func TestMaxRunLongest(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	publish(t, q, "x")
	handled := make(chan struct{}, 1)
	r := consume(t, q, func(ctx context.Context, m *Message) error {
		time.Sleep(300 * time.Millisecond)
		handled <- struct{}{}
		return nil
	}, Workers(1), MaxRun(math.MaxInt64))
	recv(t, handled, "the message is handled")
	select {
	case <-r.ended:
		t.Fatalf("Consume returned %v with its one worker busy", r.err)
	case <-time.After(100 * time.Millisecond):
	}
}

// shortRetry makes the waits of Consume after a failure of the database
// short: 10ms and then up to 50ms before a try again.
func shortRetry(t *timing) {
	t.retryWait = [2]time.Duration{10 * time.Millisecond, 50 * time.Millisecond}
}

// With each worker stuck, Consume looks for its subscription once a poll,
// not again and again.
func TestStuckLooksEachPoll(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	publish(t, q, "a")
	release := make(chan struct{})
	defer close(release)
	looks, counting := countSteps("next")
	consume(t, q, func(context.Context, *Message) error {
		<-release
		return nil
	}, Workers(1), MaxRun(20*time.Millisecond), counting, timed(func(t *timing) {
		t.stuck, t.poll = 20*time.Millisecond, 20*time.Millisecond
	}))
	eventually(t, 5*time.Second, "the worker counts as stuck", func() bool {
		c := consumesOf(q)
		return len(c) == 1 && c[0].Stuck == 1
	})
	before := looks.Load()
	time.Sleep(400 * time.Millisecond)
	if n := looks.Load() - before; n > 40 {
		t.Fatalf("%d looks in 400ms with a poll of 20ms, want about 20", n)
	}
}

// A result that Consume stopped before it could write is not told as if it
// were written: OnError hears that it was not written, not that the
// message died.
func TestResultNotWrittenAtStop(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	publish(t, q, "m")
	if _, err := db.Exec(`CREATE TRIGGER no_dead BEFORE UPDATE ON ` + deliveries + `
		WHEN NEW.state = 3 BEGIN SELECT RAISE(ABORT, 'no death'); END`); err != nil {
		t.Fatal(err)
	}
	returned := make(chan struct{}, 1)
	rs := &reports{}
	r := consume(t, q, func(context.Context, *Message) error {
		returned <- struct{}{}
		return NoRetry(errors.New("bad"))
	}, rs.option(), timed(func(t *timing) {
		t.shutdown, t.cancelled = 50*time.Millisecond, 50*time.Millisecond
		shortRetry(t)
	}))
	recv(t, returned, "the handler returns")
	time.Sleep(100 * time.Millisecond) // the result fails
	if err := r.stop(t, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if s, _ := stateOf(t, db, 1); s != stateTaken {
		t.Fatalf("the message is in state %d, want still taken", s)
	}
	var got []string
	for _, err := range rs.errors() {
		var m *MessageError
		if errors.As(err, &m) {
			got = append(got, fmt.Sprintf("dead %v, not written %v, retry at %v", m.Dead, m.NotWritten, m.RetryAt))
		}
	}
	if want := []string{"dead false, not written true, retry at 0001-01-01 00:00:00 +0000 UTC"}; !slices.Equal(got, want) {
		t.Fatalf("OnError got %q, want %q", got, want)
	}
}

// When the read of the messages a give-back left held fails partway,
// OnError hears of those it read, and then of one with ID 0, which says
// that the list is not complete.
func TestNotGivenBackReadCut(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	publish(t, q, "a")
	publish(t, q, "b")
	if _, err := db.Exec(`UPDATE ` + deliveries + ` SET state = 1, attempt = 1, token = 123`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TRIGGER no_give_back BEFORE UPDATE OF attempt ON ` + deliveries + `
		BEGIN SELECT RAISE(ABORT, 'no give back'); END`); err != nil {
		t.Fatal(err)
	}
	rs := &reports{}
	c := &consumer{q: q, bg: t.Context(), cfg: consumeConfig{onError: rs.add}, sql: q.consumeSQL(false)}
	// The read fails on its second row.
	c.sql.taken = `SELECT msg, CASE WHEN msg = 2 THEN json_extract('broken', '$') ELSE attempt END FROM (` + c.sql.taken + `)`
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	back, err := c.release(conn, 123)
	if err == nil {
		t.Fatal("the give-back worked")
	}
	c.reportNotGivenBack(back, err)
	var ids []int64
	for _, err := range rs.errors() {
		var m *MessageError
		if !errors.As(err, &m) || !m.NotGivenBack {
			t.Fatalf("OnError got %v", err)
		}
		ids = append(ids, m.ID)
	}
	if want := []int64{1, 0}; !slices.Equal(ids, want) {
		t.Fatalf("OnError heard of IDs %v, want %v", ids, want)
	}
}

// A message taken ahead that could not be given back may no longer be
// held, as when Delete deleted it meanwhile: OnError hears that it was not
// given back, and that it comes again only if it is still held, not that
// it comes again.
func TestNotGivenBackDeleted(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	for _, body := range []string{"a", "b", "c"} {
		insertDead(t, db, "jobs", "", time.Now(), body, "")
	}
	rs := &reports{}
	started := make(chan struct{})
	r := consumeDead(t, q, func(ctx context.Context, _ *Message) error {
		close(started)
		<-ctx.Done()
		return nil
	}, Workers(1), Prefetch(2), rs.option(), timed(func(t *timing) { t.shutdown = 30 * time.Millisecond }))
	recv(t, started, "the handler of a starts")
	eventually(t, 5*time.Second, "b and c are taken ahead", func() bool {
		return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = 4`) == 3
	})
	if n, err := q.Delete(t.Context(), []int64{2}); n != 1 || err != nil {
		t.Fatalf("Delete: %d, %v", n, err)
	}
	if _, err := db.Exec(`CREATE TRIGGER no_give_back BEFORE UPDATE OF dead_attempt ON ` + deliveries + `
		WHEN NEW.dead_attempt < OLD.dead_attempt BEGIN SELECT RAISE(ABORT, 'no give back'); END`); err != nil {
		t.Fatal(err)
	}
	if err := r.stop(t, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if ids := notGivenBackOf(t, rs, "no give back"); !slices.Equal(ids, []int64{2, 3}) {
		t.Fatalf("OnError heard of IDs %v not given back, want 2 and 3", ids)
	}
	for _, err := range rs.errors() {
		if s := err.Error(); !strings.Contains(s, "if it is still held") {
			t.Errorf("OnError got %q, which says the message comes again, though it may be deleted", s)
		}
	}
}

// notGivenBackOf gives the IDs of the messages OnError heard were not given
// back with an error that has want, and fails the test on any error of
// another type.
func notGivenBackOf(t *testing.T, rs *reports, want string) []int64 {
	t.Helper()
	var ids []int64
	for _, err := range rs.errors() {
		var m *MessageError
		switch {
		case errors.As(err, &m) && m.NotGivenBack && strings.Contains(fmt.Sprint(m.Err), want):
			ids = append(ids, m.ID)
		case errors.As(err, new(*DatabaseError)):
		default:
			t.Fatalf("OnError got %v", err)
		}
	}
	slices.Sort(ids)
	return ids
}

// An error of SQLite whose text holds that of a closed database, as one a
// trigger raises, is a failure to try again: Consume returns only when the
// program closed the database.
func TestClosedLookalike(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	if _, err := db.Exec(`CREATE TRIGGER lookalike BEFORE UPDATE ON ` + deliveries + `
		WHEN NEW.state = 1 BEGIN SELECT RAISE(ABORT, 'upstream sql: database is closed'); END`); err != nil {
		t.Fatal(err)
	}
	publish(t, q, "m")
	handled := make(chan struct{}, 1)
	r := consume(t, q, func(context.Context, *Message) error {
		handled <- struct{}{}
		return nil
	}, timed(shortRetry))
	time.Sleep(300 * time.Millisecond)
	r.alive(t)
	if _, err := db.Exec(`DROP TRIGGER lookalike`); err != nil {
		t.Fatal(err)
	}
	recv(t, handled, "the message is handled once the take works")
}

// While a result keeps failing, OnError gets one *DatabaseError of it each
// errorEvery, no more, and each after the first says how many it did not
// get since the one before: with Stats, which counts each, nothing is
// lost.
// A time past its bound is explained by the disk or a stall (trials).
func TestConsumeErrorsLimited(t *testing.T) {
	trials(t, func(t *testing.T, tr *trial) {
		db := openDB(t)
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		if _, err := db.Exec(`CREATE TRIGGER fail BEFORE DELETE ON ` + deliveries + ` BEGIN SELECT RAISE(ABORT, 'disk is full'); END`); err != nil {
			t.Fatal(err)
		}
		publish(t, q, "x")
		rs := &reports{}
		every := 200 * time.Millisecond
		start := time.Now()
		r := consume(t, q, func(context.Context, *Message) error { return nil }, Workers(1), rs.option(), timed(func(t *timing) {
			shortRetry(t)
			t.errorEvery = every
		}))
		time.Sleep(1200 * time.Millisecond)
		r.alive(t)
		errs := databaseErrors(t, rs)
		c := consumesOf(q)[0]
		now := time.Now()
		if most := int(now.Sub(start)/every) + 1; len(errs) > most {
			t.Fatalf("OnError got %d errors in %v, want one each %v: %v", len(errs), now.Sub(start), every, errs)
		}
		if len(errs) < 3 {
			// Three take two errorEvery after the first, and the result tried
			// again in between: Consume ran for less than three when the disk
			// held the database or the process could not run for the rest.
			lost, seen := tr.held(start, now)
			tr.add(trialFail{fmt.Sprintf("OnError got %d errors in %v, want one each %v: the disk held the database or the process could not run for %v of it: %s", len(errs), now.Sub(start), every, lost.Round(time.Millisecond), seen), now.Sub(start)-lost < 3*every})
			return
		}
		sum := 0
		for i, e := range errs {
			if e.Op != "result" || i == 0 && e.Skipped != 0 || i > 0 && e.Skipped == 0 {
				t.Fatalf("OnError got %v, want the results that failed, the first alone and each other with those skipped since", errs)
			}
			sum += 1 + e.Skipped
		}
		// Those skipped since the last told are counted by Stats only.
		if c.Errors < int64(sum) || c.Errors > int64(sum)+int64(every/(10*time.Millisecond))+2 {
			t.Fatalf("OnError counted %d failures, told and skipped, and Stats %d", sum, c.Errors)
		}
		if _, err := db.Exec(`DROP TRIGGER fail`); err != nil {
			t.Fatal(err)
		}
		eventually(t, 5*time.Second, "the result is written", func() bool {
			return count(t, db, `SELECT count(*) FROM `+view(defaultTable)) == 0
		})
		if err := r.stop(t, 5*time.Second); err != nil {
			t.Fatal(err)
		}
	})
}

// With one worker and no prefetch, the worker is busy after each take:
// Consume waits for it and looks at the table once per message, not twice.
func TestBusyWorkerNoExtraLook(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	const n = 200
	for range n {
		publish(t, q, "x")
	}
	looks, traced := countSteps("next")
	r := consume(t, q, func(ctx context.Context, m *Message) error {
		return nil
	}, Workers(1), traced)
	eventually(t, 10*time.Second, "every message handled", func() bool {
		return count(t, db, `SELECT count(*) FROM `+view(defaultTable)) == 0
	})
	r.cancel()
	if err := r.wait(t, 5*time.Second); err != nil {
		t.Fatalf("Consume: %v", err)
	}
	if got := looks.Load(); got > n+n/10 {
		t.Fatalf("Consume looked at the table %d times for %d messages, want about one each", got, n)
	}
}
