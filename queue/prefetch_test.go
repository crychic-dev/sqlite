// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package queue

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/queuehook"
	"github.com/liustack/sqlite/internal/vfs"
)

// heldBodies gives the bodies of the messages held, by id.
func heldBodies(t *testing.T, q *Queue) []string {
	t.Helper()
	return column(t, q.db, `SELECT CAST(body AS TEXT) FROM `+view(defaultTable)+` WHERE state = ? ORDER BY id`, stateTaken)
}

// With Prefetch, Consume holds up to Prefetch messages more than its
// workers run, the oldest, taken ahead with one statement, and starts them
// as workers come free. No more handlers than workers run at once.
func TestPrefetchHolds(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	for i := range 10 {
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
	}, Workers(2), Prefetch(3))
	eventually(t, 5*time.Second, "two handlers run", func() bool { return running.Load() == 2 })
	time.Sleep(200 * time.Millisecond)
	if got := heldBodies(t, q); !slices.Equal(got, []string{"0", "1", "2", "3", "4"}) {
		t.Fatalf("held with two workers busy and Prefetch(3): %q, want the oldest 5", got)
	}
	if n := count(t, db, `SELECT count(DISTINCT token) FROM `+view(defaultTable)+` WHERE state = ?`, stateTaken); n != 1 {
		t.Fatalf("the 5 messages were taken by %d takes, want 1", n)
	}
	close(release)
	eventually(t, 5*time.Second, "the table is empty", func() bool { return count(t, db, `SELECT count(*) FROM `+view(defaultTable)) == 0 })
	if most.Load() != 2 {
		t.Fatalf("%d handlers ran at once, want 2", most.Load())
	}
}

// The messages taken ahead start in the order they came due, after those
// taken for the free workers. With one worker, the handlers run in that
// order. (With more, two handlers that start at once run in the order Go
// gives them.)
func TestPrefetchOrder(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	var want []string
	for i := range 20 {
		publish(t, q, fmt.Sprint(i))
		want = append(want, fmt.Sprint(i))
	}
	var mu sync.Mutex
	var order []string
	consume(t, q, func(ctx context.Context, m *Message) error {
		mu.Lock()
		order = append(order, string(m.Body))
		mu.Unlock()
		return nil
	}, Workers(1), Prefetch(3))
	eventually(t, 5*time.Second, "the table is empty", func() bool { return count(t, db, `SELECT count(*) FROM `+view(defaultTable)) == 0 })
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(order, want) {
		t.Fatalf("handled in the order %q, want %q", order, want)
	}
}

// The order is that of when the messages came due, not of their IDs: one
// published with a delay comes after those that came due before it, with
// Prefetch as without.
func TestPrefetchOrderDue(t *testing.T) {
	for _, p := range []int{0, 3} {
		t.Run(fmt.Sprint("prefetch=", p), func(t *testing.T) {
			db := openDB(t)
			q := newQueue(t, db, "jobs")
			publish(t, q, "late1", Delay(400*time.Millisecond))
			publish(t, q, "late2", Delay(200*time.Millisecond))
			publish(t, q, "early1")
			publish(t, q, "early2")
			eventually(t, 5*time.Second, "all four due", func() bool {
				return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE run_at <= ?`, time.Now().UnixMilli()) == 4
			})
			order := make(chan string, 4)
			consume(t, q, func(ctx context.Context, m *Message) error {
				order <- string(m.Body)
				return nil
			}, Workers(1), Prefetch(p))
			var got []string
			for range 4 {
				got = append(got, recv(t, order, "a message is handled"))
			}
			if want := []string{"early1", "early2", "late2", "late1"}; !slices.Equal(got, want) {
				t.Fatalf("handled %q, want %q, the order they came due", got, want)
			}
		})
	}
}

// With Prefetch, a worker goes on to its next message while the result of
// its last one is written, and the messages taken ahead and those whose
// result is not yet written count together: once they are Prefetch, a
// worker waits for its write, and Consume takes nothing for it. When ctx
// ends, Consume returns only once those results are written.
func TestPrefetchResults(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	for _, b := range []string{"a", "b", "c", "d"} {
		publish(t, q, b)
	}
	started := make(chan string, 4)
	var returned sync.Map
	goA := make(chan struct{})
	var mu sync.Mutex
	var takes []time.Time
	traced := consumeFunc(func(c *consumeConfig) {
		c.trace = func(step string, start time.Time, _ time.Duration) {
			if step == "take" {
				mu.Lock()
				takes = append(takes, start)
				mu.Unlock()
			}
		}
	})
	r := consume(t, q, func(ctx context.Context, m *Message) error {
		started <- string(m.Body)
		if string(m.Body) == "a" {
			<-goA
		}
		returned.Store(string(m.Body), true)
		return nil
	}, Workers(1), Prefetch(2), traced, timed(func(t *timing) { t.shutdown = 5 * time.Second }))
	if b := recv(t, started, "a starts"); b != "a" {
		t.Fatalf("%s started first, want a", b)
	}
	if got := heldBodies(t, q); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("held: %q, want a, b and c", got)
	}
	// No result can be written while the transaction holds the write lock.
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`CREATE TABLE IF NOT EXISTS counts (n INTEGER)`); err != nil {
		t.Fatal(err)
	}
	close(goA)
	for _, want := range []string{"b", "c"} {
		if b := recv(t, started, want+" starts while the results before it are not written"); b != want {
			t.Fatalf("%s started, want %s", b, want)
		}
	}
	eventually(t, 5*time.Second, "c returns", func() bool { _, ok := returned.Load("c"); return ok })
	// A worker let go after c would take d, and the take would wait for
	// the write lock: it would be seen once it ends.
	time.Sleep(300 * time.Millisecond)
	cancelled := time.Now()
	r.cancel()
	select {
	case <-r.ended:
		t.Fatal("Consume returned with three results not written")
	case <-time.After(300 * time.Millisecond):
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := r.wait(t, 5*time.Second); err != nil {
		t.Fatalf("Consume: %v", err)
	}
	mu.Lock()
	n := 0
	for _, at := range takes {
		if at.Before(cancelled) {
			n++
		}
	}
	mu.Unlock()
	if n != 1 {
		t.Fatalf("%d takes before ctx ended, want 1: with the results of a, b and c not written, the worker waits", n)
	}
	left := rowsOf(t, db, defaultTable, "1")
	if len(left) != 1 || string(left[0].body) != "d" || left[0].state != stateWaiting || left[0].attempt != 0 {
		t.Fatalf("left in the table once Consume returned: %+v, want only d, never taken", left)
	}
}

// When ctx ends, the messages taken ahead go back at once, the take not
// counted, while the handler that runs still has its time to return.
func TestPrefetchShutdown(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	for i := range 6 {
		publish(t, q, fmt.Sprint(i))
	}
	started := make(chan string, 6)
	release := make(chan struct{})
	r := consume(t, q, func(ctx context.Context, m *Message) error {
		started <- string(m.Body)
		<-release
		return nil
	}, Workers(1), Prefetch(3), timed(func(t *timing) { t.shutdown = 20 * time.Second }))
	recv(t, started, "a handler runs")
	eventually(t, 5*time.Second, "4 messages held", func() bool { return len(heldBodies(t, q)) == 4 })
	r.cancel()
	eventually(t, 5*time.Second, "the messages taken ahead back, not counted", func() bool {
		return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = ? AND attempt = 0`, stateWaiting) == 5
	})
	if got := heldBodies(t, q); !slices.Equal(got, []string{"0"}) {
		t.Fatalf("held as the handler runs: %q, want only its message", got)
	}
	close(release)
	if err := r.wait(t, 5*time.Second); err != nil {
		t.Fatalf("Consume: %v", err)
	}
	if got := column(t, db, `SELECT CAST(body AS TEXT) FROM `+view(defaultTable)+` WHERE state = ? AND attempt = 0 ORDER BY id`, stateWaiting); !slices.Equal(got, []string{"1", "2", "3", "4", "5"}) {
		t.Fatalf("waiting once Consume returned: %q, want 1 to 5, never taken", got)
	}
	if len(started) != 0 {
		t.Fatalf("%d more handlers started, want only one", len(started))
	}
}

// A handler that ends the ctx of Consume and returns starts no handler of
// a message taken ahead: once ctx ends, it goes back, the take not
// counted. Run a few times, as the handler returns right after it ends
// ctx.
func TestPrefetchShutdownFromHandler(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	for round := range 5 {
		publish(t, q, "a")
		publish(t, q, "b")
		var r *running
		ready := make(chan struct{})
		started := make(chan string, 2)
		r = consume(t, q, func(ctx context.Context, m *Message) error {
			started <- string(m.Body)
			if string(m.Body) == "a" {
				<-ready
				r.cancel()
			}
			return nil
		}, Workers(1), Prefetch(1))
		recv(t, started, "a handler runs")
		eventually(t, 5*time.Second, "b taken ahead", func() bool { return len(heldBodies(t, q)) == 2 })
		close(ready)
		if err := r.wait(t, 5*time.Second); err != nil {
			t.Fatalf("Consume: %v", err)
		}
		if len(started) != 0 {
			t.Fatalf("round %d: the handler of %q started once ctx ended", round, <-started)
		}
		if got := column(t, db, `SELECT CAST(body AS TEXT) FROM `+view(defaultTable)+` WHERE state = ? AND attempt = 0`, stateWaiting); !slices.Equal(got, []string{"b"}) {
			t.Fatalf("round %d: waiting once Consume returned: %q, want b, never taken", round, got)
		}
		if _, err := db.Exec(`DELETE FROM ` + deliveries); err != nil {
			t.Fatal(err)
		}
	}
}

// When ctx ends, many messages taken ahead go back at once, with one
// write. Prefetch takes at most 1000.
func TestPrefetchShutdownMany(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	for range 1100 {
		publish(t, q, "x")
	}
	giveBacks, traced := countSteps("give back")
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	r := consume(t, q, func(ctx context.Context, m *Message) error {
		started <- struct{}{}
		<-release
		return nil
	}, Workers(1), Prefetch(maxPrefetch), timed(func(t *timing) { t.shutdown = 20 * time.Second }), traced)
	recv(t, started, "a handler runs")
	eventually(t, 5*time.Second, "1001 messages held", func() bool { return len(heldBodies(t, q)) == 1+maxPrefetch })
	r.cancel()
	eventually(t, 5*time.Second, "the messages taken ahead back", func() bool {
		return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = ? AND attempt = 0`, stateWaiting) == 1099
	})
	if n := settled(t, giveBacks.Load); n != 1 {
		t.Fatalf("%d writes gave back the messages taken ahead, want 1", n)
	}
	close(release)
	if err := r.wait(t, 5*time.Second); err != nil {
		t.Fatalf("Consume: %v", err)
	}
}

// When every worker is stuck past MaxRun, Consume does not return: it gives
// back the messages taken ahead, the take not counted, and takes nothing
// until a worker is free.
func TestPrefetchStuckGivesBack(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	publish(t, q, "a")
	publish(t, q, "b")
	block := make(chan struct{})
	t.Cleanup(func() { close(block) })
	r := consume(t, q, func(ctx context.Context, m *Message) error {
		<-block
		return nil
	}, Workers(1), Prefetch(1), MaxRun(100*time.Millisecond), timed(func(t *timing) {
		t.stuck, t.poll = 100*time.Millisecond, 20*time.Millisecond
	}))
	eventually(t, 5*time.Second, "b goes back", func() bool {
		rows := rowsOf(t, db, defaultTable, "1")
		return len(rows) == 2 && rows[0].state == stateTaken && rows[1].state == stateWaiting
	})
	time.Sleep(200 * time.Millisecond)
	r.alive(t)
	rows := rowsOf(t, db, defaultTable, "1")
	if len(rows) != 2 || string(rows[0].body) != "a" || rows[0].state != stateTaken || string(rows[1].body) != "b" || rows[1].state != stateWaiting || rows[1].attempt != 0 {
		t.Fatalf("with each worker stuck: %+v, want a held and b, taken ahead, waiting and not counted", rows)
	}
}

// countSteps gives an option that counts the steps named step of the
// trace of a Consume, and the count.
func countSteps(step string) (*atomic.Int32, ConsumeOption) {
	var n atomic.Int32
	return &n, consumeFunc(func(c *consumeConfig) {
		c.trace = func(s string, _ time.Time, _ time.Duration) {
			if s == step {
				n.Add(1)
			}
		}
	})
}

// When the write that gives back the messages taken ahead fails as ctx
// ends, Consume returns the error of ctx, and the messages stay held until
// their holds end. OnError hears of each, with the error, a *notGivenBack.
func TestPrefetchShutdownNotGivenBack(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	for _, b := range []string{"a", "b", "c"} {
		publish(t, q, b)
	}
	started := make(chan struct{}, 1)
	rs := &reports{}
	r := consume(t, q, func(ctx context.Context, m *Message) error {
		started <- struct{}{}
		<-ctx.Done()
		return nil
	}, Workers(1), Prefetch(2), rs.option(), timed(func(t *timing) { t.shutdown = 100 * time.Millisecond }))
	recv(t, started, "a runs")
	eventually(t, 5*time.Second, "a, b and c held", func() bool { return len(heldBodies(t, q)) == 3 })
	// A give-back takes the attempt back: this refuses it.
	if _, err := db.Exec(fmt.Sprintf(`CREATE TRIGGER no_give_back BEFORE UPDATE OF state ON %s
		WHEN OLD.state = %d AND NEW.state = %d AND NEW.attempt = OLD.attempt - 1
		BEGIN SELECT RAISE(ABORT, 'no give-back'); END`, deliveries, stateTaken, stateWaiting)); err != nil {
		t.Fatal(err)
	}
	if err := r.stop(t, 5*time.Second); err != nil {
		t.Fatalf("Consume: %v, want the error of its context", err)
	}
	if ids := notGivenBackOf(t, rs, "no give-back"); !slices.Equal(ids, []int64{2, 3}) {
		t.Fatalf("OnError told of messages %v not given back, want b and c (2 and 3)", ids)
	}
	if got := heldBodies(t, q); !slices.Equal(got, []string{"b", "c"}) {
		t.Fatalf("held once Consume returned: %q, want b and c, which could not go back", got)
	}
}

// While the renewals fail, the messages taken ahead go back, the take not
// counted, and Consume goes on. Here the first renewal fails at 100ms, and
// b and c go back at 900ms. OnError gets the first renewal that failed,
// once, and no error of the give-back that worked, and sqlite.Stats shows
// the error of the renewal.
func TestPrefetchBackWhileRenewalsFail(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	for _, b := range []string{"a", "b", "c"} {
		publish(t, q, b)
	}
	block := make(chan struct{})
	t.Cleanup(func() { close(block) })
	refuseRenewals(t)
	rs := &reports{}
	r := consume(t, q, func(ctx context.Context, m *Message) error {
		<-block // keeps the worker, its context ended or not
		return nil
	}, Workers(1), Prefetch(2), shortHold, rs.option(), timed(func(t *timing) {
		t.poll, t.shutdown, t.cancelled = 100*time.Millisecond, 100*time.Millisecond, 100*time.Millisecond
		shortRetry(t)
	}))
	eventually(t, 5*time.Second, "b and c go back", func() bool {
		return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = ? AND attempt = 0`, stateWaiting) == 2
	})
	time.Sleep(500 * time.Millisecond)
	r.alive(t)
	if c := consumesOf(q); len(c) != 1 || c[0].LastError == nil || !strings.Contains(c[0].LastError.Error(), "renewal refused") {
		t.Fatalf("the Consume: %+v, want it failing", c)
	}
	rs.wait(t, 1, "OnError gets the first renewal that failed")
	if errs := databaseErrors(t, rs); len(errs) != 1 || errs[0].Op != "renew" {
		t.Fatalf("OnError got %v, want the first renewal that failed", errs)
	}
}

// The holds of the messages taken ahead are renewed as those of the
// messages handled: another Consume does not take them, also past the
// length of a hold. A renewal that waits on the disk past the hold gives
// them back instead (trials).
func TestPrefetchRenew(t *testing.T) {
	trials(t, func(t *testing.T, tr *trial) {
		db := openDB(t)
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		for _, b := range []string{"a", "b", "c"} {
			publish(t, q, b)
		}
		type call struct {
			who, body string
			attempt   int
		}
		calls := make(chan call, 6)
		started := make(chan struct{}, 1)
		// When a hold could not be renewed in time: a was cancelled, or b
		// and c went back.
		var mu sync.Mutex
		var ended []time.Time
		end := func() {
			mu.Lock()
			ended = append(ended, time.Now())
			mu.Unlock()
		}
		consume(t, q, func(ctx context.Context, m *Message) error {
			calls <- call{"first", string(m.Body), m.Attempt}
			if string(m.Body) == "a" {
				stop := context.AfterFunc(ctx, func() {
					if errors.Is(context.Cause(ctx), errHoldNotRenewed) {
						end()
					}
				})
				defer stop()
				started <- struct{}{}
				time.Sleep(2500 * time.Millisecond) // two holds and a half
			}
			return nil
		}, Workers(1), Prefetch(2), shortHold, consumeFunc(func(c *consumeConfig) {
			c.trace = func(step string, _ time.Time, _ time.Duration) {
				if step == "give back" {
					end()
				}
			}
		}))
		recv(t, started, "a runs")
		if got := heldBodies(t, q); !slices.Equal(got, []string{"a", "b", "c"}) {
			t.Fatalf("held: %q, want a, b and c", got)
		}
		consume(t, q, func(ctx context.Context, m *Message) error {
			calls <- call{"second", string(m.Body), m.Attempt}
			return nil
		}, shortHold)
		var got []call
		for range 3 {
			got = append(got, recv(t, calls, "a message is handled"))
		}
		select {
		case c := <-calls:
			got = append(got, c)
		case <-time.After(200 * time.Millisecond):
		}
		want := []call{{"first", "a", 1}, {"first", "b", 1}, {"first", "c", 1}}
		if slices.Equal(got, want) {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if len(ended) == 0 {
			tr.fail("handled %+v, want %+v", got, want)
			return
		}
		for _, at := range ended {
			tr.holdEnded(fmt.Sprintf("handled %+v, want %+v: a was cancelled or b and c went back", got, want), at, time.Second, 100*time.Millisecond)
		}
	})
}

// A message taken ahead whose hold cannot be renewed goes back before the
// hold ends, the take not counted, as the handler that runs has its
// context cancelled. While renewals fail, Consume takes nothing ahead: it
// could not hold it. That lasts once no hold is left to renew, a's context
// ended and b and c gone: the test looks for a second, ten polls.
func TestPrefetchHoldNotRenewed(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	for _, b := range []string{"a", "b", "c"} {
		publish(t, q, b)
	}
	started := make(chan struct{}, 1)
	cause := make(chan error, 1)
	release := make(chan struct{})
	var takes atomic.Int32
	consume(t, q, func(ctx context.Context, m *Message) error {
		if string(m.Body) == "a" {
			started <- struct{}{}
			<-ctx.Done()
			cause <- context.Cause(ctx)
			<-release // keeps the worker
		}
		return nil
	}, Workers(1), Prefetch(2), shortHold, timed(func(t *timing) { t.poll = 100 * time.Millisecond }), consumeFunc(func(c *consumeConfig) {
		c.trace = func(step string, _ time.Time, _ time.Duration) {
			if step == "take" {
				takes.Add(1)
			}
		}
	}))
	defer close(release)
	recv(t, started, "a runs")
	if got := heldBodies(t, q); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("held: %q, want a, b and c", got)
	}
	refuseRenewals(t)
	if err := recv(t, cause, "the context of a ends"); !errors.Is(err, errHoldNotRenewed) {
		t.Fatalf("the context of a ended with %v, want %v", err, errHoldNotRenewed)
	}
	back := func() bool {
		return slices.Equal(column(t, db, `SELECT CAST(body AS TEXT) FROM `+view(defaultTable)+` WHERE state = ? AND attempt = 0 ORDER BY id`, stateWaiting), []string{"b", "c"})
	}
	eventually(t, 5*time.Second, "b and c back, not counted, as a still runs", back)
	before := takes.Load()
	for end := time.Now().Add(time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if !back() {
			t.Fatalf("b and c: %+v, want them still waiting: nothing is taken ahead while renewals fail", rowsOf(t, db, defaultTable, "id > 1"))
		}
	}
	if n := takes.Load() - before; n != 0 {
		t.Fatalf("%d takes once b and c went back, want none while renewals fail", n)
	}
}

// Each hold of a take lasts at least a lease, as without Prefetch, so
// that a transaction shorter than a renewal does not end a handler: those
// of the free workers end a lease from the take, and those taken ahead a
// millisecond after each other, in the order they came due, so that they
// wait in that order.
func TestPrefetchHoldLength(t *testing.T) {
	const lease = 5 * time.Second
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	for range 102 {
		publish(t, q, "x")
	}
	release := make(chan struct{})
	// A renewal would make all the holds end at the same time.
	refuseRenewals(t)
	var mu sync.Mutex
	var takes []time.Time
	consume(t, q, func(ctx context.Context, m *Message) error {
		<-release
		return nil
	}, Workers(2), Prefetch(100), timed(func(t *timing) { t.lease, t.renew = lease, 100*time.Millisecond }), consumeFunc(func(c *consumeConfig) {
		c.trace = func(step string, start time.Time, _ time.Duration) {
			if step == "take" {
				// Slow, as a hook may be: it runs once the take committed.
				time.Sleep(20 * time.Millisecond)
				mu.Lock()
				takes = append(takes, start)
				mu.Unlock()
			}
		}
	}))
	defer close(release)
	eventually(t, 5*time.Second, "102 messages held", func() bool { return len(heldBodies(t, q)) == 102 })
	ends := column(t, db, `SELECT run_at FROM `+view(defaultTable)+` WHERE state = ? ORDER BY id`, stateTaken)
	// The take tells the trace once its statement returned, after the commit
	// that the test may see first.
	eventually(t, 5*time.Second, "the take is traced", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(takes) > 0
	})
	mu.Lock()
	defer mu.Unlock()
	if len(takes) != 1 {
		t.Fatalf("%d takes, want 1", len(takes))
	}
	at := func(i int) int64 {
		n, err := strconv.ParseInt(ends[i], 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	base := at(0)
	if min := takes[0].Add(lease - clockSlack).UnixMilli(); base < min {
		t.Fatalf("the holds of the free workers end %v after the take, want a lease, %v", time.UnixMilli(base).Sub(takes[0]), lease)
	}
	for i := range ends {
		want := base + int64(max(i-1, 0))
		if at(i) != want {
			t.Fatalf("hold %d ends %d ms after the first, want %d", i, at(i)-base, want-base)
		}
	}
}

// A message taken ahead whose hold cannot be renewed goes back a renewal
// before its hold ends, as a handler is cancelled then: past the end,
// another Consume could take it as a worker of this one starts it. With
// Prefetch(100), the holds of a take end up to 100 ms apart, as long as a
// renewal: the write that gives them back starts at least half a renewal
// before the first of them ends.
//
// The test holds when the write starts, which Consume chooses, and not
// when it lands: a slow sync of the disk, or a process that gets no CPU,
// can make it land past the end of a hold. That is safe: the messages left
// this Consume as the write started, and a write that lands after another
// Consume took them changes nothing (docs/queue-and-changes/queue.md). What Consume could
// add to the write is a wait for the write lock behind a write of its own:
// nothing else writes the database then, so the write must not wait for
// the lock. A write that starts late, or a wait for the lock that is long,
// is explained by the disk or a stall (trials).
func TestPrefetchBackBeforeHoldEnds(t *testing.T) {
	trials(t, func(t *testing.T, tr *trial) {
		const renew = 100 * time.Millisecond // of shortHold
		path := filepath.Join(t.TempDir(), "q.db")
		db := openPath(t, path)
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		for range 101 {
			publish(t, q, "x")
		}
		started := make(chan struct{}, 1)
		release := make(chan struct{})
		type write struct {
			start time.Time
			took  time.Duration
		}
		backs := make(chan write, 101)
		refuseRenewals(t)
		consume(t, q, func(ctx context.Context, m *Message) error {
			select {
			case started <- struct{}{}:
			default:
			}
			<-release // keeps the worker
			return nil
		}, Workers(1), Prefetch(100), shortHold, consumeFunc(func(c *consumeConfig) {
			c.trace = func(step string, start time.Time, took time.Duration) {
				if step == "give back" {
					backs <- write{start, took}
				}
			}
		}))
		defer close(release)
		recv(t, started, "a handler runs")
		eventually(t, 5*time.Second, "101 messages held", func() bool { return len(heldBodies(t, q)) == 101 })
		// The earliest end of a hold taken ahead.
		var first int64
		if err := db.QueryRow(`SELECT min(run_at) FROM `+view(defaultTable)+` WHERE state = ? AND id > 1`, stateTaken).Scan(&first); err != nil {
			t.Fatal(err)
		}
		q.cl.wait() // a round of cleanup writes too
		before := reported(t, path)
		if before == nil {
			t.Fatal("sqlite.Stats does not list the file")
		}
		gb := recv(t, backs, "the messages taken ahead go back")
		after := reported(t, path)
		// Due a renewal before the first hold ends: half of it may pass.
		tr.by(fmt.Sprintf("the write that gave back the messages taken ahead started %v before the first of their holds ended,", time.UnixMilli(first).Sub(gb.start)), time.UnixMilli(first).Add(-renew), gb.start, renew/2)
		if n, waited := after.Writes.LockWaits-before.Writes.LockWaits, after.Writes.LockWaitTime-before.Writes.LockWaitTime; waited > renew/4 {
			lost, seen := tr.held(gb.start, gb.start.Add(gb.took))
			tr.add(trialFail{fmt.Sprintf("the write that gave back the messages taken ahead took %v, and %d waits for the write lock took %v: want under %v, as nothing else writes. In the write, the disk held the database or the process could not run for %v: %s", gb.took, n, waited, renew/4, lost.Round(time.Millisecond), seen), lost >= waited-renew/4})
		}
	})
}

// The messages of one take whose holds cannot be renewed go back with one
// write, not one each: the database fails then, and should get as few
// writes as can be.
func TestPrefetchHoldNotRenewedMany(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	for range 101 {
		publish(t, q, "x")
	}
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	var writes atomic.Int32
	consume(t, q, func(ctx context.Context, m *Message) error {
		select {
		case started <- struct{}{}:
		default:
		}
		<-release // keeps the worker
		return nil
	}, Workers(1), Prefetch(100), shortHold, consumeFunc(func(c *consumeConfig) {
		c.trace = func(step string, _ time.Time, _ time.Duration) {
			if step == "give back" {
				writes.Add(1)
			}
		}
	}))
	defer close(release)
	recv(t, started, "a handler runs")
	eventually(t, 5*time.Second, "101 messages held", func() bool { return len(heldBodies(t, q)) == 101 })
	refuseRenewals(t)
	eventually(t, 5*time.Second, "the messages taken ahead back", func() bool {
		return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = ? AND attempt = 0`, stateWaiting) == 100
	})
	if n := settled(t, writes.Load); n != 1 {
		t.Fatalf("%d writes gave back the messages taken ahead, want 1", n)
	}
}

// Once a renewal works again, Consume takes ahead again: renewals that
// fail stop it only while they fail.
func TestPrefetchResumes(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	publish(t, q, "a")
	var refuse atomic.Bool
	f := func() error {
		if refuse.Load() {
			return errors.New("renewal refused")
		}
		return nil
	}
	renewHook.Store(&f)
	t.Cleanup(func() { renewHook.Store(nil) })
	var failed, worked atomic.Int32
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	consume(t, q, func(ctx context.Context, m *Message) error {
		if string(m.Body) == "a" {
			started <- struct{}{}
		}
		<-release
		return nil
	}, Workers(1), Prefetch(2), timed(func(t *timing) {
		t.lease, t.renew, t.poll = 5*time.Second, 100*time.Millisecond, 100*time.Millisecond
	}), consumeFunc(func(c *consumeConfig) {
		c.trace = func(step string, _ time.Time, _ time.Duration) {
			switch step {
			case "renew failed":
				failed.Add(1)
			case "renew":
				if failed.Load() > 0 {
					worked.Add(1)
				}
			}
		}
	}))
	defer close(release)
	recv(t, started, "a runs")
	refuse.Store(true)
	eventually(t, 5*time.Second, "a renewal fails", func() bool { return failed.Load() > 0 })
	refuse.Store(false)
	eventually(t, 5*time.Second, "a renewal works again", func() bool { return worked.Load() > 0 })
	publish(t, q, "b")
	publish(t, q, "c")
	eventually(t, 3*time.Second, "b and c taken ahead", func() bool { return len(heldBodies(t, q)) == 3 })
}

// The renewal that works again wakes the loop of Consume: with each worker
// busy, the messages published while the renewals failed are taken ahead
// at once, not at the next poll. The poll is a minute, so only the wake can
// take them within the bound.
func TestPrefetchResumesAtOnce(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	publish(t, q, "a")
	var refuse atomic.Bool
	f := func() error {
		if refuse.Load() {
			return errors.New("renewal refused")
		}
		return nil
	}
	renewHook.Store(&f)
	t.Cleanup(func() { renewHook.Store(nil) })
	var failed, worked atomic.Int32
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	consume(t, q, func(ctx context.Context, m *Message) error {
		if string(m.Body) == "a" {
			started <- struct{}{}
		}
		<-release
		return nil
	}, Workers(1), Prefetch(2), timed(func(t *timing) {
		t.lease, t.renew, t.poll = 5*time.Second, 100*time.Millisecond, time.Minute
	}), consumeFunc(func(c *consumeConfig) {
		c.trace = func(step string, _ time.Time, _ time.Duration) {
			switch step {
			case "renew failed":
				failed.Add(1)
			case "renew":
				if failed.Load() > 0 {
					worked.Add(1)
				}
			}
		}
	}))
	defer close(release)
	recv(t, started, "a runs")
	refuse.Store(true)
	eventually(t, 5*time.Second, "a renewal fails", func() bool { return failed.Load() > 0 })
	publish(t, q, "b")
	publish(t, q, "c")
	refuse.Store(false)
	eventually(t, 5*time.Second, "a renewal works again", func() bool { return worked.Load() > 0 })
	eventually(t, 5*time.Second, "b and c taken ahead", func() bool { return len(heldBodies(t, q)) == 3 })
}

// When the holds cannot be renewed, a message taken ahead goes back with
// those whose holds end no later, not with those of a later take: each
// goes back a renewal before its own hold ends. b is taken with a and its
// hold renewed, c and d are taken a quarter of a renewal after that
// renewal, and the renewals fail from then on: b goes back alone, then c
// and d together, two writes.
//
// Taken a quarter of a renewal later, c and d end a quarter of a renewal
// after b. Taken at once, they would end a few milliseconds after b, and a
// process that gets no CPU for those few milliseconds as b comes due would
// wake to the timers of b, c and d all due: whichever runs first gives
// back all three with one write, as it should. With a quarter of a
// renewal between them, that takes a pause of a quarter of a renewal. A
// renewal of 2s leaves the commit of c and d and their take 1.5s before
// the next renewal fails and stops the takes ahead: a sync on a busy disk
// can take a second.
// A time past its bound is explained by the disk or a stall (trials).
func TestPrefetchTwoTakesGoBack(t *testing.T) {
	trials(t, func(t *testing.T, tr *trial) {
		const renew = 2 * time.Second
		db := openDB(t)
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		publish(t, q, "a")
		publish(t, q, "b")
		var refuse atomic.Bool
		f := func() error {
			if refuse.Load() {
				return errors.New("renewal refused")
			}
			return nil
		}
		renewHook.Store(&f)
		t.Cleanup(func() { renewHook.Store(nil) })
		var renewed atomic.Int32
		var renewedAt atomic.Int64 // when the last renewal started
		var mu sync.Mutex
		var backAt []time.Time // when each write that gives back starts
		started := make(chan struct{}, 1)
		release := make(chan struct{})
		consume(t, q, func(ctx context.Context, m *Message) error {
			if string(m.Body) == "a" {
				started <- struct{}{}
			}
			<-release // keeps the worker
			return nil
		}, Workers(1), Prefetch(4), timed(func(t *timing) {
			t.lease, t.renew, t.poll = 3*renew, renew, 100*time.Millisecond
		}), consumeFunc(func(c *consumeConfig) {
			c.trace = func(step string, start time.Time, _ time.Duration) {
				switch step {
				case "renew":
					renewedAt.Store(start.UnixNano())
					renewed.Add(1)
				case "give back":
					mu.Lock()
					backAt = append(backAt, start)
					mu.Unlock()
				}
			}
		}))
		defer close(release)
		recv(t, started, "a runs")
		eventually(t, 5*time.Second, "a and b held", func() bool { return len(heldBodies(t, q)) == 2 })
		n := renewed.Load()
		eventually(t, 5*time.Second, "a renewal", func() bool { return renewed.Load() > n })
		// The renewals fail from the next one on, which also stops the takes
		// ahead: c and d are taken before it. They are published in one
		// transaction, so that one take takes both, a quarter of a renewal
		// after the renewal.
		refuse.Store(true)
		time.Sleep(time.Until(time.Unix(0, renewedAt.Load()).Add(renew / 4)))
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		for _, b := range []string{"c", "d"} {
			if err := q.PublishTx(t.Context(), tx, []byte(b)); err != nil {
				t.Fatal(err)
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		eventually(t, 5*time.Second, "c and d taken ahead before the next renewal", func() bool { return len(heldBodies(t, q)) == 4 })
		// The writes that give back count from here: a take that ran too long,
		// as on a busy disk, gives back what it took ahead at once, and b may
		// have gone back that way and been taken again before.
		taken := time.Now()
		backs := func() []time.Time {
			mu.Lock()
			defer mu.Unlock()
			return slices.DeleteFunc(slices.Clone(backAt), func(s time.Time) bool { return s.Before(taken) })
		}
		// The end of the hold of each message taken ahead, which no renewal
		// moves now. c and d end a quarter of a renewal after b, unless b went
		// back as above and was taken again with them.
		ends := map[string]int64{}
		for _, b := range []string{"b", "c", "d"} {
			var e int64
			if err := db.QueryRow(`SELECT run_at FROM `+view(defaultTable)+` WHERE CAST(body AS TEXT) = ? AND state = ?`, b, stateTaken).Scan(&e); err != nil {
				t.Fatalf("the hold of %s: %v", b, err)
			}
			ends[b] = e
		}
		if d := time.Duration(ends["c"]-ends["b"]) * time.Millisecond; d < renew/8 {
			t.Fatalf("the hold of c ends %v after that of b, want about a quarter of a renewal: b was taken again with c and d, the machine is too slow for this test", d)
		}
		eventually(t, 10*time.Second, "b, c and d given back", func() bool {
			return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE id > 1 AND state = ?`, stateWaiting) == 3
		})
		settled(t, func() int { return len(backs()) })
		got := backs()
		// b is due back a renewal before its hold ends, c and d a quarter of a
		// renewal later: a process that could not run from the one to the other
		// wakes to all three due, and gives them back with one write.
		dueB, dueC := time.UnixMilli(ends["b"]).Add(-renew), time.UnixMilli(ends["c"]).Add(-renew)
		if lost, seen := tr.held(dueB, dueC); len(got) == 1 && lost >= dueC.Sub(dueB)-clockSlack {
			tr.add(trialFail{fmt.Sprintf("one write gave back b, c and d: the process could not run or the disk held the database for %v of the %v from when b was due to when c was: %s", lost.Round(time.Millisecond), dueC.Sub(dueB), seen), true})
			return
		}
		if n := len(got); n != 2 {
			var at []time.Duration // from the end of the hold of b
			for _, s := range got {
				at = append(at, s.Sub(time.UnixMilli(ends["b"])))
			}
			t.Fatalf("%d writes gave back the messages taken ahead, want 2: b, then c and d. They started at %v from the end of the hold of b, and those of c and d end %v and %v after it", n, at, time.Duration(ends["c"]-ends["b"])*time.Millisecond, time.Duration(ends["d"]-ends["b"])*time.Millisecond)
		}
		// Each write starts at least half a renewal before the holds it gives
		// back end. As in TestPrefetchBackBeforeHoldEnds, when it lands is up to
		// the disk.
		for i, bs := range [][]string{{"b"}, {"c", "d"}} {
			for _, b := range bs {
				tr.by(fmt.Sprintf("the write that gave back %s started %v before its hold ended (want about a renewal, %v),", b, time.UnixMilli(ends[b]).Sub(got[i]), renew), time.UnixMilli(ends[b]).Add(-renew), got[i], renew/2)
			}
		}
	})
}

// settled gives what read gives once it gave the same for 200ms, failing
// the test if it does not within 5 seconds. A count of the writes a trace
// sees is read with it: the trace comes once a write returns, which can be
// after the test sees what the write changed.
func settled[T comparable](t *testing.T, read func() T) T {
	t.Helper()
	v, since := read(), time.Now()
	for end := time.Now().Add(5 * time.Second); time.Since(since) < 200*time.Millisecond; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("still changing after 5s, last %v", v)
		}
		if w := read(); w != v {
			v, since = w, time.Now()
		}
	}
	return v
}

// A renewal that fails and is tried again in time keeps the holds of the
// messages taken ahead, as of the handler that runs: none goes back, the
// handler keeps its context, and each message is handled once, at its
// first take. The first two tries, at 1s and 1.15s, fail, and the third,
// at 1.45s, works, well before the holds would go at 2.7s. Past the end of
// the first holds, at 3.7s, the same takes still hold the three messages.
// A third try that waits on the disk past 2.7s cancels the handler and
// gives back the messages taken ahead instead (trials).
func TestPrefetchRenewRetry(t *testing.T) {
	trials(t, prefetchRenewRetryTrial(0, 0))
}

// A sync of the WAL in the third try longer than the time it has cancels
// the handler and gives back the messages taken ahead, and the trial tells
// why. So does one after a take that took longer than a renewal: the
// first renewal finds nothing held, and the tries come a renewal later.
func TestPrefetchRenewRetrySlowSync(t *testing.T) {
	for _, c := range []struct {
		name      string
		take, try time.Duration
	}{
		{"try", 0, 1400 * time.Millisecond},
		{"take and try", 1200 * time.Millisecond, 1400 * time.Millisecond},
	} {
		t.Run(c.name, func(t *testing.T) {
			tr := runTrial(t, prefetchRenewRetryTrial(c.take, c.try))
			if !tr.failed() || !tr.explained() {
				t.Fatalf("with a sync of %v in the take and of %v in the third try:\n%s\nwant the handler cancelled while the disk held the database", c.take, c.try, tr)
			}
			t.Logf("%s", tr)
		})
	}
}

// prefetchRenewRetryTrial gives a trial of TestPrefetchRenewRetry, with the
// first sync of the WAL once Consume starts takeSync long, and the sync of
// the WAL in the third try trySync long, when they are not zero.
func prefetchRenewRetryTrial(takeSync, trySync time.Duration) func(t *testing.T, tr *trial) {
	return func(t *testing.T, tr *trial) {
		const lease, renew, wait = 3700 * time.Millisecond, time.Second, 150 * time.Millisecond
		db := openDB(t)
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		for _, b := range []string{"a", "b", "c"} {
			publish(t, q, b)
		}
		var tries atomic.Int32
		var consuming atomic.Bool // Consume started
		if takeSync > 0 || trySync > 0 {
			var path string
			if err := db.QueryRow(`SELECT file FROM pragma_database_list WHERE name = 'main'`).Scan(&path); err != nil {
				t.Fatal(err)
			}
			var take, try atomic.Bool
			vfs.SetFault(func(p string, op vfs.Op) int {
				if op != vfs.OpSync || p != path+"-wal" {
					return vfs.OK
				}
				switch {
				case takeSync > 0 && consuming.Load() && tries.Load() == 0 && take.CompareAndSwap(false, true):
					time.Sleep(takeSync)
				case trySync > 0 && tries.Load() == 3 && try.CompareAndSwap(false, true):
					time.Sleep(trySync)
				}
				return vfs.OK
			})
			t.Cleanup(func() { vfs.SetFault(nil) })
		}
		rw := watchRenewals(t, db, lease, func() error {
			if tries.Add(1) <= 2 {
				return errors.New("renewal refused")
			}
			return nil
		})
		// When a hold could not be renewed in time: a was cancelled, or b
		// and c went back.
		var mu sync.Mutex
		var ended []time.Time
		end := func(at time.Time) {
			mu.Lock()
			ended = append(ended, at)
			mu.Unlock()
		}
		type call struct {
			body    string
			attempt int
		}
		started := make(chan struct{}, 1)
		cause := make(chan error, 1)
		release := make(chan struct{})
		calls := make(chan call, 8)
		consuming.Store(true)
		r := consume(t, q, func(ctx context.Context, m *Message) error {
			if string(m.Body) == "a" {
				started <- struct{}{}
				select {
				case <-ctx.Done():
					at := time.Now()
					cause <- context.Cause(ctx)
					if errors.Is(context.Cause(ctx), errHoldNotRenewed) {
						end(at)
					}
					<-release // keeps the worker
				case <-release:
				}
			}
			calls <- call{string(m.Body), m.Attempt}
			return nil
		}, Workers(1), Prefetch(2), rw.option(), consumeFunc(func(c *consumeConfig) {
			renewals := c.trace
			c.trace = func(step string, start time.Time, d time.Duration) {
				renewals(step, start, d)
				if step == "give back" {
					end(start)
				}
			}
		}), timed(func(t *timing) {
			t.lease, t.renew, t.retryWait = lease, renew, [2]time.Duration{wait, 5 * time.Second}
		}))
		recv(t, started, "a runs")
		taken := time.Now()
		holds := func() []string {
			return column(t, db, `SELECT CAST(body AS TEXT) || ' ' || token || ' ' || attempt FROM `+view(defaultTable)+` WHERE state = ? ORDER BY id`, stateTaken)
		}
		before := holds()
		if len(before) != 3 {
			t.Fatalf("held: %q, want a, b and c", before)
		}
		time.Sleep(time.Until(taken.Add(lease + 500*time.Millisecond)))
		// A hold that ended by now shows below: a sent its cause, or b and
		// c are back.
		mu.Lock()
		gone := len(ended) > 0
		mu.Unlock()
		var failed []string
		select {
		case err := <-cause:
			failed = append(failed, fmt.Sprintf("the context of a ended with %v, want it to run on", err))
		default:
		}
		if after := holds(); !slices.Equal(after, before) {
			failed = append(failed, fmt.Sprintf("held past the first holds: %q, want the same takes as at first, %q", after, before))
		}
		var refused, worked int
		for _, try := range rw.all() {
			if try.failed {
				refused++
			} else {
				worked++
			}
		}
		if refused != 2 || worked == 0 {
			failed = append(failed, fmt.Sprintf("%d tries failed and %d worked, want 2 that failed, then tries that work", refused, worked))
		}
		close(release)
		// Once a hold ended the trial failed, and b and c are handled only
		// once taken again, a write that waits on the disk too: the test
		// does not wait for them.
		if !gone {
			got := map[string]int{}
			for range 3 {
				c := recv(t, calls, "a message is handled")
				got[c.body] = c.attempt
			}
			if want := map[string]int{"a": 1, "b": 1, "c": 1}; !maps.Equal(got, want) {
				failed = append(failed, fmt.Sprintf("handled at attempts %v, want %v", got, want))
			}
		}
		if gone && len(failed) == 0 {
			failed = append(failed, "b and c were given back")
		}
		// The next trial runs alone: a renewal of this Consume would call
		// the refuse of the next.
		if err := r.stop(t, 30*time.Second); err != nil {
			t.Fatal(err)
		}
		if len(failed) == 0 {
			return
		}
		what := strings.Join(failed, ", ")
		mu.Lock()
		defer mu.Unlock()
		if len(ended) == 0 {
			tr.fail("%s", what)
			return
		}
		at := slices.MinFunc(ended, func(a, b time.Time) int { return a.Compare(b) })
		// The hold cancelled at at started with the take, a hold less a
		// renewal before at, or with a try that worked after the two that
		// fail: the try that would have kept it was due a renewal after
		// that one started. After the take it is the third try, wait and
		// twice wait after the first, which comes a renewal after the take,
		// or after a try that found nothing held as the take had not ended.
		// That the take had not ended needs the disk to explain it too. A
		// try counts when it ended wait before at or earlier: one that
		// ended as the cancel came is the late one. The driver paces each
		// try from when the one before started: a try that came late, as
		// the process could not run, puts those after it later too, by as
		// much of its delay as the disk or a stall explains, and no more.
		take := at.Add(-(lease - renew))
		due := take.Add(renew)
		fails := 0
		var seen []string
		for _, try := range rw.all() {
			if !try.end.Before(at.Add(-wait)) {
				break
			}
			if late := try.start.Sub(due); late > 0 {
				lost, _ := tr.held(due, try.start)
				due = due.Add(min(late, lost))
			}
			switch {
			case try.failed:
				fails++
				due = due.Add(wait << (fails - 1))
				seen = append(seen, fmt.Sprintf("%v failed", try.start.Sub(take).Round(time.Millisecond)))
			case fails == 0:
				tr.late("a renewal found the take not ended", take, try.start, 0, wait)
				due = try.start.Add(renew)
				seen = append(seen, fmt.Sprintf("%v found nothing", try.start.Sub(take).Round(time.Millisecond)))
			default:
				due = try.start.Add(renew)
				seen = append(seen, fmt.Sprintf("%v worked", try.start.Sub(take).Round(time.Millisecond)))
			}
		}
		// The tries that fail and are still to come: wait, then twice wait.
		switch fails {
		case 0:
			due = due.Add(3 * wait)
		case 1:
			due = due.Add(2 * wait)
		}
		tr.heldSince(fmt.Sprintf("%s: a was cancelled or b and c went back (tries from the take: %s)", what, strings.Join(seen, ", ")), due, at, wait)
	}
}

// renew renews the hold of a message taken ahead, and of one whose
// handler returned with its result not yet written, but not of one taken
// ahead that left without a handler, as it goes back: a renewal then would
// keep it held for a hold more if the give-back failed.
func TestPrefetchRenewing(t *testing.T) {
	c := &consumer{cfg: consumeConfig{t: timing{renew: time.Second}}, held: map[holdKey]*job{}, notes: newNotifier(nil, errorEvery)}
	ahead := &job{token: 1, holdEnds: time.Now().Add(time.Hour)}
	left := &job{token: 2, holdEnds: time.Now().Add(time.Hour)}
	ctx, cancel := context.WithCancelCause(context.Background())
	handled := &job{token: 3, ctx: ctx, cancel: cancel, returned: true}
	c.mu.Lock()
	c.hold(ahead)
	c.hold(left)
	c.unahead(left)
	c.mu.Unlock()
	defer ahead.watch.Stop()
	if !ahead.renewing() || left.renewing() || !handled.renewing() {
		t.Fatalf("renewing: taken ahead %v, left ahead %v, handled %v, want true, false, true", ahead.renewing(), left.renewing(), handled.renewing())
	}
}

// cancelAt counts a message taken ahead, which has no context yet:
// watchHold gives it back a renewal before its hold ends, so a renewal
// that failed is tried again before then, also when no handler would be
// cancelled by that time. It leaves out a handler whose context ended, as
// at MaxRun, and one that returned.
func TestPrefetchCancelAt(t *testing.T) {
	const renew = time.Second
	now := time.Now()
	ended, cancel := context.WithCancelCause(context.Background())
	cancel(nil)
	ahead := &job{ahead: true, token: 1, holdEnds: now.Add(5 * time.Second)}
	running := &job{worker: true, token: 2, ctx: ended, cancel: cancel, holdEnds: now.Add(3 * time.Second)}
	returned := &job{returned: true, token: 3, holdEnds: now.Add(2 * time.Second)}
	c := &consumer{cfg: consumeConfig{t: timing{renew: renew}}, held: map[holdKey]*job{}, notes: newNotifier(nil, errorEvery)}
	for _, j := range []*job{ahead, running, returned} {
		c.held[j.key()] = j
	}
	if at, want := c.cancelAt(now), ahead.holdEnds.Add(-renew); !at.Equal(want) {
		t.Fatalf("cancelAt: %v after now, want %v, when the message taken ahead would go back", at.Sub(now), want.Sub(now))
	}
}

// The messages taken ahead hold at most 16 MiB of bodies: with bodies of
// the longest length, 1 MiB, a worker that runs and Prefetch(100) hold 17.
func TestPrefetchBytes(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	body := strings.Repeat("x", maxBody)
	for range 20 {
		publish(t, q, body)
	}
	release := make(chan struct{})
	var handled atomic.Int32
	consume(t, q, func(ctx context.Context, m *Message) error {
		<-release
		handled.Add(1)
		return nil
	}, Workers(1), Prefetch(100))
	eventually(t, 10*time.Second, "17 messages held", func() bool {
		return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = ?`, stateTaken) == 17
	})
	time.Sleep(300 * time.Millisecond)
	if n := count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = ?`, stateTaken); n != 17 {
		t.Fatalf("%d messages of 1 MiB held, want 17: one handled and 16 MiB ahead", n)
	}
	close(release)
	eventually(t, 10*time.Second, "the table is empty", func() bool { return count(t, db, `SELECT count(*) FROM `+view(defaultTable)) == 0 })
	if handled.Load() != 20 {
		t.Fatalf("%d handled, want 20", handled.Load())
	}
}

// Each worker that is free gets a message, also when its body alone is
// past the bytes left to the messages taken ahead.
func TestPrefetchBytesFree(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	body := strings.Repeat("x", maxBody)
	for range 4 {
		publish(t, q, body)
	}
	release := make(chan struct{})
	defer close(release)
	consume(t, q, func(ctx context.Context, m *Message) error {
		<-release
		return nil
	}, Workers(2), Prefetch(10), consumeFunc(func(c *consumeConfig) { c.aheadBytes = maxBody / 2 }))
	eventually(t, 5*time.Second, "2 messages held", func() bool {
		return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = ?`, stateTaken) == 2
	})
	time.Sleep(300 * time.Millisecond)
	if n := count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = ?`, stateTaken); n != 2 {
		t.Fatalf("%d messages held, want 2, one for each worker", n)
	}
}

// A dead message taken ahead by a ConsumeDead and deleted while it
// waits for a worker is not handed out once a renewal found it gone.
func TestPrefetchDeleted(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "orders")
	now := time.Now()
	insertDead(t, db, "orders", "", now.Add(-time.Second), "a", "")
	b := insertDead(t, db, "orders", "", now, "b", "")
	started := make(chan string, 2)
	release := make(chan struct{})
	consumeDead(t, q, func(ctx context.Context, m *Message) error {
		started <- string(m.Body)
		if string(m.Body) == "a" {
			<-release
		}
		return nil
	}, Workers(1), Prefetch(1), shortHold)
	if got := recv(t, started, "a runs"); got != "a" {
		t.Fatalf("%s runs, want a", got)
	}
	if n := count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state = ?`, stateDeadHeld); n != 2 {
		t.Fatalf("%d dead messages held, want a and b", n)
	}
	if n, err := q.Delete(t.Context(), []int64{b}); err != nil || n != 1 {
		t.Fatalf("deleted %d: %v, want 1", n, err)
	}
	// The hook runs as a renewal starts: the second after the Delete starts
	// once the first, which ran after it, is done.
	var renewals atomic.Int32
	f := func() error { renewals.Add(1); return nil }
	renewHook.Store(&f)
	t.Cleanup(func() { renewHook.Store(nil) })
	eventually(t, 5*time.Second, "two renewals", func() bool { return renewals.Load() >= 2 })
	close(release)
	select {
	case got := <-started:
		t.Fatalf("%s handed out once deleted", got)
	case <-time.After(300 * time.Millisecond):
	}
	// a is deleted once its handler returned, which the test does not see.
	eventually(t, 5*time.Second, "no rows left", func() bool {
		return count(t, db, `SELECT count(*) FROM `+view(defaultTable)) == 0
	})
	select {
	case got := <-started:
		t.Fatalf("%s handed out once deleted", got)
	default:
	}
}

// A renewal that forgets a message taken ahead, as it was deleted, while
// the timer that watches its hold already fired and waits for the lock:
// the timer then does nothing, neither cancels a handler that never ran nor
// watches again.
func TestPrefetchForgetRace(t *testing.T) {
	c := &consumer{
		cfg:   consumeConfig{workers: 1, prefetch: 1, aheadBytes: 1 << 20, t: timing{renew: 100 * time.Millisecond}},
		held:  map[holdKey]*job{},
		freed: make(chan struct{}, 1),
		busy:  1,
		notes: newNotifier(nil, errorEvery),
	}
	// Without and with a renewal that extended the hold before.
	for _, renewed := range []bool{false, true} {
		j := &job{token: 1, holdEnds: time.Now().Add(130 * time.Millisecond)}
		j.m.ID = 7
		c.mu.Lock()
		c.hold(j)
		c.mu.Unlock()
		c.mu.Lock()
		time.Sleep(60 * time.Millisecond) // the timer fires, at 30ms, and waits
		if renewed {
			j.holdEnds = time.Now().Add(time.Second)
		}
		c.forget(j)
		c.mu.Unlock()
		time.Sleep(50 * time.Millisecond) // watchHold runs
		if j.watch.Stop() {
			t.Fatalf("renewed %v: the timer of a message forgotten is set again", renewed)
		}
		if len(c.held) != 0 || len(c.ahead) != 0 || c.aheadBytes != 0 {
			t.Fatalf("held %d, ahead %d, %d bytes, want none", len(c.held), len(c.ahead), c.aheadBytes)
		}
	}
}

// A message taken ahead that cannot be given back at shutdown comes again
// with its take counted, though no handler ran it: OnError hears of it as
// a *MessageError of its own, also while the database already failed.
func TestNotGivenBackTold(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	for _, b := range []string{"a", "b"} {
		publish(t, q, b)
	}
	started := make(chan struct{}, 1)
	rs := &reports{}
	r := consume(t, q, func(ctx context.Context, m *Message) error {
		started <- struct{}{}
		<-ctx.Done()
		return nil
	}, Workers(1), Prefetch(1), rs.option(), timed(func(t *timing) {
		t.shutdown, t.cancelled, t.renew = 100*time.Millisecond, 100*time.Millisecond, 50*time.Millisecond
		shortRetry(t)
	}))
	recv(t, started, "a runs")
	eventually(t, 5*time.Second, "a and b held", func() bool { return len(heldBodies(t, q)) == 2 })
	// The database fails first: a renewal fails.
	refuseRenewals(t)
	eventually(t, 5*time.Second, "OnError hears the database fails", func() bool { return len(rs.errors()) > 0 })
	if _, err := db.Exec(fmt.Sprintf(`CREATE TRIGGER no_give_back BEFORE UPDATE OF state ON %s
		WHEN OLD.state = %d AND NEW.state = %d AND NEW.attempt = OLD.attempt - 1
		BEGIN SELECT RAISE(ABORT, 'no give-back'); END`, deliveries, stateTaken, stateWaiting)); err != nil {
		t.Fatal(err)
	}
	if err := r.stop(t, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	var told []int64
	for _, err := range rs.errors() {
		var m *MessageError
		if errors.As(err, &m) && m.NotGivenBack && strings.Contains(fmt.Sprint(m.Err), "no give-back") {
			told = append(told, m.ID)
		}
	}
	if !slices.Equal(told, []int64{2}) {
		t.Fatalf("OnError told of messages %v not given back, want b (2): %v", told, rs.errors())
	}
}

// A give-back that fails counts as a failure of the database in
// sqlite.Stats: Errors, LastError and LastErrorAt. OnError hears of it as
// a *MessageError of each message, and gets no *DatabaseError of it.
// Here the message taken ahead goes back as Consume stops.
func TestNotGivenBackCounted(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	for _, b := range []string{"a", "b"} {
		publish(t, q, b)
	}
	started := make(chan struct{}, 1)
	var mu sync.Mutex
	var seen []queuehook.ConsumeState
	rs := &reports{}
	r := consume(t, q, func(ctx context.Context, m *Message) error {
		started <- struct{}{}
		<-ctx.Done()
		return nil
	}, Workers(1), Prefetch(1), OnError(func(err error) {
		rs.add(err)
		var m *MessageError
		if errors.As(err, &m) && m.NotGivenBack {
			mu.Lock()
			seen = append(seen, consumesOf(q)...)
			mu.Unlock()
		}
	}), timed(func(t *timing) {
		t.shutdown, t.cancelled = 100*time.Millisecond, 100*time.Millisecond
		shortRetry(t)
	}))
	recv(t, started, "a runs")
	eventually(t, 5*time.Second, "a and b held", func() bool { return len(heldBodies(t, q)) == 2 })
	if _, err := db.Exec(fmt.Sprintf(`CREATE TRIGGER no_give_back BEFORE UPDATE OF state ON %s
		WHEN OLD.state = %d AND NEW.state = %d AND NEW.attempt = OLD.attempt - 1
		BEGIN SELECT RAISE(ABORT, 'no give-back'); END`, deliveries, stateTaken, stateWaiting)); err != nil {
		t.Fatal(err)
	}
	if err := r.stop(t, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 1 || seen[0].Errors != 1 || seen[0].LastError == nil || !strings.Contains(seen[0].LastError.Error(), "no give-back") ||
		time.Since(seen[0].LastErrorAt) > 5*time.Second {
		t.Fatalf("the Consume as OnError heard of b: %+v, want the give-back counted", seen)
	}
	for _, err := range rs.errors() {
		if errors.As(err, new(*DatabaseError)) {
			t.Fatalf("OnError got %v, want only the message not given back", err)
		}
	}
}

// When the hold of what a take took would end before a renewal could
// extend it, the take gives it back at once. When that give-back fails,
// OnError hears of the message as a *MessageError, not of a take that
// failed, and sqlite.Stats counts the give-back.
func TestReleaseFailsCounted(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	publish(t, q, "a")
	if _, err := db.Exec(fmt.Sprintf(`CREATE TRIGGER no_give_back BEFORE UPDATE OF state ON %s
		WHEN OLD.state = %d AND NEW.state = %d AND NEW.attempt = OLD.attempt - 1
		BEGIN SELECT RAISE(ABORT, 'no give-back'); END`, deliveries, stateTaken, stateWaiting)); err != nil {
		t.Fatal(err)
	}
	ran := make(chan struct{}, 1)
	rs := &reports{}
	// A hold shorter than a renewal: each take gives back what it took.
	r := consume(t, q, func(context.Context, *Message) error {
		ran <- struct{}{}
		return nil
	}, Workers(1), MaxAttempts(1000), rs.option(), timed(func(t *timing) {
		t.lease, t.renew = 100*time.Millisecond, 200*time.Millisecond
		shortRetry(t)
	}))
	eventually(t, 5*time.Second, "OnError hears a give-back failed", func() bool {
		for _, err := range rs.errors() {
			var m *MessageError
			if errors.As(err, &m) && m.NotGivenBack {
				return true
			}
		}
		return false
	})
	r.alive(t)
	select {
	case <-ran:
		t.Fatal("the handler ran")
	default:
	}
	if c := consumesOf(q); len(c) != 1 || c[0].Errors == 0 || c[0].LastError == nil || !strings.Contains(c[0].LastError.Error(), "no give-back") {
		t.Fatalf("the Consume: %+v, want the give-back counted", c)
	}
	for _, err := range rs.errors() {
		var m *MessageError
		if !errors.As(err, &m) || !m.NotGivenBack {
			t.Fatalf("OnError got %v, want only messages not given back", err)
		}
	}
	r.stop(t, 5*time.Second)
}
