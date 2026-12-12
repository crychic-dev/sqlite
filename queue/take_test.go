// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package queue

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite"
	"github.com/liustack/sqlite/internal/testrecord"
)

// The messages a take made dead go to OnError once the connection that read
// them went back to the pool: OnError may write to the database, also with
// a pool of one connection.
func TestOnErrorWritesToDatabase(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	if _, err := db.Exec(`CREATE TABLE logged (msg TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	insert(t, db, "jobs", stateTaken, 1, time.Now().Add(-time.Millisecond), "last")
	db.SetMaxOpenConns(1)
	logged := make(chan error, 4)
	r := consume(t, q, func(context.Context, *Message) error { return nil }, MaxAttempts(1),
		OnError(func(e error) {
			_, err := db.ExecContext(context.Background(), `INSERT INTO logged VALUES (?)`, e.Error())
			logged <- err
		}))
	if err := recv(t, logged, "the error is written to the database"); err != nil {
		t.Fatal(err)
	}
	if err := r.stop(t, 5*time.Second); err != nil {
		t.Fatal(err)
	}
}

// A panic in OnError is not recovered: it ends Consume, as it ends the
// program unless recovered, and leaves no connection of the pool taken.
// Consume's other goroutines stay.
func TestOnErrorPanics(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	insert(t, db, "jobs", stateTaken, 1, time.Now().Add(-time.Millisecond), "last")
	panicked := make(chan any, 1)
	go func() {
		defer func() { panicked <- recover() }()
		q.Consume(context.Background(), func(context.Context, *Message) error { return nil }, MaxAttempts(1),
			OnError(func(error) { panic("on error") }))
	}()
	if v := recv(t, panicked, "OnError panics"); v != "on error" {
		t.Fatalf("recovered %v, want the panic of OnError", v)
	}
	eventually(t, 2*time.Second, "no connection is taken", func() bool { return db.Stats().InUse == 0 })
}

// takingBlocks has the take of a message that waits call block() of db,
// holding the write lock as it runs.
func takingBlocks(t *testing.T, db *sql.DB) {
	t.Helper()
	if _, err := db.Exec(`CREATE TRIGGER taking AFTER UPDATE ON ` + deliveries + `
		WHEN OLD.state = 0 AND NEW.state = 1 BEGIN SELECT block(); END`); err != nil {
		t.Fatal(err)
	}
}

// noRound keeps the Consumes of q from starting a round of cleanup within
// every, as one that started just now does.
func noRound(t *testing.T, q *Queue) {
	t.Helper()
	done, ok := q.cl.claim(q.lim.every, true)
	if !ok {
		t.Fatal("a round of cleanup runs")
	}
	q.cl.end(done)
}

// stateOf gives the state and the attempt of the message id.
func stateOf(t *testing.T, db *sql.DB, id int64) (state, attempt int) {
	t.Helper()
	if err := db.QueryRow(`SELECT state, attempt FROM `+view(defaultTable)+` WHERE id = ?`, id).Scan(&state, &attempt); err != nil {
		t.Fatal(err)
	}
	return state, attempt
}

// A take that ran as ctx ended gives its messages back on its own
// connection: with a pool of one connection, which another caller gets as
// soon as the take gives it back and keeps past the busy timeout, they
// still go back, the take not counted.
func TestStopGivesBackOnTakeConn(t *testing.T) {
	db, b := blockingDB(t, "_pragma=busy_timeout(200)")
	q := newQueue(t, db, "jobs")
	publish(t, q, "m")
	takingBlocks(t, db)
	noRound(t, q)
	db.SetMaxOpenConns(1)
	r := consume(t, q, func(context.Context, *Message) error {
		t.Error("a message was handled after Consume stopped")
		return nil
	}, MaxAttempts(1))
	recv(t, b.in, "the take runs")
	r.cancel()
	other := make(chan *sql.Conn, 1)
	go func() {
		c, err := db.Conn(context.Background())
		if err != nil {
			t.Error(err)
		}
		other <- c
	}()
	time.Sleep(50 * time.Millisecond) // the other caller waits for the connection
	close(b.release)
	c := recv(t, other, "the other caller gets the connection")
	time.Sleep(400 * time.Millisecond) // past the busy timeout
	c.Close()
	if err := r.wait(t, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if state, attempt := stateOf(t, db, 1); state != stateWaiting || attempt != 0 {
		t.Fatalf("the message is in state %d, attempt %d, want waiting (0), never taken", state, attempt)
	}
}

// When the messages of a take that ran as ctx ended cannot be given back,
// Consume returns the error of ctx, and they come again once their hold
// ends, the take counted. OnError hears of each, with the error, a
// *notGivenBack.
func TestStopGiveBackFails(t *testing.T) {
	db, b := blockingDB(t)
	q := newQueue(t, db, "jobs")
	publish(t, q, "m")
	takingBlocks(t, db)
	if _, err := db.Exec(`CREATE TRIGGER noback BEFORE UPDATE ON ` + deliveries + `
		WHEN OLD.state = 1 AND NEW.state = 0 BEGIN SELECT RAISE(ABORT, 'cannot give back'); END`); err != nil {
		t.Fatal(err)
	}
	rs := &reports{}
	r := consume(t, q, func(context.Context, *Message) error {
		t.Error("a message was handled after Consume stopped")
		return nil
	}, rs.option())
	recv(t, b.in, "the take runs")
	r.cancel()
	close(b.release)
	if err := r.wait(t, 5*time.Second); err != nil {
		t.Fatalf("Consume returned %v, want the error of its context", err)
	}
	if ids := notGivenBackOf(t, rs, "cannot give back"); !slices.Equal(ids, []int64{1}) {
		t.Fatalf("OnError told of messages %v not given back, want 1", ids)
	}
	if state, attempt := stateOf(t, db, 1); state != stateTaken || attempt != 1 {
		t.Fatalf("the message is in state %d, attempt %d, want taken (1) once", state, attempt)
	}
}

// A database closed as a take runs: the take reads what it took on its own
// connection, which the pool does not close while the take has it, and the
// handler that starts is cancelled as Consume sees the database closed.
func TestCloseAsTakeRuns(t *testing.T) {
	db, b := blockingDB(t)
	q := newQueue(t, db, "jobs")
	publish(t, q, "m")
	takingBlocks(t, db)
	cancelled := make(chan error, 1)
	r := consume(t, q, func(ctx context.Context, m *Message) error {
		<-ctx.Done()
		cancelled <- context.Cause(ctx)
		return ctx.Err()
	})
	recv(t, b.in, "the take runs")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	close(b.release)
	if err := r.wait(t, 5*time.Second); err == nil || !strings.Contains(err.Error(), "database is closed") {
		t.Fatalf("Consume when the database is closed: %v", err)
	}
	if cause := recv(t, cancelled, "the handler is cancelled"); !errors.Is(cause, errClosed) {
		t.Fatalf("the handler was cancelled by %v", cause)
	}
}

// A take gives OnError the messages it made dead once the handlers of those
// it holds started: an OnError slower than the hold does not let the hold of the others
// end, and another Consume does not take them while they are handled.
func TestSlowOnErrorKeepsHold(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	short := timed(func(t *timing) {
		t.lease, t.renew, t.poll = 300*time.Millisecond, 50*time.Millisecond, 20*time.Millisecond
	})
	insert(t, db, "jobs", stateTaken, 3, time.Now().Add(-time.Millisecond), "last")
	publish(t, q, "m")
	release := make(chan struct{})
	defer close(release)
	var calls atomic.Int32
	h := func(ctx context.Context, m *Message) error {
		calls.Add(1)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil
	}
	logging, logged := make(chan struct{}), make(chan struct{})
	var first sync.Once
	consume(t, q, h, MaxAttempts(3), Workers(2), short, OnError(func(error) {
		first.Do(func() {
			close(logging)
			time.Sleep(600 * time.Millisecond) // twice the hold
			close(logged)
		})
	}))
	recv(t, logging, "OnError gets the message taken for the last time")
	consume(t, q, h, short)
	recv(t, logged, "OnError returns")
	time.Sleep(300 * time.Millisecond)
	if n := calls.Load(); n != 1 {
		t.Fatalf("the message went to %d handlers, want 1", n)
	}
}

// A handler does not start when the hold of its message would end before a
// renewal could extend it, as when the take took most of the hold: its
// message goes back, the take not counted, and is taken again.
//
// Taken again, its handler runs to its end, unless the disk is too slow
// for the hold of the test (300ms): a take whose commit takes most of the
// hold leaves the handler less than a renewal needs, and once the hold
// would end before the next renewal, the handler's context ends
// (errHoldNotRenewed), as Consume says it does while the database is busy.
// The message then comes again, the take counted. The test lets such a run
// pass only when the record shows it: reads, writes and syncs of the files
// that took over 5ms ran for all but 100ms of the 250ms before the context ended (the
// hold less a renewal, that is from the take on). The renewal after the
// take waits up to 50ms for its turn, and the steps around it run with no
// call on the files. A handler started by the first take fails the test,
// whatever the disk did: it starts before any other take ran.
func TestNoStartOnHoldEnding(t *testing.T) {
	const lease, renew = 300 * time.Millisecond, 50 * time.Millisecond
	db, b := blockingDB(t)
	// What the Consume did and what kept it waiting, for a failure: its
	// steps, the runs of the handler, calls on the files that took over
	// 5ms, and the times the process did not run.
	var rec testrecord.Record
	var file string
	if err := db.QueryRow(`SELECT file FROM pragma_database_list WHERE name = 'main'`).Scan(&file); err != nil {
		t.Fatal(err)
	}
	rec.IO(t, filepath.Dir(file))
	rec.Beat(t)
	q := newQueue(t, db, "jobs")
	publish(t, q, "m")
	takingBlocks(t, db)
	// The takes that ended since the first could go on, at the start of
	// each handler: a handler started by that first take sees one.
	var mu sync.Mutex
	var released time.Time
	var takes int
	type call struct {
		attempt, takes int
		cause          error
		start, end     time.Time
	}
	calls := make(chan call, 4)
	consume(t, q, func(ctx context.Context, m *Message) error {
		start := time.Now()
		mu.Lock()
		n := takes
		mu.Unlock()
		select {
		case <-ctx.Done():
			end := time.Now()
			rec.Add(start, end, "the handler of attempt %d, its context ended", m.Attempt)
			calls <- call{m.Attempt, n, context.Cause(ctx), start, end}
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
			end := time.Now()
			rec.Add(start, end, "the handler of attempt %d, to its end", m.Attempt)
			calls <- call{m.Attempt, n, nil, start, end}
			return nil
		}
	}, timed(func(t *timing) { t.lease, t.renew = lease, renew }), consumeFunc(func(c *consumeConfig) {
		c.trace = func(step string, start time.Time, d time.Duration) {
			if step == "take" {
				mu.Lock()
				if !released.IsZero() {
					takes++
				}
				mu.Unlock()
			}
			if step != "sleep" && step != "deadline" {
				rec.Add(start, start.Add(d), "step %s of the Consume", step)
			}
		}
	}))
	recv(t, b.in, "the take runs")
	time.Sleep(300 * time.Millisecond) // the hold ends as the take runs
	mu.Lock()
	released = time.Now()
	mu.Unlock()
	close(b.release)
	var ended []call // the runs whose contexts ended
	for {
		c := recv(t, calls, "the message is handled")
		if c.takes < 2 {
			t.Fatalf("the handler ran at attempt %d after %d takes, want none started by the take that ran as the hold ended", c.attempt, c.takes)
		}
		if c.attempt != len(ended)+1 {
			t.Fatalf("the handler ran at attempt %d after %d runs, want the first take not counted", c.attempt, len(ended))
		}
		if c.cause == nil {
			break
		}
		if c.cause != errHoldNotRenewed {
			t.Fatalf("the handler ran at attempt %d, its context ended by %v, want attempt %d run to its end", c.attempt, c.cause, c.attempt)
		}
		ended = append(ended, c)
	}
	eventually(t, 5*time.Second, "the message is done", func() bool {
		return count(t, db, `SELECT count(*) FROM `+view(defaultTable)) == 0
	})
	// Judged once the message is done: the sync of a renewal that ran as a
	// context ended has ended by then, and is in the record.
	for _, c := range ended {
		from := c.end.Add(-(lease - renew))
		if io := rec.IODuring(from, c.end); io < lease-renew-100*time.Millisecond {
			rec.Pauses(released)
			t.Fatalf("the handler ran at attempt %d, its context ended by %v %v after it started, want attempt %d run to its end. Reads, writes and syncs of the files over 5ms ran for %v of the %v before. What happened from when the first take could go on:\n%s",
				c.attempt, c.cause, c.end.Sub(c.start), c.attempt, io, lease-renew, rec.During(released, time.Now()))
		}
	}
	if len(ended) > 0 {
		c := ended[0]
		from := c.end.Add(-(lease - renew))
		t.Logf("%d runs had their contexts ended as the disk was too slow for the hold: reads, writes and syncs of the files over 5ms ran for %v of the %v before the first ended, and from then:\n%s",
			len(ended), rec.IODuring(from, c.end), lease-renew, rec.During(from, time.Now()))
	}
}

// OnError may cancel the context of Consume, which then stops as when its
// context ends: on the failure of a handler, which OnError hears in the
// goroutine of the worker, and on a failure of the database, which it hears
// in a goroutine of its own.
func TestOnErrorCancels(t *testing.T) {
	for _, what := range []string{"handler", "database"} {
		t.Run(what, func(t *testing.T) {
			db := openDB(t)
			q := newQueue(t, db, "jobs")
			publish(t, q, "x")
			if what == "database" {
				failWrites(t, db)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			heard := make(chan error, 8)
			done := make(chan error, 1)
			go func() {
				done <- q.Consume(ctx, func(context.Context, *Message) error { return errors.New("fails") },
					OnError(func(err error) {
						heard <- err
						cancel()
					}))
			}()
			err := recv(t, heard, "OnError hears of the failure")
			if what == "database" && !errors.As(err, new(*DatabaseError)) || what == "handler" && !errors.As(err, new(*MessageError)) {
				t.Fatalf("OnError got %v", err)
			}
			if err := recv(t, done, "Consume returns"); err != context.Canceled {
				t.Fatalf("Consume returned %v, want the error of its context", err)
			}
		})
	}
}

// onTake has f run before the next take of a Consume, between the read of
// next, which saw a message due on the subscription, and the take.
func onTake(t *testing.T, f func()) {
	var once sync.Once
	h := func() { once.Do(f) }
	takeHook.Store(&h)
	t.Cleanup(func() { takeHook.Store(nil) })
}

// A Consume whose subscription was removed and made again between its read
// and its take takes nothing of the new one: the take checks, in its own
// statement, that the subscription is the one Consume was started on.
func TestTakeOfSubscriptionMadeAgain(t *testing.T) {
	for _, prefetch := range []int{0, 4} {
		t.Run(fmt.Sprintf("prefetch %d", prefetch), func(t *testing.T) { testTakeOfSubscriptionMadeAgain(t, prefetch) })
	}
}

func testTakeOfSubscriptionMadeAgain(t *testing.T, prefetch int) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	old, err := q.Subscribe(t.Context(), "s")
	if err != nil {
		t.Fatal(err)
	}
	publish(t, q, "old")
	onTake(t, func() {
		if err := old.Unsubscribe(t.Context()); err != nil {
			t.Error(err)
		}
		if _, err := q.Subscribe(t.Context(), "s"); err != nil {
			t.Error(err)
		}
		publish(t, q, "new")
	})
	var got atomic.Int64
	r := consume(t, old, func(context.Context, *Message) error { got.Add(1); return nil }, Prefetch(prefetch))
	if err := r.wait(t, 10*time.Second); err == nil || !strings.Contains(err.Error(), "removed") {
		t.Fatalf("Consume: %v, want the error of a subscription removed", err)
	}
	if n := got.Load(); n != 0 {
		t.Fatalf("the Consume of the subscription removed handled %d messages", n)
	}
	if n := count(t, db, `SELECT count(*) FROM `+deliveries+` WHERE queue = 'jobs' AND sub = 's' AND state = 0 AND attempt = 0`); n != 1 {
		t.Fatal("the message of the new subscription was taken")
	}
}

// A subscription made again has another declared_at than the one before,
// also when SQLite's clock reads the same: what the one before still does
// never reaches it.
func TestSubscriptionMadeAgainSameClock(t *testing.T) {
	db, err := sqlite.Open(filepath.Join(t.TempDir(), "q.db"),
		sqlite.WithFunction("unixepoch", 1, func([]driver.Value) (driver.Value, error) {
			return 1.8e9, nil
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		waitRounds()
		db.Close()
	})
	q := newQueue(t, db, "jobs")
	old, err := q.Subscribe(t.Context(), "s")
	if err != nil {
		t.Fatal(err)
	}
	if err := old.Unsubscribe(t.Context()); err != nil {
		t.Fatal(err)
	}
	s, err := q.Subscribe(t.Context(), "s")
	if err != nil {
		t.Fatal(err)
	}
	if s.declared == old.declared {
		t.Fatalf("both declared at %d", s.declared)
	}
	if err := old.Unsubscribe(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := count(t, db, `SELECT count(*) FROM `+defaultTable+`_subs WHERE queue = 'jobs' AND sub = 's'`); n != 1 {
		t.Fatal("Unsubscribe of the subscription removed before removed the new one")
	}
}
