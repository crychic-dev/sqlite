// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package queue

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// limited sets the limits of a queue for a test.
func limited(f func(*limits)) Option { return func(c *config) { f(&c.lim) } }

// put adds a message of a subscription in a state, with a key unless key is
// "". A dead one died at runAt.
func put(t *testing.T, db *sql.DB, queue, sub string, state int, runAt time.Time, key string) int64 {
	t.Helper()
	d := delivery{queue: queue, sub: sub, state: state, attempt: 1, runAt: ms(runAt), publishedAt: ms(runAt.Add(-time.Hour)),
		token: 7, body: []byte("*"), err: "failed"}
	if key != "" {
		d.key = key
	}
	if state == stateDead || state == stateDeadHeld {
		d.deadAt = ms(runAt)
	}
	return add(t, db, d)
}

// clean runs a round of cleanup of q, once the one New started ended.
func clean(t *testing.T, q *Queue) {
	t.Helper()
	q.cl.wait()
	if err := q.clean(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// due lets a round of c start now, as if every passed.
func (c *cleaner) due() {
	c.mu.Lock()
	c.last = 0
	c.mu.Unlock()
	c.next.Store(0)
}

// expired adds key of queue jobs to the keys kept after their messages,
// freed so long ago that it is no longer kept, which a round of cleanup
// deletes. It gives key.
func expired(t *testing.T, db *sql.DB, key string) string {
	t.Helper()
	freeKey(t, db, "jobs", key, time.Now().Add(-25*time.Hour))
	return key
}

// keyThere says whether queue jobs keeps key after its message.
func keyThere(t *testing.T, db *sql.DB, key string) bool {
	t.Helper()
	_, ok := freedAt(t, db, "jobs", key)
	return ok
}

// expiredMany adds n keys no longer kept, with one statement.
func expiredMany(t *testing.T, db *sql.DB, n int) {
	t.Helper()
	if _, err := db.Exec(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?1)
		INSERT INTO `+keysTable+` (queue, dedup_key, freed_at)
		SELECT 'jobs', 'k' || i, ?2 FROM n`, n, ms(time.Now().Add(-25*time.Hour))); err != nil {
		t.Fatal(err)
	}
}

// New, Publish and PublishTx start a round of cleanup at most once each
// every, for each queue in a process, and do not wait for it: the first
// once the process used the queue for every, so that a program that runs
// for less never has one that writes after it closed the database. A
// Consume that runs starts one each every too, the first as it starts.
// A time past its bound is explained by the disk or a stall (trials).
func TestCleanStarts(t *testing.T) {
	trials(t, func(t *testing.T, tr *trial) {
		db := openDB(t)
		tr.watch(t, db)
		hour := limited(func(l *limits) { l.every = time.Hour })
		newQueue(t, db, "other") // the tables
		a := expired(t, db, "a")
		q := newQueue(t, db, "jobs", hour)
		if q2 := newQueue(t, db, "jobs", hour); q2.cl != q.cl {
			t.Fatal("two Queues of one queue clean up on their own")
		}
		deleted := func(what, key string) {
			t.Helper()
			eventually(t, 5*time.Second, what, func() bool { return !keyThere(t, db, key) })
		}

		publish(t, q, "within every of the first use: no round")
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if err := q.PublishTx(t.Context(), tx, []byte("nor here")); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if q.cl.running() {
			t.Fatal("a round runs within every of the first use")
		}
		if !keyThere(t, db, a) {
			t.Fatal("a round deleted the key within every of the first use")
		}
		q.cl.due()
		publish(t, q, "x")
		deleted("Publish starts a round", a)

		b := expired(t, db, "b")
		q.cl.wait()
		q.cl.due()
		tx, err = db.Begin() // holds the write lock, which the round waits for
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		start := time.Now()
		if err := q.PublishTx(t.Context(), tx, []byte("y")); err != nil {
			t.Fatal(err)
		}
		tr.late("PublishTx returned (it must not wait for the round)", start, time.Now(), 0, time.Second)
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		deleted("PublishTx starts a round", b)

		q.cl.wait()
		q.cl.due()
		often := newQueue(t, db, "jobs", limited(func(l *limits) { l.every = 50 * time.Millisecond }))
		q.cl.wait()
		r := consume(t, often, func(context.Context, *Message) error { return nil })
		for i := range 3 {
			deleted("a Consume that runs starts rounds", expired(t, db, fmt.Sprint("c", i)))
		}
		if err := r.stop(t, 5*time.Second); err != nil {
			t.Fatal(err)
		}
	})
}

// Queues of one table clean up as one, also when they name it in other
// cases: SQLite does not tell those names apart.
func TestCleanerTableCase(t *testing.T) {
	db := openDB(t)
	a := newQueue(t, db, "q", Table("Mixed"))
	if b := newQueue(t, db, "q", Table("MIXED")); b.cl != a.cl {
		t.Fatal("Table(Mixed) and Table(MIXED) clean up on their own")
	}
	if c := newQueue(t, db, "Q", Table("Mixed")); c.cl == a.cl {
		t.Fatal("queues q and Q clean up as one")
	}
}

// A database opened again with sql.Open is new to its queues, as in a new
// process: it has cleaners of its own, which start no round within every
// of its first use. That holds also for a file made where another was
// deleted, which may have the same inode.
func TestCleanerPerDB(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.db")
	first := openPath(t, path)
	a := newQueue(t, first, "jobs")
	a.cl.due() // as if the first use was long ago
	second := openPath(t, path)
	b := newQueue(t, second, "jobs")
	if b.cl == a.cl {
		t.Fatal("a database opened again cleans up with the cleaner of the first")
	}
	if done, ok := b.cl.claim(b.lim.every, false); ok {
		b.cl.end(done)
		t.Fatal("a round may start within every of the first use of the database opened again")
	}
}

// The cleaners of a database go once the program no longer has it.
func TestCleanerFreed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.db")
	func() {
		db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(path))
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		if _, err := New(t.Context(), db, "freed"); err != nil {
			t.Fatal(err)
		}
	}()
	eventually(t, 5*time.Second, "the cleaner of the database is dropped", func() bool {
		runtime.GC()
		left := false
		cleaners.Range(func(k, _ any) bool {
			left = left || k.(cleanerKey).queue == "freed"
			return true
		})
		return !left
	})
}

// Consume starts a round as it starts, also within every of the first use
// of the queue.
func TestCleanConsumeStarts(t *testing.T) {
	db := openDB(t)
	newQueue(t, db, "other") // the tables
	a := expired(t, db, "a")
	q := newQueue(t, db, "jobs", limited(func(l *limits) { l.every = time.Hour }))
	r := consume(t, q, func(context.Context, *Message) error { return nil })
	eventually(t, 5*time.Second, "the round of Consume runs", func() bool {
		return !keyThere(t, db, a)
	})
	if err := r.stop(t, 5*time.Second); err != nil {
		t.Fatal(err)
	}
}

// The round a Consume starts as it starts is one of those of the process:
// none starts within every of the one before.
func TestCleanConsumeOnce(t *testing.T) {
	db := openDB(t)
	newQueue(t, db, "other") // the tables
	q := newQueue(t, db, "jobs", limited(func(l *limits) { l.every = time.Hour }))
	h := func(context.Context, *Message) error { return nil }
	a := expired(t, db, "a")
	r := consume(t, q, h)
	eventually(t, 5*time.Second, "the round of the first Consume runs", func() bool {
		return !keyThere(t, db, a)
	})
	if err := r.stop(t, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	b := expired(t, db, "b")
	r = consume(t, q, h)
	time.Sleep(200 * time.Millisecond)
	if err := r.stop(t, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if !keyThere(t, db, b) {
		t.Fatal("a second round ran within every")
	}
}

// A round that Consume started ends before Consume returns, so that the
// program may close the database then.
func TestCleanEndsWithConsume(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs", limited(func(l *limits) { l.batch, l.every = 1, time.Hour }))
	q.cl.wait()
	expiredMany(t, db, 20000)
	q.cl.due()
	r := consume(t, q, func(context.Context, *Message) error { return nil })
	eventually(t, 5*time.Second, "the round of Consume runs", func() bool {
		return count(t, db, `SELECT count(*) FROM `+keysTable) < 20000
	})
	if err := r.stop(t, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if q.cl.running() {
		t.Fatal("a round runs once Consume returned")
	}
	if n := count(t, db, `SELECT count(*) FROM `+keysTable); n == 0 {
		t.Fatal("the round ran to its end: it did not stop with Consume")
	}
}

// A Consume that stops while a statement of its round of cleanup runs
// does not interrupt it: an interrupt would roll back the whole batch of
// group commit, and a write of the program that ran before the statement
// in the batch would fail with SQLITE_ABORT_ROLLBACK. The statement runs
// to its end, and the round stops after it.
func TestStopDoesNotInterruptCleanup(t *testing.T) {
	db, b := blockingDB(t)
	q := newQueue(t, db, "jobs")
	subscribe(t, q, "a", "b")
	// A message of b, due a month ago: the first write of the round makes
	// it dead, and calls block().
	id := put(t, db, "jobs", "b", stateWaiting, time.Now().Add(-30*24*time.Hour), "")
	if _, err := db.Exec(`CREATE TRIGGER dying AFTER UPDATE ON ` + deliveries + `
		WHEN OLD.state = 0 AND NEW.state = 3 BEGIN SELECT block(); END`); err != nil {
		t.Fatal(err)
	}
	var r *running
	wrote := inBatchAfter(t, db, func() {
		r = consume(t, subOf(t, q, "a"), func(context.Context, *Message) error { return nil })
	})
	recv(t, b.in, "the round makes the message dead")
	r.cancel()
	time.Sleep(100 * time.Millisecond) // an interrupt would have come
	close(b.release)
	if err := recv(t, wrote, "the write of the program returns"); err != nil {
		t.Fatalf("the write of the program, in a batch with the round: %v", err)
	}
	if err := r.wait(t, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	in(t, db, stateDead, id)
}

// A round ends with no error to anyone once the program closes the
// database, and writes nothing more: the test then deletes the directory.
func TestCleanClosed(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs", limited(func(l *limits) { l.batch, l.every = 1, time.Hour }))
	q.cl.wait()
	expiredMany(t, db, 20000)
	q.cl.due()
	publish(t, q, "x") // starts a round
	eventually(t, 5*time.Second, "the round runs", func() bool {
		return count(t, db, `SELECT count(*) FROM `+keysTable) < 20000
	})
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		q.cl.wait()
		close(done)
	}()
	recv(t, done, "the round ends")
}

// gone fails the test unless the messages of ids are deleted, with their
// deliveries.
func gone(t *testing.T, db *sql.DB, ids ...int64) {
	t.Helper()
	for _, id := range ids {
		if rs := rowsOf(t, db, defaultTable, "id = ?", id); len(rs) != 0 {
			t.Errorf("message %d is still there: %+v", id, rs[0])
		}
		if n := count(t, db, `SELECT count(*) FROM main.`+defaultTable+` WHERE id = ?`, id) + count(t, db, `SELECT count(*) FROM `+deliveries+` WHERE msg = ?`, id); n != 0 {
			t.Errorf("message %d: %d rows left", id, n)
		}
	}
}

// kept fails the test unless queue keeps keys after their messages, each
// freed about at when.
func kept(t *testing.T, db *sql.DB, queue string, when time.Time, keys ...string) {
	t.Helper()
	for _, k := range keys {
		at, ok := freedAt(t, db, queue, k)
		if !ok || at < ms(when.Add(-time.Second)) || at > ms(when.Add(time.Second)) {
			t.Errorf("key %s: freed at %d (%v), want about %d", k, at, ok, ms(when))
		}
		if n := count(t, db, `SELECT count(*) FROM main.`+defaultTable+` WHERE dedup_key = ? AND key_freed = 0`, k); n != 0 {
			t.Errorf("key %s: a message has it still", k)
		}
	}
}

// in fails the test unless the row of id is in state.
func in(t *testing.T, db *sql.DB, state int, ids ...int64) {
	t.Helper()
	for _, id := range ids {
		if r := rowOf(t, db, id); r.state != state {
			t.Errorf("message %d in state %d, want %d", id, r.state, state)
		}
	}
}

// A key kept after its message is deleted once it is no longer kept: in
// its queue, keepKey after it was freed.
func TestCleanKeys(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	now := time.Now()
	freeKey(t, db, "jobs", "a", now.Add(-24*time.Hour-time.Millisecond))
	freeKey(t, db, "jobs", "b", now.Add(-23*time.Hour))
	freeKey(t, db, "other", "c", now.Add(-48*time.Hour))
	clean(t, q)
	if keyThere(t, db, "a") || !keyThere(t, db, "b") {
		t.Fatalf("a there %v, b there %v: want b only", keyThere(t, db, "a"), keyThere(t, db, "b"))
	}
	if _, ok := freedAt(t, db, "other", "c"); !ok {
		t.Fatal("the round of jobs deleted a key of another queue")
	}
}

// A dead message is deleted 30 days after it died. One with a key keeps it
// for 24 hours more.
func TestCleanDead(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	now := time.Now()
	month := 30 * 24 * time.Hour
	old := put(t, db, "jobs", "", stateDead, now.Add(-month-time.Minute), "")
	oldKeyed := put(t, db, "jobs", "", stateDead, now.Add(-month-time.Minute), "k")
	young := put(t, db, "jobs", "", stateDead, now.Add(-month+time.Hour), "")
	clean(t, q)
	gone(t, db, old, oldKeyed)
	kept(t, db, "jobs", now, "k")
	in(t, db, stateDead, young)
	publish(t, q, "again", Dedup("k"))
	if n := count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE dedup_key = 'k'`); n != 0 {
		t.Fatalf("%d messages with the key, want it kept", n)
	}
}

// A subscription keeps its newest dead messages up to the limit, in
// batches.
func TestCleanDeadLimit(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs", limited(func(l *limits) { l.maxDead, l.batch = 5, 2 }))
	now := time.Now()
	var ids []int64
	for i := range 9 {
		key := ""
		if i == 1 {
			key = "k"
		}
		ids = append(ids, put(t, db, "jobs", "", stateDead, now.Add(time.Duration(i-10)*time.Minute), key))
	}
	other := put(t, db, "other", "", stateDead, now.Add(-time.Hour), "")
	clean(t, q)
	gone(t, db, ids[0], ids[1], ids[2], ids[3])
	kept(t, db, "jobs", now, "k")
	in(t, db, stateDead, ids[4:]...)
	in(t, db, stateDead, other)
}

// Each batch drops the oldest of the dead messages past the limit first, by
// when they died and then by ID: a round cut short leaves the newest.
func TestCleanDeadLimitOldest(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	now := time.Now()
	var ids []int64
	for i := range 5 {
		ids = append(ids, put(t, db, "jobs", "", stateDead, now.Add(time.Duration(min(i, 3)-10)*time.Minute), ""))
	}
	over := func(limit int) {
		t.Helper()
		if _, err := q.exec(t.Context(), q.cleanSQL().over, q.name, "", limit, 1); err != nil {
			t.Fatal(err)
		}
	}
	over(2)
	gone(t, db, ids[0])
	in(t, db, stateDead, ids[1:]...)
	over(2)
	over(2)
	gone(t, db, ids[:3]...)
	in(t, db, stateDead, ids[3:]...)
	over(2)
	in(t, db, stateDead, ids[3:]...)
	// The last two died at the same time: the one with the lower ID goes.
	over(1)
	gone(t, db, ids[3])
	in(t, db, stateDead, ids[4])
}

// A message that came due and is not taken for 7 days is dead, with why in
// its error: also one held whose hold ended.
func TestCleanStale(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	now := time.Now()
	week := 7 * 24 * time.Hour
	stale := put(t, db, "jobs", "", stateWaiting, now.Add(-week-time.Minute), "")
	ended := put(t, db, "jobs", "", stateTaken, now.Add(-week-time.Minute), "")
	fresh := put(t, db, "jobs", "", stateWaiting, now.Add(-week+time.Hour), "")
	held := put(t, db, "jobs", "", stateTaken, now.Add(time.Minute), "")
	clean(t, q)
	in(t, db, stateDead, stale, ended)
	in(t, db, stateWaiting, fresh)
	in(t, db, stateTaken, held)
	for _, id := range []int64{stale, ended} {
		r := rowOf(t, db, id)
		if !strings.Contains(r.err.String, "7 days") || r.runAt < ms(now) {
			t.Errorf("message %d: %+v, want it dead now with why", id, r)
		}
		if n := count(t, db, `SELECT count(*) FROM `+deliveries+` WHERE msg = ? AND dead_at >= ?`, id, ms(now)); n != 1 {
			t.Errorf("message %d did not die now", id)
		}
	}
}

// Each rule goes on in batches until nothing is left to change.
func TestCleanBatches(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs", limited(func(l *limits) { l.batch = 2 }))
	now := time.Now()
	var stale []int64
	for i := range 5 {
		stale = append(stale, put(t, db, "jobs", "", stateWaiting, now.Add(-8*24*time.Hour), ""))
		expired(t, db, fmt.Sprint(i))
	}
	clean(t, q)
	in(t, db, stateDead, stale...)
	if n := count(t, db, `SELECT count(*) FROM `+keysTable); n != 0 {
		t.Fatalf("%d keys left", n)
	}
}

// holdLock holds the write lock of the database for d from now, as a long
// transaction of the program does. The func it returns waits until the
// lock is let go and gives the time read just before: no write that waited
// for the lock runs before it.
func holdLock(t *testing.T, db *sql.DB, d time.Duration) (released func() time.Time) {
	t.Helper()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	var at time.Time
	done := make(chan struct{})
	time.AfterFunc(d, func() {
		at = time.Now()
		tx.Commit()
		close(done)
	})
	t.Cleanup(func() { <-done })
	return func() time.Time {
		<-done
		return at
	}
}

// The time a key is kept counts from when the write that frees its message
// runs, not from when the write began to wait for the write lock: so that
// publishing the key right after does nothing. The write runs once the
// lock is let go, so the key is kept until then and keep more at least.
// How soon a publish would come after the write depends on the machine,
// so the test reads the row rather than publishing.
func TestKeyKeptFromWrite(t *testing.T) {
	const keep, wait = 200 * time.Millisecond, 400 * time.Millisecond
	short := limited(func(l *limits) { l.keepKey = keep })
	handled := func(t *testing.T, db *sql.DB, q *Queue, dead bool) func() time.Time {
		started, end := make(chan struct{}), make(chan struct{})
		run := consume
		if dead {
			run = consumeDead
		}
		run(t, q, func(context.Context, *Message) error {
			close(started)
			<-end
			return nil
		})
		recv(t, started, "the handler runs")
		released := holdLock(t, db, wait)
		close(end)
		eventually(t, 5*time.Second, "the message is handled", func() bool {
			return count(t, db, `SELECT count(*) FROM `+keysTable) == 1
		})
		return released
	}
	for _, c := range []struct {
		name string
		free func(t *testing.T, db *sql.DB, q *Queue) (released func() time.Time)
	}{
		{"Delete", func(t *testing.T, db *sql.DB, q *Queue) func() time.Time {
			id := insertDead(t, db, "jobs", "", time.Now(), "x", "k")
			released := holdLock(t, db, wait)
			if n, err := q.Delete(t.Context(), []int64{id}); err != nil || n != 1 {
				t.Fatalf("changed %d, want 1: %v", n, err)
			}
			return released
		}},
		{"cleanup", func(t *testing.T, db *sql.DB, q *Queue) func() time.Time {
			insertDead(t, db, "jobs", "", time.Now().Add(-31*24*time.Hour), "x", "k")
			released := holdLock(t, db, wait)
			clean(t, q)
			return released
		}},
		{"Consume", func(t *testing.T, db *sql.DB, q *Queue) func() time.Time {
			publish(t, q, "x", Dedup("k"))
			return handled(t, db, q, false)
		}},
		{"ConsumeDead", func(t *testing.T, db *sql.DB, q *Queue) func() time.Time {
			insertDead(t, db, "jobs", "", time.Now(), "x", "k")
			return handled(t, db, q, true)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			db := openDB(t)
			q := newQueue(t, db, "jobs", short)
			q.cl.wait()
			released := c.free(t, db, q)()
			if rs := rowsOf(t, db, defaultTable, "dedup_key = 'k'"); len(rs) != 0 {
				t.Fatalf("deliveries with the key: %+v, want none", rs)
			}
			at, ok := freedAt(t, db, "jobs", "k")
			if !ok {
				t.Fatal("the key is not kept")
			}
			if want := released.UnixMilli(); at < want {
				t.Fatalf("the key was freed at %d, %d ms before the lock was let go", at, want-at)
			}
		})
	}
}

// A round of cleanup of a Consume that fails is a failure of the database:
// OnError hears of it and Stats shows it.
func TestCleanFailsTold(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs", limited(func(l *limits) { l.every = 200 * time.Millisecond }))
	q.cl.wait()
	insertDead(t, db, "jobs", "", time.Now().Add(-365*24*time.Hour), "old", "")
	if _, err := db.Exec(`CREATE TRIGGER no_drop BEFORE DELETE ON ` + deliveries + `
		BEGIN SELECT RAISE(ABORT, 'no drop'); END`); err != nil {
		t.Fatal(err)
	}
	rs := &reports{}
	consume(t, q, func(context.Context, *Message) error { return nil }, rs.option())
	eventually(t, 5*time.Second, "OnError hears the round failed", func() bool {
		errs := databaseErrors(t, rs)
		return len(errs) == 1 && errs[0].Op == "cleanup" && strings.Contains(errs[0].Err.Error(), "no drop")
	})
	if c := consumesOf(q); len(c) != 1 || c[0].LastError == nil || !strings.Contains(c[0].LastError.Error(), "no drop") {
		t.Fatalf("the Consume: %+v, want it failing", c)
	}
}

// Close of the database ends the round of cleanup that runs and waits for
// it: a round that went on would open the file again, as the program deletes
// or moves it. The round waits here for the write lock,
// which another process may hold for long.
func TestCloseEndsRound(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.db")
	db, other := openPath(t, path), openPath(t, path)
	q := newQueue(t, db, "jobs")
	expired(t, db, "a") // the round writes
	q.cl.wait()
	tx, err := other.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	began := make(chan struct{})
	q.hook = &cleanHook{begin: func(string) { close(began) }}
	q.cl.due()
	q.startClean()
	<-began
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if q.cl.running() {
		t.Error("Close returned while a round of cleanup runs")
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("Close took %v: it waited for the write lock with the round", d)
	}
	q.cl.due()
	q.startClean()
	if q.cl.running() {
		t.Error("a round started once the database was closed")
	}
}
