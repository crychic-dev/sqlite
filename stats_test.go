// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package sqlite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/queuehook"
	"github.com/liustack/sqlite/internal/vfs"
)

// findReport is what Stats says of the file path, and false when it does
// not list it.
func findReport(t *testing.T, path string) (FileStats, bool) {
	t.Helper()
	want, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range Stats().Files {
		if fi, err := os.Stat(f.Path); err == nil && os.SameFile(fi, want) {
			return f, true
		}
	}
	return FileStats{}, false
}

// fileReport is what Stats says of the file path.
func fileReport(t *testing.T, path string) FileStats {
	t.Helper()
	f, ok := findReport(t, path)
	if !ok {
		t.Fatalf("Stats does not list %s", path)
	}
	return f
}

// slowOp has each op on a file whose name ends with suffix sleep d first,
// for the rest of the test. The times of Stats are read on the clock of Go,
// which moves a tick of the system's timer at a time on windows, up to
// 15.625ms: a commit or a checkpoint shorter than a tick may read 0 there.
// A sleep ends by that same clock, so an event that sleeps d reads d at
// least on every system.
func slowOp(t *testing.T, suffix string, op vfs.Op, d time.Duration) {
	vfs.SetFault(func(path string, o vfs.Op) int {
		if o == op && strings.HasSuffix(path, suffix) {
			time.Sleep(d)
		}
		return vfs.OK
	})
	t.Cleanup(func() { vfs.SetFault(nil) })
}

// A write or a transaction that changed rows and committed is a commit, with
// the time it took. One rolled back, one that failed and one that changed
// nothing are not.
func TestStatsCommits(t *testing.T) {
	path := mPath(t)
	db := mOpen(t, path)
	mExec(t, db, `CREATE TABLE t (x INTEGER PRIMARY KEY, y)`)
	w0 := fileReport(t, path).Writes
	// Each commit writes the WAL, and each write of it takes 1ms more.
	slowOp(t, "-wal", vfs.OpWrite, time.Millisecond)

	mExec(t, db, `INSERT INTO t VALUES (1, 'a')`)
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	mExec(t, tx, `INSERT INTO t VALUES (2, 'b')`)
	mExec(t, tx, `INSERT INTO t VALUES (3, 'c')`)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if tx, err = db.Begin(); err != nil {
		t.Fatal(err)
	}
	mExec(t, tx, `INSERT INTO t VALUES (4, 'd')`)
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	mExec(t, db, `UPDATE t SET y = 'z' WHERE x = 99`)
	if _, err := db.Exec(`INSERT INTO t VALUES (1, 'again')`); err == nil {
		t.Fatal("a second row with key 1: no error")
	}

	w := fileReport(t, path).Writes
	if n := w.Commits - w0.Commits; n != 2 {
		t.Errorf("%d commits, want 2: a write and a transaction", n)
	}
	if d := w.CommitTime - w0.CommitTime; d < 2*time.Millisecond {
		t.Errorf("commit time %v of two commits that write the WAL for 1ms at least each", d)
	}
	if w.Merged != w0.Merged || w.LockWaits != w0.LockWaits || w.Busy != w0.Busy {
		t.Errorf("one writer: %+v, was %+v", w, w0)
	}
}

// Writes that wait for the write lock are lock waits, and those group commit
// runs together are merged: each counted once, their batch one commit.
func TestStatsMerged(t *testing.T) {
	path := mPath(t)
	db := mOpen(t, path)
	const n = 4
	db.SetMaxOpenConns(n + 2)
	mExec(t, db, `CREATE TABLE t (x)`)
	w0 := fileReport(t, path).Writes

	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	mExec(t, tx, `INSERT INTO t VALUES (0)`)
	errs := make(chan error, n)
	for i := range n {
		go func() {
			_, err := db.Exec(`INSERT INTO t VALUES (?)`, i+1)
			errs <- err
		}()
	}
	deadline := time.Now().Add(10 * time.Second)
	for waiting() < n {
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d writes wait", waiting(), n)
		}
		time.Sleep(time.Millisecond)
	}
	// Each write read the start of its wait before it counted as waiting,
	// so each waits 1ms at least, on every clock (slowOp).
	time.Sleep(time.Millisecond)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	for range n {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}

	w := fileReport(t, path).Writes
	if d := w.Merged - w0.Merged; d != n {
		t.Errorf("%d merged, want %d", d, n)
	}
	if d := w.Commits - w0.Commits; d != 2 {
		t.Errorf("%d commits, want 2: the transaction and the batch", d)
	}
	if d := w.LockWaits - w0.LockWaits; d != n {
		t.Errorf("%d lock waits, want %d", d, n)
	}
	if d := w.LockWaitTime - w0.LockWaitTime; d < n*time.Millisecond {
		t.Errorf("lock wait time %v of %d writes that waited 1ms at least each", d, n)
	}
	if w.Busy != w0.Busy {
		t.Errorf("%d busy, was %d", w.Busy, w0.Busy)
	}
}

// A transaction that finds the write lock held waits for it: a lock wait,
// until the lock is its own.
func TestStatsTxWaits(t *testing.T) {
	path := mPath(t)
	db := mOpen(t, path)
	mExec(t, db, `CREATE TABLE t (x)`)
	w0 := fileReport(t, path).Writes

	hold, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	mExec(t, hold, `INSERT INTO t VALUES (1)`)
	done := make(chan error, 1)
	go func() {
		tx, err := db.Begin()
		if err == nil {
			if _, err = tx.Exec(`INSERT INTO t VALUES (2)`); err == nil {
				err = tx.Commit()
			}
		}
		done <- err
	}()
	deadline := time.Now().Add(10 * time.Second)
	for waiting() < 1 {
		if time.Now().After(deadline) {
			t.Fatal("the second transaction does not wait")
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)
	if err := hold.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	w := fileReport(t, path).Writes
	if d := w.LockWaits - w0.LockWaits; d != 1 {
		t.Errorf("%d lock waits, want 1", d)
	}
	if d := w.LockWaitTime - w0.LockWaitTime; d < 20*time.Millisecond {
		t.Errorf("waited %v, want 20ms at least", d)
	}
	if d := w.Commits - w0.Commits; d != 2 {
		t.Errorf("%d commits, want the two transactions", d)
	}
}

// A write that gets "database is locked" is busy, and an error of code BUSY.
// One that waited first is a lock wait too.
func TestStatsBusy(t *testing.T) {
	path := mPath(t)
	now := mOpen(t, path+"?_pragma=busy_timeout(0)")
	soon := mOpen(t, path+"?_pragma=busy_timeout(20)")
	mExec(t, now, `CREATE TABLE t (x)`)
	f0 := fileReport(t, path)

	tx, err := now.Begin()
	if err != nil {
		t.Fatal(err)
	}
	mExec(t, tx, `INSERT INTO t VALUES (1)`)
	for _, db := range []*sql.DB{now, soon} {
		var e *Error
		if _, err := db.Exec(`INSERT INTO t VALUES (2)`); !errors.As(err, &e) || e.Code() != BUSY {
			t.Fatalf("a write while another holds the lock: %v, want SQLITE_BUSY", err)
		}
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}

	f := fileReport(t, path)
	if d := f.Writes.Busy - f0.Writes.Busy; d != 2 {
		t.Errorf("%d busy, want 2", d)
	}
	if d := f.Errors.Other - f0.Errors.Other; d != 2 {
		t.Errorf("%d other errors, want 2", d)
	}
	if d := f.Errors.OtherCodes["BUSY"] - f0.Errors.OtherCodes["BUSY"]; d != 2 {
		t.Errorf("%d errors of code BUSY, want 2: %v", d, f.Errors.OtherCodes)
	}
	if d := f.Writes.LockWaits - f0.Writes.LockWaits; d != 1 {
		t.Errorf("%d lock waits, want the one with a busy timeout", d)
	}
	if d := f.Writes.LockWaitTime - f0.Writes.LockWaitTime; d < 20*time.Millisecond {
		t.Errorf("waited %v, want the busy timeout of 20ms at least", d)
	}
}

// The checkpoints the driver runs are counted with their time, and the WAL
// is reported in bytes of its frames.
func TestStatsCheckpoints(t *testing.T) {
	path := mPath(t)
	db := mOpen(t, "file:"+path+"?_pragma=wal_autocheckpoint(10)&_pragma=page_size(4096)")
	mExec(t, db, `CREATE TABLE t (x)`)
	f0 := fileReport(t, path)
	// In WAL mode only a checkpoint writes the database file, and each
	// write of it takes 1ms more. Each checkpoint here copies pages.
	slowOp(t, ".db", vfs.OpWrite, time.Millisecond)
	for range 40 {
		mExec(t, db, `INSERT INTO t VALUES (randomblob(3000))`)
	}
	f := fileReport(t, path)
	n := f.WAL.Checkpoints - f0.WAL.Checkpoints
	if n < 3 {
		t.Errorf("%d checkpoints in 40 writes of a page each, wal_autocheckpoint 10", n)
	}
	if d := f.WAL.CheckpointTime - f0.WAL.CheckpointTime; d < time.Duration(n)*time.Millisecond {
		t.Errorf("checkpoint time %v of %d checkpoints that write the database for 1ms at least each", d, n)
	}
	if n := f.WAL.SizeBytes; n <= 0 || n%(4096+24) != 0 {
		t.Errorf("the WAL is %d bytes, want frames of 4096+24 bytes", n)
	}
	// The length is the WAL's after the last write.
	var frames int64
	if err := db.QueryRow(`PRAGMA wal_checkpoint(PASSIVE)`).Scan(new(int), &frames, new(int)); err != nil {
		t.Fatal(err)
	}
	if want := frames * (4096 + 24); fileReport(t, path).WAL.SizeBytes != want {
		t.Errorf("the WAL is %d bytes, PRAGMA wal_checkpoint says %d frames, %d bytes", fileReport(t, path).WAL.SizeBytes, frames, want)
	}
}

// Errors are counted by their primary code: a constraint, a full disk, a
// failed write, a damaged file, and other codes by name.
func TestStatsErrors(t *testing.T) {
	path := mPath(t)
	db := mOpen(t, path)
	// The connections that get a full disk and a failed write are dropped:
	// one held here keeps the file open, and its numbers with it.
	keep, err := mOpen(t, path).Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer keep.Close()
	mExec(t, db, `CREATE TABLE t (x INTEGER PRIMARY KEY, y)`)
	mExec(t, db, `INSERT INTO t VALUES (1, 'a')`)
	e0 := fileReport(t, path).Errors

	if _, err := db.Exec(`INSERT INTO t VALUES (1, 'b')`); err == nil {
		t.Fatal("a second row with key 1: no error")
	}
	if _, err := db.Query(`SELECT nothing FROM`); err == nil {
		t.Fatal("a syntax error: no error")
	}
	if _, err := db.Query(`SELECT * FROM missing`); err == nil {
		t.Fatal("a missing table: no error")
	}

	// A full disk: a connection of its own, with room for a few pages.
	c, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.ExecContext(t.Context(), `PRAGMA max_page_count = 10`); err != nil {
		t.Fatal(err)
	}
	var e *Error
	if _, err := c.ExecContext(t.Context(), `INSERT INTO t VALUES (2, randomblob(100000))`); !errors.As(err, &e) || e.Code() != FULL {
		t.Fatalf("a write past max_page_count: %v, want SQLITE_FULL", err)
	}
	c.Raw(func(any) error { return driver.ErrBadConn })
	c.Close()

	// A write of the WAL that fails.
	failOp(t, "-wal", vfs.OpWrite, 1, vfs.IOErrWrite)
	if _, err := db.Exec(`INSERT INTO t VALUES (3, 'c')`); !errors.As(err, &e) || e.Code() != IOERR {
		t.Fatalf("a write whose WAL write fails: %v, want SQLITE_IOERR", err)
	}
	vfs.SetFault(nil)

	got := fileReport(t, path).Errors
	type counts struct{ Full, IO, Corrupt, Constraint, Other int64 }
	d := counts{got.Full - e0.Full, got.IO - e0.IO, got.Corrupt - e0.Corrupt, got.Constraint - e0.Constraint, got.Other - e0.Other}
	if d != (counts{Full: 1, IO: 1, Constraint: 1, Other: 2}) {
		t.Errorf("errors %+v, want 1 full, 1 IO, 1 constraint and 2 other", d)
	}
	if n := got.OtherCodes["ERROR"] - e0.OtherCodes["ERROR"]; n != 2 {
		t.Errorf("%d errors of code ERROR, want 2: %v", n, got.OtherCodes)
	}

	// A damaged file: the table's pages overwritten while no connection
	// has it open.
	bad := mPath(t)
	b := mOpen(t, bad+"?_pragma=journal_mode(delete)")
	mExec(t, b, `CREATE TABLE t (x)`)
	for i := range 200 {
		mExec(t, b, `INSERT INTO t VALUES (?)`, strings.Repeat("x", 100+i))
	}
	b.Close()
	// Pages 2 to 5, the table's first, become bytes no page has.
	f, err := os.OpenFile(bad, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte(strings.Repeat("\x55", 4*4096)), 4096); err != nil {
		t.Fatal(err)
	}
	f.Close()
	bc, err := mOpen(t, bad+"?_pragma=journal_mode(delete)").Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()
	c0 := fileReport(t, bad).Errors.Corrupt
	if _, err := bc.ExecContext(t.Context(), `SELECT count(*) FROM t WHERE x LIKE '%y%'`); !errors.As(err, &e) || e.Code() != CORRUPT {
		t.Fatalf("a read of a damaged table: %v, want SQLITE_CORRUPT", err)
	}
	if n := fileReport(t, bad).Errors.Corrupt - c0; n != 1 {
		t.Errorf("%d corrupt, want 1", n)
	}
}

// Statements counts the queries and writes that found the statement their
// connection kept, and those that prepared one, also once that connection
// closed while the file stays open.
func TestStatsStatements(t *testing.T) {
	path := mPath(t)
	keep := mOpen(t, path)
	kc, err := keep.Conn(t.Context()) // keeps the file open
	if err != nil {
		t.Fatal(err)
	}
	defer kc.Close()
	db := mOpen(t, path)
	db.SetMaxOpenConns(1)
	mExec(t, db, `CREATE TABLE t (x)`)
	s0 := fileReport(t, path).Statements
	for range 3 {
		mExec(t, db, `INSERT INTO t VALUES (?)`, 1)
		var n int
		if err := db.QueryRow(`SELECT count(*) FROM t WHERE x = ?`, 1).Scan(&n); err != nil {
			t.Fatal(err)
		}
	}
	s := fileReport(t, path).Statements
	if d := (StatementStats{s.Hits - s0.Hits, s.Misses - s0.Misses}); d != (StatementStats{Hits: 4, Misses: 2}) {
		t.Errorf("%+v, want 4 hits and 2 misses", d)
	}
	db.Close()
	if s2 := fileReport(t, path).Statements; s2 != s {
		t.Errorf("after its connection closed: %+v, was %+v", s2, s)
	}
}

// A file drops out of the report once its last connection closes, and a
// database in memory is never in it.
func TestStatsFiles(t *testing.T) {
	path := mPath(t)
	db := mOpen(t, path)
	mExec(t, db, `CREATE TABLE t (x)`)
	mem := mOpen(t, ":memory:")
	mExec(t, mem, `CREATE TABLE t (x)`)
	if _, ok := findReport(t, path); !ok {
		t.Fatal("an open file is not in the report")
	}
	for _, f := range Stats().Files {
		if f.Path == "" || !filepath.IsAbs(f.Path) {
			t.Errorf("a file with path %q", f.Path)
		}
	}
	db.Close()
	if f, ok := findReport(t, path); ok {
		t.Fatalf("a file with no connection open: %+v", f)
	}
}

// The memory of SQLite is reported, the most of it at least what it holds.
func TestStatsMemory(t *testing.T) {
	db := mOpen(t, mPath(t))
	mExec(t, db, `CREATE TABLE t (x)`)
	mExec(t, db, `INSERT INTO t VALUES (randomblob(1000000))`)
	m := Stats().Memory
	if m.InUseBytes <= 0 || m.HighWaterBytes < m.InUseBytes || m.HighWaterBytes < 1000000 {
		t.Fatalf("memory %+v, after a row of a megabyte", m)
	}
	// A large block SQLite frees leaves InUseBytes, not HighWaterBytes. The
	// blob alone is more than the most SQLite held before. The heap gives
	// spans back on timers (an arena no connection used for a second, spans
	// a class kept and did not need), the tests before leave such spans,
	// and they may go back between the two reports, so what is mapped
	// beside the blob is not known here. That the mark counts the block on
	// top of it is TestMemoryHighWater of internal/csqlite, where no timer
	// comes.
	big := max(16<<20, m.HighWaterBytes+(1<<20))
	mExec(t, db, `SELECT length(randomblob(?))`, big)
	after := Stats().Memory
	if after.HighWaterBytes < big {
		t.Errorf("the most SQLite held is %d, it held at most %d and then a blob of %d", after.HighWaterBytes, m.HighWaterBytes, big)
	}
	if after.InUseBytes > m.InUseBytes+big/2 {
		t.Errorf("SQLite holds %d, it held %d before a blob of %d it freed", after.InUseBytes, m.InUseBytes, big)
	}
}

// queueOf registers the queue name in table with db, as queue.New
// does.
func queueOf(t *testing.T, db *sql.DB, table, name string) *queuehook.Queue {
	t.Helper()
	c, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var q *queuehook.Queue
	if err := c.Raw(func(dc any) (err error) {
		q, err = queuehook.Register(dc, table, name)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return q
}

// The queues of a file are those registered with its databases, with no
// numbers until a round of cleanup counted them.
func TestStatsQueues(t *testing.T) {
	path := mPath(t)
	db := mOpen(t, path)
	queueOf(t, db, "jobs", "b")
	a := queueOf(t, db, "jobs", "a")
	f := fileReport(t, path)
	if len(f.Queues) != 2 || f.Queues[0].Name != "a" || f.Queues[1].Name != "b" || !f.Queues[0].AsOf.IsZero() || f.Queues[0].Subs == nil {
		t.Fatalf("queues %+v", f.Queues)
	}
	at := time.Now()
	a.Count(at, []queuehook.Backlog{{Sub: "x", Waiting: 1, Delayed: 2, Held: 3, Dead: 4, OldestWait: time.Second}})
	q := fileReport(t, path).Queues[0]
	want := QueueSubStats{Sub: "x", Waiting: 1, Delayed: 2, Held: 3, Dead: 4, OldestWaitTime: time.Second}
	if !q.AsOf.Equal(at) || len(q.Subs) != 1 || q.Subs[0] != want {
		t.Fatalf("queue %+v, want %v %+v", q, at, want)
	}
}

// A queue that two databases of the file opened is listed once, with the
// later count, and the queues of a database go as it closes.
func TestStatsQueuesOfTwo(t *testing.T) {
	path := mPath(t)
	db1, db2 := mOpen(t, path), mOpen(t, path)
	queueOf(t, db1, "jobs", "a").Count(time.Now(), []queuehook.Backlog{{Waiting: 2}})
	queueOf(t, db1, "jobs", "b")
	at := time.Now().Add(time.Second)
	queueOf(t, db2, "JOBS", "a").Count(at, []queuehook.Backlog{{Waiting: 1}})
	f := fileReport(t, path)
	if len(f.Queues) != 2 || f.Queues[0].Name != "a" || !f.Queues[0].AsOf.Equal(at) || f.Queues[1].Name != "b" {
		t.Fatalf("queues %+v", f.Queues)
	}
	db1.Close()
	if f := fileReport(t, path); len(f.Queues) != 1 || f.Queues[0].Name != "a" || f.Queues[0].Table != "JOBS" {
		t.Fatalf("queues %+v once the first database closed", f.Queues)
	}
}

// The report encodes as JSON with the Go names of its fields, durations in
// nanoseconds, and empty lists and maps as such.
func TestStatsJSON(t *testing.T) {
	path := mPath(t)
	db := mOpen(t, path)
	mExec(t, db, `CREATE TABLE t (x)`)
	b, err := json.Marshal(Stats())
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"Memory":{"InUseBytes":`, `"Files":[`, `"Writes":{"Commits":`, `"CommitTime":`, `"OtherCodes":{`, `"Queues":[]`, `"Replica":null`, `"Consumes":[]`} {
		if !strings.Contains(string(b), want) {
			t.Errorf("%s has no %s", b, want)
		}
	}
}

// Stats runs while writers and readers do, and never waits for a write: a
// transaction holds the write lock all along. Each counter only grows.
func TestStatsWhileWriting(t *testing.T) {
	path := mPath(t)
	db := mOpen(t, path)
	db.SetMaxOpenConns(16)
	mExec(t, db, `CREATE TABLE t (x)`)
	hold, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	mExec(t, hold, `INSERT INTO t VALUES (0)`)
	done := make(chan struct{})
	go func() {
		defer close(done)
		Stats()
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Stats waits for a transaction that holds the write lock")
	}
	if err := hold.Commit(); err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if g%2 == 0 {
					db.Exec(`INSERT INTO t VALUES (?)`, i)
				} else {
					var n int
					db.QueryRow(`SELECT count(*) FROM t WHERE x = ?`, i).Scan(&n)
				}
			}
		})
	}
	// At least 200 reports, and on until the writers and readers were
	// counted: on a busy machine the goroutines may not have run yet when
	// 200 reports are taken.
	var last FileStats
	deadline := time.Now().Add(10 * time.Second)
	for i := 0; i < 200 || last.Writes.Commits < 2 || last.Statements.Hits == 0; i++ {
		if time.Now().After(deadline) {
			break
		}
		f, ok := findReport(t, path)
		if !ok {
			t.Fatal("the file dropped out while open")
		}
		if f.Writes.Commits < last.Writes.Commits || f.Writes.Merged < last.Writes.Merged ||
			f.Writes.LockWaits < last.Writes.LockWaits || f.Statements.Hits < last.Statements.Hits ||
			f.Statements.Misses < last.Statements.Misses || f.WAL.Checkpoints < last.WAL.Checkpoints {
			t.Fatalf("a counter went back: %+v, then %+v", last, f)
		}
		last = f
		if _, err := json.Marshal(Stats()); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()
	if last.Writes.Commits < 2 || last.Statements.Hits == 0 {
		t.Fatalf("nothing counted in 10s of writing: %+v", last)
	}
}

// codeNames names every primary result code of codes.go.
func TestStatsCodeNames(t *testing.T) {
	for name, code := range map[string]int{
		"ERROR": ERROR, "INTERNAL": INTERNAL, "PERM": PERM, "ABORT": ABORT, "BUSY": BUSY,
		"LOCKED": LOCKED, "NOMEM": NOMEM, "READONLY": READONLY, "INTERRUPT": INTERRUPT,
		"IOERR": IOERR, "CORRUPT": CORRUPT, "NOTFOUND": NOTFOUND, "FULL": FULL,
		"CANTOPEN": CANTOPEN, "PROTOCOL": PROTOCOL, "EMPTY": EMPTY, "SCHEMA": SCHEMA,
		"TOOBIG": TOOBIG, "CONSTRAINT": CONSTRAINT, "MISMATCH": MISMATCH, "MISUSE": MISUSE,
		"NOLFS": NOLFS, "AUTH": AUTH, "FORMAT": FORMAT, "RANGE": RANGE, "NOTADB": NOTADB,
		"NOTICE": NOTICE, "WARNING": WARNING,
	} {
		if codeNames[code] != name {
			t.Errorf("code %d is named %q, want %q", code, codeNames[code], name)
		}
	}
}

// A batch whose writes changed no row commits nothing: it is neither a
// commit nor merged writes, as Merged counts the writes of the batches that
// Commits counts.
func TestStatsNoOpBatch(t *testing.T) {
	path := mPath(t)
	db := mOpen(t, path)
	const n = 3
	db.SetMaxOpenConns(n + 2)
	mExec(t, db, `CREATE TABLE t (x)`)
	l := walLock(t, db)
	w0, ran0 := fileReport(t, path).Writes, l.stats.merged.Load()

	release := holdWrites(t, db)
	errs := make(chan error, n)
	for range n {
		go func() {
			_, err := db.Exec(`UPDATE t SET x = 1 WHERE x = 99`)
			errs <- err
		}()
	}
	release(n)
	for range n {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if d := l.stats.merged.Load() - ran0; d != n {
		t.Fatalf("%d writes ran in a batch, want %d", d, n)
	}
	w := fileReport(t, path).Writes
	if d := w.Commits - w0.Commits; d != 0 {
		t.Errorf("%d commits of writes that changed no row", d)
	}
	if d := w.Merged - w0.Merged; d != 0 {
		t.Errorf("%d merged in a batch that is not a commit, want 0", d)
	}
}

// A query on a connection the driver retired runs nothing: it neither finds
// nor prepares a statement.
func TestStatsRetiredQuery(t *testing.T) {
	path := mPath(t)
	keep, err := mOpen(t, path).Conn(t.Context()) // keeps the file open
	if err != nil {
		t.Fatal(err)
	}
	defer keep.Close()
	db := mOpen(t, path)
	mExec(t, db, `CREATE TABLE t (x)`)
	for _, q := range []string{`SELECT x FROM t`, `SELECT count(*) FROM t`} {
		c, err := db.Conn(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		rows, err := c.QueryContext(t.Context(), `SELECT x FROM t`) // kept
		if err != nil {
			t.Fatal(err)
		}
		rows.Close()
		s0 := fileReport(t, path).Statements
		c.Raw(func(dc any) error { dc.(*conn).bad = true; return nil })
		if _, err := c.QueryContext(t.Context(), q); err == nil {
			t.Fatalf("%s on a retired connection: no error", q)
		}
		c.Close()
		if s := fileReport(t, path).Statements; s != s0 {
			t.Errorf("%s on a retired connection: %+v, was %+v", q, s, s0)
		}
	}
}

// A transaction that commits as rows close is a commit without its time:
// the time of a statement before it is not that of the commit.
func TestStatsCommitAsRowsClose(t *testing.T) {
	path := mPath(t)
	db := mOpen(t, path)
	mExec(t, db, `CREATE TABLE t (x)`)
	c, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	w0 := fileReport(t, path).Writes
	mExec(t, c, `BEGIN`)
	mExec(t, c, `INSERT INTO t VALUES (randomblob(100000))`)
	rows, err := c.QueryContext(t.Context(), `COMMIT`)
	if err != nil {
		t.Fatal(err)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	w := fileReport(t, path).Writes
	if d := w.Commits - w0.Commits; d != 1 {
		t.Errorf("%d commits, want 1", d)
	}
	if d := w.CommitTime - w0.CommitTime; d != 0 {
		t.Errorf("commit time %v for a commit as rows close, want none", d)
	}
}

// The COMMIT of a sql.Tx is the time of its commit.
func TestStatsTxCommitTime(t *testing.T) {
	path := mPath(t)
	db := mOpen(t, path)
	mExec(t, db, `CREATE TABLE t (x)`)
	w0 := fileReport(t, path).Writes
	// The COMMIT writes the WAL, and each write of it takes 1ms more.
	slowOp(t, "-wal", vfs.OpWrite, time.Millisecond)
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	mExec(t, tx, `INSERT INTO t VALUES (1)`)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	w := fileReport(t, path).Writes
	if d := w.Commits - w0.Commits; d != 1 {
		t.Errorf("%d commits, want 1", d)
	}
	if d := w.CommitTime - w0.CommitTime; d < time.Millisecond {
		t.Errorf("commit time %v of a transaction whose COMMIT writes the WAL for 1ms at least", d)
	}
}

// A checkpoint that fails is counted too, with its time: the writers waited
// for it all the same.
func TestStatsFailedCheckpoint(t *testing.T) {
	path := mPath(t)
	db := mOpen(t, "file:"+path+"?_pragma=wal_autocheckpoint(10)")
	mExec(t, db, `CREATE TABLE t (x)`)
	l := walLock(t, db)
	f0, ok0 := fileReport(t, path), l.walCheckpoints.Load()
	// In WAL mode only a checkpoint writes the database file: the first
	// write fails after 1ms (slowOp), and no write follows it.
	var failed atomic.Int64
	vfs.SetFault(func(path string, op vfs.Op) int {
		if op == vfs.OpWrite && strings.HasSuffix(path, ".db") && failed.Add(1) == 1 {
			time.Sleep(time.Millisecond)
			return vfs.IOErrWrite
		}
		return vfs.OK
	})
	t.Cleanup(func() { vfs.SetFault(nil) })
	for i := 0; failed.Load() == 0; i++ {
		if i == 40 {
			t.Fatal("no checkpoint in 40 writes of a page each, wal_autocheckpoint 10")
		}
		mExec(t, db, `INSERT INTO t VALUES (randomblob(3000))`)
	}
	vfs.SetFault(nil)
	if n := l.walCheckpoints.Load() - ok0; n != 0 {
		t.Fatalf("%d checkpoints ran before the one that failed", n)
	}
	f := fileReport(t, path)
	if d := f.WAL.Checkpoints - f0.WAL.Checkpoints; d != 1 {
		t.Errorf("%d checkpoints, the driver ran one that failed", d)
	}
	if d := f.WAL.CheckpointTime - f0.WAL.CheckpointTime; d < time.Millisecond {
		t.Errorf("checkpoint time %v of one that failed after 1ms", d)
	}
}

// The checkpoint the driver runs again after another process wrote counts
// as the automatic one, with its time: the writers waited for it the same.
func TestStatsCheckpointAgain(t *testing.T) {
	path := mPath(t)
	db := mOpen(t, "file:"+path+"?_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=wal_autocheckpoint(50)")
	db.SetMaxOpenConns(1)
	walTable(t, db)
	l := walLock(t, db)
	mExec(t, db, `UPDATE t SET v = randomblob(1000) WHERE k = 0`)
	f0 := fileReport(t, path)
	// The checkpoint writes the database file: the first write takes 1ms
	// more, so that its time shows where the clock moves in steps.
	var slowed atomic.Int64
	vfs.SetFault(func(path string, op vfs.Op) int {
		if op == vfs.OpWrite && strings.HasSuffix(path, ".db") && slowed.Add(1) == 1 {
			time.Sleep(time.Millisecond)
		}
		return vfs.OK
	})
	t.Cleanup(func() { vfs.SetFault(nil) })
	sc, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := sc.Raw(func(dc any) error { dc.(*conn).checkpointAgain(l); return nil }); err != nil {
		t.Fatal(err)
	}
	sc.Close()
	vfs.SetFault(nil)
	if slowed.Load() == 0 {
		t.Fatal("the checkpoint wrote nothing to the database file")
	}
	f := fileReport(t, path)
	if d := f.WAL.Checkpoints - f0.WAL.Checkpoints; d != 1 {
		t.Errorf("%d checkpoints, the driver ran one again", d)
	}
	if d := f.WAL.CheckpointTime - f0.WAL.CheckpointTime; d < time.Millisecond {
		t.Errorf("checkpoint time %v of one that took over 1ms", d)
	}
}

// The WAL is reckoned in the page size of the file: not in the default a
// connection that does not write saw as it opened the new file first, and
// also when no connection set the journal mode, as with a DSN that keeps
// the mode of the file.
func TestStatsPageSize(t *testing.T) {
	t.Run("new file", func(t *testing.T) {
		path := mPath(t)
		if err := mOpen(t, path+"?_pragma=query_only(1)").Ping(); err != nil {
			t.Fatal(err)
		}
		db := mOpen(t, path+"?_pragma=page_size(8192)")
		mExec(t, db, `CREATE TABLE t (x)`)
		mExec(t, db, `INSERT INTO t VALUES (1)`)
		var page int64
		if err := db.QueryRow(`PRAGMA page_size`).Scan(&page); err != nil || page != 8192 {
			t.Fatalf("page size %d, %v", page, err)
		}
		if n := fileReport(t, path).WAL.SizeBytes; n <= 0 || n%(8192+24) != 0 {
			t.Errorf("the WAL is %d bytes, want frames of 8192+24 bytes", n)
		}
	})
	for _, dsn := range []string{"?_pragma=journal_mode", "?_pragma=temp.journal_mode(memory)"} {
		t.Run(dsn, func(t *testing.T) {
			path := mPath(t)
			db := mOpen(t, path)
			mExec(t, db, `CREATE TABLE t (x)`)
			db.Close()
			db = mOpen(t, path+dsn)
			mExec(t, db, `INSERT INTO t VALUES (1)`)
			if n := fileReport(t, path).WAL.SizeBytes; n <= 0 || n%(4096+24) != 0 {
				t.Errorf("the WAL is %d bytes, want frames of 4096+24 bytes", n)
			}
		})
	}
}

// A merged write waits until a batch takes it, not until the batch ends.
func TestStatsMergedWaitEnds(t *testing.T) {
	const slow = `INSERT INTO t SELECT count(*) FROM (WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM r WHERE i < ?) SELECT i FROM r)`
	const rows = 3000000
	path := mPath(t)
	db := mOpen(t, path)
	db.SetMaxOpenConns(4)
	mExec(t, db, `CREATE TABLE t (x)`)
	start := time.Now()
	mExec(t, db, slow, rows)
	run := time.Since(start)
	w0 := fileReport(t, path).Writes

	release := holdWrites(t, db)
	errs := make(chan error, 2)
	go func() {
		_, err := db.Exec(`INSERT INTO t VALUES (1)`)
		errs <- err
	}()
	go func() {
		_, err := db.Exec(slow, rows)
		errs <- err
	}()
	release(2)
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	w := fileReport(t, path).Writes
	if d := w.Merged - w0.Merged; d != 2 {
		t.Fatalf("%d merged, want 2", d)
	}
	if d := w.LockWaitTime - w0.LockWaitTime; d >= run {
		t.Errorf("the two writes waited %v in all, and the slow one runs for %v: a wait went on while the batch ran", d, run)
	}
}

// A request handed the lock leads the batch of the others: one commit.
func TestStatsLead(t *testing.T) {
	path := mPath(t)
	holder := mOpen(t, "file:"+path+"?_pragma=busy_timeout(5001)") // another key: its release runs no batch
	db := mOpen(t, path)
	const n = 4
	db.SetMaxOpenConns(n + 1)
	mExec(t, db, `CREATE TABLE t (x)`)
	w0 := fileReport(t, path).Writes
	release := holdWrites(t, holder)
	errs := make(chan error, n)
	for i := range n {
		go func() {
			_, err := db.Exec(`INSERT INTO t VALUES (?)`, i)
			errs <- err
		}()
	}
	release(n)
	for range n {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	w := fileReport(t, path).Writes
	if d := w.Commits - w0.Commits; d != 1 {
		t.Errorf("%d commits, want the one of the batch", d)
	}
	if d := w.Merged - w0.Merged; d != n {
		t.Errorf("%d merged, want %d: the one that led ran in the batch too", d, n)
	}
}

// A call whose context ends returns the error of the context, which is not
// an error of SQLite: it is not counted.
func TestStatsCanceled(t *testing.T) {
	const long = `SELECT count(*) FROM (WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM r WHERE i < 1000000000) SELECT i FROM r)`
	path := mPath(t)
	db := mOpen(t, path)
	mExec(t, db, `CREATE TABLE t (x)`)
	e0 := fileReport(t, path).Errors
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := db.ExecContext(ctx, long); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Exec: %v, want the end of the context", err)
	}
	ctx, cancel = context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	rows, err := db.QueryContext(ctx, long)
	if err == nil {
		for rows.Next() {
		}
		err = rows.Err()
		rows.Close()
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Query: %v, want the end of the context", err)
	}
	e := fileReport(t, path).Errors
	if e.Other != e0.Other || len(e.OtherCodes) != len(e0.OtherCodes) {
		t.Errorf("errors %+v, was %+v", e, e0)
	}
}

// Once the driver started the WAL over past _wal_limit, the WAL is 0 bytes
// long until the next write, and the checkpoint that did it is counted.
func TestStatsWALRestart(t *testing.T) {
	path := mPath(t)
	db := mOpen(t, "file:"+path+"?_pragma=wal_autocheckpoint(0)&_wal_limit=200000")
	mExec(t, db, `CREATE TABLE t (x)`)
	l := walLock(t, db)
	f0 := fileReport(t, path)
	for i := 0; l.walRestarts.Load() == 0; i++ {
		if i == 100 {
			t.Fatal("the WAL never started over")
		}
		mExec(t, db, `INSERT INTO t VALUES (randomblob(20000))`)
	}
	f := fileReport(t, path)
	if f.WAL.SizeBytes != 0 {
		t.Errorf("the WAL is %d bytes once it started over", f.WAL.SizeBytes)
	}
	if d := f.WAL.Checkpoints - f0.WAL.Checkpoints; d != l.walTries.Load() {
		t.Errorf("%d checkpoints, the driver tried %d times to start the WAL over", d, l.walTries.Load())
	}
}
