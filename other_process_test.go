// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The tests of this file have another process write the database while
// this one writes from 64 goroutines with no pause. A writer that holds the
// write lock of its process and finds SQLite's held is kept out by the
// other process, and looks again each millisecond (busy.go).
//
// Both processes commit with synchronous=NORMAL, which syncs at checkpoints
// only: with FULL each commit waits for a sync, as long as the disk of the
// machine takes, and the waits measured here would be the disk's.
const normalSync = "_pragma=synchronous(normal)"

// writers are goroutines that insert a row into s each, again and again,
// until end.
type writers struct {
	stop    chan struct{}
	wg      sync.WaitGroup
	writes  atomic.Int64
	locked  atomic.Int64
	slowest atomic.Int64 // the longest call, in nanoseconds
	// slowFrom is when the longest call began, set with slowMu held.
	slowMu   sync.Mutex
	slowFrom time.Time
	failed   atomic.Value // the first error that is not "database is locked"
	// locks holds the calls that got database is locked, set with slowMu
	// held.
	locks []lockedCall
}

// A lockedCall is a call of writers that got database is locked.
type lockedCall struct {
	from, to time.Time
	// queued says it waited for the write lock of the process (errBusy),
	// not for SQLite's.
	queued bool
}

func startWriters(db *sql.DB, n int) *writers {
	w := &writers{stop: make(chan struct{})}
	for range n {
		w.wg.Add(1)
		go func() {
			defer w.wg.Done()
			for {
				select {
				case <-w.stop:
					return
				default:
				}
				start := time.Now()
				_, err := db.Exec(`INSERT INTO s VALUES (1)`)
				d := int64(time.Since(start))
				if d > w.slowest.Load() {
					w.slowMu.Lock()
					if d > w.slowest.Load() {
						w.slowest.Store(d)
						w.slowFrom = start
					}
					w.slowMu.Unlock()
				}
				var e *Error
				switch {
				case err == nil:
					w.writes.Add(1)
				case errors.As(err, &e) && e.Code() == BUSY:
					w.locked.Add(1)
					w.slowMu.Lock()
					w.locks = append(w.locks, lockedCall{start, start.Add(time.Duration(d)), errors.Is(err, errBusy)})
					w.slowMu.Unlock()
				default:
					w.failed.CompareAndSwap(nil, err)
					return
				}
			}
		}()
	}
	return w
}

// end stops the writers and fails the test when one got an error other
// than "database is locked".
func (w *writers) end(t *testing.T) {
	t.Helper()
	close(w.stop)
	w.wg.Wait()
	if err := w.failed.Load(); err != nil {
		t.Fatalf("a writer of this process: %v", err)
	}
}

// A short transaction of another process gets the write lock within a
// short wait while this process writes with no pause. Before, its BEGIN
// IMMEDIATE slept as SQLite does, up to 100 ms at a time, and mostly woke
// while a writer of this process held the lock again: it waited seconds,
// and sometimes its whole busy timeout.
//
// A wait may pass 500 ms by the time reads, writes and syncs of the files
// of this process that took over 5ms ran during it (record): a writer of
// this process holds SQLite's lock while the disk keeps it. A wait past
// that fails the test with what happened while it ran: the transactions of
// the other process, the waits of the connections of this one in the busy
// handler, the checkpoints of this process, the calls on the files over
// 5ms, the pauses of the collector, and the times the goroutines of this
// process did not run, with whether the system ran it then.
func TestOtherProcessGetsTheLock(t *testing.T) {
	path := mPath(t)
	db, err := Open("file:" + path + "?" + normalSync)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mExec(t, db, `CREATE TABLE s(x INTEGER)`)
	mExec(t, db, `CREATE TABLE c(x INTEGER)`)
	p := startPeerDSN(t, "driver", path, "file:"+path+"?"+normalSync)
	p.want(`SELECT count(*) FROM c`, "0")
	here := watchCheckpoints(fileReport(t, path).Path)
	defer here.stop()
	rec := &record{}
	rec.Beat(t)
	rec.IO(t, filepath.Dir(path))
	here.recordTo(rec)
	busy := recordBusy(t, db, 64, rec)

	w := startWriters(db, 64)
	time.Sleep(300 * time.Millisecond)
	began := time.Now()
	type wait struct{ from, to time.Time }
	var waits []wait
	for i := range 30 {
		start := time.Now()
		out := p.do(`BEGIN IMMEDIATE`)
		end := time.Now()
		rec.Add(start, end, "BEGIN IMMEDIATE %d of the other process", i)
		waits = append(waits, wait{start, end})
		if out != "" {
			t.Errorf("transaction %d of the other process: BEGIN IMMEDIATE: %s", i, out)
			continue
		}
		p.want(`INSERT INTO c VALUES (1)`, "")
		p.want(`COMMIT`, "")
		time.Sleep(20 * time.Millisecond)
	}
	w.end(t)
	busy.end()
	rec.Pauses(began)
	took := make([]time.Duration, len(waits))
	for i, e := range waits {
		took[i] = e.to.Sub(e.from)
	}
	slices.Sort(took)
	t.Logf("the other process waited %v at the median, %v at most, for the write lock. This process wrote %d rows, got database is locked %d times, and its longest write took %v",
		took[len(took)/2], took[len(took)-1], w.writes.Load(), w.locked.Load(), time.Duration(w.slowest.Load()))
	if n := w.locked.Load(); n > 0 {
		t.Errorf("this process got database is locked %d times", n)
	}
	for i, e := range waits {
		d := e.to.Sub(e.from)
		if io := rec.IODuring(e.from, e.to); d-io > 500*time.Millisecond {
			t.Errorf("transaction %d of the other process waited %v for the write lock, begun %v after the first. Reads, writes and syncs of the files of this process over 5ms ran for %v of that time. What happened while it waited:\n%s",
				i, d, e.from.Sub(began), io, rec.During(e.from, e.to))
			break
		}
	}
}

// The other way round: a command writes the database while the server
// writes at full speed, as a migration that fills a column does: steps of
// short transactions of 2000 rows each, one after the other for 250 ms,
// then a pause of 250 ms, for 3 s. Neither process gets database is locked,
// but from a disk too slow for the writes, and neither waits long. Before,
// whichever process got the lock kept it from one commit to the next: a
// writer of the other slept as SQLite does, up to 100 ms at a time, and
// mostly woke while the lock was held again, so it waited seconds or its
// whole busy timeout.
//
// A disk too slow for the writes is a case the docs give
// (docs/database-is-locked.md, When it can still come): a write of this
// process waits for the write lock of the process while the writer that
// holds it checkpoints, and gets database is locked once that took its
// busy timeout. The test lets such a write pass only when the record shows
// it: it waited its busy timeout for the lock of the process, and the files
// were in a read, write or sync that took over 5ms, a sync mostly, for all
// of that time less 200 ms at most.
//
// Two processes that both write with no pause for long are not what the
// driver is for (docs/database-is-locked.md): the WAL may then not start
// over and grow without end, and the waits with it.
//
// A write past its bound fails the test with what happened while it ran
// (record): the transactions of the other process, the waits of the
// connections of this one in the busy handler and what kept them out, the
// checkpoints of this process, the reads, writes and syncs of the files
// over 5ms, the pauses of the collector, and the times the goroutines of
// this process did not run, with whether the system ran it then. The other
// process sends the same of itself (startPeerRecorded), with the sleeps
// SQLite asked of it between tries to start a read of the WAL.
func TestOtherProcessMigratesInSteps(t *testing.T) {
	path := mPath(t)
	db, err := Open("file:" + path + "?" + normalSync)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mExec(t, db, `CREATE TABLE s(x INTEGER)`)
	var busyMS int64
	if err := db.QueryRow(`PRAGMA busy_timeout`).Scan(&busyMS); err != nil {
		t.Fatal(err)
	}
	timeout := time.Duration(busyMS) * time.Millisecond
	mExec(t, db, `CREATE TABLE c(x INTEGER)`)
	rec := &record{}
	p := startPeerRecorded(t, path, "file:"+path+"?"+normalSync, rec)
	p.want(`SELECT count(*) FROM c`, "0")
	p.want(peerCheckpoints, "0|0")
	here := watchCheckpoints(fileReport(t, path).Path)
	defer here.stop()
	disk := watchDisk(t, filepath.Dir(path))
	rec.Beat(t)
	rec.IO(t, filepath.Dir(path))
	here.recordTo(rec)
	busy := recordBusy(t, db, 64, rec)

	w := startWriters(db, 64)
	time.Sleep(300 * time.Millisecond)
	const step = `WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM r WHERE i < 2000) INSERT INTO c SELECT i FROM r`
	start := time.Now()
	var failed []string
	var slowest, slept time.Duration
	var slowFrom time.Time // when the slowest began
	n := 0
	for time.Since(start) < 3*time.Second {
		for begun := time.Now(); time.Since(begun) < 250*time.Millisecond; {
			s := time.Now()
			if out := p.do(step); out != "" {
				failed = append(failed, out)
			}
			e := time.Now()
			rec.AddRun(s, e, "transactions of the other process")
			if e.Sub(s) > slowest {
				slowest, slowFrom = e.Sub(s), s
			}
			n++
		}
		s := time.Now()
		time.Sleep(250 * time.Millisecond)
		e := time.Now()
		rec.Add(s, e, "the test slept 250ms, the other process wrote nothing")
		slept = max(slept, e.Sub(s))
	}
	took := time.Since(start)
	w.end(t)
	busy.end()
	rec.Pauses(start)
	var theirs checkpointCount
	if _, err := fmt.Sscanf(p.do(peerCheckpoints), "%d|%d", &theirs.n, &theirs.longest); err != nil {
		t.Fatalf("the checkpoints of the other process: %v", err)
	}
	p.endRecord()
	ours := here.now()
	stall := disk.stop()
	// A writer of this process waits for the one that holds the write
	// lock of the process to give it back, then writes, and gives the lock
	// back itself. Each of those two may run the automatic checkpoint and,
	// after a write of the other process, one more (checkpointAgain), and
	// a checkpoint syncs the database file, which on a slow disk can take
	// most of a second. A write of the other process, which has one
	// connection, waits for its own two: it gets in while this process
	// checkpoints. A disk that stops for a while stops a commit too, which
	// writes the WAL: twice the longest wait of the probe. 200 ms is for
	// the rest, on a busy machine, with a clock that moves in steps of up
	// to 15.6 ms on windows.
	longest := max(ours.longest, theirs.longest)
	theirLimit := 200*time.Millisecond + 2*longest + 2*stall
	ourLimit := 200*time.Millisecond + 4*longest + 2*stall
	t.Logf("the other process wrote %d transactions in %v, %d failed, its longest took %v (limit %v), and it ran %d checkpoints, the longest %v. This process wrote %d rows, got database is locked %d times, its longest write took %v (limit %v), and it ran %d checkpoints, the longest %v. The probe of the disk waited %v at most, and a sleep of 250ms of the test took %v at most",
		n, took, len(failed), slowest, theirLimit, theirs.n, theirs.longest, w.writes.Load(), w.locked.Load(), time.Duration(w.slowest.Load()), ourLimit, ours.n, ours.longest, stall, slept)
	if len(failed) > 0 {
		t.Errorf("the other process: %d of its writes failed, the first with %s", len(failed), failed[0])
	}
	if slowest > theirLimit {
		t.Errorf("a write of the other process took %v, begun %v after its steps began. What happened while it ran, from when it began:\n%s",
			slowest, slowFrom.Sub(start), rec.During(slowFrom, slowFrom.Add(slowest)))
	}
	// A write that got database is locked passes when it waited the busy
	// timeout for the write lock of the process, which the writer that
	// held it spent in reads, writes and syncs of the files that took over 5ms, for all of
	// that time less 200 ms at most: the disk kept it out, not the driver.
	var slowDisk []lockedCall
	for _, l := range w.locks {
		d := l.to.Sub(l.from)
		if l.queued && d >= timeout && d-rec.IODuring(l.from, l.to) <= 200*time.Millisecond {
			slowDisk = append(slowDisk, l)
			continue
		}
		t.Errorf("a write of this process got database is locked after %v, begun %v after the steps of the other process began. It waited for the write lock of the process: %v. Reads, writes and syncs of the files over 5ms ran for %v of that time. What happened while it waited:\n%s",
			d, l.from.Sub(start), l.queued, rec.IODuring(l.from, l.to), rec.During(l.from, l.to))
		break
	}
	if len(slowDisk) > 0 {
		l := slowDisk[0]
		t.Logf("%d writes of this process got database is locked from a disk too slow for the writes: they waited the busy timeout, %v, for the write lock of the process, and reads, writes and syncs of the files kept the writer that held it for all of that time less 200 ms at most. The first began %v after the steps of the other process began, and while it waited:\n%s",
			len(slowDisk), timeout, l.from.Sub(start), rec.During(l.from, l.to))
	}
	if d := time.Duration(w.slowest.Load()); d > ourLimit {
		t.Errorf("a write of this process took %v, begun %v after the steps of the other process began. What happened while it ran, from when it began:\n%s",
			d, w.slowFrom.Sub(start), rec.During(w.slowFrom, w.slowFrom.Add(d)))
	}
}

// A short transaction of another process gets the write lock within a short
// wait while this process writes with no pause, also when the other process
// is slow to start a read of the WAL. SQLite starts one by reading the
// header of the WAL index, taking a read slot and reading the header again,
// and tries again when a commit came in between: after a few tries it
// sleeps longer each time, up to a third of a second, and does not ask the
// busy handler. This process commits every few microseconds, and a try of a
// process that a busy machine holds that long between the two reads fails
// each time: the read starts only once a sleep happens to end while this
// process checkpoints. On the darwin/amd64 runner a write of the other
// process took 1.002s while this process checkpointed six times, as those
// sleeps add up to 0.998s after 42 of them. Here the other process sleeps
// 1ms before each lock of a read slot, as a machine that busy would hold
// it: before, a write of it took 0.6s to 5.4s, in 5 runs of 5 on an Apple
// M4. Now a writer that SQLite sends to sleep there tries for the write lock
// of the WAL each millisecond, as it does for the lock of a write, and the
// read starts once it has it.
//
// A write past its bound fails the test with what happened while it ran in
// both processes (record, startPeerRecorded).
func TestOtherProcessSlowToStartARead(t *testing.T) {
	path := mPath(t)
	db, err := Open("file:" + path + "?" + normalSync)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mExec(t, db, `CREATE TABLE s(x INTEGER)`)
	mExec(t, db, `CREATE TABLE c(x INTEGER)`)
	rec := &record{}
	p := startPeerRecorded(t, path, "file:"+path+"?"+normalSync, rec, peerShmDelayEnv+"=1ms")
	p.want(`SELECT count(*) FROM c`, "0")
	p.want(peerCheckpoints, "0|0")
	here := watchCheckpoints(fileReport(t, path).Path)
	defer here.stop()
	disk := watchDisk(t, filepath.Dir(path))
	rec.Beat(t)
	rec.IO(t, filepath.Dir(path))
	here.recordTo(rec)
	busy := recordBusy(t, db, 64, rec)

	w := startWriters(db, 64)
	time.Sleep(300 * time.Millisecond)
	start := time.Now()
	type write struct{ from, to time.Time }
	var writes []write
	for i := range 30 {
		s := time.Now()
		out := p.do(`INSERT INTO c VALUES (1)`)
		e := time.Now()
		rec.Add(s, e, "write %d of the other process", i)
		writes = append(writes, write{s, e})
		if out != "" {
			t.Errorf("write %d of the other process: %s", i, out)
		}
		time.Sleep(20 * time.Millisecond)
	}
	w.end(t)
	busy.end()
	rec.Pauses(start)
	var theirs checkpointCount
	if _, err := fmt.Sscanf(p.do(peerCheckpoints), "%d|%d", &theirs.n, &theirs.longest); err != nil {
		t.Fatalf("the checkpoints of the other process: %v", err)
	}
	p.endRecord()
	ours := here.now()
	stall := disk.stop()
	// As in TestOtherProcessMigratesInSteps: the write gets in while this
	// process checkpoints, or between two of its commits.
	limit := 200*time.Millisecond + 2*max(ours.longest, theirs.longest) + 2*stall
	slowest := 0
	for i, e := range writes {
		if e.to.Sub(e.from) > writes[slowest].to.Sub(writes[slowest].from) {
			slowest = i
		}
	}
	e := writes[slowest]
	t.Logf("the longest write of the other process took %v (limit %v). This process wrote %d rows, got database is locked %d times, and ran %d checkpoints, the longest %v. The other process ran %d, the longest %v. The probe of the disk waited %v at most",
		e.to.Sub(e.from), limit, w.writes.Load(), w.locked.Load(), ours.n, ours.longest, theirs.n, theirs.longest, stall)
	if n := w.locked.Load(); n > 0 {
		t.Errorf("this process got database is locked %d times", n)
	}
	if d := e.to.Sub(e.from); d > limit {
		t.Errorf("write %d of the other process took %v, begun %v after the first. What happened while it ran:\n%s",
			slowest, d, e.from.Sub(start), rec.During(e.from, e.to))
	}
}

// A diskWatch writes 4 KiB to a file of its own and syncs it, every 10 ms,
// and keeps the longest that took: how long the disk, and not the driver,
// kept a write waiting. CI does the same beside the tests on windows.
type diskWatch struct {
	longest  time.Duration
	once     sync.Once
	done     chan struct{}
	finished chan struct{}
}

// watchDisk starts a diskWatch on a file in dir, until stop.
func watchDisk(t *testing.T, dir string) *diskWatch {
	t.Helper()
	f, err := os.Create(filepath.Join(dir, "probe"))
	if err != nil {
		t.Fatal(err)
	}
	d := &diskWatch{done: make(chan struct{}), finished: make(chan struct{})}
	go func() {
		defer close(d.finished)
		defer f.Close()
		buf := make([]byte, 4096)
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-d.done:
				return
			case <-tick.C:
			}
			start := time.Now()
			if _, err := f.WriteAt(buf, 0); err != nil {
				t.Errorf("probe: %v", err)
				return
			}
			if err := f.Sync(); err != nil {
				t.Errorf("probe: %v", err)
				return
			}
			d.longest = max(d.longest, time.Since(start))
		}
	}()
	t.Cleanup(func() { d.stop() })
	return d
}

// stop ends d once the write it may be doing ends, and gives the longest.
func (d *diskWatch) stop() time.Duration {
	d.once.Do(func() { close(d.done) })
	<-d.finished
	return d.longest
}

// checkpointCount is how many checkpoints a checkpointWatch saw, and the
// longest.
type checkpointCount struct {
	n       int64
	longest time.Duration
}

// A checkpointWatch keeps the longest checkpoint the driver runs in its
// process on a file, as Stats counts them. It reads Stats each millisecond,
// and as now is called: the time added in between is that of the
// checkpoints that ended in between, which ran one after the other, as each
// holds the write lock of the file. So what it keeps is never shorter than
// the longest checkpoint, and longer only by those that ended in the same
// millisecond.
type checkpointWatch struct {
	path string
	mu   sync.Mutex
	n    int64         // the checkpoints Stats counted at the last read
	d    time.Duration // and their time
	seen checkpointCount
	done chan struct{}
	// rec, when not nil, is told of the checkpoints that ended since the
	// last read, with their time ending at the read (recordTo).
	rec *record
}

// watchCheckpoints watches the checkpoints of the file Stats names path,
// of every file with "", until stop.
func watchCheckpoints(path string) *checkpointWatch {
	w := &checkpointWatch{path: path, done: make(chan struct{})}
	w.n, w.d = w.totals()
	go func() {
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-w.done:
				return
			case <-tick.C:
			}
			w.now()
		}
	}()
	return w
}

// totals is what Stats counts of the checkpoints of the file of w now.
func (w *checkpointWatch) totals() (n int64, d time.Duration) {
	for _, f := range Stats().Files {
		if w.path == "" || f.Path == w.path {
			n += f.WAL.Checkpoints
			d += f.WAL.CheckpointTime
		}
	}
	return n, d
}

// now reads Stats and gives what w has seen so far, with the checkpoints
// that ended since the last tick.
func (w *checkpointWatch) now() checkpointCount {
	w.mu.Lock()
	defer w.mu.Unlock()
	n, d := w.totals()
	if n > w.n {
		w.seen.n += n - w.n
		w.seen.longest = max(w.seen.longest, d-w.d)
		if w.rec != nil {
			at := time.Now()
			w.rec.Add(at.Add(-(d - w.d)), at, "%d checkpoint(s) of this process, ended by then", n-w.n)
		}
	}
	w.n, w.d = n, d
	return w.seen
}

func (w *checkpointWatch) stop() { close(w.done) }

// recordTo has w tell rec of the checkpoints it sees from now on.
func (w *checkpointWatch) recordTo(rec *record) {
	w.mu.Lock()
	w.rec = rec
	w.mu.Unlock()
}

// A writer kept out by another process gives up once its busy timeout has
// passed on the clock, however often it looks: the time of its sleeps and
// of its tries in between counts. With a rollback journal the other process
// holds SQLite's PENDING lock here, and on windows each try for SHARED then
// sleeps 2 ms. This test guards how the wait is counted, not the polls: a
// writer that slept as SQLite does would also give up after 1 s (the
// other tests of this file and TestBusyWaitOtherProcess guard the polls).
func TestBusyTimeoutWithShortPolls(t *testing.T) {
	for _, tc := range []struct{ name, journal, begin string }{
		{"WAL", "WAL", "BEGIN IMMEDIATE"},
		{"rollback journal", "delete", "BEGIN EXCLUSIVE"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := mPath(t)
			db := mOpen(t, "file:"+path+"?_pragma=busy_timeout(1000)&_pragma=journal_mode("+tc.journal+")")
			mExec(t, db, `CREATE TABLE s(x INTEGER)`)
			p := startPeer(t, "driver", path)
			p.want(tc.begin, "")
			start := time.Now()
			_, err := db.Exec(`INSERT INTO s VALUES (1)`)
			d := time.Since(start)
			p.want(`ROLLBACK`, "")
			var e *Error
			if !errors.As(err, &e) || e.Code() != BUSY {
				t.Fatalf("after %v: %v, want database is locked", d, err)
			}
			// How long a timer of 1 ms takes here: the sleeps of the wait above.
			var ticks []time.Duration
			for range 200 {
				s := time.Now()
				<-time.NewTimer(time.Millisecond).C
				ticks = append(ticks, time.Since(s))
			}
			slices.Sort(ticks)
			t.Logf("database is locked after %v with a busy timeout of 1 s. A timer of 1 ms took %v at the median, %v at the 90th percentile, %v at most",
				d, ticks[len(ticks)/2], ticks[len(ticks)*9/10], ticks[len(ticks)-1])
			if d < time.Second || d > 1100*time.Millisecond {
				t.Errorf("database is locked after %v, want 1s to 1.1s", d)
			}
		})
	}
}

// The connection that runs a batch of the queue holds the write lock of its
// process as a writer does, and looks again each millisecond while another
// process holds SQLite's (leading). Here the batch comes after a write that
// gave up, and begins while the other process still holds the lock.
func TestBatchPollsOtherProcess(t *testing.T) {
	path := mPath(t)
	db := mOpen(t, "file:"+path+"?"+normalSync)
	mExec(t, db, `CREATE TABLE s(x INTEGER)`)
	l := walLock(t, db)
	ctx := context.Background()
	w, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	var batchPolls atomic.Int64
	w.Raw(func(dc any) error {
		c := dc.(*conn)
		c.c.SetBusy(func(sleep time.Duration, late bool, interrupted <-chan struct{}) (bool, bool) {
			writing := c.writing
			again, polled := c.busyWait(sleep, late, interrupted)
			if polled && !writing {
				batchPolls.Add(1)
			}
			return again, polled
		}, c.noteLock)
		return nil
	})
	p := startPeer(t, "driver", path)
	p.want(`BEGIN IMMEDIATE`, "")
	gaveUp := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
		defer cancel()
		_, err := w.ExecContext(ctx, `INSERT INTO s VALUES (1)`)
		gaveUp <- err
	}()
	// Two writes join the queue while that write waits.
	for start := time.Now(); !l.otherWrote.Load(); time.Sleep(time.Millisecond) {
		if time.Since(start) > 5*time.Second {
			t.Fatal("the write was not kept out by the other process")
		}
	}
	queued := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := db.Exec(`INSERT INTO s VALUES (2)`)
			queued <- err
		}()
	}
	for waiting() < 2 {
		if len(gaveUp) > 0 {
			t.Fatal("the write gave up before two writes joined the queue")
		}
		time.Sleep(time.Millisecond)
	}
	for start := time.Now(); batchPolls.Load() == 0; time.Sleep(time.Millisecond) {
		if time.Since(start) > 5*time.Second {
			p.want(`COMMIT`, "")
			t.Fatal("the batch did not look again each millisecond while the other process held the lock")
		}
	}
	p.want(`COMMIT`, "")
	if err := <-gaveUp; !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("the write that gave up: %v, want the deadline", err)
	}
	for range 2 {
		if err := <-queued; err != nil {
			t.Errorf("a write of the batch: %v", err)
		}
	}
}
