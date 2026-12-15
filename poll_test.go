// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package sqlite

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/queuehook"
)

// pollerOf is the poller of the file at path, nil for none.
func pollerOf(t *testing.T, path string) *poller {
	t.Helper()
	file, err := fileOf(path)
	if err != nil {
		t.Fatal(err)
	}
	writeLocks.Lock()
	defer writeLocks.Unlock()
	if l := findWriteLock(file); l != nil {
		return l.poll
	}
	return nil
}

// waitReads waits until p read n times, and fails the test after 5 seconds.
func waitReads(t *testing.T, p *poller, n int64) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); p.reads.Load() < n; {
		if time.Now().After(deadline) {
			t.Fatalf("the poller read %d times in 5s, want %d", p.reads.Load(), n)
		}
		time.Sleep(time.Millisecond)
	}
}

// waitStopped waits until p runs no timer, and fails the test after 5
// seconds.
func waitStopped(t *testing.T, p *poller) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; {
		p.mu.Lock()
		running := p.running
		p.mu.Unlock()
		if !running {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the poller still runs its timer 5s after no one watches")
		}
		time.Sleep(time.Millisecond)
	}
}

// watched gives the signal of the file at path, which the test watches
// until it ends, and its poller, once it has read past the read that fires
// as it opens its connection.
func watched(t *testing.T, db *sql.DB, path string) (*queuehook.Signal, *poller) {
	t.Helper()
	s := signalOf(t, db)
	t.Cleanup(s.Watch())
	p := pollerOf(t, path)
	waitReads(t, p, 2)
	return s, p
}

// A pollRecord keeps what happened while a poller read (recordPoll): its
// reads, the stalls of the process and the calls on the files over 5ms.
type pollRecord struct {
	*record
	mu    sync.Mutex
	reads []pollRead
}

// pollRead is a read of a poller: when it began and ended, the number it
// read, its error and whether it fired the signal.
type pollRead struct {
	from, to time.Time
	v        int64
	err      error
	fire     bool
}

// recordPoll records the reads of p, each with the change counter in the
// header of the file at path as it ended, the stalls of the process and the
// calls on the files of path over 5ms.
func recordPoll(t *testing.T, p *poller, path string) *pollRecord {
	t.Helper()
	r := &pollRecord{record: &record{}}
	r.Beat(t)
	r.IO(t, filepath.Dir(path))
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	watch := func(from, to time.Time, v int64, err error, fire bool) {
		var b [4]byte
		counter := "unread"
		if _, rerr := f.ReadAt(b[:], 24); rerr == nil {
			counter = fmt.Sprint(binary.BigEndian.Uint32(b[:]))
		}
		r.Add(from, to, "read of the poller: data_version %d, error %v, fired %t, change counter in the header of the file %s", v, err, fire, counter)
		r.mu.Lock()
		r.reads = append(r.reads, pollRead{from, to, v, err, fire})
		r.mu.Unlock()
	}
	p.watch.Store(&watch)
	t.Cleanup(func() { p.watch.Store(nil) })
	return r
}

// insertFires has peer run insert, and fails the test, named what, unless
// the signal, whose ch the test took before, fires within 300ms of its end:
// after watch, when not nil, the test starts watching then. The poller sees
// the commit at its first read after it (TestPollFirstReadAfterCommit), and
// that read reads the file. While other programs write the disk hard, the
// system can hold one read of the file hundreds of milliseconds. So the
// 300ms may pass by the time reads of the files of this process that took
// over 5ms ran in it, and a signal later than that, or none in 5s, fails
// the test with what happened since began.
func (r *pollRecord) insertFires(t *testing.T, peer *peer, what, insert string, ch <-chan struct{}, began time.Time, watch func()) {
	t.Helper()
	start := time.Now()
	out := peer.do(insert)
	done := time.Now()
	r.Add(start, done, "%s", what)
	if out != "" {
		t.Fatalf("%s: %s", what, out)
	}
	if watch != nil {
		watch()
	}
	if !fired(ch, 5*time.Second) {
		r.Pauses(began)
		t.Fatalf("%s: no signal within 5s. What happened from 300ms before it:\n%s", what, r.During(start.Add(-300*time.Millisecond), time.Now()))
	}
	took := time.Since(done)
	if io := r.IODuring(done, done.Add(took)); took-io > 300*time.Millisecond {
		r.Pauses(began)
		t.Fatalf("%s: the signal fired %v after it. Reads of the files of this process over 5ms ran for %v of that time. What happened from 300ms before it:\n%s", what, took, io, r.During(start.Add(-300*time.Millisecond), done.Add(took)))
	}
}

// last is the number the last read that did not fail read.
func (r *pollRecord) last(t *testing.T) int64 {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := len(r.reads) - 1; i >= 0; i-- {
		if r.reads[i].err == nil {
			return r.reads[i].v
		}
	}
	t.Fatal("no read of the poller that did not fail")
	return 0
}

// seen fails the test unless the poller saw a commit of another process,
// sent at sent and done at done, no later than at the first read that
// began after done, and not before sent: every read from since that ended
// before sent read old or failed, and one that began no later than that
// first read read another number and fired the signal.
func (r *pollRecord) seen(t *testing.T, since, sent, done time.Time, old int64) {
	t.Helper()
	var first pollRead
	for deadline := time.Now().Add(5 * time.Second); ; {
		r.mu.Lock()
		i := slices.IndexFunc(r.reads, func(e pollRead) bool { return e.from.After(done) })
		if i >= 0 {
			first = r.reads[i]
		}
		r.mu.Unlock()
		if i >= 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no read of the poller began in the 5s after the commit. What happened:\n%s", r.During(sent, time.Now()))
		}
		time.Sleep(time.Millisecond)
	}
	r.mu.Lock()
	reads := slices.Clone(r.reads)
	r.mu.Unlock()
	for _, e := range reads {
		if e.from.After(since) && e.to.Before(sent) && e.err == nil && e.v != old {
			t.Fatalf("a read before the commit read %d, want %d. What happened:\n%s", e.v, old, r.During(e.from, first.to))
		}
	}
	for _, e := range reads {
		if !e.from.After(first.from) && !e.to.Before(sent) && e.err == nil && e.v != old && e.fire {
			return
		}
	}
	t.Fatalf("the first read of the poller that began after the commit did not see it: none from the commit on to it read another number than %d and fired the signal. What happened:\n%s", old, r.During(sent.Add(-3*pollEvery), first.to))
}

// The journal modes a poller is tested in: WAL, and a rollback journal,
// where SQLite reads the change of the file from its header.
var pollModes = []struct{ name, dsn string }{
	{"wal", ""},
	{"rollback journal", asSQLite},
}

// While someone watches the signal of a file, a commit of another process
// fires it within 300ms: the driver's, and the sqlite3 shell's. What it
// committed can be read once it fired. No read that finds nothing new
// fires it. The 300ms may pass by the time slow reads of the files took
// (insertFires).
func TestPollOtherProcess(t *testing.T) {
	for _, m := range pollModes {
		for _, kind := range peerKinds() {
			t.Run(m.name+", "+kind, func(t *testing.T) {
				path := mPath(t)
				db := mOpen(t, path+m.dsn)
				mExec(t, db, `CREATE TABLE t (x)`)
				peer := startPeer(t, kind, path)
				if kind == "sqlite3" {
					peer.up()
				}
				s, p := watched(t, db, path)
				rec := recordPoll(t, p, path)
				began := time.Now()
				for i := range 5 {
					// A read that met the lock of the commit before fired, and
					// the next one that found the commit fired again: two reads
					// later both are past.
					waitReads(t, p, p.reads.Load()+2)
					_, ch := s.Wait()
					if fired(ch, 3*pollEvery) {
						t.Fatal("fired with no commit")
					}
					rec.insertFires(t, peer, fmt.Sprintf("insert %d of the other process", i), fmt.Sprintf(`INSERT INTO t VALUES (%d)`, i), ch, began, nil)
					if n := mCount(t, db, `SELECT count(*) FROM t`); n != i+1 {
						t.Fatalf("%d rows once the signal fired, want %d", n, i+1)
					}
				}
			})
		}
	}
}

// The first read that begins after another process committed sees the
// commit, and fires the signal, whatever the reads before it met: the
// write transaction of the other process open, which no read sees, and in
// a rollback journal mode its EXCLUSIVE lock, which a read meets as
// SQLITE_BUSY.
func TestPollFirstReadAfterCommit(t *testing.T) {
	for _, m := range pollModes {
		for _, kind := range peerKinds() {
			t.Run(m.name+", "+kind, func(t *testing.T) {
				path := mPath(t)
				db := mOpen(t, path+m.dsn)
				mExec(t, db, `CREATE TABLE t (x)`)
				peer := startPeer(t, kind, path)
				if kind == "sqlite3" {
					peer.up()
				}
				_, p := watched(t, db, path)
				rec := recordPoll(t, p, path)
				for _, begin := range []string{"BEGIN IMMEDIATE", "BEGIN EXCLUSIVE"} {
					waitReads(t, p, p.reads.Load()+2)
					old, since := rec.last(t), time.Now()
					peer.want(begin, "")
					peer.want(`INSERT INTO t VALUES (1)`, "")
					opened := time.Now()
					waitReads(t, p, p.reads.Load()+3)
					sent := time.Now()
					peer.want(`COMMIT`, "")
					done := time.Now()
					rec.seen(t, since, sent, done, old)
					if m.dsn == asSQLite && begin == "BEGIN EXCLUSIVE" {
						rec.mu.Lock()
						busy := slices.ContainsFunc(rec.reads, func(e pollRead) bool {
							return e.from.After(opened) && e.to.Before(sent) && errors.Is(e.err, errBusyRead)
						})
						rec.mu.Unlock()
						if !busy {
							t.Fatalf("no read met SQLITE_BUSY while the other process held the file EXCLUSIVE. What happened:\n%s", rec.During(opened, done))
						}
					}
				}
			})
		}
	}
}

// With no one watching, the poller reads nothing and runs no timer: before
// anyone watched, and once the last one stopped.
func TestPollNoReadsUnwatched(t *testing.T) {
	path := mPath(t)
	db := mOpen(t, path)
	mExec(t, db, `CREATE TABLE t (x)`)
	s := signalOf(t, db)
	p := pollerOf(t, path)
	peer := startPeer(t, "driver", path)
	peer.do(`INSERT INTO t VALUES (1)`)
	time.Sleep(3 * pollEvery)
	if n := p.reads.Load(); n != 0 {
		t.Fatalf("%d reads before anyone watched", n)
	}
	a, b := s.Watch(), s.Watch()
	waitReads(t, p, 2)
	a()
	a() // a second call does nothing
	n := p.reads.Load()
	waitReads(t, p, n+1)
	b()
	waitStopped(t, p)
	n = p.reads.Load()
	peer.do(`INSERT INTO t VALUES (2)`)
	time.Sleep(5 * pollEvery)
	if m := p.reads.Load(); m != n {
		t.Fatalf("%d reads with no one watching", m-n)
	}
	waitStopped(t, p)
}

// A commit made while no one watched fires the signal once someone does:
// while the poller stood still with its connection open, and before it had
// one. The 300ms may pass by the time slow reads of the files took
// (insertFires).
func TestPollMissesNothing(t *testing.T) {
	for _, m := range pollModes {
		t.Run(m.name+", stood still", func(t *testing.T) {
			path := mPath(t)
			db := mOpen(t, path+m.dsn)
			mExec(t, db, `CREATE TABLE t (x)`)
			s := signalOf(t, db)
			p := pollerOf(t, path)
			done := s.Watch()
			waitReads(t, p, 2)
			done()
			waitStopped(t, p)
			// Started again with no commit, it does not fire: the first read
			// compares with the last one.
			_, ch := s.Wait()
			done = s.Watch()
			if fired(ch, 3*pollEvery) {
				t.Fatal("fired as someone watched again, with no commit")
			}
			done()
			waitStopped(t, p)
			rec := recordPoll(t, p, path)
			began := time.Now()
			peer := startPeer(t, "driver", path)
			_, ch = s.Wait()
			rec.insertFires(t, peer, "a commit while no one watched, then someone does", `INSERT INTO t VALUES (1)`, ch, began, func() { t.Cleanup(s.Watch()) })
		})
		t.Run(m.name+", first read", func(t *testing.T) {
			path := mPath(t)
			db := mOpen(t, path+m.dsn)
			mExec(t, db, `CREATE TABLE t (x)`)
			s := signalOf(t, db)
			rec := recordPoll(t, pollerOf(t, path), path)
			began := time.Now()
			peer := startPeer(t, "driver", path)
			_, ch := s.Wait()
			rec.insertFires(t, peer, "a commit before the poller opened its connection, then someone watches", `INSERT INTO t VALUES (1)`, ch, began, func() { t.Cleanup(s.Watch()) })
		})
	}
}

// A checkpoint that starts the WAL over, as TRUNCATE does, fires the signal
// at most once, and a commit after it fires it again.
func TestPollTruncate(t *testing.T) {
	path := mPath(t)
	db := mOpen(t, path)
	mExec(t, db, `CREATE TABLE t (x)`)
	for i := range 100 {
		mExec(t, db, `INSERT INTO t VALUES (?)`, i)
	}
	s, _ := watched(t, db, path)
	for range 3 {
		before, _ := s.Wait()
		// The poller holds no snapshot that keeps the WAL from starting over.
		var busy, log, done int
		if err := db.QueryRow(`PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &log, &done); err != nil || busy != 0 || log != 0 {
			t.Fatalf("PRAGMA wal_checkpoint(TRUNCATE): busy %d, log %d, %v", busy, log, err)
		}
		time.Sleep(5 * pollEvery)
		after, _ := s.Wait()
		if after-before > 1 {
			t.Fatalf("a TRUNCATE checkpoint fired the signal %d times", after-before)
		}
		t.Logf("fired %d times", after-before)
	}
	peer := startPeer(t, "driver", path)
	_, ch := s.Wait()
	peer.do(`INSERT INTO t VALUES (1)`)
	if !fired(ch, 300*time.Millisecond) {
		t.Fatal("no signal for a commit after the checkpoints")
	}
}

// A read that finds the file locked fires the signal: something may have
// changed. In a rollback journal mode a process that holds the file
// EXCLUSIVE, before it commits, keeps every reader out.
func TestPollBusy(t *testing.T) {
	path := mPath(t)
	db := mOpen(t, path+asSQLite)
	mExec(t, db, `CREATE TABLE t (x)`)
	s, _ := watched(t, db, path)
	peer := startPeer(t, "driver", path)
	_, ch := s.Wait()
	if out := peer.do(`BEGIN EXCLUSIVE`); out != "" {
		t.Fatal(out)
	}
	if !fired(ch, 300*time.Millisecond) {
		t.Fatal("no signal while another process holds the file EXCLUSIVE")
	}
	peer.do(`COMMIT`)
}

// The connection of the poller closes before the last one of the program,
// which then checkpoints the WAL and deletes it as SQLite does. The poller
// opens it again for the next connection of the file. It runs no init of
// the program.
func TestPollClosesFirst(t *testing.T) {
	path := mPath(t)
	inits := 0
	c, err := NewConnector("file:"+filepath.ToSlash(path), WithInit(func(context.Context, InitConn) error {
		inits++
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(c)
	defer db.Close()
	db.SetMaxOpenConns(1)
	mExec(t, db, `CREATE TABLE t (x)`)
	s, p := watched(t, db, path)
	if inits != 1 {
		t.Fatalf("%d inits, want 1, of the connection of the program", inits)
	}
	db.SetMaxIdleConns(0) // its connection closes as it is given back
	mExec(t, db, `INSERT INTO t VALUES (1)`)
	if _, err := os.Stat(path + "-wal"); !os.IsNotExist(err) {
		t.Fatalf("the WAL once the last connection closed: %v", err)
	}
	// The next connection of the file has the poller of a new write lock,
	// which opens a connection of its own again.
	db.SetMaxIdleConns(1)
	mExec(t, db, `INSERT INTO t VALUES (2)`)
	if p2 := pollerOf(t, path); p2 == nil || p2 == p {
		t.Fatal("no new poller for the new write lock of the file")
	} else {
		p = p2
	}
	n := p.reads.Load()
	waitReads(t, p, n+2)
	_, ch := s.Wait()
	peer := startPeer(t, "driver", path)
	peer.do(`INSERT INTO t VALUES (3)`)
	if !fired(ch, 300*time.Millisecond) {
		t.Fatal("no signal after the connections of the file were all closed and opened again")
	}
	peer.stop() // it would keep the WAL
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path + "-wal"); !os.IsNotExist(err) {
		t.Fatalf("the WAL once the database closed: %v", err)
	}
}

// A database opened read-only (mode=ro) is watched as any other.
func TestPollReadOnly(t *testing.T) {
	path := mPath(t)
	w := mOpen(t, path)
	mExec(t, w, `CREATE TABLE t (x)`)
	w.Close()
	db := mOpen(t, "file:"+filepath.ToSlash(path)+"?mode=ro")
	mCount(t, db, `SELECT count(*) FROM t`)
	s, _ := watched(t, db, path)
	_, ch := s.Wait()
	peer := startPeer(t, "driver", path)
	peer.do(`INSERT INTO t VALUES (1)`)
	if !fired(ch, 300*time.Millisecond) {
		t.Fatal("a read-only database: no signal for a commit of another process")
	}
}

// A write that reaches the file as a database attached to another, which
// fires no signal as it ends, fires it within 300ms while someone watches.
func TestPollAttached(t *testing.T) {
	path := mPath(t)
	db := mOpen(t, path)
	mExec(t, db, `CREATE TABLE t (x)`)
	s, _ := watched(t, db, path)
	other := mOpen(t, filepath.Join(t.TempDir(), "o.db"))
	other.SetMaxOpenConns(1)
	mExec(t, other, `ATTACH ? AS f`, path)
	_, ch := s.Wait()
	mExec(t, other, `INSERT INTO f.t VALUES (1)`)
	if !fired(ch, 300*time.Millisecond) {
		t.Fatal("a write to the file attached to another database: no signal")
	}
}

// BenchmarkPollRead is one read of a poller that finds nothing new.
func BenchmarkPollRead(b *testing.B) {
	path := filepath.Join(b.TempDir(), "m.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE t (x)`); err != nil {
		b.Fatal(err)
	}
	c, err := db.Conn(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	var s *queuehook.Signal
	if err := c.Raw(func(dc any) (err error) {
		s, err = queuehook.Of(dc)
		return err
	}); err != nil {
		b.Fatal(err)
	}
	c.Close()
	file, err := fileOf(path)
	if err != nil {
		b.Fatal(err)
	}
	writeLocks.Lock()
	p := findWriteLock(file).poll
	writeLocks.Unlock()
	defer s.Watch()()
	for p.reads.Load() < 2 {
		time.Sleep(time.Millisecond)
	}
	for b.Loop() {
		p.read()
	}
}

// tellTicks sets t on s (queuehook.Signal.SetTicks), with before as its
// Before, and gives the first n ticks told, once told. It fails the test
// after 5 seconds.
func tellTicks(t *testing.T, s *queuehook.Signal, n int, before func(), watch func()) []queuehook.Tick {
	t.Helper()
	ch := make(chan queuehook.Tick, n)
	var sent atomic.Int32
	s.SetTicks(&queuehook.Ticks{Before: before, Done: func(k queuehook.Tick) {
		if sent.Add(1) <= int32(n) {
			ch <- k
		}
	}})
	defer s.SetTicks(nil)
	watch()
	var got []queuehook.Tick
	for len(got) < n {
		select {
		case k := <-ch:
			got = append(got, k)
		case <-time.After(5 * time.Second):
			t.Fatalf("%d ticks told in 5s, want %d", len(got), n)
		}
	}
	return got
}

// While a test watches the ticks of a poller (queuehook.Signal.SetTicks),
// each tick tells when its timer was due, when it ran and whether it fired
// the signal. The first fired: its read opened the connection. The others
// found nothing new. A tick that Before held 50ms ran that much late, and
// each tick is due pollEvery after the one before ran. Set while the timer
// runs, the first tick told does not know when it was due.
func TestPollTicks(t *testing.T) {
	path := mPath(t)
	db := mOpen(t, path)
	mExec(t, db, `CREATE TABLE t (x)`)
	s := signalOf(t, db)
	p := pollerOf(t, path)
	const held = 50 * time.Millisecond
	var n atomic.Int32
	var stop func()
	got := tellTicks(t, s, 5, func() {
		if n.Add(1) == 3 {
			time.Sleep(held)
		}
	}, func() { stop = s.Watch() })
	for i, k := range got {
		if k.Due.IsZero() || k.Ran.IsZero() {
			t.Fatalf("tick %d: %+v, want when it was due and when it ran", i, k)
		}
		if k.Fired != (i == 0) {
			t.Errorf("tick %d fired: %t, want only the first, whose read opened the connection", i, k.Fired)
		}
		if i > 0 && k.Due.Before(got[i-1].Ran.Add(pollEvery)) {
			t.Errorf("tick %d due %v after the one before ran, want %v at least", i, k.Due.Sub(got[i-1].Ran), pollEvery)
		}
	}
	if late := got[2].Ran.Sub(got[2].Due); late < held {
		t.Errorf("the tick held %v ran %v late", held, late)
	}
	stop()
	waitStopped(t, p)

	// The timer runs before the ticks are set.
	stop = s.Watch()
	defer stop()
	waitReads(t, p, p.reads.Load()+1)
	got = tellTicks(t, s, 2, nil, func() {})
	if !got[0].Due.IsZero() || got[1].Due.IsZero() {
		t.Fatalf("set while the timer ran, due: %v, then %v, want not known, then known", got[0].Due, got[1].Due)
	}
}
