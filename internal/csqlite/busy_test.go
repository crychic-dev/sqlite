// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package csqlite

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// busyRow calls host_busy as SQLite calls its busy handler while a lock
// stays taken, with try between two calls, until it gives up, and says how
// long that took and how many calls it made.
func busyRow(c *Conn, timeout int, try time.Duration) (took time.Duration, calls int) {
	start := time.Now()
	for host_busy(c.sp, uintptr(timeout), uintptr(calls)) != 0 {
		calls++
		time.Sleep(try)
	}
	return time.Since(start), calls + 1
}

// A wait that looks again each millisecond, as for another process, gives
// up once its busy timeout has passed on the clock. Each try between two
// sleeps counts: on windows a try for SQLite's SHARED lock sleeps 2 ms
// while another process commits, and with every core busy a goroutine back
// from a lock call can wait for one. Those uncounted, a busy timeout of 5 s
// lasted about three times as long.
func TestBusyPollsCountTheClock(t *testing.T) {
	c := open(t, ":memory:")
	c.SetBusy(func(sleep time.Duration, late bool, interrupted <-chan struct{}, _ func() bool) (bool, bool) {
		time.Sleep(min(sleep, time.Millisecond))
		return true, true
	}, nil)
	took, calls := busyRow(c, 200, 2*time.Millisecond)
	t.Logf("gave up after %v and %d calls", took, calls)
	if took < 200*time.Millisecond || took > 260*time.Millisecond {
		t.Errorf("a busy timeout of 200 ms ran out after %v", took)
	}
}

// A wait for a connection of the process counts the sleeps it asked for, as
// SQLite's own handler does, not the time they took: a goroutine woken late
// on a busy machine does not give up after fewer tries than SQLite would.
func TestBusyWaitsCountTheSleeps(t *testing.T) {
	c := open(t, ":memory:")
	c.SetBusy(func(sleep time.Duration, late bool, interrupted <-chan struct{}, _ func() bool) (bool, bool) {
		time.Sleep(2 * sleep)
		return true, false
	}, nil)
	// SQLite's handler sleeps 1, 2, 5, 10, 15, 20 and 25 ms, then the 22
	// left of 100 ms, and gives up at the next call.
	took, calls := busyRow(c, 100, 0)
	t.Logf("gave up after %v and %d calls", took, calls)
	if calls != 9 {
		t.Errorf("gave up at call %d, after %v, want 9 as SQLite", calls, took)
	}
}

// A sleep SQLite asks between tries to start a read of the WAL goes to the
// sleep of the connection, which can reserve WAL_WRITE_LOCK of its database
// there in the step of a statement that writes main (writesMain, as
// Stmt.Step sets it), and only there. While it holds it no other connection
// writes, and SQLite takes it as its own as the connection writes. One
// SQLite does not take goes as the step returns (stepped).
func TestSleepReservesTheWriteLock(t *testing.T) {
	name := filepath.Join(t.TempDir(), "r.db")
	a, b := open(t, name), open(t, name)
	for _, q := range []string{`PRAGMA journal_mode=WAL`, `CREATE TABLE t(x)`} {
		if err := a.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Exec(`SELECT * FROM t`); err != nil { // b maps the index
		t.Fatal(err)
	}
	var asked time.Duration
	reserved, could := false, false
	a.SetSleep(func(d time.Duration, reserve func() bool) {
		asked, could = d, reserve != nil
		reserved = could && reserve()
	})
	host_sleep(a.sp, 39)
	if asked != 39*time.Microsecond || could {
		t.Fatalf("outside a write of main the sleep got %v and could reserve %v, want 39us and false", asked, could)
	}
	a.st.writesMain = true
	host_sleep(a.sp, 39)
	if asked != 39*time.Microsecond || !reserved {
		t.Fatalf("the sleep of the connection got %v and reserved %v, want 39us and true", asked, reserved)
	}
	if err := b.Exec(`INSERT INTO t VALUES (1)`); err == nil || err.(*Error).Code() != 5 {
		t.Fatalf("b wrote while a held the write lock: %v", err)
	}
	// a writes: SQLite takes the lock a reserved, and lets it go as it
	// commits.
	if err := a.Exec(`INSERT INTO t VALUES (1)`); err != nil {
		t.Fatal(err)
	}
	a.st.stepped() // SQLite took it: nothing to let go
	if err := b.Exec(`INSERT INTO t VALUES (2)`); err != nil {
		t.Fatalf("b after a committed: %v", err)
	}
	// A reservation SQLite does not take stays until the step ends.
	a.st.writesMain = true
	host_sleep(a.sp, 39)
	if !reserved {
		t.Fatal("the second sleep did not reserve")
	}
	if err := a.Exec(`SELECT * FROM t`); err != nil {
		t.Fatal(err)
	}
	if err := b.Exec(`INSERT INTO t VALUES (3)`); err == nil {
		t.Fatal("b wrote while a held the write lock it reserved")
	}
	a.st.stepped()
	if err := b.Exec(`INSERT INTO t VALUES (3)`); err != nil {
		t.Fatalf("b after the step ended: %v", err)
	}
	// With no sleep set, SQLite sleeps as asked and nothing is reserved.
	a.SetSleep(nil)
	a.st.writesMain = true
	host_sleep(a.sp, 39)
	a.st.stepped()
	if err := b.Exec(`INSERT INTO t VALUES (4)`); err != nil {
		t.Fatalf("b with no sleep set on a: %v", err)
	}
}

// With a database attached, the sleep reserves nothing: SQLite may be trying
// to start a read of the attached one, whose wal-index another process is
// still setting up, and the lock of main would then keep the other writers
// of main out for a read of another file.
func TestSleepWithAnAttachedDatabaseReservesNothing(t *testing.T) {
	dir := t.TempDir()
	name := filepath.Join(dir, "r.db")
	a, b := open(t, name), open(t, name)
	for _, q := range []string{`PRAGMA journal_mode=WAL`, `CREATE TABLE t(x)`, `SELECT * FROM t`} {
		if err := a.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Exec(`ATTACH '` + filepath.Join(dir, "other.db") + `' AS other`); err != nil {
		t.Fatal(err)
	}
	if err := a.Exec(`CREATE TABLE other.u(x)`); err != nil {
		t.Fatal(err)
	}
	reserved := false
	a.SetSleep(func(d time.Duration, reserve func() bool) { reserved = reserve() })
	a.st.writesMain = true
	host_sleep(a.sp, 39)
	a.st.stepped()
	if reserved {
		t.Fatal("the sleep reserved the write lock of main with a database attached")
	}
	if err := b.Exec(`INSERT INTO t VALUES (1)`); err != nil {
		t.Fatalf("b: %v", err)
	}
}

// beginsWrite finds BEGIN IMMEDIATE and EXCLUSIVE in any case, with white
// space and comments around the keywords, and nothing else.
func TestBeginsWrite(t *testing.T) {
	for sql, want := range map[string]bool{
		"BEGIN IMMEDIATE":                          true,
		"begin exclusive transaction":              true,
		" -- a\n\t/* b */Begin/**/Immediate;":      true,
		"BEGIN EXCLUSIVE; SELECT 1":                true,
		"BEGIN":                                    false,
		"BEGIN DEFERRED":                           false,
		"BEGIN TRANSACTION immediate":              false,
		"BEGINIMMEDIATE":                           false,
		"BEGIN IMMEDIATELY":                        false,
		"SELECT 'BEGIN IMMEDIATE'":                 false,
		"/* BEGIN IMMEDIATE":                       false,
		"INSERT INTO t VALUES ('BEGIN EXCLUSIVE')": false,
		"": false,
	} {
		if got := beginsWrite(sql); got != want {
			t.Errorf("beginsWrite(%q) = %v, want %v", sql, got, want)
		}
	}
}

// The busy wait of a step that writes main gets the reserve the sleep gets
// (SleepFunc), and only there. A lock it reserved that SQLite did not take
// goes before the next wait, and that wait gets no reserve: the try that
// held the lock failed on another, so the lock was not what kept it out.
// The wait after that gets one again.
func TestBusyReservesTheWriteLock(t *testing.T) {
	name := filepath.Join(t.TempDir(), "r.db")
	a, b := open(t, name), open(t, name)
	for _, q := range []string{`PRAGMA journal_mode=WAL`, `CREATE TABLE t(x)`} {
		if err := a.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Exec(`SELECT * FROM t`); err != nil { // b maps the index
		t.Fatal(err)
	}
	var could, reserved bool
	a.SetBusy(func(sleep time.Duration, late bool, interrupted <-chan struct{}, reserve func() bool) (bool, bool) {
		could = reserve != nil
		reserved = could && reserve()
		return true, true
	}, nil)
	host_busy(a.sp, 5000, 0)
	if could {
		t.Fatal("outside a write of main the busy wait could reserve")
	}
	a.st.writesMain = true
	host_busy(a.sp, 5000, 0)
	if !reserved {
		t.Fatalf("in a write of main the busy wait could reserve %v and reserved %v", could, reserved)
	}
	if err := b.Exec(`INSERT INTO t VALUES (1)`); err == nil || err.(*Error).Code() != 5 {
		t.Fatalf("b wrote while a held the write lock: %v", err)
	}
	host_busy(a.sp, 5000, 1)
	if could {
		t.Fatal("the wait after a try that held the lock could reserve")
	}
	if err := b.Exec(`INSERT INTO t VALUES (2)`); err != nil {
		t.Fatalf("b after a let the lock go: %v", err)
	}
	host_busy(a.sp, 5000, 2)
	if !reserved {
		t.Fatalf("the wait after that could reserve %v and reserved %v", could, reserved)
	}
	a.st.stepped()
	if err := b.Exec(`INSERT INTO t VALUES (3)`); err != nil {
		t.Fatalf("b after the step ended: %v", err)
	}
}

// The busy wait gets no reserve where it could never take the lock: in a
// rollback journal, which has no wal-index, with a database attached
// (reserveWrite), and while SQLite holds the write lock already. The wait
// then looks again as soon as before, where with a reserve it would try
// for the lock for all of SQLite's sleep, up to 100 ms.
func TestBusyReservesNothingWhereItCannot(t *testing.T) {
	dir := t.TempDir()
	for _, tc := range []struct {
		name  string
		setup []string
	}{
		{"rollback journal", []string{`PRAGMA journal_mode=DELETE`, `CREATE TABLE t(x)`}},
		{"attached", []string{`PRAGMA journal_mode=WAL`, `CREATE TABLE t(x)`,
			`ATTACH '` + filepath.Join(dir, "other.db") + `' AS o`, `PRAGMA o.journal_mode=WAL`, `CREATE TABLE o.u(x)`}},
		{"write lock held", []string{`PRAGMA journal_mode=WAL`, `CREATE TABLE t(x)`, `BEGIN IMMEDIATE`, `INSERT INTO t VALUES (1)`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := open(t, filepath.Join(dir, strings.ReplaceAll(tc.name, " ", "-")+".db"))
			for _, q := range tc.setup {
				if err := a.Exec(q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			could := false
			a.SetBusy(func(sleep time.Duration, late bool, interrupted <-chan struct{}, reserve func() bool) (bool, bool) {
				could = reserve != nil
				return true, true
			}, nil)
			a.st.writesMain = true
			host_busy(a.sp, 5000, 0)
			a.st.stepped()
			if could {
				t.Error("the busy wait got a reserve that could never take the lock")
			}
		})
	}
}
