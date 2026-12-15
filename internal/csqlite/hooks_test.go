// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build (((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))) && sqlite_testhooks

// The tests that need the hooks of a build with the tag sqlite_testhooks,
// named TestHook so that make check and CI find them.

package csqlite

import (
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/vfs"
)

// commitBetween has b insert a row into t each time a connection takes a
// read slot of the wal-index shared, as another process that commits with
// no pause would between the two reads of the header that start a read of
// the WAL: the read of a connection then fails and SQLite tries again,
// sleeping after the fifth try. It does so n times, and counts the inserts
// that committed.
func commitBetween(t *testing.T, b *Conn, n int) (committed *atomic.Int32) {
	var left, busy atomic.Int32
	committed = new(atomic.Int32)
	left.Store(int32(n))
	vfs.SetShmLockHook(func(offset, _, flags int) {
		if offset < 3 || flags != vfs.ShmLock|vfs.ShmShared || left.Load() <= 0 || !busy.CompareAndSwap(0, 1) {
			return // b's own locks come here with busy set
		}
		left.Add(-1)
		done := make(chan error)
		go func() { done <- b.Exec(`INSERT INTO t VALUES (0)`) }()
		if err := <-done; err == nil {
			committed.Add(1)
		}
		busy.Store(0)
	})
	t.Cleanup(func() { vfs.SetShmLockHook(nil) })
	return committed
}

// twoOnWAL opens a and b on a new database in WAL mode with a table t,
// both with the wal-index mapped.
func twoOnWAL(t *testing.T) (a, b *Conn) {
	name := filepath.Join(t.TempDir(), "r.db")
	a, b = open(t, name), open(t, name)
	for _, q := range []string{`PRAGMA journal_mode=WAL`, `CREATE TABLE t(x)`} {
		if err := a.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Exec(`SELECT * FROM t`); err != nil {
		t.Fatal(err)
	}
	return a, b
}

// step prepares q on c and steps it once.
func step(t *testing.T, c *Conn, q string) {
	t.Helper()
	s, _, err := c.Prepare(q)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Finalize()
	if _, err := s.Step(); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

// A read SQLite sends to sleep while it tries to start it reserves no
// write lock, also in a transaction that wrote a temporary table: SQLite
// would not take the lock, and it would keep every other writer of the
// file out until the transaction ended.
func TestHookReadStartOfAReadReservesNothing(t *testing.T) {
	a, b := twoOnWAL(t)
	for _, q := range []string{`CREATE TEMP TABLE tt(x)`, `BEGIN`, `INSERT INTO tt VALUES (1)`} {
		if err := a.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	sleeps, reserved := 0, false
	a.SetSleep(func(d time.Duration, reserve func() bool) {
		sleeps++
		if reserve != nil && reserve() {
			reserved = true
		}
	})
	committed := commitBetween(t, b, 10)
	step(t, a, `SELECT count(*) FROM t`)
	vfs.SetShmLockHook(nil)
	if sleeps == 0 {
		t.Fatalf("SQLite did not sleep: b committed %d times as a started its read", committed.Load())
	}
	if err := b.Exec(`INSERT INTO t VALUES (2)`); err != nil {
		t.Errorf("b, after a read in a transaction that wrote a temporary table (reserved %v): %v", reserved, err)
	}
	if err := a.Exec(`COMMIT`); err != nil {
		t.Fatal(err)
	}
}

// A write SQLite sends to sleep while it tries to start its read reserves
// the write lock: no other connection commits then, the next try starts
// the read, and SQLite takes the lock as its own, until the transaction
// ends. BEGIN IMMEDIATE and EXCLUSIVE do the same.
func TestHookReadStartOfAWriteReserves(t *testing.T) {
	for _, q := range []string{`INSERT INTO t VALUES (1)`, `BEGIN IMMEDIATE`, `/* x */ begin -- y
		exclusive`} {
		a, b := twoOnWAL(t)
		reserved := 0
		a.SetSleep(func(d time.Duration, reserve func() bool) {
			if reserve != nil && reserve() {
				reserved++
			}
		})
		commitBetween(t, b, 20)
		step(t, a, q)
		vfs.SetShmLockHook(nil)
		if reserved != 1 {
			t.Errorf("%s: the sleeps reserved %d times, want 1", q, reserved)
		}
		if !a.AutoCommit() {
			if err := b.Exec(`INSERT INTO t VALUES (2)`); err == nil {
				t.Errorf("%s: b wrote while a held the write lock", q)
			}
			if err := a.Exec(`COMMIT`); err != nil {
				t.Fatal(err)
			}
		}
		if err := b.Exec(`INSERT INTO t VALUES (2)`); err != nil {
			t.Errorf("%s: b after a committed: %v", q, err)
		}
	}
}
