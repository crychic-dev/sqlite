// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build (linux || darwin) && (amd64 || arm64)

package capture

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/liustack/sqlite/internal/vfs"
)

// failNextSync fails the next sync of the file name, and has every byte
// written to it since its last good sync read back as zero, as once the
// kernel drops the pages a failed sync could not write.
func failNextSync(t *testing.T, name string) *atomic.Bool {
	synced, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	var done atomic.Bool
	vfs.SetFault(func(path string, op vfs.Op) int {
		if op != vfs.OpSync || path != name || done.Load() {
			return vfs.OK
		}
		done.Store(true)
		cur, err := os.ReadFile(path)
		if err != nil {
			t.Errorf("read %s: %v", path, err)
			return vfs.IOErrFsync
		}
		lost := make([]byte, len(cur))
		copy(lost, synced)
		if err := os.WriteFile(path, lost, 0o644); err != nil {
			t.Errorf("write %s: %v", path, err)
		}
		return vfs.IOErrFsync
	})
	t.Cleanup(func() { vfs.SetFault(nil) })
	return &done
}

// A failed sync of the WAL cuts it at the first byte written since its last
// good sync. With synchronous=NORMAL the WAL is synced at a checkpoint, and
// the frames staged since the last one are cut: the database no longer has
// writes the staged files hold. The capturer stops with ErrCut, stages no
// full copy and checkpoints nothing, and the mark of a full copy goes.
func TestWALStopped(t *testing.T) {
	ctx := context.Background()
	name := filepath.Join(realPath(t, t.TempDir()), "x.db")
	c := open(t, name, testOptions(t))
	db := openApp(t, "file:"+name+"?_pragma=synchronous(NORMAL)")
	run(t, db, "CREATE TABLE t(x)")
	err := c.checkpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// The WAL starts over, and its header is synced.
	run(t, db, "INSERT INTO t VALUES (1)")
	failed := failNextSync(t, name+"-wal")
	run(t, db, "INSERT INTO t VALUES (2)")
	step(t, c)
	// The connection of snapshots stays open after one.
	if _, _, err := c.Snapshot(ctx); err != nil {
		t.Fatal(err)
	}
	copies, txid := c.FullCopies(), c.TXID()

	err = c.checkpoint(ctx)
	if err == nil || !failed.Load() {
		t.Fatalf("checkpoint: %v, sync failed %v", err, failed.Load())
	}
	for range 3 {
		err := c.Sync(ctx)
		var cut *CutError
		if !errors.As(err, &cut) || !errors.Is(err, ErrCut) {
			t.Fatalf("Sync after the cut: %v, want ErrCut", err)
		}
		if cut.TXID != txid || cut.Kept >= cut.Staged {
			t.Fatalf("the cut: %+v, the last staged TXID %d", cut, txid)
		}
	}
	if c.FullCopies() != copies || c.TXID() != txid {
		t.Fatalf("%d full copies, TXID %d after the cut, was %d", c.FullCopies()-copies, c.TXID(), txid)
	}
	if _, ok, err := readFullMark(name); ok || err != nil {
		t.Fatalf("the mark of a full copy after the cut: %v %v", ok, err)
	}
}

// A failed sync of the WAL under synchronous=FULL cuts only the frames of
// the commit it failed, which never joined the WAL, so none that was
// staged, also when the cut is right where staging ended. Once the WAL
// opens again, the capturer stages a full copy and goes on.
func TestWALStoppedNotStaged(t *testing.T) {
	ctx := context.Background()
	name := filepath.Join(realPath(t, t.TempDir()), "x.db")
	c := open(t, name, testOptions(t))
	db := openApp(t, "file:"+name+"?_pragma=synchronous(FULL)")
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	step(t, c)
	copies := c.FullCopies()
	failed := failNextSync(t, name+"-wal")
	if _, err := db.Exec("INSERT INTO t VALUES (2)"); err == nil || !failed.Load() {
		t.Fatalf("a commit whose sync failed: %v, sync failed %v", err, failed.Load())
	}
	ok := false
	for range 10 {
		if err := c.Sync(ctx); errors.Is(err, ErrCut) {
			t.Fatalf("Sync: %v", err)
		}
		if _, err := db.Exec("INSERT INTO t VALUES (3)"); err == nil {
			ok = true
			break
		}
	}
	if !ok {
		t.Fatal("the database does not take writes again")
	}
	step(t, c)
	if c.FullCopies() != copies+1 {
		t.Fatalf("%d full copies after the failure", c.FullCopies()-copies)
	}
	sameAs(t, c, name)
}

// A failed sync of the database stops the WAL too, and cuts nothing. The
// capturer closes its connections all the same, so that the WAL opens again,
// and stages a full copy.
func TestDatabaseSyncStopped(t *testing.T) {
	ctx := context.Background()
	name := filepath.Join(realPath(t, t.TempDir()), "x.db")
	c := open(t, name, testOptions(t))
	db := openApp(t, "file:"+name+"?_pragma=synchronous(NORMAL)")
	run(t, db, "CREATE TABLE t(x)")
	if err := c.checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	run(t, db, "INSERT INTO t VALUES (1)")
	step(t, c)
	copies := c.FullCopies()

	failed := failNextSync(t, name)
	err := c.checkpoint(ctx)
	if err == nil || !failed.Load() {
		t.Fatalf("checkpoint: %v, sync failed %v", err, failed.Load())
	}
	if !vfs.WALStopped(name) {
		t.Fatal("the WAL is not stopped")
	}
	ok := false
	for range 10 {
		c.Sync(ctx)
		if _, err := db.Exec("INSERT INTO t VALUES (2)"); err == nil {
			ok = true
			break
		}
	}
	if !ok {
		t.Fatal("the database does not take writes again")
	}
	step(t, c)
	if c.FullCopies() != copies+1 {
		t.Fatalf("%d full copies after the failure", c.FullCopies()-copies)
	}
	sameAs(t, c, name)
	var n int
	if err := db.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil || n != 2 {
		t.Fatalf("%d rows, %v: want 2", n, err)
	}
}
