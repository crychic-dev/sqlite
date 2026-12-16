// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build (linux || darwin) && (amd64 || arm64)

package capture

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/liustack/sqlite/internal/csqlite"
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
// the frames staged since the last one are cut: the database lost commits
// the staged files hold, as synchronous=NORMAL allows. The capturer closes
// its connections, so that the WAL opens again, stages a full copy of the
// database as it is after the staged files, and names the TXIDs the
// database lost (FullCopyError.Cut).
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
	step(t, c)
	first := c.TXID()
	failed := failNextSync(t, name+"-wal")
	run(t, db, "INSERT INTO t VALUES (2)")
	step(t, c)
	// The connection of snapshots stays open after one.
	if _, err := c.Snapshot(ctx); err != nil {
		t.Fatal(err)
	}
	copies, last := c.FullCopies(), c.TXID()

	err = c.checkpoint(ctx)
	if err == nil || !failed.Load() {
		t.Fatalf("checkpoint: %v, sync failed %v", err, failed.Load())
	}
	ok := false
	for range 10 {
		c.Sync(ctx)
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
	full := fullCopyTold(t, c)
	if full.Cut == nil || full.Why != nil || full.Cut.From.TXID != first || full.Cut.To.TXID != last || full.TXID != last+1 {
		t.Fatalf("the full copy: %v, want TXID %d after the cut of TXID %d to %d", full, last+1, first, last)
	}
	sameAs(t, c, name)
}

// fullCopyTold is the last full copy c told of, which OnError gets after
// the next step of run, or Close.
func fullCopyTold(t *testing.T, c *Capturer) *FullCopyError {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := len(c.later) - 1; i >= 0; i-- {
		if full, ok := c.later[i].(*FullCopyError); ok {
			return full
		}
	}
	t.Fatalf("no full copy told: %v", c.later)
	return nil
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
		c.Sync(ctx)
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
	if full := fullCopyTold(t, c); full.Cut != nil {
		t.Fatalf("the full copy names a cut: %v", full)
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

// Staging stopped at the limit, then a failed sync of the WAL cuts frames
// staged before it, and the process crashes: a start after it finds that
// the database does not go on from the staged files, as the WAL no longer
// has their frames, and stages the full copy this process would have.
func TestWALCutCrashFullCopy(t *testing.T) {
	ctx := context.Background()
	name := filepath.Join(realPath(t, t.TempDir()), "x.db")
	opt := testOptions(t)
	c := open(t, name, opt)
	db := openApp(t, "file:"+name+"?_pragma=synchronous(NORMAL)")
	run(t, db, "CREATE TABLE t(x)")
	if err := c.checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	run(t, db, "INSERT INTO t VALUES (1)")
	step(t, c)
	run(t, db, "INSERT INTO t VALUES (2)")
	step(t, c)
	c.mu.Lock()
	c.opt.Limit = 1
	c.mu.Unlock()
	if err := c.Sync(ctx); !errors.Is(err, ErrStagingFull) {
		t.Fatalf("staging past the limit: %v", err)
	}
	failed := failNextSync(t, name+"-wal")
	if err := c.checkpoint(ctx); err == nil || !failed.Load() {
		t.Fatalf("checkpoint: %v, sync failed %v", err, failed.Load())
	}
	ok := false
	for range 10 {
		c.Sync(ctx)
		if _, err := db.Exec("INSERT INTO t VALUES (3)"); err == nil {
			ok = true
			break
		}
	}
	if !ok {
		t.Fatal("the database does not take writes again")
	}
	copy := crashImage(t, name)
	var got Local
	stop := errors.New("stop")
	opt.Start = func(l Local) (Plan, error) {
		got = l
		return Plan{}, stop
	}
	if _, err := Open(ctx, copy, opt); !errors.Is(err, stop) {
		t.Fatalf("Open: %v", err)
	}
	if got.GoesOn {
		t.Fatal("the start after the cut takes the database for one that goes on from the staged files")
	}
}

// writesAgain has the database of c, which a failed sync stopped, take
// writes again: c closes its connections, and the WAL opens. It runs q.
func writesAgain(t *testing.T, c *Capturer, db *sql.DB, q string) {
	t.Helper()
	for range 10 {
		c.Sync(context.Background())
		if _, err := db.Exec(q); err == nil {
			return
		}
	}
	t.Fatal("the database does not take writes again")
}

// A failed sync that cuts a commit that was staged and one that was not
// says both: the staged TXIDs, and that commits not staged were cut too.
func TestCutStagedAndUnstagedBothReported(t *testing.T) {
	ctx := context.Background()
	name := filepath.Join(realPath(t, t.TempDir()), "x.db")
	c := open(t, name, testOptions(t))
	db := openApp(t, "file:"+name+"?_pragma=synchronous(NORMAL)")
	run(t, db, "CREATE TABLE t(x)")
	if err := c.checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	// X is staged, Y is committed after it and not staged.
	run(t, db, "INSERT INTO t VALUES (1)")
	step(t, c)
	x := c.TXID()
	run(t, db, "INSERT INTO t VALUES (2)")
	// A checkpoint of another connection of the process syncs the WAL, and
	// the sync fails.
	failed := failNextSync(t, name+"-wal")
	raw, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	err = raw.Exec("PRAGMA wal_checkpoint(PASSIVE)")
	raw.Close()
	if err == nil || !failed.Load() {
		t.Fatalf("checkpoint: %v, sync failed %v", err, failed.Load())
	}
	writesAgain(t, c, db, "INSERT INTO t VALUES (3)")
	step(t, c)
	full := fullCopyTold(t, c)
	want := CutError{Staged: LossCut, From: Point{TXID: x}, To: Point{TXID: x}, Unstaged: LossCut}
	if full.Cut == nil || full.Cut.Staged != want.Staged || full.Cut.From.TXID != x || full.Cut.To.TXID != x || full.Cut.Unstaged != want.Unstaged {
		t.Fatalf("the cut told: %+v, want %+v", full.Cut, want)
	}
	sameAs(t, c, name)
}

// A cut whose Ftruncate returned an error may or may not have cut the WAL:
// here the disk did cut it. Both columns of the report say maybe, the
// staged one with the TXIDs it may have taken, and neither says cut.
func TestCutFtruncateErrorTwoFields(t *testing.T) {
	ctx := context.Background()
	name := filepath.Join(realPath(t, t.TempDir()), "x.db")
	c := open(t, name, testOptions(t))
	db := openApp(t, "file:"+name+"?_pragma=synchronous(NORMAL)")
	run(t, db, "CREATE TABLE t(x)")
	if err := c.checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	// X is staged, Y is committed after it and not staged.
	run(t, db, "INSERT INTO t VALUES (1)")
	step(t, c)
	x := c.TXID()
	run(t, db, "INSERT INTO t VALUES (2)")
	// The sync of a checkpoint fails, and so does the Ftruncate of the
	// cut, after the file was cut.
	wal := name + "-wal"
	var synced, cut atomic.Bool
	vfs.SetFault(func(path string, op vfs.Op) int {
		switch {
		case path != wal:
		case op == vfs.OpSync && !synced.Load():
			synced.Store(true)
			return vfs.IOErrFsync
		case op == vfs.OpTruncate && !cut.Load():
			cut.Store(true)
			if err := os.Truncate(path, 0); err != nil {
				t.Errorf("truncate %s: %v", path, err)
			}
			return vfs.IOErrTruncate
		}
		return vfs.OK
	})
	t.Cleanup(func() { vfs.SetFault(nil) })
	raw, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	err = raw.Exec("PRAGMA wal_checkpoint(PASSIVE)")
	raw.Close()
	if err == nil || !cut.Load() {
		t.Fatalf("checkpoint: %v, cut failed %v", err, cut.Load())
	}
	writesAgain(t, c, db, "INSERT INTO t VALUES (3)")
	step(t, c)
	full := fullCopyTold(t, c)
	if full.Cut == nil || full.Cut.Staged != LossMaybe || full.Cut.From.TXID != x || full.Cut.To.TXID != x || full.Cut.Unstaged != LossMaybe {
		t.Fatalf("the cut told: %+v, want TXID %d maybe cut, and commits not staged maybe", full.Cut, x)
	}
	sameAs(t, c, name)
}

// After staging stopped at the limit, the checkpoints go on and the WAL
// starts over: a failed sync that cuts the new generation, none of whose
// commits was staged, says it cut commits not staged.
func TestCutNewGenerationUnstaged(t *testing.T) {
	ctx := context.Background()
	name := filepath.Join(realPath(t, t.TempDir()), "x.db")
	c := open(t, name, testOptions(t))
	db := openApp(t, "file:"+name+"?_pragma=synchronous(NORMAL)")
	run(t, db, "CREATE TABLE t(x)")
	step(t, c)
	c.mu.Lock()
	c.opt.Limit = 1
	c.mu.Unlock()
	if err := c.Sync(ctx); !errors.Is(err, ErrStagingFull) {
		t.Fatalf("staging past the limit: %v", err)
	}
	// The checkpoint of the stop starts the WAL over: the commit after it
	// is the first of a new generation.
	if err := c.checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	run(t, db, "INSERT INTO t VALUES (1)")
	c.mu.Lock()
	gen := c.gen
	c.mu.Unlock()
	if wal, err := os.ReadFile(name + "-wal"); err != nil || len(wal) < 32 || [8]byte(wal[16:24]) == gen {
		t.Fatalf("the WAL did not start over (%v)", err)
	}
	failed := failNextSync(t, name+"-wal")
	if err := c.checkpoint(ctx); err == nil || !failed.Load() {
		t.Fatalf("checkpoint: %v, sync failed %v", err, failed.Load())
	}
	writesAgain(t, c, db, "INSERT INTO t VALUES (2)")
	c.mu.Lock()
	cut := c.cutLost
	c.mu.Unlock()
	if cut == nil || cut.Staged != LossNone || cut.Unstaged != LossCut {
		t.Fatalf("the cut noted: %+v, want commits not staged cut", cut)
	}
}

// A cut whose WAL header did not read may have cut the generation staged or
// another: the TXIDs staged from that generation may have been cut, not
// surely, and so may commits not staged.
func TestCutHeaderUnreadableMaybe(t *testing.T) {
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
	from := c.TXID()
	run(t, db, "INSERT INTO t VALUES (2)")
	step(t, c)
	to := c.TXID()
	c.mu.Lock()
	from = c.ends[0].txid // the first staged from the generation
	err := c.checkCut(vfs.WALCut{})
	cut := c.cutLost
	c.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if cut == nil || cut.Staged != LossMaybe || cut.From.TXID != from || cut.To.TXID != to || cut.Unstaged != LossMaybe {
		t.Fatalf("the cut noted: %+v, want TXIDs %d to %d maybe cut, and commits not staged maybe", cut, from, to)
	}
}

// With synchronous=FULL and no powersafe overwrite, SQLite syncs a commit
// in the middle of the frames that repeat its last frame up to a sector
// boundary, and writes the rest of them after. A failed sync after that
// cuts the WAL inside a frame, and maybe only the repeats: the commits
// staged after the frames kept are told maybe lost, not lost.
func TestCutInsideFrameMaybe(t *testing.T) {
	ctx := context.Background()
	name := filepath.Join(realPath(t, t.TempDir()), "x.db")
	c := open(t, name, testOptions(t))
	db := openApp(t, "file:"+name+"?psow=0&_pragma=synchronous(FULL)")
	run(t, db, "CREATE TABLE t(x)")
	if err := c.checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	run(t, db, "INSERT INTO t VALUES (randomblob(100))")
	step(t, c)
	before, err := os.Stat(name + "-wal")
	if err != nil {
		t.Fatal(err)
	}
	if frame := int64(24 + c.pageSize); (before.Size()-32)%frame != 0 || before.Size() <= 32+2*frame {
		t.Fatalf("the WAL holds %d bytes: no whole frames that repeat the commit", before.Size())
	}
	failed := failNextSync(t, name+"-wal")
	raw, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	err = raw.Exec("PRAGMA wal_checkpoint(PASSIVE)")
	raw.Close()
	if err == nil || !failed.Load() {
		t.Fatalf("checkpoint: %v, sync failed %v", err, failed.Load())
	}
	writesAgain(t, c, db, "INSERT INTO t VALUES (2)")
	step(t, c)
	if after, err := os.Stat(name + "-wal"); err != nil {
		t.Fatal(err)
	} else {
		t.Logf("the WAL held %d bytes, the cut left %d", before.Size(), after.Size())
	}
	if full := fullCopyTold(t, c); full.Cut == nil || full.Cut.Staged != LossMaybe {
		t.Fatalf("the full copy tells %v, want the staged commits maybe lost", full.Cut)
	}
	sameAs(t, c, name)
}
