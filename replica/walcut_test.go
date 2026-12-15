// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build (linux || darwin) && (amd64 || arm64)

package replica

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/internal/vfs"
)

// failWALSync fails the next sync of the WAL name, as a disk that fails
// one would: the driver then stops the WAL and cuts it at the first byte
// written since its last good sync.
func failWALSync(t *testing.T, name string) *atomic.Bool {
	var done atomic.Bool
	vfs.SetFault(func(path string, op vfs.Op) int {
		if op != vfs.OpSync || path != name || !done.CompareAndSwap(false, true) {
			return vfs.OK
		}
		return vfs.IOErrFsync
	})
	t.Cleanup(func() { vfs.SetFault(nil) })
	return &done
}

// walCutRun starts a replicator of a new database under cfg, commits a row
// and uploads it, then fails the next sync of the WAL as it commits a row
// large enough for a checkpoint. It gives the replicator, the TXID of the
// first row, the error of the second commit, and the events of the full
// copies.
func walCutRun(t *testing.T, cfg config) (r *testReplica, name string, first uint64, err error, got *events) {
	t.Helper()
	cfg.manual = true                        // only Sync uploads
	cfg.SyncInterval = 10 * time.Millisecond // the steps of the capturer
	cfg.checkpointFrames = 8
	got = &events{}
	cfg = cfg.with(OnEvent(got.add))
	dir, derr := filepath.EvalSymlinks(t.TempDir())
	if derr != nil {
		t.Fatal(derr)
	}
	name = filepath.Join(dir, "x.db")
	outside(t, name, "CREATE TABLE t(x)")
	r, rerr := startReplica(context.Background(), name, cfg)
	if rerr != nil {
		t.Fatal(rerr)
	}
	t.Cleanup(func() { r.Close() })
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	first = head(t, cfg).End.TXID
	failed := failWALSync(t, name+"-wal")
	_, err = r.db.Exec("INSERT INTO t VALUES (randomblob(40000))")
	// With synchronous=NORMAL the commit checkpoints as it gives the write
	// lock back, unless a step of the capturer is under way then: the
	// checkpoint is the next step's (committed). That step runs here, with
	// the fault still set. The connection of the commit then waits in the
	// pool with the WAL open, where after a failed checkpoint of its own it
	// would have been dropped as it came back: the WAL opens again only
	// once it goes, as at the next statement of the program.
	if !failed.Load() {
		if err := r.c.Sync(context.Background()); err != nil {
			t.Logf("the step whose checkpoint failed: %v", err)
		}
		r.db.SetMaxIdleConns(0)
		r.db.SetMaxIdleConns(2)
	}
	if !failed.Load() {
		t.Fatal("no sync of the WAL failed")
	}
	vfs.SetFault(nil)
	return r, name, first, err, got
}

// With synchronous=NORMAL the WAL is synced at a checkpoint. When that sync
// fails, the driver cuts from the WAL the commits since its last good sync,
// as a power loss would, and the replicator had staged them, and uploaded
// one. The database is what the program goes on with: the replicator puts
// it after the staged files as a full copy, and says which commits the
// database lost (CutError), which the replica still holds by TXID. Writes
// and replication go on.
func TestWALCutStaged(t *testing.T) {
	cfg := testConfig(t)
	cfg.DSN = "_pragma=synchronous(NORMAL)"
	r, name, first, err, got := walCutRun(t, cfg)
	if err != nil {
		t.Fatalf("the commit of the checkpoint whose sync failed: %v", err)
	}
	last := first + 1 // the commit whose checkpoint failed
	// A step of the capturer stages the full copy: Status says the cut
	// until the next upload.
	ctx := context.Background()
	full := got.wait(t, EventFullCopy)
	var cut *CutError
	if s := r.Status(); !errors.As(s.Err, &cut) {
		t.Fatalf("Status.Err after the cut: %v, want a *CutError", s.Err)
	}
	if cut.Staged != Lost || cut.From.TXID != first || cut.To.TXID != last || cut.Path != name || cut.URL != cfg.URL {
		t.Fatalf("the cut: %+v, want TXID %d to %d", cut, first, last)
	}
	syncNow(t, r)
	if s := r.Status(); s.Err != nil {
		t.Fatalf("Status.Err after the upload: %v", s.Err)
	}
	if !errors.As(full.Err, &cut) || cut.From.TXID != first || cut.To.TXID != last || full.Point.TXID != last+1 {
		t.Fatalf("the full copy: %+v, want one at TXID %d after the cut of TXID %d to %d", full, last+1, first, last)
	}
	// Writes go on, and so does replication.
	run(t, r.db, "INSERT INTO t VALUES (3)")
	syncNow(t, r)
	sameAs(t, cfg, name)
	if got := dump(t, name); got != "CREATE TABLE t(x)\nt 33\n" {
		t.Fatalf("the database holds\n%s", got)
	}
	// The commits the database lost restore by their TXIDs.
	out := filepath.Join(t.TempDir(), "first.db")
	if _, err := restoreOut(ctx, out, cfg, restoreAt{TXID: first}); err != nil {
		t.Fatal(err)
	}
	if got := dump(t, out); got != "CREATE TABLE t(x)\nt 31\n" {
		t.Fatalf("the replica at TXID %d holds\n%s", first, got)
	}
	out = filepath.Join(t.TempDir(), "last.db")
	if _, err := restoreOut(ctx, out, cfg, restoreAt{TXID: last}); err != nil {
		t.Fatal(err)
	}
	if n := rows(t, out); n != 2 {
		t.Fatalf("the replica at TXID %d holds %d rows, want 2", last, n)
	}
}

// With synchronous=FULL a commit syncs the WAL before it returns, so a
// failed sync cuts only the commit that failed, which was never staged: the
// full copy that follows names no commit lost, and the replica holds every
// commit that returned.
func TestWALCutFull(t *testing.T) {
	cfg := testConfig(t)
	cfg.DSN = "_pragma=synchronous(FULL)"
	r, name, first, err, got := walCutRun(t, cfg)
	if err == nil {
		t.Fatal("the commit whose sync failed returned nil")
	}
	syncNow(t, r)
	full := got.wait(t, EventFullCopy)
	var cut *CutError
	if errors.As(full.Err, &cut) {
		t.Fatalf("the full copy: %+v, want one that names no cut", full)
	}
	run(t, r.db, "INSERT INTO t VALUES (3)")
	syncNow(t, r)
	sameAs(t, cfg, name)
	if got := dump(t, name); got != "CREATE TABLE t(x)\nt 31,33\n" {
		t.Fatalf("the database holds\n%s", got)
	}
	out := filepath.Join(t.TempDir(), "first.db")
	if _, err := restoreOut(context.Background(), out, cfg, restoreAt{TXID: first}); err != nil {
		t.Fatal(err)
	}
}

// rows is the number of rows of t in the database name.
func rows(t *testing.T, name string) int {
	t.Helper()
	db := openDB(t, name)
	defer db.Close()
	var n int
	if err := db.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// A failed sync of the WAL, after a Sync began, cuts commits made before
// it: the Sync does not return nil, it says the cut (design I5). The sync
// that fails is the one of a checkpoint after a commit of a writer of the
// driver, or the one of a step of the capturer, whose checkpoint the
// commit leaves to it while a step is under way, or always for a commit
// of a connection outside the driver.
func TestSyncAcrossCut(t *testing.T) {
	for _, outsider := range []bool{false, true} {
		name := "commit"
		if outsider {
			name = "step"
		}
		t.Run(name, func(t *testing.T) { syncAcrossCut(t, outsider) })
	}
}

func syncAcrossCut(t *testing.T, outsider bool) {
	cfg := testConfig(t)
	cfg.DSN = "_pragma=synchronous(NORMAL)"
	cfg.manual = true
	cfg.SyncInterval = 10 * time.Millisecond
	cfg.checkpointFrames = 8
	var hook atomic.Pointer[func()]
	cfg.Options = append(cfg.Options, func(o *options) {
		o.syncHook = func() {
			if f := hook.Load(); f != nil {
				(*f)()
			}
		}
	})
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	name := filepath.Join(dir, "x.db")
	outside(t, name, "CREATE TABLE t(x)")
	r, err := startReplica(context.Background(), name, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	// Committed before the Sync, in the WAL, not synced.
	run(t, r.db, "INSERT INTO t VALUES (2)")
	hook.Store(new(func() {
		hook.Store(nil)
		failed := failWALSync(t, name+"-wal")
		const big = "INSERT INTO t VALUES (randomblob(40000))"
		if outsider {
			raw, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
			if err != nil {
				t.Fatal(err)
			}
			defer raw.Close()
			for _, q := range []string{"PRAGMA synchronous=NORMAL", big} {
				if err := raw.Exec(q); err != nil {
					t.Errorf("%s: %v", q, err)
				}
			}
		} else if _, err := r.db.Exec(big); err != nil {
			t.Errorf("the commit whose checkpoint failed: %v", err)
		}
		// A commit of the driver checkpoints as it gives the write lock
		// back, unless a step of the capturer is under way then: the
		// checkpoint is the next step's (committed). A commit outside the
		// driver leaves it to the next step always. That step runs here,
		// with the fault still set.
		if !failed.Load() {
			if err := r.c.Sync(context.Background()); err != nil {
				t.Logf("the step whose checkpoint failed: %v", err)
			}
		}
		if !failed.Load() {
			t.Error("no sync of the WAL failed")
		}
		vfs.SetFault(nil)
	}))
	var cut *CutError
	if err := r.Sync(context.Background()); !errors.As(err, &cut) || cut.Staged == NotLost && cut.Unstaged == NotLost {
		t.Fatalf("Sync across the cut of commits made before it: %v, want a *CutError", err)
	}
}

// A Sync after a cut was told (EventFullCopy, Status.Err) returns nil: the
// commits the cut took were gone before it began, and the full copy holds
// every commit the database still has.
func TestSyncAfterCut(t *testing.T) {
	cfg := testConfig(t)
	cfg.DSN = "_pragma=synchronous(NORMAL)"
	r, name, _, err, got := walCutRun(t, cfg)
	if err != nil {
		t.Fatal(err)
	}
	got.wait(t, EventFullCopy)
	var cut *CutError
	if s := r.Status(); !errors.As(s.Err, &cut) {
		t.Fatalf("Status.Err after the cut: %v, want a *CutError", s.Err)
	}
	if err := r.Sync(context.Background()); err != nil {
		t.Fatalf("Sync after the cut was told: %v", err)
	}
	sameAs(t, cfg, name)
}

// A failed sync of the WAL cut commits, and no step of the capturer took
// the cut yet, as the uploader finds that another machine took the replica
// over: the fork point it publishes is where the replica leaves this
// machine, the end of the last version it confirmed, and says that the
// database may be before it (item 31).
func TestForkPublishTakesCutQueue(t *testing.T) {
	cfg := testConfig(t)
	cfg.DSN = "_pragma=synchronous(NORMAL)"
	cfg.manual = true
	cfg.SyncInterval = time.Hour // no step of the capturer but those of the test
	cfg.checkpointFrames = 8
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	name := filepath.Join(dir, "x.db")
	outside(t, name, "CREATE TABLE t(x)")
	r, err := startReplica(context.Background(), name, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	end := r.Status().Uploaded
	// Staged, not uploaded.
	run(t, r.db, "INSERT INTO t VALUES (2)")
	if err := r.c.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	newReplica(t, filepath.Join(t.TempDir(), "x.db"), cfg.with(takeOver(t, cfg)))
	// The cut, which no step takes before the upload.
	failed := failWALSync(t, name+"-wal")
	if _, err := r.db.Exec("INSERT INTO t VALUES (randomblob(40000))"); err != nil {
		t.Fatalf("the commit whose checkpoint failed: %v", err)
	}
	if !failed.Load() {
		t.Fatal("no sync of the WAL failed")
	}
	vfs.SetFault(nil)
	var to *TakenOverError
	if err := r.upload(context.Background()); !errors.As(err, &to) {
		t.Fatalf("the upload after the takeover: %v, want ErrTakenOver", err)
	}
	if f := to.Fork; f.TXID != end || f.LowerBound || f.BeforeOldest || !strings.Contains(f.String(), "may be before it") {
		t.Fatalf("fork point %v, want TXID %d, which the database may be before", f, end)
	}
	if s := r.Status(); s.Fork == nil || *s.Fork != to.Fork {
		t.Fatalf("Status.Fork %v, the error %v", s.Fork, to.Fork)
	}
	// A step of the capturer takes the cut after the stop: the status
	// still says the takeover.
	if err := r.c.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := r.Status().Err; !errors.As(err, &to) {
		t.Fatalf("Status.Err after the cut was taken: %v", err)
	}
}
