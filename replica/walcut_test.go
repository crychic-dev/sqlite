// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build (linux || darwin) && (amd64 || arm64)

package replica

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/liustack/sqlite/internal/vfs"
	"github.com/liustack/sqlite/replica/internal/capture"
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

// With synchronous=NORMAL the WAL is synced at a checkpoint. When that sync
// fails, the driver cuts the commits since the last good one from the WAL,
// and the replica has one of them already. The replicator must not put the
// database after the staged files as a full copy, which would make an older
// state the latest of the replica: replication stops with ErrDiverged, and
// writes are refused. The next Start finds the database behind the replica
// and gives the token that keeps it, and the replica still holds the write
// the database lost.
func TestWALCutStaged(t *testing.T) {
	cfg := testConfig(t)
	cfg.manual = true // only Sync uploads
	cfg.DSN = "_pragma=synchronous(NORMAL)"
	cfg.checkpointFrames = 8
	var mu sync.Mutex
	var kinds []EventKind
	cfg = cfg.with(OnEvent(func(e Event) {
		mu.Lock()
		kinds = append(kinds, e.Kind)
		mu.Unlock()
	}))
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	name := filepath.Join(dir, "x.db")
	outside(t, name, "CREATE TABLE t(x)")
	ctx := context.Background()
	r, err := startReplica(ctx, name, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	end := head(t, cfg).End
	failed := failWALSync(t, name+"-wal")
	// Enough pages for a checkpoint as it commits, whose sync fails.
	run(t, r.db, "INSERT INTO t VALUES (randomblob(40000))")
	if !failed.Load() {
		t.Fatal("no sync of the WAL failed")
	}
	err = r.Sync(ctx)
	var de *DivergedError
	if !errors.As(err, &de) || !de.Cut || !errors.Is(err, ErrDiverged) || !errors.Is(err, ErrStopped) {
		t.Fatalf("Sync after the cut: %v, want ErrDiverged and ErrStopped", err)
	}
	if de.End.TXID != end.TXID || de.Local.TXID <= end.TXID || de.Token != "" {
		t.Fatalf("the error: %+v, the replica ends at TXID %d", de, end.TXID)
	}
	if s := r.Status(); !errors.Is(s.Err, ErrDiverged) || s.Phase != PhaseStopped {
		t.Fatalf("Status: %v %v", s.Phase, s.Err)
	}
	// The step after the halt lets the WAL open again: reads go on, writes
	// are refused.
	if err := r.c.Sync(ctx); !errors.Is(err, capture.ErrCut) {
		t.Fatalf("a step after the halt: %v, want ErrCut", err)
	}
	var n int
	if err := r.db.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil || n != 0 {
		t.Fatalf("a read after the cut: %d rows, %v", n, err)
	}
	if _, err := r.db.Exec("INSERT INTO t VALUES (3)"); !errors.Is(err, ErrStopped) {
		t.Fatalf("a write after the cut: %v, want ErrStopped", err)
	}
	if got := head(t, cfg); got.End != end {
		t.Fatalf("the replica ends at TXID %d, was %d", got.End.TXID, end.TXID)
	}
	if r.c.FullCopies() != 0 {
		t.Fatalf("%d full copies", r.c.FullCopies())
	}
	r.Close()
	mu.Lock()
	stopped := false
	for _, k := range kinds {
		stopped = stopped || k == EventStopped
	}
	mu.Unlock()
	if !stopped {
		t.Fatalf("events %v, want EventStopped", kinds)
	}
	// The program starts again. Its writes stay stopped in this process,
	// for this file: a copy of the files stands for it.
	vfs.SetFault(nil)
	capture.LetKeptGo()
	dir2, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	moved := filepath.Join(dir2, "x.db")
	for _, suffix := range []string{"", "-wal"} {
		b, err := os.ReadFile(name + suffix)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(moved+suffix, b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.CopyFS(moved+"-replica", os.DirFS(name+"-replica")); err != nil {
		t.Fatal(err)
	}
	name = moved
	_, err = startReplica(ctx, name, cfg)
	if !errors.As(err, &de) || de.Cut || de.Token == "" {
		t.Fatalf("Start after the cut: %v, want ErrDiverged with a token", err)
	}
	r, err = startReplica(ctx, name, cfg.with(AcceptLocal(de.Token)))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	run(t, r.db, "INSERT INTO t VALUES (4)")
	syncNow(t, r)
	sameAs(t, cfg, name)
	// The write the database lost is in the replica, at its TXID.
	out := filepath.Join(t.TempDir(), "end.db")
	if _, err := restoreOut(ctx, out, cfg, restoreAt{TXID: end.TXID}); err != nil {
		t.Fatal(err)
	}
	if got := dump(t, out); got != "CREATE TABLE t(x)\nt 31\n" {
		t.Fatalf("the replica at TXID %d holds\n%s", end.TXID, got)
	}
}
