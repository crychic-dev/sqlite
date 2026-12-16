// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/replica/internal/capture"
)

// killedAfterCreate makes a new replica of the database name in another
// process, killed once the head is made and before the first file takes
// its name in the staging folder.
func killedAfterCreate(t *testing.T, cfg config, name string) {
	t.Helper()
	setUp(t, name, "INSERT INTO t VALUES (1)")
	p := startProc(t, cfg)
	p.must("open " + name)
	if out, err := p.do("start-kill-first " + cfg.URL); err == nil || !strings.Contains(err.Error(), "the proc ended") {
		t.Fatalf("Start killed before its first file is staged: %q %v", out, err)
	}
	p.kill()
	if h := head(t, cfg); h.End.TXID != 1 {
		t.Fatalf("the head after the kill ends at %d, want the new replica at 1", h.End.TXID)
	}
	first := capture.FileName(1, 1)
	if _, err := os.Stat(filepath.Join(capture.NewDir(name), first)); err != nil {
		t.Fatalf("the first file after the kill: %v", err)
	}
	if _, err := os.Stat(filepath.Join(stageDir(name), first)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the first file is in the staging folder after the kill: %v", err)
	}
}

// A start of a new replica killed once its head was made, before its
// first file took its name in the staging folder: the next start puts it
// there and goes on from it, with no full copy and no person. A commit
// another process made meanwhile, still in the WAL, is the next TXID.
func TestNewReplicaCrashBeforeStageRename(t *testing.T) {
	cfg := multiConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	killedAfterCreate(t, cfg, name)
	raw, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.NoCheckpointOnClose(); err != nil {
		t.Fatal(err)
	}
	if err := raw.Exec("INSERT INTO t VALUES (2)"); err != nil {
		t.Fatal(err)
	}
	raw.Close()

	db := openApp(t, name)
	var got events
	r := startOn(t, db, cfg, OnEvent(got.add))
	if s := r.Status(); s.FullCopies != 0 || s.Restores != 0 {
		t.Fatalf("Start after the kill: %d full copies, %d restores, want none: events %s", s.FullCopies, s.Restores, got.String())
	}
	if _, err := os.Stat(filepath.Join(stageDir(name), capture.FileName(1, 1))); err != nil {
		t.Fatalf("the first file in the staging folder: %v", err)
	}
	if _, err := os.Stat(capture.NewDir(name)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the folder of the first file after the start: %v", err)
	}
	if files := asideFiles(t, name); len(files) != 0 || slices.Contains(got.kinds(), EventMovedAside) {
		t.Fatalf("moved aside: %v, events %s", files, got.String())
	}
	tr := &testReplica{r, db}
	syncNow(t, tr)
	if s := tr.Status().Uploaded; s != 2 {
		t.Fatalf("uploaded to TXID %d, want the commit of the other process at 2", s)
	}
	run(t, db, "INSERT INTO t VALUES (3)")
	syncNow(t, tr)
	sameAs(t, cfg, name)
}

// The same kill, and another process commits and checkpoints meanwhile:
// nothing proves that the database goes on from the first file, and the
// start stages a full copy. Going on from the first file would upload a
// state the database never had.
func TestNewReplicaCheckpointedByOtherFullCopy(t *testing.T) {
	cfg := multiConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	killedAfterCreate(t, cfg, name)
	outside(t, name, "INSERT INTO t VALUES (2)", "PRAGMA wal_checkpoint(TRUNCATE)")

	db := openApp(t, name)
	var got events
	r := startOn(t, db, cfg, OnEvent(got.add))
	if s := r.Status(); s.FullCopies != 1 || s.Restores != 0 {
		t.Fatalf("Start after the kill and the checkpoint: %d full copies, %d restores, want one full copy", s.FullCopies, s.Restores)
	}
	got.wait(t, EventFullCopy)
	if _, err := os.Stat(capture.NewDir(name)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the folder of the first file after the start: %v", err)
	}
	tr := &testReplica{r, db}
	syncNow(t, tr)
	if txid := sameAs(t, cfg, name); txid != 2 {
		t.Fatalf("the replica ends at %d, want the full copy at 2", txid)
	}
	run(t, db, "INSERT INTO t VALUES (3)")
	syncNow(t, tr)
	sameAs(t, cfg, name)
}

// A start of a new replica that ended once its head was made, before its
// first file took its name in the staging folder, with a file of that name
// there that is not of the new replica: damaged here, or of a replica
// before. The next start moves it aside, puts the first file in its place
// and goes on from it, with no full copy.
func TestNewReplicaCrashFirstNameTaken(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name, "INSERT INTO t VALUES (1)")
	// The new replica made, and its first file left where such a start
	// leaves it (as killedAfterCreate does, which needs a store another
	// process reaches).
	db := openApp(t, name)
	startOn(t, db, cfg)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if h := head(t, cfg); h.End.TXID != 1 {
		t.Fatalf("the head ends at %d, want the new replica at 1", h.End.TXID)
	}
	taken := filepath.Join(stageDir(name), capture.FileName(1, 1))
	if err := os.MkdirAll(capture.NewDir(name), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(taken, filepath.Join(capture.NewDir(name), capture.FileName(1, 1))); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(taken, []byte("not a staged file"), 0o600); err != nil {
		t.Fatal(err)
	}

	db = openApp(t, name)
	var got events
	r := startOn(t, db, cfg, OnEvent(got.add))
	if s := r.Status(); s.FullCopies != 0 || s.Restores != 0 {
		t.Fatalf("Start: %d full copies, %d restores, want none: events %s", s.FullCopies, s.Restores, got.String())
	}
	if files := asideFiles(t, name); !slices.Equal(files, []string{capture.FileName(1, 1)}) {
		t.Fatalf("moved aside: %v, want the file in the place of the first", files)
	}
	if _, err := os.Stat(capture.NewDir(name)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the folder of the first file after the start: %v", err)
	}
	tr := &testReplica{r, db}
	run(t, db, "INSERT INTO t VALUES (2)")
	syncNow(t, tr)
	sameAs(t, cfg, name)
}
