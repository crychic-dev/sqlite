// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package capture

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/liustack/sqlite/internal/replhook"
)

// The locks of the staging Keep kept stay after Unlock, until LetKeptGo
// lets them go as the end of the process does: then a process may stage
// the database again, and the staging folder can be removed, also on
// windows, which removes no open file.
func TestLetKeptGo(t *testing.T) {
	name := filepath.Join(t.TempDir(), "app.db")
	lk, err := TryLockStaging(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := lk.Ready(); err != nil {
		t.Fatal(err)
	}
	lk.Keep()
	lk.Unlock()
	if _, err := TryLockStaging(name); !errors.Is(err, ErrStagedElsewhere) {
		t.Fatalf("TryLockStaging of a kept lock: %v, want ErrStagedElsewhere", err)
	}
	if !replhook.HeldFile(ReadyFile(name)) {
		t.Fatal("the ready lock went with Unlock of a kept lock")
	}
	LetKeptGo()
	if replhook.HeldFile(ReadyFile(name)) {
		t.Fatal("the ready lock stays after LetKeptGo")
	}
	again, err := TryLockStaging(name)
	if err != nil {
		t.Fatalf("TryLockStaging after LetKeptGo: %v", err)
	}
	again.Unlock()
	lk.Unlock()
	if err := os.RemoveAll(name + "-replica"); err != nil {
		t.Fatal(err)
	}
}

// keptSetUp stages four TXIDs in a database of its own, and gives the
// capturer, the first TXID staged and the name of its staged file.
func keptSetUp(t *testing.T) (*Capturer, uint64, string) {
	t.Helper()
	name := filepath.Join(t.TempDir(), "x.db")
	c := open(t, name, testOptions(t))
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)")
	step(t, c)
	first := c.Durable()
	for i := range 3 {
		run(t, db, fmt.Sprintf("INSERT INTO t VALUES (%d)", i))
		step(t, c)
	}
	return c, first, filepath.Join(c.Dir(), FileName(first, first))
}

// A file put at the kept name of a staged file, as another branch's copy
// of that TXID, is never written over: the staged file keeps its name
// instead, and the file there stays as it was.
func TestKeptRenameNeverOverwrites(t *testing.T) {
	c, first, staged := keptSetUp(t)
	theirs := []byte("another branch's file of this TXID")
	if err := os.WriteFile(KeptName(staged), theirs, 0o644); err != nil {
		t.Fatal(err)
	}
	var told []error
	c.opt.OnError = func(err error) { told = append(told, err) }
	if err := c.DoneKeeping(c.Durable(), first); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(KeptName(staged)); err != nil || !bytes.Equal(b, theirs) {
		t.Fatalf("the file at the kept name was written over: %q %v", b, err)
	}
	if _, err := os.Stat(staged); err != nil {
		t.Fatalf("the staged file is gone: %v", err)
	}
	if len(told) == 0 {
		t.Fatal("the kept name taken was not told")
	}
}

// Done removes the kept files this run made, and no other: a file at a
// kept name that this run did not rename there stays.
func TestDoneKeepsForeignKept(t *testing.T) {
	c, first, staged := keptSetUp(t)
	// This run keeps the file of the next TXID, and removes it later.
	if err := c.DoneKeeping(first+1, first+1); err != nil {
		t.Fatal(err)
	}
	ours := KeptName(filepath.Join(c.Dir(), FileName(first+1, first+1)))
	if _, err := os.Stat(ours); err != nil {
		t.Fatalf("the file kept: %v", err)
	}
	theirs := []byte("another branch's file of this TXID")
	if err := os.WriteFile(KeptName(staged), theirs, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := c.Done(c.Durable()); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(KeptName(staged)); err != nil || !bytes.Equal(b, theirs) {
		t.Fatalf("a kept file this run did not make was removed: %q %v", b, err)
	}
	if _, err := os.Stat(ours); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the kept file this run made stays: %v", err)
	}
}

// A crash between the two steps of the rename to the kept name (a link,
// then the removal of the old name) leaves two names of one file: the
// next start goes on from the staged file. What becomes of the kept name
// is the replicator's to decide: a capturer alone leaves it.
func TestStartTwoNamesOfOneStaged(t *testing.T) {
	c, _, _ := keptSetUp(t)
	last := filepath.Join(c.Dir(), FileName(c.Durable(), c.Durable()))
	txid := c.TXID()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(last, KeptName(last)); err != nil {
		t.Skipf("no hard links here: %v", err)
	}
	c = open(t, c.Path(), testOptions(t))
	if c.TXID() != txid {
		t.Fatalf("TXID %d after the start, was %d", c.TXID(), txid)
	}
	if _, err := os.Stat(last); err != nil {
		t.Fatalf("the staged file: %v", err)
	}
	if _, err := os.Stat(KeptName(last)); err != nil {
		t.Fatalf("the kept name: %v", err)
	}
}
