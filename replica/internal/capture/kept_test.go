// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package capture

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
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

// done counts the staged files up to txid this run has not counted, as
// their uploads would, and names them as a confirmed head would, the
// merged files it names holding the TXIDs up to merged.
func done(c *Capturer, txid, merged uint64) error {
	c.keptMu.Lock()
	from := uint64(1)
	if n := len(c.inRun); n > 0 {
		from = c.inRun[n-1].TXID + 1
	}
	c.keptMu.Unlock()
	for i := from; i <= txid; i++ {
		b, err := os.ReadFile(filepath.Join(c.Dir(), FileName(i, i)))
		if errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil {
			return err
		}
		if err := c.Count(Counted{TXID: i, SHA256: sha256.Sum256(b), Size: int64(len(b))}); err != nil {
			return err
		}
	}
	return c.Named(txid, merged)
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
	if err := done(c, c.Durable(), first-1); err != nil {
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
	if err := done(c, first+1, first); err != nil {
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
	if err := done(c, c.Durable(), c.Durable()); err != nil {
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

// stagedAs says under which name the staging folder of c holds the staged
// file of txid: "staged", "kept", "both" or "gone".
func stagedAs(t *testing.T, c *Capturer, txid uint64) string {
	t.Helper()
	name := filepath.Join(c.Dir(), FileName(txid, txid))
	has := func(name string) bool {
		_, err := os.Stat(name)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		return err == nil
	}
	switch staged, kept := has(name), has(KeptName(name)); {
	case staged && kept:
		return "both"
	case staged:
		return "staged"
	case kept:
		return "kept"
	}
	return "gone"
}

// wantStaged fails the test unless the staged files of first on are held
// as want says, in TXID order.
func wantStaged(t *testing.T, c *Capturer, first uint64, want ...string) {
	t.Helper()
	var got []string
	for i := range want {
		got = append(got, stagedAs(t, c, first+uint64(i)))
	}
	if !slices.Equal(got, want) {
		t.Fatalf("the staged files of TXID %d on are %v, want %v", first, got, want)
	}
}

// A file counted that no confirmed head names stays as it is, whatever the
// merges want: a restart finds the object of the tail by it. Once a head
// names it, it takes its kept name while a merge reads it, and goes when
// none does.
func TestKeptHeldUntilNamed(t *testing.T) {
	c, first, _ := keptSetUp(t)
	c.opt.MergeKeep = 1 // no merge reads a file
	for txid := first; txid <= c.Durable(); txid++ {
		countFile(t, c, txid)
	}
	wantStaged(t, c, first, "staged", "staged", "staged", "staged")
	if err := c.Named(first+1, 0); err != nil {
		t.Fatal(err)
	}
	wantStaged(t, c, first, "gone", "gone", "staged", "staged")
	c.opt.MergeKeep = 0 // the default, which holds them all
	if err := c.Named(first+2, first); err != nil {
		t.Fatal(err)
	}
	wantStaged(t, c, first, "gone", "gone", "kept", "staged")
}

// countFile counts the staged file of txid, as its upload would.
func countFile(t *testing.T, c *Capturer, txid uint64) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(c.Dir(), FileName(txid, txid)))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Count(Counted{TXID: txid, SHA256: sha256.Sum256(b), Size: int64(len(b))}); err != nil {
		t.Fatal(err)
	}
}

// The bytes kept for the merges never take the chain start, whose name is
// synced last, nor a file no head names: only files named go past them.
func TestKeptCap(t *testing.T) {
	c, first, _ := keptSetUp(t)
	c.opt.MergeKeep = 1
	for txid := first; txid <= c.Durable(); txid++ {
		countFile(t, c, txid)
	}
	if err := c.Named(first+1, 0); err != nil {
		t.Fatal(err)
	}
	wantStaged(t, c, first, "gone", "gone", "staged", "staged")
	if err := c.Named(c.Durable(), 0); err != nil {
		t.Fatal(err)
	}
	wantStaged(t, c, first, "gone", "gone", "gone", "staged")
}

// The files named that the merges still want stay, the newest of them up
// to Options.MergeKeep bytes: the older ones go first.
func TestKeptSecondSegmentCap(t *testing.T) {
	c, first, _ := keptSetUp(t)
	var sizes []int64
	for txid := first; txid <= c.Durable(); txid++ {
		info, err := os.Stat(filepath.Join(c.Dir(), FileName(txid, txid)))
		if err != nil {
			t.Fatal(err)
		}
		sizes = append(sizes, info.Size())
	}
	// The newest two, the chain start among them.
	c.opt.MergeKeep = sizes[2] + sizes[3]
	if err := done(c, c.Durable(), 0); err != nil {
		t.Fatal(err)
	}
	wantStaged(t, c, first, "gone", "gone", "kept", "staged")
	// A merge holds them all: none is wanted.
	if err := c.Named(c.Durable(), c.Durable()); err != nil {
		t.Fatal(err)
	}
	wantStaged(t, c, first, "gone", "gone", "gone", "staged")
}

// The chain start is the last file whose name is synced (Durable), not the
// last file staged: a crash before the folder syncs loses the name of a
// newer file, and the next start goes on from the one before it.
func TestMaintTipDurableOnly(t *testing.T) {
	c, first, _ := keptSetUp(t)
	c.opt.MergeKeep = 1
	last := c.Durable()
	// The file of last took its name, which the folder has not synced yet.
	c.durable.Store(last - 1)
	for txid := first; txid < last; txid++ {
		countFile(t, c, txid)
	}
	if err := c.Named(last-1, 0); err != nil {
		t.Fatal(err)
	}
	wantStaged(t, c, first, "gone", "gone", "staged", "staged")
	// The name of last is synced: the chain start moves on, and the file
	// before it goes.
	c.mu.Lock()
	c.setDurable(last)
	c.mu.Unlock()
	wantStaged(t, c, first, "gone", "gone", "gone", "staged")
}

// The maintenance does only to the files this run counted: kept files of
// an earlier run stay as they are, also when this run's head names their
// TXIDs, for the next start to compare with the replica.
func TestKeptOnlyThisRun(t *testing.T) {
	c, first, _ := keptSetUp(t)
	// Named, and read by a merge.
	if err := done(c, c.Durable(), 0); err != nil {
		t.Fatal(err)
	}
	wantStaged(t, c, first, "kept", "kept", "kept", "staged")
	db := openApp(t, c.Path())
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	opt := testOptions(t)
	opt.MergeKeep = 1
	c = open(t, c.Path(), opt)
	run(t, db, "INSERT INTO t VALUES (10)")
	step(t, c)
	if err := done(c, c.Durable(), c.Durable()); err != nil {
		t.Fatal(err)
	}
	wantStaged(t, c, first, "kept", "kept", "kept", "gone", "staged")
}

// Files the maintenance did not count stay as they are: a staged file not
// uploaded, one this run did not count, as one the start could not compare
// with the replica, a file whose name is not a staged file's, a kept file
// of another replica.
func TestMaintLeavesForeignFiles(t *testing.T) {
	c, first, _ := keptSetUp(t)
	c.opt.MergeKeep = 1
	others := map[string][]byte{
		"notes.txt":                    []byte("a note"),
		KeptName(FileName(1000, 1000)): []byte("of another replica"),
	}
	for name, b := range others {
		if err := os.WriteFile(filepath.Join(c.Dir(), name), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	// The snapshot the capturer alone started from, which it never counts.
	snapshot, err := os.ReadFile(filepath.Join(c.Dir(), FileName(1, 1)))
	if err != nil {
		t.Fatal(err)
	}
	others[FileName(1, 1)] = snapshot
	// The file of first+2 is not uploaded yet.
	for txid := first; txid < first+2; txid++ {
		countFile(t, c, txid)
	}
	if err := c.Named(c.Durable(), c.Durable()); err != nil {
		t.Fatal(err)
	}
	wantStaged(t, c, first, "gone", "gone", "staged", "staged")
	for name, want := range others {
		if b, err := os.ReadFile(filepath.Join(c.Dir(), name)); err != nil || !bytes.Equal(b, want) {
			t.Fatalf("%s: %q %v", name, b, err)
		}
	}
}

// Before a version whose floor passes the TXIDs after from up to to,
// Passing removes the files of those TXIDs the maintenance can, syncs the
// folder when it removed one, and gives the first TXID a file of the
// replica still holds, the chain start aside: the floor stops before it.
func TestFloorStopsAtStagedFile(t *testing.T) {
	c, first, _ := keptSetUp(t)
	c.opt.MergeKeep = 1
	for txid := first; txid <= c.Durable(); txid++ {
		countFile(t, c, txid)
	}
	var mu sync.Mutex
	var changes []Change
	SetTrace(func(ch Change) {
		mu.Lock()
		changes = append(changes, ch)
		mu.Unlock()
	})
	defer SetTrace(nil)
	// The head names them all, and the merges hold none: the snapshot of
	// TXID 1, which this run never counted, stays.
	c.named = c.Durable()
	held, err := c.Passing(0, c.Durable())
	if err != nil {
		t.Fatal(err)
	}
	if held != 1 {
		t.Fatalf("the floor stops before %d, want 1", held)
	}
	wantStaged(t, c, first, "gone", "gone", "gone", "staged")
	mu.Lock()
	n := len(changes)
	last := changes[n-1]
	mu.Unlock()
	if last.Kind != ChangeDirSync || last.Path != c.Dir() {
		t.Fatalf("the last change of Passing is %v, not the sync of the folder", last)
	}
	// Past the snapshot, only the chain start, which stays.
	if held, err = c.Passing(1, c.Durable()); err != nil || held != 0 {
		t.Fatalf("the floor stops before %d: %v", held, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(changes) != n {
		t.Fatalf("Passing with nothing removed changed %v", changes[n:])
	}
}
