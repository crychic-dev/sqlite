// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package capture

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/internal/replhook"
)

// recoverIndex leaves the two copies of the header of the WAL index apart,
// as a process killed while it wrote them leaves them (walIndexWriteHdr
// writes one, then the other), and begins a read on raw: SQLite rebuilds the
// index from the WAL file (walIndexRecover), and the count of commits it
// keeps there (iChange), which the WAL file does not hold, starts again at 0.
func recoverIndex(t *testing.T, raw *csqlite.Conn, name string) {
	t.Helper()
	f, err := os.OpenFile(name+"-shm", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	// The second copy starts at byte 48, its iChange 8 bytes in.
	b := make([]byte, 1)
	if _, err := f.ReadAt(b, 48+8); err != nil {
		t.Fatal(err)
	}
	b[0] ^= 0xff
	if _, err := f.WriteAt(b, 48+8); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := beginRead(raw); err != nil {
		t.Fatal(err)
	}
	defer raw.Exec("ROLLBACK")
	h, err := raw.WALHeader()
	if err != nil {
		t.Fatal(err)
	}
	if h.Change != 0 {
		t.Fatalf("the index was not rebuilt: %d commits counted", h.Change)
	}
}

// Another process checkpoints, and its index is rebuilt in between, which
// sets the count of commits to 0: a commit not staged yet (A) must not leave
// the WAL before it is staged, nor the count of the commits that came after
// (B, or none) make the capturer take the WAL for one it followed. Either
// would stage a state the database never was in, a database with B but
// without A, which a restore would give with no error.
func TestHoldAgainstRecoveredIndex(t *testing.T) {
	for _, after := range []bool{false, true} {
		t.Run(fmt.Sprintf("commit after %v", after), func(t *testing.T) {
			name := filepath.Join(t.TempDir(), "x.db")
			runOutside(t, name, "CREATE TABLE a(x)", "CREATE TABLE b(x)")
			c := open(t, name, testOptions(t))
			db := openApp(t, name)
			raw, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
			if err != nil {
				t.Fatal(err)
			}
			defer raw.Close()
			// The capturer stages where the count is 0, as after a
			// rebuild of the index.
			recoverIndex(t, raw, name)
			step(t, c)
			copies := c.FullCopies()

			run(t, db, "INSERT INTO a VALUES ('A')")
			recoverIndex(t, raw, name)
			n, _, err := raw.Checkpoint(csqlite.CheckpointTruncate)
			if err == nil && n == 0 {
				t.Error("the other process took A out of the WAL before it was staged")
			} else if !busy(err) {
				t.Fatalf("checkpoint: %d frames left, %v", n, err)
			}
			if after {
				run(t, db, "INSERT INTO b VALUES ('B')")
			}
			step(t, c)
			sameAs(t, c, name)
			// The count does not match the commits in the WAL: a full copy,
			// reported, though nothing was missed.
			if got := c.FullCopies() - copies; got != 1 {
				t.Fatalf("%d full copies, want 1", got)
			}
		})
	}
}

// letGo lets go of the read c keeps, which it never does while it stages: a
// checkpoint of another process can then take frames not staged out of the
// WAL.
func letGo(c *Capturer) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.letGo()
}

// Another process writes and checkpoints between two steps: its checkpoint
// cannot start the WAL over, and its commit and the ones after are staged
// from the WAL, with no full copy.
func TestHoldAgainstOtherCheckpoint(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	runOutside(t, name, "CREATE TABLE a(x)", "CREATE TABLE b(x)")
	c := open(t, name, testOptions(t))
	db := openApp(t, name)
	run(t, db, "INSERT INTO a VALUES (1)")
	step(t, c)
	raw, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	for _, mode := range []int{csqlite.CheckpointPassive, csqlite.CheckpointTruncate, csqlite.CheckpointRestart} {
		if err := raw.Exec("INSERT INTO a VALUES (randomblob(3000))"); err != nil {
			t.Fatal(err)
		}
		n, done, err := raw.Checkpoint(mode)
		switch {
		case mode == csqlite.CheckpointPassive && err != nil:
			t.Fatal(err)
		case mode != csqlite.CheckpointPassive && !busy(err):
			t.Fatalf("checkpoint %d: %d of %d frames copied, %v", mode, done, n, err)
		}
		run(t, db, "INSERT INTO b VALUES (randomblob(3000))")
	}
	step(t, c)
	if n := c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies", n)
	}
	sameAs(t, c, name)
}

// The read c keeps is kept across a RESTART past the WAL limit. Right after
// the RESTART, before the next read, another process commits (A), its index
// is rebuilt, which sets the count of commits back to 0, it checkpoints
// TRUNCATE and commits again (B): A must not leave the WAL before it is
// staged. Were it copied into the database and the WAL started over, the
// capturer would find one commit counted and one in the WAL, and stage B
// alone: a state with B and without A, which the database never was in.
func TestHoldAcrossRestart(t *testing.T) {
	// The WAL the RESTART copies is empty, or holds a commit: then the
	// commit A starts it over.
	for _, frames := range []bool{false, true} {
		t.Run(fmt.Sprintf("frames %v", frames), func(t *testing.T) { testHoldAcrossRestart(t, frames) })
	}
}

func testHoldAcrossRestart(t *testing.T, frames bool) {
	name := filepath.Join(t.TempDir(), "x.db")
	runOutside(t, name, "CREATE TABLE a(x)", "CREATE TABLE b(x)", "INSERT INTO a VALUES ('A0')")
	c := open(t, name, testOptions(t))
	raw, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if frames {
		if err := raw.Exec("INSERT INTO a VALUES ('A1')"); err != nil {
			t.Fatal(err)
		}
	}
	// The capturer stages where the count is 0, as after a rebuild of the
	// index.
	recoverIndex(t, raw, name)
	step(t, c)
	copies, restarts := c.FullCopies(), c.walRestarts.Load()

	captures := restartWith(t, c, func() {
		if err := raw.Exec("INSERT INTO a VALUES ('A')"); err != nil {
			t.Fatal(err)
		}
		recoverIndex(t, raw, name)
		n, _, err := raw.Checkpoint(csqlite.CheckpointTruncate)
		if err == nil && n == 0 {
			t.Error("the other process took A out of the WAL before it was staged")
		} else if !busy(err) {
			t.Errorf("checkpoint: %d frames left, %v", n, err)
		}
		if err := raw.Exec("INSERT INTO b VALUES ('B')"); err != nil {
			t.Fatal(err)
		}
	})
	if captures != 2 || c.walRestarts.Load() != restarts+1 {
		t.Fatalf("no RESTART: %d captures after it started, %d restarts", captures, c.walRestarts.Load()-restarts)
	}
	step(t, c)
	sameAs(t, c, name)
	// The count does not match the commits in the WAL: a full copy, though
	// nothing was missed.
	if got := c.FullCopies() - copies; got != 1 {
		t.Fatalf("%d full copies, want 1", got)
	}
}

// restartWith checkpoints the WAL of c, past a limit of one byte, as a
// writer that gives the driver's write lock back would: a RESTART follows.
// between runs once the RESTART ended, before the next capture begins its
// read. It returns the captures from the start of stageLocked on: 2 when
// between ran.
func restartWith(t *testing.T, c *Capturer, between func()) int {
	t.Helper()
	unlock, err := replhook.Lock(context.Background(), c.path)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	// The capture of stageLocked is the first after its hook, the one
	// checkpointHeld runs once the RESTART ended the second.
	captures := -1
	stageLockedHook = func() { captures = 0 }
	captureHook = func(start bool) {
		if !start || captures < 0 {
			return
		}
		if captures++; captures == 2 {
			between()
		}
	}
	defer func() { stageLockedHook, captureHook = nil, nil }()
	if err := c.checkpointHeld(1); err != nil {
		t.Fatal(err)
	}
	return captures
}
