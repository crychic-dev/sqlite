// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package csqlite

import (
	"path/filepath"
	"testing"
)

// WatchCommits sees each call that committed in WAL mode, by any way into
// SQLite, and no call that did not: a read, a write of a transaction still
// open, a rollback, a write that changed no page.
func TestWatchCommits(t *testing.T) {
	c, err := openRaw(t, filepath.Join(t.TempDir(), "w.db"), OpenReadWrite|OpenCreate)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, q := range []string{"PRAGMA journal_mode=WAL", "CREATE TABLE t(x PRIMARY KEY)"} {
		if err := c.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	c.WatchCommits(true)
	exec := func(q string, want bool) {
		t.Helper()
		if err := c.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if got := c.TakeCommitted(); got != want {
			t.Fatalf("%s: committed %v, want %v", q, got, want)
		}
	}
	exec("INSERT INTO t VALUES (1)", true)
	exec("SELECT * FROM t", false)
	exec("BEGIN", false)
	exec("INSERT INTO t VALUES (2)", false)
	exec("COMMIT", true)
	exec("BEGIN IMMEDIATE", false)
	exec("INSERT INTO t VALUES (3)", false)
	exec("ROLLBACK", false)
	// A write that changes no page writes no frame: the driver counts it
	// by its write lock instead.
	exec("INSERT OR IGNORE INTO t VALUES (1)", false)

	// A step, and a reset that ends a write read halfway.
	s, _, err := c.Prepare("INSERT INTO t VALUES (4), (5) RETURNING x")
	if err != nil {
		t.Fatal(err)
	}
	if row, err := s.Step(); err != nil || !row {
		t.Fatalf("step: %v %v", row, err)
	}
	if c.TakeCommitted() {
		t.Fatal("a write with rows still to read committed")
	}
	if err := s.Reset(); err != nil {
		t.Fatal(err)
	}
	if !c.TakeCommitted() {
		t.Fatal("the reset that ended the write did not count")
	}
	if err := s.Finalize(); err != nil {
		t.Fatal(err)
	}

	c.WatchCommits(false)
	exec("INSERT INTO t VALUES (6)", false)
}
