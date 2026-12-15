// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package capture

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/replica/internal/lsr"
)

// A copy into an empty database (Plan.Fill) that stops once copied, as a
// crash would, leaves its mark. An Open told to go on from the state
// copied (Plan.At with its page 1) stages page 1, which SQLite changed, as
// the next TXID, and no full copy. (The replicator never tells it so: a
// start after such a crash stages a full copy.)
func TestFillStopped(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src.db")
	db := openApp(t, src)
	run(t, db, "PRAGMA journal_mode=DELETE", "CREATE TABLE t(x)", "INSERT INTO t VALUES (1), (2)", "PRAGMA user_version=9")
	db.Close()
	f, err := os.Open(src)
	if err != nil {
		t.Fatal(err)
	}
	post := fileState(t, f, 4096)
	page1 := make([]byte, 4096)
	if _, err := f.ReadAt(page1, 0); err != nil {
		t.Fatal(err)
	}
	f.Close()
	const txid = 7
	var replica [16]byte
	replica[0] = 1

	name := filepath.Join(dir, "app.db")
	app := openApp(t, name+"?_pragma=user_version(3)")
	if err := app.Ping(); err != nil {
		t.Fatal(err)
	}
	// More connections: each writes user_version into the WAL, which the
	// copy goes on top of.
	var conns []*sql.Conn
	for range 3 {
		c, err := app.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, c)
	}
	for _, c := range conns {
		c.Close()
	}
	if st, err := os.Stat(name + "-wal"); err != nil || st.Size() == 0 {
		t.Fatalf("no frame in the WAL before the copy: %v", err)
	}
	stop := errors.New("stopped")
	afterFill = func() error { return stop }
	opt := testOptions(t)
	opt.Start = func(Local) (Plan, error) {
		return Plan{How: Fill, Replica: replica, Fill: src, At: Point{TXID: txid, State: post}, Page1: page1}, nil
	}
	_, err = Open(context.Background(), name, opt)
	afterFill = nil
	if !errors.Is(err, stop) {
		t.Fatalf("Open: %v", err)
	}
	var n int
	if err := app.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil || n != 2 {
		t.Fatalf("copied: %d rows %v", n, err)
	}
	m, ok, err := ReadFill(realPath(t, name))
	if err != nil || !ok || m.TXID != txid || m.State != post || m.Replica != replica || string(m.Page1) != string(page1) {
		t.Fatalf("the mark: %+v %t %v", m.TXID, ok, err)
	}

	opt.Start = func(l Local) (Plan, error) {
		if l.Empty {
			t.Error("empty after the copy")
		}
		return Plan{How: At, Replica: replica, At: Point{TXID: m.TXID, State: m.State}, Page1: m.Page1}, nil
	}
	c := open(t, name, opt)
	if c.FullCopies() != 0 || c.TXID() != txid+1 {
		t.Fatalf("TXID %d with %d full copies, want %d and none", c.TXID(), c.FullCopies(), txid+1)
	}
	staged, err := stagedFiles(c.Dir())
	if err != nil || len(staged) != 1 || staged[0].Header.Pre != post {
		t.Fatalf("staged %+v %v", staged, err)
	}
	// The staged file leads to the database as it is.
	run(t, app, "INSERT INTO t VALUES (3)")
	step(t, c)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	app.Close()
	g, err := os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	last, err := stagedFiles(c.Dir())
	if err != nil {
		t.Fatal(err)
	}
	if got := fileState(t, g, 4096); got != last[len(last)-1].Post {
		t.Fatalf("the database's checksum %s, the staged files end at %s", got, last[len(last)-1].Post)
	}
}

// A write of another program to the new database after it was found empty
// and before the copy is never written over: the copy gives up with
// ErrNotEmpty, the write stays, and so does nothing of the copy.
func TestRestoreWindowWrite(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src.db")
	db := openApp(t, src)
	run(t, db, "PRAGMA journal_mode=DELETE", "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	db.Close()
	page1 := make([]byte, 4096)
	f, err := os.Open(src)
	if err != nil {
		t.Fatal(err)
	}
	post := fileState(t, f, 4096)
	f.ReadAt(page1, 0)
	f.Close()
	name := filepath.Join(dir, "app.db")
	app := openApp(t, name)
	if err := app.Ping(); err != nil {
		t.Fatal(err)
	}
	fillWindow = func() { runOutside(t, name, "CREATE TABLE theirs(x)") }
	defer func() { fillWindow = nil }()
	opt := testOptions(t)
	opt.Start = func(Local) (Plan, error) {
		return Plan{How: Fill, Fill: src, At: Point{TXID: 3, State: post}, Page1: page1}, nil
	}
	if _, err := Open(context.Background(), name, opt); !errors.Is(err, ErrNotEmpty) {
		t.Fatalf("Open: %v, want ErrNotEmpty", err)
	}
	// The mark goes with the copy it was for: an Open after it does not go
	// on from a state the database never had.
	if _, ok, err := ReadFill(realPath(t, name)); ok || err != nil {
		t.Fatalf("the mark of the copy given up is still there (%v)", err)
	}
	var tables string
	if err := app.QueryRow("SELECT group_concat(name) FROM sqlite_schema").Scan(&tables); err != nil || tables != "theirs" {
		t.Fatalf("tables %q %v", tables, err)
	}
}

// fileOf makes the database file name, in rollback journal mode, with
// queries, and gives its state and page 1.
func fileOf(t *testing.T, name string, queries ...string) (lsr.State, []byte) {
	t.Helper()
	raw, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenCreate|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range append([]string{"PRAGMA journal_mode=DELETE"}, queries...) {
		if err := raw.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	page1 := make([]byte, 4096)
	if _, err := f.ReadAt(page1, 0); err != nil {
		t.Fatal(err)
	}
	return fileState(t, f, 4096), page1
}
