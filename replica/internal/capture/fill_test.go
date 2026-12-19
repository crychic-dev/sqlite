// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package capture

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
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

// fillSource makes a database to fill from, and gives a plan of a fill of
// it, as the replicator gives one.
func fillSource(t *testing.T, dir string) Plan {
	t.Helper()
	src := filepath.Join(dir, "src.db")
	post, page1 := fileOf(t, src, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	return Plan{How: Fill, Fill: src, At: Point{TXID: 3, State: post}, Page1: page1}
}

// userVersion is PRAGMA user_version of the database name, read on a
// connection of its own.
func userVersion(t *testing.T, name string) (v int, tables int) {
	t.Helper()
	raw, err := csqlite.Open(name, csqlite.OpenReadOnly|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	got, err := pragma(raw, "user_version")
	if err != nil {
		t.Fatal(err)
	}
	if v, err = strconv.Atoi(got); err != nil {
		t.Fatal(err)
	}
	n, err := pragma(raw, "page_count")
	if err != nil {
		t.Fatal(err)
	}
	if tables, err = strconv.Atoi(n); err != nil {
		t.Fatal(err)
	}
	return v, tables - 1
}

// A fill checks, under SQLite's write lock of the database it copies into,
// that the WAL still ends where the read of the start found it: a
// commit since then that leaves the database empty, a
// PRAGMA user_version, is not copied over. One of this process after the
// attach, one of another process after the driver's write lock and before
// the copy, and one of another process that checkpointed TRUNCATE twice,
// the second killed between the two copies of the header of the WAL index,
// so that the index was rebuilt from an empty WAL: the read of the start
// kept the first checkpoint from taking the commit out of the WAL. Each
// time the fill copies nothing and the commit stays.
func TestFillWALEndReadsNow(t *testing.T) {
	for _, how := range []string{"this process", "another process", "truncated"} {
		t.Run(how, func(t *testing.T) {
			dir := t.TempDir()
			p := fillSource(t, dir)
			name := filepath.Join(dir, "app.db")
			app := openApp(t, name)
			if err := app.Ping(); err != nil {
				t.Fatal(err)
			}
			opt := testOptions(t)
			opt.Start = func(l Local) (Plan, error) {
				if !l.Empty {
					t.Error("not empty at the start")
				}
				if how == "this process" {
					if _, err := app.Exec("PRAGMA user_version = 42"); err != nil {
						t.Error(err)
					}
				}
				return p, nil
			}
			switch how {
			case "another process":
				fillWindow = func() { runOutside(t, name, "PRAGMA user_version = 42") }
			case "truncated":
				fillWindow = func() {
					raw, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
					if err != nil {
						t.Fatal(err)
					}
					defer raw.Close()
					if err := raw.Exec("PRAGMA user_version = 42"); err != nil {
						t.Fatal(err)
					}
					raw.Checkpoint(csqlite.CheckpointTruncate)
					// The second TRUNCATE, killed as it wrote the header of
					// the index: the next read rebuilds it from the WAL.
					raw.Checkpoint(csqlite.CheckpointTruncate)
					other, err := csqlite.Open(name, csqlite.OpenReadOnly|csqlite.OpenNoMutex, "")
					if err != nil {
						t.Fatal(err)
					}
					defer other.Close()
					recoverIndex(t, other, name)
				}
			}
			defer func() { fillWindow = nil }()
			if _, err := Open(context.Background(), name, opt); !errors.Is(err, ErrChanged) {
				t.Fatalf("Open: %v, want ErrChanged", err)
			}
			if v, tables := userVersion(t, name); v != 42 || tables != 0 {
				t.Fatalf("user_version %d and %d pages past page 1 after the fill, want 42 and none", v, tables)
			}
			if _, ok, err := ReadFill(realPath(t, name)); ok || err != nil {
				t.Fatalf("the mark of the copy given up is still there (%v)", err)
			}
		})
	}
}

// Two WAL headers end at the same place only with the same last frame,
// its checksum and both salts.
func TestSameEnd(t *testing.T) {
	a := csqlite.WALHeader{MaxFrame: 5, Checksum: [2]uint32{1, 2}, Salt: [8]byte{1, 2, 3, 4, 5, 6, 7, 8}, Change: 3}
	if b := a; !sameEnd(a, b) {
		t.Fatal("the same header")
	}
	b := a
	b.Change++
	if !sameEnd(a, b) {
		t.Fatal("another count of commits ends at the same frame")
	}
	for _, edit := range []func(*csqlite.WALHeader){
		func(h *csqlite.WALHeader) { h.MaxFrame++ },
		func(h *csqlite.WALHeader) { h.Salt[0]++ },
		func(h *csqlite.WALHeader) { h.Salt[7]++ },
		func(h *csqlite.WALHeader) { h.Checksum[1]++ },
	} {
		b := a
		edit(&b)
		if sameEnd(a, b) {
			t.Fatalf("%+v ends where %+v does", b, a)
		}
	}
}

// Another process commits once the copy of a fill committed and before the
// capturer pins the database it copied: page 1 staged
// alone would make a state the database never had, the other pages of the
// copy and page 1 of the commit, unless the commit changed page 1 alone.
// A row, or a table (page 1 and a page at the end), gives a full copy of
// the database as pinned. A user_version alone gives page 1.
func TestFillConcurrentCommitFullCopy(t *testing.T) {
	for _, c := range []struct {
		name    string
		queries []string
		full    bool
	}{
		{"a row and user_version", []string{"PRAGMA user_version = 5", "INSERT INTO t VALUES (9)"}, true},
		{"a table", []string{"CREATE TABLE u(x)"}, true},
		{"user_version", []string{"PRAGMA user_version = 5"}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			p := fillSource(t, dir)
			name := filepath.Join(dir, "app.db")
			app := openApp(t, name)
			if err := app.Ping(); err != nil {
				t.Fatal(err)
			}
			afterFill = func() error {
				runOutside(t, name, c.queries...)
				return nil
			}
			defer func() { afterFill = nil }()
			opt := testOptions(t)
			opt.Start = func(Local) (Plan, error) { return p, nil }
			cp := open(t, name, opt)
			staged, err := stagedFiles(cp.Dir())
			if err != nil || len(staged) != 1 {
				t.Fatalf("staged %+v %v, want one file", staged, err)
			}
			f := staged[0]
			if f.TXID() != p.At.TXID+1 || f.Header.Full != c.full || cp.FullCopies() != map[bool]int{true: 1}[c.full] {
				t.Fatalf("staged TXID %d, full %v, %d full copies, want TXID %d, full %v", f.TXID(), f.Header.Full, cp.FullCopies(), p.At.TXID+1, c.full)
			}
			if pages := pagesIn(t, f.Name); !c.full && (f.Header.Pre != p.At.State || !slices.Equal(pages, []uint32{1})) {
				t.Fatalf("staged pages %v after %v, want page 1 alone after %v", pages, f.Header.Pre, p.At.State)
			}
			if err := cp.Close(); err != nil {
				t.Fatal(err)
			}
			app.Close()
			db, err := os.Open(name)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if got := fileState(t, db, 4096); got != f.Post {
				t.Fatalf("the database is %v, the staged file leaves %v", got, f.Post)
			}
		})
	}
}

// pagesIn lists the page numbers of the staged file name, in order.
func pagesIn(t *testing.T, name string) []uint32 {
	t.Helper()
	r, err := os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	dec, err := lsr.NewDecoder(r)
	if err != nil {
		t.Fatal(err)
	}
	var pages []uint32
	for {
		p, err := dec.Next()
		if errors.Is(err, io.EOF) {
			return pages
		} else if err != nil {
			t.Fatal(err)
		}
		pages = append(pages, p.Pgno)
	}
}

// The mark of a fill is written and removed through the trace of SetTrace,
// so that the tests that play a power loss see it: made, written and
// synced under a temporary name, renamed, the folder synced, and removed
// with the folder synced again.
func TestFillMarkTraced(t *testing.T) {
	name := filepath.Join(t.TempDir(), "app.db")
	if err := os.MkdirAll(name+"-replica", 0o755); err != nil {
		t.Fatal(err)
	}
	var got []string
	SetTrace(func(c Change) {
		s := strconv.Itoa(int(c.Kind)) + " " + filepath.Base(c.Path)
		if c.Kind == ChangeRename {
			s += " " + filepath.Base(c.To)
		}
		if c.Kind == ChangeWritten {
			b, err := os.ReadFile(c.Path)
			if err != nil {
				t.Error(err)
			}
			s += " " + strconv.Itoa(len(b))
		}
		got = append(got, s)
	})
	defer SetTrace(nil)
	m := FillMark{TXID: 3, Page1: make([]byte, 512)}
	if err := WriteFill(name, m); err != nil {
		t.Fatal(err)
	}
	if err := DropFill(name); err != nil {
		t.Fatal(err)
	}
	size := strconv.Itoa(fillFixed + len(m.Page1) + 8)
	want := []string{
		strconv.Itoa(int(ChangeCreate)) + " fill.tmp",
		strconv.Itoa(int(ChangeWritten)) + " fill.tmp " + size,
		strconv.Itoa(int(ChangeSync)) + " fill.tmp",
		strconv.Itoa(int(ChangeRename)) + " fill.tmp fill",
		strconv.Itoa(int(ChangeDirSync)) + " app.db-replica",
		strconv.Itoa(int(ChangeRemove)) + " fill",
		strconv.Itoa(int(ChangeDirSync)) + " app.db-replica",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("traced\n%q\nwant\n%q", got, want)
	}
}
