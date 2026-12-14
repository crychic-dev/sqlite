// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/liustack/sqlite"
	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/internal/vfs"
)

// replicated makes the database name with queries, replicates it and
// closes it, and returns what it holds.
func replicated(t *testing.T, name string, cfg config, queries ...string) string {
	t.Helper()
	setUp(t, name, queries...)
	r := newReplica(t, name, cfg)
	syncNow(t, r)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	return dump(t, name)
}

// replace puts the database file from in place of the database name, as a
// copy by hand would: the WAL and shared memory go, the staging stays.
func replace(t *testing.T, name, from string) {
	t.Helper()
	b, err := os.ReadFile(from)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"-wal", "-shm"} {
		os.Remove(name + s)
	}
	if err := os.WriteFile(name, b, 0o644); err != nil {
		t.Fatal(err)
	}
}

// movedAside checks that RemoveLocal moved the database name aside, and
// that the copy there holds want.
func movedAside(t *testing.T, name, movedTo string, err error, want string) {
	t.Helper()
	if err != nil || movedTo == "" {
		t.Fatalf("RemoveLocal: %q %v, want the files moved aside", movedTo, err)
	}
	if got := dump(t, filepath.Join(movedTo, filepath.Base(name))); got != want {
		t.Fatalf("moved aside\n%s\nwant\n%s", got, want)
	}
	if left := localFiles(name); len(left) != 0 {
		t.Fatalf("left: %v", left)
	}
}

// sqliteName is the name SQLite gives the file it opens at name, which
// RemoveLocal works with and names its folder after: on macOS t.TempDir()
// is under /var, a link to /private/var.
func sqliteName(t *testing.T, name string) string {
	t.Helper()
	p, rc := vfs.FullPathname(name)
	if rc != vfs.OK && rc != vfs.OKSymlink {
		t.Fatalf("FullPathname %s: %d", name, rc)
	}
	return p
}

// Two databases whose pages are the same but for two of them swapped are
// told apart: the hash of a page holds its number. The local one is not
// the replica's, and is moved aside.
func TestRemoveLocalSwappedPages(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	replicated(t, name, cfg, "CREATE TABLE b(x INTEGER)", "INSERT INTO t VALUES (11)", "INSERT INTO b VALUES (22)")
	other := filepath.Join(t.TempDir(), "other.db")
	setUp(t, other, "CREATE TABLE b(x INTEGER)", "INSERT INTO t VALUES (22)", "INSERT INTO b VALUES (11)")
	want := dump(t, other)
	replace(t, name, other)
	rm, err := RemoveLocal(context.Background(), name, cfg.store())
	movedAside(t, name, rm.MovedTo, err, want)
}

// A replica that cannot be restored, though its head ends where the
// database is, does not hold the database: RemoveLocal moves it aside, and
// says why.
func TestRemoveLocalReplicaDamaged(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	replicated(t, name, cfg, "INSERT INTO t VALUES (1)")
	db := openApp(t, name)
	startOn(t, db, cfg)
	run(t, db, "INSERT INTO t VALUES (2)")
	if _, err := Sync(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	want := dump(t, name)
	// The snapshot, which every restore starts from.
	c, _, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	gone := 0
	for _, k := range keys(t, cfg) {
		if strings.Contains(k, "/9/") {
			if err := c.Delete(context.Background(), k); err != nil {
				t.Fatal(err)
			}
			gone++
		}
	}
	if gone == 0 {
		t.Fatalf("no snapshot in %v", keys(t, cfg))
	}
	rm, err := RemoveLocal(context.Background(), name, cfg.store())
	movedAside(t, name, rm.MovedTo, err, want)
	if rm.Why == nil {
		t.Fatal("RemoveLocal says no reason it moved the database aside")
	}
}

// A database put back from an older copy, beside the staging that ends
// where the replica ends, is moved aside: RemoveLocal stages and uploads
// nothing of it.
func TestRemoveLocalOlderCopy(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	replicated(t, name, cfg, "INSERT INTO t VALUES (1)")
	old := filepath.Join(t.TempDir(), "old.db")
	b, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(old, b, 0o644); err != nil {
		t.Fatal(err)
	}
	want := dump(t, old)
	db := openApp(t, name)
	startOn(t, db, cfg)
	run(t, db, "INSERT INTO t VALUES (2)")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	before := keys(t, cfg)
	replace(t, name, old)
	rm, err := RemoveLocal(context.Background(), name, cfg.store())
	movedAside(t, name, rm.MovedTo, err, want)
	if after := keys(t, cfg); !slices.Equal(after, before) {
		t.Fatalf("the replica holds %v, before %v", after, before)
	}
}

// RemoveLocal of a database the replica does not hold, with an empty
// replica and no staging, moves it aside and leaves nothing at the path,
// not a staging folder of its own.
func TestRemoveLocalEmptyReplica(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name, "INSERT INTO t VALUES (3)")
	want := dump(t, name)
	rm, err := RemoveLocal(context.Background(), name, cfg.store())
	movedAside(t, name, rm.MovedTo, err, want)
}

// A move aside that stopped half way goes on into the same folder the next
// time, and Start fails until it did.
func TestRemoveLocalMoveGoesOn(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name, "INSERT INTO t VALUES (4)")
	if err := os.MkdirAll(name+"-replica", 0o755); err != nil {
		t.Fatal(err)
	}
	want := dump(t, name)
	stop := errors.New("stopped")
	opened := sqliteName(t, name)
	movingHook = func(f string) error {
		if f == opened+"-replica" {
			return stop
		}
		return nil
	}
	movedTo, err := removeLocal(context.Background(), name, cfg.store())
	movingHook = nil
	if !errors.Is(err, stop) || movedTo == "" {
		t.Fatalf("RemoveLocal stopped: %q %v", movedTo, err)
	}
	// No database is made at the path meanwhile, which RemoveLocal would
	// never move over the one it moved aside.
	if db, err := sqlite.Open(name); err == nil || !strings.Contains(err.Error(), "RemoveLocal") {
		if err == nil {
			db.Close()
		}
		t.Fatalf("sqlite.Open while a move aside did not end: %v", err)
	}
	again, err := removeLocal(context.Background(), name, cfg.store())
	if again != movedTo {
		t.Fatalf("RemoveLocal again moved into %q, the first into %q (%v)", again, movedTo, err)
	}
	movedAside(t, name, again, err, want)
	if _, err := os.Stat(filepath.Join(movedTo, filepath.Base(name)+"-replica")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(intentName(name)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the note of the move is left: %v", err)
	}
}

// RemoveLocal through a symbolic link removes the files of the database it
// names, as SQLite opens them.
func TestRemoveLocalSymlink(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symbolic links need privileges on windows")
	}
	cfg := testConfig(t)
	dir := t.TempDir()
	name := filepath.Join(dir, "real.db")
	replicated(t, name, cfg, "INSERT INTO t VALUES (5)")
	alias := filepath.Join(dir, "alias.db")
	if err := os.Symlink("real.db", alias); err != nil {
		t.Fatal(err)
	}
	movedTo, err := removeLocal(context.Background(), alias, cfg.store())
	if err != nil || movedTo != "" {
		t.Fatalf("RemoveLocal: %q %v", movedTo, err)
	}
	if left := localFiles(name); len(left) != 0 {
		t.Fatalf("left: %v", left)
	}
}

// No process opens the database between the check and the removal: a
// write tried then fails, and is not lost.
func TestRemoveLocalHoldsTheDatabase(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	replicated(t, name, cfg, "INSERT INTO t VALUES (6)")
	var wrote error
	removeChecked = func() {
		raw, err := openOutside(name)
		if err != nil {
			wrote = err
			return
		}
		defer raw.Close()
		wrote = raw.Exec("INSERT INTO t VALUES (7)")
	}
	movedTo, err := removeLocal(context.Background(), name, cfg.store())
	removeChecked = nil
	if err != nil || movedTo != "" {
		t.Fatalf("RemoveLocal: %q %v", movedTo, err)
	}
	if wrote == nil {
		t.Fatal("a write between the check and the removal went through")
	}
	// The note keeps it out, not only the lock of the connection, which
	// windows closes before it removes the files.
	if !strings.Contains(wrote.Error(), "RemoveLocal") {
		t.Fatalf("the write between the check and the removal failed for %v, not for the note of RemoveLocal", wrote)
	}
}

// openOutside opens the database name from outside the driver, as another
// program would, and waits for no lock.
func openOutside(name string) (*csqlite.Conn, error) {
	return csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
}

// A RemoveLocal stopped once it wrote the note of its move, before it made
// the folder, goes on the next time: the folder is made, and the files
// moved into it. A rename that fails because the folder is not there is
// not a file already moved.
func TestRemoveLocalFolderNotMade(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name, "INSERT INTO t VALUES (8)")
	want := dump(t, name)
	dir := name + ".removed-stopped"
	if err := os.WriteFile(intentName(name), []byte(filepath.Base(dir)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	movedTo, err := removeLocal(context.Background(), name, cfg.store())
	if dir = filepath.Join(filepath.Dir(sqliteName(t, name)), filepath.Base(dir)); movedTo != dir {
		t.Fatalf("RemoveLocal moved into %q, the note says %q (%v)", movedTo, dir, err)
	}
	movedAside(t, name, movedTo, err, want)
}

// A RemoveLocal killed half way through its move leaves the database where
// no program opens it: sqlite.Open fails, and makes no empty database whose
// first connection would delete a WAL left at the path. The next RemoveLocal
// moves the rest, and the database moved aside holds every commit, also
// those that were only in the WAL.
func TestRemoveLocalKilledThenOpened(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name, "INSERT INTO t VALUES (1)")
	// A writer killed once it committed: the row is in the WAL only.
	raw, err := openOutside(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.Exec("INSERT INTO t VALUES (2)"); err != nil {
		t.Fatal(err)
	}
	if err := raw.NoCheckpointOnClose(); err != nil {
		t.Fatal(err)
	}
	raw.Close()
	a := startProc(t, cfg)
	if out := a.must("remove-hang " + name); out != "moving" {
		t.Fatalf("remove-hang: %q", out)
	}
	a.kill()
	// The program starts as the docs say.
	down := Store{URL: "s3://bucket/app.db?endpoint=http://127.0.0.1:1&region=us-east-1"}
	db, err := sqlite.Open(name)
	if err == nil {
		err = Start(context.Background(), db, down)
		db.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "RemoveLocal") {
		t.Fatalf("the program opened a database whose RemoveLocal did not end: %v", err)
	}
	movedTo, err := removeLocal(context.Background(), name, down)
	if err != nil || movedTo == "" {
		t.Fatalf("RemoveLocal again: %q %v", movedTo, err)
	}
	if left := localFiles(name); len(left) != 0 {
		t.Fatalf("left: %v", left)
	}
	moved := openDB(t, filepath.Join(movedTo, "app.db"))
	var n int
	if err := moved.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil || n != 2 {
		t.Fatalf("the database moved aside holds %d rows (%v), want 2", n, err)
	}
}

// RemoveLocal of a database in a linked folder acts on the files SQLite
// opens at that name, named as SQLite names them: also with ".." after the
// link, which SQLite takes from the folder the link points to, and on
// windows, where SQLite follows no link. A move aside that stopped at its
// first file goes on the next time, which opens the database while the
// note of the move keeps every other open out.
func TestRemoveLocalLinkedFolder(t *testing.T) {
	base := t.TempDir()
	target := filepath.Join(base, "real", "sub")
	if err := os.MkdirAll(target, 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(base, "link")
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("no symbolic link here: %v", err)
	}
	// Not reached: the files are moved aside.
	down := Store{URL: "s3://bucket/app.db?endpoint=http://127.0.0.1:1&region=us-east-1"}
	sep := string(filepath.Separator)
	for _, name := range []string{link + sep + "app.db", link + sep + ".." + sep + "up.db"} {
		setUp(t, name, "INSERT INTO t VALUES (1)")
		want := dump(t, name)
		opened := sqliteName(t, name)
		stop := errors.New("stopped")
		movingHook = func(f string) error {
			if f == opened {
				return stop
			}
			return nil
		}
		ctx := context.Background()
		movedTo, err := removeLocal(ctx, name, down)
		movingHook = nil
		if !errors.Is(err, stop) || filepath.Dir(movedTo) != filepath.Dir(opened) {
			t.Fatalf("RemoveLocal of %s: %q %v, want it stopped as it moved %s", name, movedTo, err, opened)
		}
		again, err := removeLocal(ctx, name, down)
		if err != nil || again != movedTo {
			t.Fatalf("RemoveLocal of %s again: %q %v, the first moved into %q", name, again, err, movedTo)
		}
		if got := dump(t, filepath.Join(movedTo, filepath.Base(opened))); got != want {
			t.Fatalf("moved aside\n%s\nwant\n%s", got, want)
		}
		if left := localFiles(opened); len(left) != 0 {
			t.Fatalf("left: %v", left)
		}
	}
}

// removeLocal is RemoveLocal, and gives where it moved the database.
func removeLocal(ctx context.Context, name string, s Store) (string, error) {
	rm, err := RemoveLocal(ctx, name, s)
	return rm.MovedTo, err
}

// A program that makes the database while RemoveLocal, which found staged
// files and no database, is under way keeps it: RemoveLocal fails and
// moves nothing, and the commit that program made is in the database at
// its name.
func TestRemoveLocalNoDbRacesCreate(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	replicated(t, name, cfg, "INSERT INTO t VALUES (1)")
	for _, s := range []string{"", "-wal", "-shm"} {
		if err := os.Remove(name + s); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	}
	var db *sql.DB
	noDBHook = func() {
		db = openApp(t, name)
		run(t, db, "CREATE TABLE mine(x)", "INSERT INTO mine VALUES (7)")
	}
	t.Cleanup(func() { noDBHook = nil })
	movedTo, err := removeLocal(context.Background(), name, cfg.store())
	if db == nil {
		t.Fatal("RemoveLocal did not find the database missing")
	}
	if err == nil {
		t.Errorf("RemoveLocal with a database made meanwhile: moved into %q, want an error", movedTo)
	}
	var x int
	if err := db.QueryRow("SELECT x FROM mine").Scan(&x); err != nil || x != 7 {
		t.Fatalf("the commit made meanwhile: %d %v", x, err)
	}
	if _, err := os.Stat(name); err != nil {
		t.Fatalf("the database made meanwhile is gone from its name: %v", err)
	}
	if _, err := os.Stat(intentName(sqliteName(t, name))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the note of RemoveLocal stays: %v", err)
	}
}
