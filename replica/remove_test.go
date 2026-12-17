// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/liustack/sqlite"
	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/internal/vfs"
	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/lsr"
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
	if _, err := syncDB(context.Background(), db); err != nil {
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

// lateCommit opens the database name as a short command would before
// RemoveLocal writes its note, runs RemoveLocal with store, and has the
// command take its first lock and commit, as a connection that waited for
// the lock RemoveLocal held: the commit must fail. On unix it comes once
// RemoveLocal removed the database or moved it aside, and after the call
// after. Windows moves and removes no file open: RemoveLocal fails and
// leaves its note, which refuses the commit, and once the command closed,
// RemoveLocal again goes on, and after runs then. It gives where
// RemoveLocal moved the files.
func lateCommit(t *testing.T, name string, store Store, after func()) string {
	t.Helper()
	raw, err := openOutside(name)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	movedTo, rmErr := removeLocal(context.Background(), name, store)
	t.Logf("RemoveLocal: %q %v", movedTo, rmErr)
	windows := runtime.GOOS == "windows"
	if windows {
		if rmErr == nil {
			t.Fatal("RemoveLocal with the database open returned nil")
		}
		if _, err := os.Stat(intentName(sqliteName(t, name))); err != nil {
			t.Fatalf("the note of the RemoveLocal that failed: %v", err)
		}
	} else if after != nil {
		after()
	}
	err = raw.Exec("INSERT INTO t VALUES (9)")
	switch {
	case err == nil:
		t.Fatalf("a commit after RemoveLocal (%q, %v) returned nil", movedTo, rmErr)
	case windows && !strings.Contains(err.Error(), "RemoveLocal"):
		t.Fatalf("a commit while the note of RemoveLocal is there: %v, want it refused by the note", err)
	}
	t.Logf("the late commit: %v", err)
	if windows {
		raw.Close()
		if movedTo, rmErr = removeLocal(context.Background(), name, store); rmErr != nil {
			t.Fatalf("RemoveLocal again once the command closed: %v", rmErr)
		}
		if after != nil {
			after()
		}
	}
	return movedTo
}

// A connection opened before RemoveLocal wrote its note, that takes its
// first lock once RemoveLocal removed the database, commits nothing.
func TestRemoveLocalOpenDuringCompare(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	replicated(t, name, cfg, "INSERT INTO t VALUES (1)")
	lateCommit(t, name, cfg.store(), nil)
	if left := localFiles(name); len(left) != 0 {
		t.Fatalf("left beside the database removed: %v", left)
	}
}

// Nor does one that takes its first lock once RemoveLocal moved the
// database aside: the path no longer names the file it holds.
func TestRemoveLocalMoveBranchLateLock(t *testing.T) {
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name, "INSERT INTO t VALUES (1)")
	down := Store{URL: "s3://bucket/app.db?endpoint=http://127.0.0.1:1&region=us-east-1"}
	movedTo := lateCommit(t, name, down, nil)
	if movedTo == "" {
		t.Fatal("RemoveLocal moved nothing aside")
	}
	if left := localFiles(name); len(left) != 0 {
		t.Fatalf("left beside the database moved: %v", left)
	}
	moved := openDB(t, filepath.Join(movedTo, "app.db"))
	var n int
	if err := moved.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil || n != 1 {
		t.Fatalf("the database moved aside holds %d rows (%v), want 1", n, err)
	}
}

// Nor once a new database was made at the path after the move, as the
// restore of the next Start makes it: the connection holds the file moved
// aside, and the WAL at the path is the new database's.
func TestRemoveLocalMoveBranchLateLockNewDb(t *testing.T) {
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name, "INSERT INTO t VALUES (1)")
	down := Store{URL: "s3://bucket/app.db?endpoint=http://127.0.0.1:1&region=us-east-1"}
	lateCommit(t, name, down, func() { setUp(t, name, "INSERT INTO t VALUES (2)") })
	var x int
	if err := openDB(t, name).QueryRow("SELECT group_concat(x) FROM t").Scan(&x); err != nil || x != 2 {
		t.Fatalf("the new database holds %d (%v), want 2", x, err)
	}
}

// A connection opened before the note of a RemoveLocal that did not end,
// that takes its first lock once the note is there, commits nothing: on
// windows, where no file open can be moved or removed, a connection that
// took the lock between RemoveLocal's close and its removal would commit
// into a database about to go.
func TestFirstLockSeesRemoveNote(t *testing.T) {
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name, "INSERT INTO t VALUES (1)")
	raw, err := openOutside(name)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if err := os.WriteFile(intentName(sqliteName(t, name)), []byte("app.db.removed-x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	err = raw.Exec("INSERT INTO t VALUES (2)")
	if err == nil || !strings.Contains(err.Error(), "RemoveLocal") {
		t.Fatalf("a commit while the note of RemoveLocal is there: %v", err)
	}
	if err := os.Remove(intentName(sqliteName(t, name))); err != nil {
		t.Fatal(err)
	}
	// Once the note is gone, the same connection goes on.
	if err := raw.Exec("INSERT INTO t VALUES (3)"); err != nil {
		t.Fatal(err)
	}
}

// removable gives a database name replicated and closed, equal to the
// latest state of the replica, with one staged file left at the end: the
// path of that file.
func removable(t *testing.T, cfg config) (name, staged string) {
	t.Helper()
	name = filepath.Join(t.TempDir(), "app.db")
	replicated(t, name, cfg, "INSERT INTO t VALUES (1)")
	files, err := os.ReadDir(stageDir(name))
	if err != nil || len(files) == 0 {
		t.Fatalf("staged files: %v %v", files, err)
	}
	return name, filepath.Join(stageDir(name), files[len(files)-1].Name())
}

// A staged file of another replica beside a database the replica holds is
// not this replica's to judge: RemoveLocal moves everything aside, the
// file with it, and deletes nothing (design 6.3, item 2).
func TestRemoveLocalKeepsForeignStaged(t *testing.T) {
	cfg := testConfig(t)
	name, staged := removable(t, cfg)
	foreign := filepath.Join(stageDir(name), capture.FileName(99, 99))
	reencode(t, staged, foreign, func(h *lsr.Header) { h.Replica = [16]byte{9}; h.MinTXID, h.MaxTXID = 99, 99 })
	rm, err := RemoveLocal(context.Background(), name, cfg.store())
	if err != nil || rm.MovedTo == "" || rm.Why == nil {
		t.Fatalf("RemoveLocal: %+v %v, want the files moved aside", rm, err)
	}
	if _, err := os.Stat(filepath.Join(rm.MovedTo, filepath.Base(name)+"-replica", "stage", capture.FileName(99, 99))); err != nil {
		t.Fatalf("the staged file of another replica: %v", err)
	}
}

// A staged file whose header and trailer read right and whose pages do not
// is not taken by its header: RemoveLocal reads it whole, and moves
// everything aside (item 2).
func TestAccountRejectsUncheckedTrailer(t *testing.T) {
	cfg := testConfig(t)
	name, staged := removable(t, cfg)
	b, err := os.ReadFile(staged)
	if err != nil {
		t.Fatal(err)
	}
	b[lsr.HeaderSize+40] ^= 0xff
	if err := os.WriteFile(staged, b, 0o644); err != nil {
		t.Fatal(err)
	}
	rm, err := RemoveLocal(context.Background(), name, cfg.store())
	if err != nil || rm.MovedTo == "" || rm.Why == nil {
		t.Fatalf("RemoveLocal: %+v %v, want the files moved aside", rm, err)
	}
}

// A staged file that cannot be opened leaves nothing to judge by:
// RemoveLocal fails and touches nothing (design 6.3, the first row of the
// RemoveLocal table).
func TestRemoveLocalStagingUnreadable(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("takes the read permission of a file away")
	}
	cfg := testConfig(t)
	name, staged := removable(t, cfg)
	if err := os.Chmod(staged, 0); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(staged, 0o644)
	rm, err := RemoveLocal(context.Background(), name, cfg.store())
	if err == nil || rm.MovedTo != "" {
		t.Fatalf("RemoveLocal: %+v %v, want an error", rm, err)
	}
	for _, f := range []string{name, staged} {
		if _, err := os.Lstat(f); err != nil {
			t.Fatalf("%s: %v", f, err)
		}
	}
	if _, err := os.Lstat(intentName(sqliteName(t, name))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the note of RemoveLocal: %v", err)
	}
	os.Chmod(staged, 0o644)
	if rm, err := RemoveLocal(context.Background(), name, cfg.store()); err != nil || rm.Why != nil {
		t.Fatalf("RemoveLocal once the file reads: %+v %v", rm, err)
	}
}

// A file of the replica folder that the driver does not write, such as a
// note a person left there, is never deleted: RemoveLocal deletes the
// files it knows, then moves what is left aside (design 6.3, item 20).
func TestRemoveLocalKeepsUnknownFiles(t *testing.T) {
	cfg := testConfig(t)
	name, _ := removable(t, cfg)
	note := filepath.Join(name+"-replica", "notes.txt")
	if err := os.WriteFile(note, []byte("keep me"), 0o644); err != nil {
		t.Fatal(err)
	}
	rm, err := RemoveLocal(context.Background(), name, cfg.store())
	if err != nil || rm.MovedTo == "" {
		t.Fatalf("RemoveLocal: %+v %v, want the note moved aside", rm, err)
	}
	if b, err := os.ReadFile(filepath.Join(rm.MovedTo, filepath.Base(name)+"-replica", "notes.txt")); err != nil || string(b) != "keep me" {
		t.Fatalf("the note: %q %v", b, err)
	}
	if left := localFiles(name); len(left) != 0 {
		t.Fatalf("left at the path: %v", left)
	}
	// Only what the driver does not write went aside.
	var moved []string
	filepath.WalkDir(rm.MovedTo, func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			moved = append(moved, strings.TrimPrefix(p, rm.MovedTo))
		}
		return nil
	})
	if len(moved) != 1 {
		t.Fatalf("moved aside: %v", moved)
	}
}

// The folder RemoveLocal moves files into is on disk before the first file
// goes into it, and the files moved in it are on disk before RemoveLocal
// returns: a power loss never leaves a moved file under no name (design
// 6.7, item 25). Also when a RemoveLocal stopped before it made the folder.
func TestAsideDirectoryPowerLoss(t *testing.T) {
	cfg := testConfig(t)
	name, _ := removable(t, cfg)
	// A write the replica does not hold: the files go aside.
	outside(t, name, "INSERT INTO t VALUES (2)")
	opened := sqliteName(t, name)
	parent := filepath.Dir(opened)
	var mu sync.Mutex
	var ops []string
	capture.SetTrace(func(c capture.Change) {
		if c.Kind == capture.ChangeDirSync {
			mu.Lock()
			ops = append(ops, "sync "+c.Path)
			mu.Unlock()
		}
	})
	defer capture.SetTrace(nil)
	stop := errors.New("stopped")
	first := true
	movingHook = func(f string) error {
		mu.Lock()
		defer mu.Unlock()
		if first {
			first = false
			return stop
		}
		ops = append(ops, "move "+f)
		return nil
	}
	defer func() { movingHook = nil }()
	if _, err := RemoveLocal(context.Background(), name, cfg.store()); !errors.Is(err, stop) {
		t.Fatalf("RemoveLocal stopped: %v", err)
	}
	// Stopped between its note and the folder: no folder.
	dir, _, err := readIntent(opened)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(dir); err != nil {
		t.Fatal(err)
	}
	ops = nil
	rm, err := RemoveLocal(context.Background(), name, cfg.store())
	if err != nil || rm.MovedTo != dir {
		t.Fatalf("RemoveLocal again: %+v %v", rm, err)
	}
	firstMove := slices.IndexFunc(ops, func(s string) bool { return strings.HasPrefix(s, "move ") })
	lastMove := -1
	for i, s := range ops {
		if strings.HasPrefix(s, "move ") {
			lastMove = i
		}
	}
	if firstMove < 0 || !slices.Contains(ops[:firstMove], "sync "+parent) {
		t.Errorf("no sync of %s before the first move: %v", parent, ops)
	}
	if after := ops[lastMove+1:]; !slices.Contains(after, "sync "+dir) || !slices.Contains(after, "sync "+parent) {
		t.Errorf("after the last move, want syncs of %s and %s: %v", dir, parent, ops)
	}
}

// A RemoveLocal that goes on from a note reads the note under the lock of
// the staging: another RemoveLocal may have ended the move meanwhile, and
// a program made a new database at the path and committed to it. The
// note is gone then, and the new database is judged, never moved by the
// old note (design 5.12, item 50).
func TestRemoveResumeReadsIntentUnderLock(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name, "INSERT INTO t VALUES (4)")
	if err := os.MkdirAll(name+"-replica", 0o755); err != nil {
		t.Fatal(err)
	}
	opened := sqliteName(t, name)
	stop := errors.New("stopped")
	movingHook = func(f string) error {
		if f == opened+"-replica" {
			return stop
		}
		return nil
	}
	first, err := removeLocal(context.Background(), name, cfg.store())
	movingHook = nil
	if !errors.Is(err, stop) {
		t.Fatalf("RemoveLocal stopped: %q %v", first, err)
	}
	intentHook = func() {
		intentHook = nil
		// Another RemoveLocal ends the move, then a program makes a new
		// database at the path.
		if again, err := removeLocal(context.Background(), name, cfg.store()); err != nil || again != first {
			t.Errorf("the other RemoveLocal: %q %v", again, err)
		}
		outside(t, name, "CREATE TABLE n(x)", "INSERT INTO n VALUES (7)")
	}
	defer func() { intentHook = nil }()
	rm, err := RemoveLocal(context.Background(), name, cfg.store())
	if err != nil || rm.MovedTo == "" || rm.MovedTo == first || rm.Why == nil {
		t.Fatalf("RemoveLocal: %+v %v, want the new database judged and moved into a folder of its own", rm, err)
	}
	if got := dump(t, filepath.Join(rm.MovedTo, filepath.Base(opened))); !strings.Contains(got, "n 37") {
		t.Fatalf("moved aside:\n%s", got)
	}
	if got := dump(t, filepath.Join(first, filepath.Base(opened))); !strings.Contains(got, "t 34") {
		t.Fatalf("the first move:\n%s", got)
	}
}

// While a RemoveLocal that goes on from its note opens the database, its
// allowance is for its own connection: another connection of the process
// that opens the database then is refused, so nothing it commits goes
// away with the database (design 5.12, item 50).
func TestRemoveResumeAllowOpenConcurrent(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name, "INSERT INTO t VALUES (4)")
	opened := sqliteName(t, name)
	stop := errors.New("stopped")
	movingHook = func(f string) error {
		if f == opened {
			return stop
		}
		return nil
	}
	_, err := removeLocal(context.Background(), name, cfg.store())
	movingHook = nil
	if !errors.Is(err, stop) {
		t.Fatalf("RemoveLocal stopped: %v", err)
	}
	var otherErr error
	allowHook = func() {
		allowHook = nil
		db, err := sql.Open("sqlite", name)
		if err != nil {
			otherErr = err
			return
		}
		defer db.Close()
		_, otherErr = db.Exec("INSERT INTO t VALUES (5)")
	}
	defer func() { allowHook = nil }()
	if _, err := removeLocal(context.Background(), name, cfg.store()); err != nil {
		t.Fatal(err)
	}
	if otherErr == nil || !strings.Contains(otherErr.Error(), "RemoveLocal") {
		t.Fatalf("a commit of another connection while RemoveLocal opened the database: %v", otherErr)
	}
}

// A staged file of this replica up to its end whose bytes are not the
// ones the replica holds for its TXID, such as one of a branch the
// replica never took, is not proven by its name: RemoveLocal moves
// everything aside, the file with it, as Start would (design 6.3).
func TestRemoveLocalKeepsOtherBranchStaged(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	r := newReplica(t, name, cfg)
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	run(t, r.db, "INSERT INTO t VALUES (2)")
	syncNow(t, r)
	end := r.Status().Uploaded
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	foreign := capture.KeptName(stagedName(name, end))
	branch(t, stagedName(name, end), foreign)
	rm, err := RemoveLocal(context.Background(), name, cfg.store())
	if err != nil || rm.MovedTo == "" || rm.Why == nil {
		t.Fatalf("RemoveLocal: %+v %v, want the files moved aside", rm, err)
	}
	if _, err := os.Stat(filepath.Join(rm.MovedTo, filepath.Base(name)+"-replica", "stage", filepath.Base(foreign))); err != nil {
		t.Fatalf("the staged file of another branch: %v", err)
	}
}

// The file of a new replica a start left in new/ before its head was
// written is judged with the staging (design 6.3, the RemoveLocal table):
// a complete one moves the database and its replica folder aside whole,
// one that cannot be listed fails RemoveLocal, touching nothing, and the
// temporary file of a write that did not finish goes with the database.
func TestRemoveLocalJudgesNew(t *testing.T) {
	t.Run("complete", func(t *testing.T) {
		cfg := testConfig(t)
		name, staged := removable(t, cfg)
		dir := capture.NewDir(name)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		reencode(t, staged, filepath.Join(dir, capture.FileName(1, 1)), func(h *lsr.Header) { h.Replica = [16]byte{9} })
		rm, err := RemoveLocal(context.Background(), name, cfg.store())
		if err != nil || rm.MovedTo == "" || rm.Why == nil {
			t.Fatalf("RemoveLocal: %+v %v, want the files moved aside", rm, err)
		}
		for _, f := range []string{filepath.Base(name), filepath.Join(filepath.Base(name)+"-replica", "new", capture.FileName(1, 1))} {
			if _, err := os.Stat(filepath.Join(rm.MovedTo, f)); err != nil {
				t.Errorf("moved aside: %v", err)
			}
		}
	})
	t.Run("temporary", func(t *testing.T) {
		cfg := testConfig(t)
		name, _ := removable(t, cfg)
		dir := capture.NewDir(name)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, capture.FileName(1, 1)+".tmp"), []byte("half"), 0o644); err != nil {
			t.Fatal(err)
		}
		rm, err := RemoveLocal(context.Background(), name, cfg.store())
		if err != nil || rm.MovedTo != "" || rm.Why != nil {
			t.Fatalf("RemoveLocal: %+v %v, want the database removed", rm, err)
		}
		if _, err := os.Lstat(name + "-replica"); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("the replica folder: %v", err)
		}
	})
	t.Run("not listed", func(t *testing.T) {
		if runtime.GOOS == "windows" || os.Geteuid() == 0 {
			t.Skip("takes the read permission of a folder away")
		}
		cfg := testConfig(t)
		name, _ := removable(t, cfg)
		dir := capture.NewDir(name)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, 0); err != nil {
			t.Fatal(err)
		}
		defer os.Chmod(dir, 0o755)
		rm, err := RemoveLocal(context.Background(), name, cfg.store())
		if err == nil || rm.MovedTo != "" {
			t.Fatalf("RemoveLocal: %+v %v, want an error", rm, err)
		}
		if _, err := os.Lstat(name); err != nil {
			t.Fatal(err)
		}
	})
}

// With no database, RemoveLocal cannot tell whether the staged files hold
// writes the replica does not: a commit staged as the store was down is
// only there. It removes nothing, and moves the staging folder aside.
func TestRemoveLocalNoDbMovesAside(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	r := newReplica(t, name, cfg)
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	cnt.down.Store(1) // what follows stays staged
	run(t, r.db, "INSERT INTO t VALUES (2)")
	failClose(t, cnt, r)
	unsent := filepath.Join(stageDir(name), capture.FileName(r.Status().Uploaded+1, r.Status().Uploaded+1))
	want, err := os.ReadFile(unsent)
	if err != nil {
		t.Fatalf("the staged file not uploaded: %v", err)
	}
	for _, s := range []string{"", "-wal", "-shm"} {
		if err := os.Remove(name + s); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	}
	rm, err := RemoveLocal(context.Background(), name, cfg.store())
	if err != nil || rm.MovedTo == "" || rm.Why == nil {
		t.Fatalf("RemoveLocal with no database: %+v %v, want the files moved aside", rm, err)
	}
	got, err := os.ReadFile(filepath.Join(rm.MovedTo, filepath.Base(name)+"-replica", "stage", filepath.Base(unsent)))
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("the staged file not uploaded, aside: %d bytes, %v", len(got), err)
	}
	if left := localFiles(name); len(left) != 0 {
		t.Fatalf("left at the path: %v", left)
	}
}

// RemoveLocal killed once it judged the database one the replica holds and
// wrote its note, before it removed anything: run again, it moves every
// file aside, as its note says, and judges nothing again. It removes
// nothing and needs no store.
func TestRemoveLocalIntentOnlyMoves(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	name, staged := removable(t, cfg)
	want := dump(t, name)
	opened := sqliteName(t, name)
	dir := opened + ".removed-killed"
	if err := writeIntent(opened, dir); err != nil {
		t.Fatal(err)
	}
	cnt.down.Store(1)
	defer cnt.down.Store(0)
	rm, err := RemoveLocal(context.Background(), name, cfg.store())
	if err != nil || rm.MovedTo != dir || rm.Why == nil {
		t.Fatalf("RemoveLocal after the kill: %+v %v, want every file moved into %s", rm, err, dir)
	}
	if got := dump(t, filepath.Join(dir, filepath.Base(name))); got != want {
		t.Fatalf("the database moved aside\n%s\nwant\n%s", got, want)
	}
	if _, err := os.Stat(filepath.Join(dir, filepath.Base(name)+"-replica", "stage", filepath.Base(staged))); err != nil {
		t.Fatalf("the staged file moved aside: %v", err)
	}
	if left := localFiles(name); len(left) != 0 {
		t.Fatalf("left at the path: %v", left)
	}
}

// Two RemoveLocal calls within one tick of the clock, as on windows, each
// move the database aside into a folder of its own.
func TestRemoveSameTick(t *testing.T) {
	at := time.Date(2026, 12, 17, 11, 3, 29, 399394300, time.UTC)
	removeNow = func() time.Time { return at }
	defer func() { removeNow = time.Now }()
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name, "INSERT INTO t VALUES (4)")
	opened := sqliteName(t, name)
	first, err := RemoveLocal(context.Background(), name, cfg.store())
	if err != nil || first.MovedTo == "" {
		t.Fatalf("the first RemoveLocal: %+v %v", first, err)
	}
	outside(t, name, "CREATE TABLE n(x)", "INSERT INTO n VALUES (7)")
	second, err := RemoveLocal(context.Background(), name, cfg.store())
	if err != nil || second.MovedTo == "" || second.MovedTo == first.MovedTo {
		t.Fatalf("the second RemoveLocal: %+v %v, want a folder of its own", second, err)
	}
	if got := dump(t, filepath.Join(first.MovedTo, filepath.Base(opened))); !strings.Contains(got, "t 34") {
		t.Fatalf("the first move:\n%s", got)
	}
	if got := dump(t, filepath.Join(second.MovedTo, filepath.Base(opened))); !strings.Contains(got, "n 37") {
		t.Fatalf("the second move:\n%s", got)
	}
	if _, err := os.Lstat(intentName(name)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the note of the move: %v", err)
	}
}
