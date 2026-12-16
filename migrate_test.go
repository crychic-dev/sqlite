// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/internal/replhook"
	"github.com/liustack/sqlite/internal/vfs"
)

// A deploy stops the server, runs a migration that opens the database
// with no replica.Start, and starts the server again. While the staging
// folder of the database is there, the connections of the migration leave
// the WAL as it is, so that the next Start stages its writes from there.

// stagingFolder makes the staging folder of the database name, with its
// lock file, as a replicator that ended leaves them: no process holds the
// lock.
func stagingFolder(t *testing.T, name string) {
	t.Helper()
	if err := os.MkdirAll(name+"-replica", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(replhook.LockFile(name), nil, 0o600); err != nil {
		t.Fatal(err)
	}
}

// guardCalls counts the checkpoints of the database path that ask
// vfs.CheckpointGuard, until the test ends. asked, when not nil, runs
// before each is answered.
func guardCalls(t *testing.T, path string, asked func()) *atomic.Int64 {
	t.Helper()
	n := new(atomic.Int64)
	was := vfs.CheckpointGuard
	vfs.CheckpointGuard = func(name string, permitted bool) (func(), bool) {
		if name == path {
			n.Add(1)
			if asked != nil {
				asked()
			}
		}
		return was(name, permitted)
	}
	t.Cleanup(func() { vfs.CheckpointGuard = was })
	return n
}

// mainName is the name SQLite gives the database file name, which the
// driver looks up the staging folder by: with symbolic links resolved.
func mainName(t *testing.T, name string) string {
	t.Helper()
	c, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenCreate|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	return c.Filename("main")
}

// walOf is the WAL of the database of db as a connection of db finds it
// now: its frames and its salt.
func walOf(t *testing.T, db *sql.DB) (frames, salt uint32) {
	t.Helper()
	sc, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sc.Close()
	var ok bool
	err = sc.Raw(func(dc any) error {
		c := dc.(*conn)
		if err := c.c.Exec("SELECT 1 FROM sqlite_schema"); err != nil {
			return err
		}
		frames, salt, ok = c.c.WALNow()
		return nil
	})
	if err != nil || !ok {
		t.Fatalf("the WAL: %v %v", ok, err)
	}
	return frames, salt
}

// With the staging folder there, a process that did not call Start runs no
// checkpoint, and asks for none, however long its WAL grows below its
// _wal_limit: not one each wal_autocheckpoint frames, not one again at
// each commit after one was refused. PRAGMA wal_autocheckpoint reads 0, and
// setting it is refused.
func TestMigrationNoCheckpointRetry(t *testing.T) {
	name := mainName(t, mPath(t))
	stagingFolder(t, name)
	asked := guardCalls(t, name, nil)
	db := mOpen(t, "file:"+name+"?_pragma=synchronous(OFF)")
	mExec(t, db, "CREATE TABLE t(x)")
	l := walLock(t, db)
	// Past wal_autocheckpoint, then 1000 commits more.
	for i := range 1100 + 1000 {
		mExec(t, db, "INSERT INTO t VALUES (?)", i)
	}
	if n := asked.Load(); n != 0 {
		t.Errorf("the guard was asked for %d checkpoints", n)
	}
	if n := l.walCheckpoints.Load(); n != 0 {
		t.Errorf("the driver ran %d automatic checkpoints", n)
	}
	if frames, _ := walOf(t, db); frames < 2100 {
		t.Errorf("the WAL holds %d frames: it started over", frames)
	}
	var every int
	if err := db.QueryRow("PRAGMA wal_autocheckpoint").Scan(&every); err != nil || every != 0 {
		t.Errorf("PRAGMA wal_autocheckpoint reads %d, %v: want 0", every, err)
	}
	if _, err := db.Exec("PRAGMA wal_autocheckpoint = 1000"); !errors.Is(err, csqlite.ErrGuarded) {
		t.Errorf("PRAGMA wal_autocheckpoint = 1000: %v, want it refused", err)
	}
	if _, err := db.Exec("PRAGMA wal_checkpoint"); !errors.Is(err, csqlite.ErrGuarded) {
		t.Errorf("PRAGMA wal_checkpoint: %v, want it refused", err)
	}
}

// The limit counts the frames of the WAL, not the length of its file: a
// WAL that started over is as long as it ever was, with few frames, and
// gets no checkpoint, automatic or as the last connection closes. Past
// _wal_limit, the one checkpoint that starts the WAL over goes through, and
// only it: no other connection of the file gets a checkpoint meanwhile.
func TestMigrationCheckpointOnlyPastLimit(t *testing.T) {
	const limit = 1 << 20
	name := mainName(t, mPath(t))
	// A long WAL, all of it copied into the database, which the next write
	// starts over.
	first := mOpen(t, "file:"+name+"?_pragma=synchronous(OFF)")
	mExec(t, first, "CREATE TABLE t(x)")
	tx, err := first.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for range 600 {
		mExec(t, tx, "INSERT INTO t VALUES (randomblob(3000))")
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	mExec(t, first, "PRAGMA wal_checkpoint(PASSIVE)")
	mExec(t, first, "INSERT INTO t VALUES (1)")
	if frames, _ := walOf(t, first); frames > 10 {
		t.Fatalf("the WAL did not start over: %d frames", frames)
	}

	stagingFolder(t, name)
	db := mOpen(t, "file:"+name+"?_pragma=synchronous(OFF)&_wal_limit=1048576")
	l := walLock(t, db)
	ckpts := l.n.checkpoints.Load()
	for i := range 20 {
		mExec(t, db, "INSERT INTO t VALUES (?)", i)
	}
	mExec(t, first, "INSERT INTO t VALUES (2)")
	st, err := os.Stat(name + "-wal")
	if err != nil || st.Size() < limit {
		t.Fatalf("the WAL file: %v, %v: want one past the limit", st, err)
	}
	if n := l.n.checkpoints.Load() - ckpts; n != 0 {
		t.Errorf("%d checkpoints ran below the limit", n)
	}
	if n := l.walTries.Load(); n != 0 {
		t.Errorf("%d tries to start the WAL over below the limit", n)
	}
	frames, salt := walOf(t, db)
	first.Close()
	db.Close()
	st, err = os.Stat(name + "-wal")
	if err != nil || st.Size() < limit {
		t.Fatalf("the last connection checkpointed the WAL as it closed: %v, %v", st, err)
	}

	// Past the limit.
	other, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	db = mOpen(t, "file:"+name+"?_pragma=synchronous(OFF)&_wal_limit=1048576")
	if f, s := walOf(t, db); f != frames || s != salt {
		t.Fatalf("the WAL is %d frames of salt %x, was %d of %x", f, s, frames, salt)
	}
	l = walLock(t, db)
	var borrowed, restarts int
	var probed bool
	asked := guardCalls(t, name, func() {
		// The first to ask once the driver tries to start the WAL over is
		// its checkpoint.
		if l.walTries.Load() == 0 || probed {
			return
		}
		restarts++
		// Another connection of the file, as the one that starts the
		// WAL over is let through.
		probed = true
		if err := other.Exec("SELECT 1 FROM sqlite_schema"); err != nil {
			t.Error(err)
		}
		if _, _, err := other.Checkpoint(csqlite.CheckpointPassive); err == nil {
			borrowed++
		}
	})
	for i := 0; l.walRestarts.Load() == 0; i++ {
		if i == 2000 {
			t.Fatalf("the WAL did not start over in %d commits", i)
		}
		mExec(t, db, "INSERT INTO t VALUES (randomblob(3000))")
	}
	if restarts != 1 || borrowed != 0 {
		t.Errorf("%d checkpoints let through to start the WAL over, %d of another connection meanwhile: want 1 and 0", restarts, borrowed)
	}
	if n := asked.Load(); n != 2 {
		t.Errorf("the guard was asked %d times: want 2, the restart and the other connection", n)
	}
	mExec(t, db, "INSERT INTO t VALUES (3)")
	if f, s := walOf(t, db); s == salt || f > 10 {
		t.Errorf("the WAL did not start over: %d frames, salt %x", f, s)
	}
}

// With the staging folder there, _wal_limit=0 counts as the default limit:
// the WAL is kept only for the next Start, and nothing else would ever
// start it over, so it starts over past 64 MiB. Without the folder, 0 still
// turns the tries off.
func TestMigrationNoLimitIsDefault(t *testing.T) {
	for _, staged := range []bool{true, false} {
		name := mainName(t, mPath(t))
		if staged {
			stagingFolder(t, name)
		}
		db := mOpen(t, "file:"+name+"?_pragma=synchronous(OFF)&_wal_limit=0")
		mExec(t, db, "CREATE TABLE t(x)")
		l := walLock(t, db)
		// Commits of about 1 MiB each, to past the default limit.
		for range defaultWALLimit>>20 + 8 {
			mExec(t, db, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 256) INSERT INTO t SELECT randomblob(4000) FROM n")
		}
		tries, restarts := l.walTries.Load(), l.walRestarts.Load()
		if staged && (tries == 0 || restarts == 0) {
			t.Errorf("with the staging folder: %d tries, %d restarts past the default limit: want the WAL started over", tries, restarts)
		}
		if !staged && tries != 0 {
			t.Errorf("without the staging folder: %d tries: want none", tries)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// A database with no staging folder checkpoints as it always did: the
// driver's automatic checkpoints, PRAGMA wal_checkpoint, and the one of
// the last connection that closes, which deletes the WAL. Nothing is made
// beside it.
func TestNoStagingFolderAsBefore(t *testing.T) {
	name := mainName(t, mPath(t))
	db := mOpen(t, "file:"+name+"?_pragma=synchronous(OFF)")
	mExec(t, db, "CREATE TABLE t(x)")
	l := walLock(t, db)
	for i := range 1100 {
		mExec(t, db, "INSERT INTO t VALUES (?)", i)
	}
	if l.walCheckpoints.Load() == 0 {
		t.Error("no automatic checkpoint ran")
	}
	var every int
	if err := db.QueryRow("PRAGMA wal_autocheckpoint").Scan(&every); err != nil || every != 1000 {
		t.Errorf("PRAGMA wal_autocheckpoint reads %d, %v: want 1000", every, err)
	}
	var busy, log, done int
	if err := db.QueryRow("PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &log, &done); err != nil || busy != 0 {
		t.Errorf("PRAGMA wal_checkpoint(TRUNCATE): %d %v", busy, err)
	}
	mExec(t, db, "INSERT INTO t VALUES (1)")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(name + "-wal"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the last connection left the WAL: %v", err)
	}
	if _, err := os.Stat(name + "-replica"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a staging folder: %v", err)
	}
	if list, err := os.ReadDir(filepath.Dir(name)); err != nil || len(list) != 1 {
		t.Errorf("beside the database: %v %v", list, err)
	}
}

// While the staging folder of a database is there, ATTACH of it fails:
// its WAL is kept for the next Start, and only a connection that opens it
// as its main database starts the WAL over past _wal_limit. Writes through
// ATTACH would let it grow for good. Without the folder ATTACH works.
func TestMigrationNoAttach(t *testing.T) {
	for _, staged := range []bool{false, true} {
		dir := t.TempDir()
		app := mainName(t, filepath.Join(dir, "app.db"))
		db := mOpen(t, "file:"+app)
		mExec(t, db, "CREATE TABLE t(x)")
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		if staged {
			stagingFolder(t, app)
		}
		db = mOpen(t, "file:"+filepath.Join(dir, "other.db"))
		db.SetMaxOpenConns(1)
		_, err := db.Exec("ATTACH '" + app + "' AS app")
		if staged && (err == nil || !strings.Contains(err.Error(), "staging folder")) {
			t.Errorf("ATTACH with the staging folder there: %v, want it refused", err)
		}
		if !staged && err != nil {
			t.Errorf("ATTACH without the staging folder: %v", err)
		}
		var n int
		err = db.QueryRow("SELECT count(*) FROM pragma_database_list WHERE name = 'app'").Scan(&n)
		if err != nil || n != map[bool]int{false: 1}[staged] {
			t.Errorf("attached after the ATTACH: %d %v", n, err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
