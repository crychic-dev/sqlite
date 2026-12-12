// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package sqlite_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite"
	"github.com/liustack/sqlite/internal/replhook"
)

// TestStoppedRefusesWrites stops the writes to a file (replhook.Stop, what
// a replicator that was taken over does): every way a statement of the
// program writes gets the error given, before it runs, also those that
// waited for the write lock or sat in the queue of group commit then.
// Reads go on, the stop outlives the connections of the file, and another
// database cannot ATTACH the file to write it.
func TestStoppedRefusesWrites(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	path := realName(t, name)
	var ran atomic.Int64
	touch := func([]driver.Value) (driver.Value, error) { ran.Add(1); return int64(1), nil }
	open := func() *sql.DB {
		cn, err := sqlite.NewConnector(name, sqlite.WithFunction("touch", 0, touch))
		if err != nil {
			t.Fatal(err)
		}
		db := sql.OpenDB(cn)
		t.Cleanup(func() { db.Close() })
		return db
	}
	db := open()
	db.SetMaxOpenConns(16)
	if _, err := db.Exec("CREATE TABLE t(x)"); err != nil {
		t.Fatal(err)
	}

	// A transaction holds the lock: the writes that come meanwhile wait
	// for it, in the queue (mergeable) or as waiters (not).
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("INSERT INTO t VALUES(1)"); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := range 8 {
		wg.Go(func() {
			q := "INSERT INTO t VALUES(touch())"
			if i%2 == 1 {
				q = "INSERT INTO t VALUES(touch()); INSERT INTO t VALUES(touch())"
			}
			_, err := db.Exec(q)
			errs <- err
		})
	}
	time.Sleep(200 * time.Millisecond)
	why := errors.New("stopped by the test")
	if err := replhook.Stop(path, why); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if !errors.Is(err, why) {
			t.Errorf("a write that waited: %v", err)
		}
	}
	// The transaction began before: it ends as it would.
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	writes := []string{
		"INSERT INTO t VALUES(touch())",
		"INSERT INTO t VALUES(touch()) RETURNING x",
		"CREATE TABLE u(x)",
		"PRAGMA user_version = 7",
	}
	check := func(db *sql.DB) {
		t.Helper()
		for _, q := range writes {
			if _, err := db.Exec(q); !errors.Is(err, why) {
				t.Errorf("%s: %v", q, err)
			}
		}
		tx, err := db.Begin()
		if err == nil {
			_, err = tx.Exec("INSERT INTO t VALUES(touch())")
			tx.Rollback()
		}
		if !errors.Is(err, why) {
			t.Errorf("a write in a transaction: %v", err)
		}
		c, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.ExecContext(ctx, "BEGIN IMMEDIATE"); !errors.Is(err, why) {
			t.Errorf("BEGIN IMMEDIATE: %v", err)
		}
		c.Close()
		var n int
		if err := db.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil || n != 1 {
			t.Errorf("read: %d rows, %v", n, err)
		}
		if got := replhook.Stopped(path); !errors.Is(got, why) {
			t.Errorf("Stopped: %v", got)
		}
	}
	check(db)
	if n := ran.Load(); n != 0 {
		t.Errorf("touch ran %d times", n)
	}

	// The stop stays once every connection of the file closed.
	db.Close()
	check(open())

	// Another database cannot attach it to write it.
	other := openDB(t, filepath.Join(t.TempDir(), "y.db"))
	if _, err := other.Exec("ATTACH ? AS s", name); err == nil {
		t.Error("ATTACH of a stopped file")
	}
	if n := ran.Load(); n != 0 {
		t.Errorf("touch ran %d times", n)
	}
}
