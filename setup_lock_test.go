// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package sqlite

import (
	"context"
	"database/sql"
	"net/url"
	"testing"
	"time"
)

// A PRAGMA of the DSN with several statements may leave SQLite in a write
// transaction when it fails. The open fails, and the write lock the PRAGMA
// took must go back with the connection, or every later writer of the file
// waits for it.
func TestDSNPragmaFailInWriteGivesLockBack(t *testing.T) {
	path := "file:" + mPath(t)
	// A connection of the file that stays open keeps its write lock alive.
	db := mOpen(t, path)
	mExec(t, db, `CREATE TABLE t (x)`)

	pragma := "user_version(1);BEGIN IMMEDIATE;SELECT no_such_function()"
	bad, err := sql.Open("sqlite", path+"?_pragma="+url.QueryEscape(pragma))
	if err != nil {
		t.Fatal(err)
	}
	defer bad.Close()
	if err := bad.Ping(); err == nil {
		t.Fatal("the open with a failing PRAGMA worked")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := db.ExecContext(ctx, `INSERT INTO t VALUES (1)`); err != nil {
		t.Fatalf("write after the failed open: %v", err)
	}
}

// The statements of a _pragma value run one at a time, and the write lock of
// the file follows the transaction they make, as for the statements of an
// Exec: a write in a transaction the value began takes no lock it already
// holds, and the COMMIT that ends it gives the lock back.
func TestDSNPragmaTransactionLock(t *testing.T) {
	for _, begin := range []string{"BEGIN IMMEDIATE", "BEGIN"} {
		t.Run(begin, func(t *testing.T) {
			path := "file:" + mPath(t)
			pragma := "busy_timeout(50); " + begin + "; CREATE TABLE IF NOT EXISTS t(x); COMMIT"
			db, err := sql.Open("sqlite", path+"?_pragma="+url.QueryEscape(pragma))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			c1, err := db.Conn(ctx)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer c1.Close()
			err = c1.Raw(func(dc any) error {
				c := dc.(*conn)
				if c.writing || !c.c.AutoCommit() {
					t.Errorf("after the open: writing %v, autocommit %v", c.writing, c.c.AutoCommit())
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			// c1 stays open and idle: another connection writes.
			c2, err := db.Conn(ctx)
			if err != nil {
				t.Fatalf("second open: %v", err)
			}
			defer c2.Close()
			if _, err := c2.ExecContext(ctx, `INSERT INTO t VALUES (1)`); err != nil {
				t.Fatalf("write beside the idle connection: %v", err)
			}
		})
	}
}

// A write of a _pragma value waits for the write lock of the file as long as
// the busy timeout of the connection, as a write of an Exec does: one that
// the value sets, or the driver's 5 seconds.
func TestDSNPragmaWriteWaitsBusyTimeout(t *testing.T) {
	for _, pragma := range []string{"user_version(1)", "busy_timeout(3000); PRAGMA user_version(1)"} {
		t.Run(pragma, func(t *testing.T) {
			path := "file:" + mPath(t)
			db := mOpen(t, path)
			mExec(t, db, `CREATE TABLE t (x)`)
			ctx := context.Background()
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			mExec(t, tx, `INSERT INTO t VALUES (1)`)
			go func() {
				time.Sleep(200 * time.Millisecond)
				tx.Commit()
			}()
			other, err := sql.Open("sqlite", path+"?_pragma="+url.QueryEscape(pragma))
			if err != nil {
				t.Fatal(err)
			}
			defer other.Close()
			if err := other.Ping(); err != nil {
				t.Fatalf("open beside a writer: %v", err)
			}
		})
	}
}
