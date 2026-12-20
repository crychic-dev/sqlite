// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package sqlite

import (
	"context"
	"database/sql"
	"strings"
	"testing"
)

// SQLite prepares a statement again inside sqlite3_step after a change of
// the schema. goClassify sorts the new program, and the driver does not read
// it (go_pragma_tables), as rule 4 of docs/how-it-works/group-commit.md says. These tests
// hold the driver to what that rule documents: a change that makes them fail
// changes the rule too.

// A write that merged once, kept by the connection that ran it for others,
// reads pragma_data_version after its view changed. Named so that
// goClassify sees it, the batch refuses the new program and the write runs
// on its caller's connection. Named only in NATURAL JOIN, the write runs in
// the batch and stores the data_version of the connection that runs it.
func TestReprepareDataVersion(t *testing.T) {
	for _, tc := range []struct {
		view    string
		callers bool // the write stores the caller's data_version
	}{
		{`SELECT data_version AS x FROM pragma_data_version`, true},
		{`SELECT d.data_version AS x FROM d NATURAL JOIN pragma_data_version`, false},
	} {
		t.Run(tc.view, func(t *testing.T) {
			db := mOpen(t, "file:"+mPath(t)+"?_pragma=journal_mode(WAL)")
			mExec(t, db, schemaH)
			mExec(t, db, `CREATE TABLE t(v)`)
			mExec(t, db, `CREATE TABLE d(data_version)`)
			mExec(t, db, `WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100) INSERT INTO d SELECT i FROM n`)
			mExec(t, db, `CREATE VIEW v AS SELECT -1 AS x`)
			holder, caller, other := threeConns(t, db)
			const q = `INSERT INTO t SELECT x FROM v`
			ctx := context.Background()
			var before, after int
			if err := holder.QueryRowContext(ctx, `SELECT total_changes()`).Scan(&before); err != nil {
				t.Fatal(err)
			}
			if err := behind(t, holder, func() error {
				_, err := caller.ExecContext(ctx, q)
				return err
			}); err != nil {
				t.Fatal(err)
			}
			if err := holder.QueryRowContext(ctx, `SELECT total_changes()`).Scan(&after); err != nil {
				t.Fatal(err)
			}
			if after-before != 2 {
				t.Fatalf("the first insert did not merge (total_changes went from %d to %d)", before, after)
			}
			mExec(t, other, `DROP VIEW v`)
			mExec(t, other, `CREATE VIEW v AS `+tc.view)
			apart(t, holder, caller, other)
			if err := behind(t, holder, func() error {
				_, err := caller.ExecContext(ctx, q)
				return err
			}); err != nil {
				t.Fatal(err)
			}
			var stored int
			if err := db.QueryRow(`SELECT v FROM t WHERE v >= 0`).Scan(&stored); err != nil {
				t.Fatal(err)
			}
			want, batch := dataVersion(t, caller), dataVersion(t, holder)
			if !tc.callers {
				want = batch
			}
			if stored != want {
				t.Fatalf("stored data_version %d, want %d (the caller's is %d, the batch's %d)", stored, want, dataVersion(t, caller), batch)
			}
		})
	}
}

// A *sql.Stmt prepared as a read reads pragma_optimize after its view
// changed, in a form goClassify sees and in one it does not. It runs ANALYZE
// without the write lock: beside a writer of the process it fails with
// database is locked, each time until it is closed. The same query prepared
// anew waits for the lock and writes the statistics.
func TestReprepareOptimize(t *testing.T) {
	for _, view := range []string{
		`SELECT * FROM pragma_optimize(0x10002)`,
		`SELECT 1 FROM u NATURAL JOIN pragma_optimize(0x10002)`,
	} {
		t.Run(view, func(t *testing.T) {
			db := mOpen(t, "file:"+mPath(t)+"?_pragma=journal_mode(WAL)")
			mExec(t, db, schemaH)
			mExec(t, db, `CREATE TABLE t(x)`)
			mExec(t, db, `CREATE INDEX tx ON t(x)`)
			mExec(t, db, `CREATE TABLE u(optimize)`)
			mExec(t, db, `INSERT INTO u VALUES (NULL)`)
			mExec(t, db, `INSERT INTO t VALUES (1), (2), (3)`)
			mExec(t, db, `CREATE VIEW v AS SELECT 1`)
			holder, caller, other := threeConns(t, db)
			ctx := context.Background()
			const q = `SELECT * FROM v`
			s, err := caller.PrepareContext(ctx, q)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			mExec(t, other, `DROP VIEW v`)
			mExec(t, other, `CREATE VIEW v AS `+view)
			read := func(rows *sql.Rows, err error) error {
				if err != nil {
					return err
				}
				for rows.Next() {
				}
				rows.Close()
				return rows.Err()
			}
			for i := range 2 {
				err := behind(t, holder, func() error { return read(s.QueryContext(ctx)) })
				if err == nil || !strings.Contains(err.Error(), "database is locked") {
					t.Fatalf("run %d of the statement prepared before the change: %v, want database is locked", i+1, err)
				}
			}
			if n := mCount(t, db, `SELECT count(*) FROM sqlite_schema WHERE name = 'sqlite_stat1'`); n != 0 {
				t.Fatal("ANALYZE ran")
			}
			if err := behind(t, holder, func() error { return read(caller.QueryContext(ctx, q)) }); err != nil {
				t.Fatalf("the query prepared anew: %v", err)
			}
			if n := mCount(t, db, `SELECT count(*) FROM sqlite_stat1 WHERE tbl = 't'`); n != 1 {
				t.Fatalf("sqlite_stat1 has %d rows for t, want 1", n)
			}
		})
	}
}
