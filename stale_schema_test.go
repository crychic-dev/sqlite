// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package sqlite

import (
	"database/sql"
	"strings"
	"testing"
)

// A connection keeps the schema it last read until it steps a statement,
// and SQLite fails some statements as it prepares them against that old
// schema, without reading the schema again: an INSERT whose count of values
// fits the old table and not the new. The tests of this file make orders
// again with 2 columns in place of 5 on one connection, while a held
// connection a still has the old table.

// staleConn opens a database with h and orders, has a read orders, and
// makes orders again with 2 columns on another connection.
func staleConn(t *testing.T) (*sql.DB, *sql.Conn) {
	t.Helper()
	db := mOpen(t, "file:"+mPath(t)+"?_pragma=journal_mode(WAL)")
	mExec(t, db, `CREATE TABLE h(x); CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT, total REAL, note TEXT, data BLOB)`)
	a, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close() })
	var n int
	if err := a.QueryRowContext(t.Context(), `SELECT count(*) FROM orders`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	mExec(t, db, `BEGIN; DROP TABLE orders; CREATE TABLE orders (id INTEGER, status TEXT PRIMARY KEY); COMMIT`)
	return db, a
}

// checksOf is how many times a failed prepare of the connection of a
// looked whether its schema was old.
func checksOf(t *testing.T, a *sql.Conn) int {
	t.Helper()
	var n int
	if err := a.Raw(func(dc any) error { n = dc.(*conn).schemaChecks; return nil }); err != nil {
		t.Fatal(err)
	}
	return n
}

// insertOld fits the old table, not the new one.
const insertOld = `INSERT INTO orders VALUES (1, 'v')`

func wantOrder(t *testing.T, db *sql.DB) {
	t.Helper()
	if n := mCount(t, db, `SELECT count(*) FROM orders WHERE id = 1 AND status = 'v'`); n != 1 {
		t.Fatalf("%d rows of the insert, want 1", n)
	}
}

// A connection that ran nothing since the change.
func TestStalePrepareIdle(t *testing.T) {
	db, a := staleConn(t)
	if _, err := a.ExecContext(t.Context(), insertOld); err != nil {
		t.Fatalf("insert on a connection with the old schema: %v", err)
	}
	wantOrder(t, db)
	if n := checksOf(t, a); n != 1 {
		t.Fatalf("%d checks of the schema, want 1", n)
	}
}

// A connection whose writes since the change were merged into the batch of
// another connection: it stepped none of them.
func TestStalePrepareAfterMergedWrite(t *testing.T) {
	db, a := staleConn(t)
	wl := statsOf(t, db)
	m0 := wl.stats.merged.Load()
	if err := behind(t, db, func() error {
		_, err := a.ExecContext(t.Context(), `INSERT INTO h VALUES (2)`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if wl.stats.merged.Load() == m0 {
		t.Fatal("the write of a was not merged: the test needs it to be")
	}
	if _, err := a.ExecContext(t.Context(), insertOld); err != nil {
		t.Fatalf("insert after a merged write: %v", err)
	}
	wantOrder(t, db)
}

// A query whose columns are those of the old table.
func TestStalePrepareQuery(t *testing.T) {
	_, a := staleConn(t)
	var n int
	if err := a.QueryRowContext(t.Context(), `SELECT count(*) FROM (SELECT * FROM orders UNION SELECT 1, 'x')`).Scan(&n); err != nil {
		t.Fatalf("query on a connection with the old schema: %v", err)
	}
	if n != 1 {
		t.Fatalf("%d rows, want 1", n)
	}
}

// A statement that fails against the new schema too gets the error of the
// new schema.
func TestStalePrepareStillFails(t *testing.T) {
	_, a := staleConn(t)
	_, err := a.ExecContext(t.Context(), `INSERT INTO orders VALUES (1, 'v', 3)`)
	if err == nil || !strings.Contains(err.Error(), "has 2 columns but 3 values were supplied") {
		t.Fatalf("got %v, want the error of the table of 2 columns", err)
	}
	// On a connection whose schema is the file's, the check finds nothing
	// and the error stays.
	_, err = a.ExecContext(t.Context(), `INSERT INTO orders VALUES (1, 'v', 3)`)
	if err == nil || !strings.Contains(err.Error(), "has 2 columns but 3 values were supplied") {
		t.Fatalf("got %v the second time", err)
	}
	if n := checksOf(t, a); n != 2 {
		t.Fatalf("%d checks of the schema, want 2", n)
	}
}

// In a transaction the statement fails as SQLite fails it, and no check
// runs.
func TestStalePrepareInTx(t *testing.T) {
	_, a := staleConn(t)
	tx, err := a.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	_, err = tx.Exec(insertOld)
	if err == nil || !strings.Contains(err.Error(), "has 5 columns but 2 values were supplied") {
		t.Fatalf("got %v in a transaction, want SQLite's error of the old table", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if n := checksOf(t, a); n != 0 {
		t.Fatalf("%d checks of the schema in a transaction, want 0", n)
	}
}

// A PRAGMA is never prepared again, also one that failed before SQLite
// asked goClassify about it: no check runs.
func TestStalePreparePragma(t *testing.T) {
	_, a := staleConn(t)
	for _, q := range []string{
		`PRAGMA nosuch.user_version = 1`,
		`EXPLAIN PRAGMA nosuch.user_version`,
		`pragma user_version = 1 garbage`,
		`/* a */ Pragma table_info(orders) x`,
	} {
		if _, err := a.ExecContext(t.Context(), q); err == nil {
			t.Fatalf("%s: no error", q)
		}
	}
	if n := checksOf(t, a); n != 0 {
		t.Fatalf("%d checks of the schema, want 0", n)
	}
}

// No check runs when the prepare succeeds.
func TestStalePrepareNoCheckOnSuccess(t *testing.T) {
	_, a := staleConn(t)
	if _, err := a.ExecContext(t.Context(), `INSERT INTO orders (id, status) VALUES (1, 'v')`); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := a.QueryRowContext(t.Context(), `SELECT count(*) FROM orders`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n := checksOf(t, a); n != 0 {
		t.Fatalf("%d checks of the schema, want 0", n)
	}
}

// The check of the schema is the driver's: the authorizer of the program is
// not asked about it, here one that refuses every read of the schema table.
func TestStalePrepareAuthorizer(t *testing.T) {
	p := mPath(t)
	plain := mOpen(t, "file:"+p+"?_pragma=journal_mode(WAL)")
	mExec(t, plain, `CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT, total REAL, note TEXT, data BLOB)`)
	db := ruledDB(t, "file:"+p, WithAuthorizer(func(action AuthAction, arg3, arg4, schema, trigger string) (AuthResult, error) {
		if action == ActionRead && (strings.EqualFold(arg3, "sqlite_schema") || strings.EqualFold(arg3, "sqlite_master")) {
			return AuthDeny, nil
		}
		return AuthAllow, nil
	}))
	a, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if _, err := a.ExecContext(t.Context(), `SELECT * FROM sqlite_schema`); err == nil {
		t.Fatal("the authorizer let a read of sqlite_schema through")
	}
	var n int
	if err := a.QueryRowContext(t.Context(), `SELECT count(*) FROM orders`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	mExec(t, plain, `BEGIN; DROP TABLE orders; CREATE TABLE orders (id INTEGER, status TEXT PRIMARY KEY); COMMIT`)
	if _, err := a.ExecContext(t.Context(), insertOld); err != nil {
		t.Fatalf("insert on a connection with the old schema, under an authorizer: %v", err)
	}
	wantOrder(t, plain)
}
