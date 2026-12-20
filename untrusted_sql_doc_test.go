// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package sqlite_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/liustack/sqlite"
	"github.com/liustack/sqlite/cdc"
)

// The examples of docs/guides/untrusted-sql.md, each run by a test below.
// TestUntrustedSQLDocExamples checks that each Go block of the doc is in
// this file as it is.

// openForQuestions opens the file at path for SQL the program did not
// write. SQLite opens it read-only, and attaches no other file.
func openForQuestions(path string) (*sql.DB, error) {
	return sqlite.Open("file:"+filepath.ToSlash(path)+"?mode=ro",
		sqlite.WithLimit(sqlite.LimitAttached, 0))
}

// ask runs query with at most 5 seconds, and reads at most 1000 rows.
func ask(ctx context.Context, db *sql.DB, query string) ([][]any, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var out [][]any
	for len(out) < 1000 && rows.Next() {
		row := make([]any, len(cols))
		dest := make([]any, len(cols))
		for i := range row {
			dest[i] = &row[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// openForAgent opens app.db for the SQL of an agent. SQLite lets it read
// app.db and aux.db, and refuses writes, ATTACH and PRAGMA.
func openForAgent() (*sql.DB, error) {
	return sqlite.Open("app.db?_pragma=query_only(1)",
		sqlite.WithInit(attachAux),                // your setup, before the rules
		sqlite.WithAuthorizer(reads),              // sqlite3_set_authorizer
		sqlite.WithLimit(sqlite.LimitAttached, 0), // sqlite3_limit
		sqlite.WithDefensive())                    // SQLITE_DBCONFIG_DEFENSIVE
}

func attachAux(ctx context.Context, c sqlite.InitConn) error {
	_, err := c.ExecContext(ctx, "ATTACH ? AS aux", "aux.db")
	return err
}

func reads(action sqlite.AuthAction, arg3, arg4, schema, trigger string) (sqlite.AuthResult, error) {
	switch {
	case action == sqlite.ActionSelect, action == sqlite.ActionRead, action == sqlite.ActionFunction,
		sqlite.NeededByDriver(action, arg3, arg4):
		return sqlite.AuthAllow, nil
	}
	return sqlite.AuthDeny, nil
}

// notesOnly lets the SQL read every table, and change the rows of notes.
func notesOnly(action sqlite.AuthAction, arg3, arg4, schema, trigger string) (sqlite.AuthResult, error) {
	switch action {
	case sqlite.ActionSelect, sqlite.ActionRead, sqlite.ActionFunction:
		return sqlite.AuthAllow, nil
	case sqlite.ActionInsert, sqlite.ActionUpdate, sqlite.ActionDelete:
		if schema == "main" && arg3 == "notes" {
			return sqlite.AuthAllow, nil
		}
	}
	if sqlite.NeededByDriver(action, arg3, arg4) {
		return sqlite.AuthAllow, nil
	}
	return sqlite.AuthDeny, nil
}

// ordersOnly lets the SQL read every table, and change the rows of orders, a
// table watched with cdc.Watch. The triggers of cdc and of the queue ask
// about what they write too, and the rules let them through.
func ordersOnly(action sqlite.AuthAction, arg3, arg4, schema, trigger string) (sqlite.AuthResult, error) {
	if strings.HasPrefix(trigger, "_liustack_") {
		return sqlite.AuthAllow, nil
	}
	switch action {
	case sqlite.ActionSelect, sqlite.ActionRead, sqlite.ActionFunction:
		return sqlite.AuthAllow, nil
	case sqlite.ActionInsert, sqlite.ActionUpdate, sqlite.ActionDelete:
		if schema == "main" && arg3 == "orders" {
			return sqlite.AuthAllow, nil
		}
	}
	if sqlite.NeededByDriver(action, arg3, arg4) {
		return sqlite.AuthAllow, nil
	}
	return sqlite.AuthDeny, nil
}

// untrustedApp makes app.db in dir with a table t of 2 rows, opened as the
// program opens it.
func untrustedApp(t *testing.T, dir string) *sql.DB {
	t.Helper()
	app, err := sqlite.Open(filepath.Join(dir, "app.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { app.Close() })
	migExec(t, app, `CREATE TABLE t (x INTEGER)`)
	migExec(t, app, `INSERT INTO t VALUES (1), (2)`)
	return app
}

// writeWaits says how long a write of the program took.
func writeWaits(t *testing.T, app *sql.DB) time.Duration {
	t.Helper()
	start := time.Now()
	migExec(t, app, `INSERT INTO t VALUES (100)`)
	return time.Since(start)
}

// SQL asked through openForQuestions reads, and cannot write, attach,
// vacuum, hold the write lock or run past its deadline. ask reads 1000 rows
// at most.
func TestUntrustedSQLQuestions(t *testing.T) {
	dir := t.TempDir()
	app := untrustedApp(t, dir)
	db, err := openForQuestions(filepath.Join(dir, "app.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()

	got, err := ask(ctx, db, `SELECT x FROM t ORDER BY x`)
	if err != nil || len(got) != 2 || got[0][0] != int64(1) || got[1][0] != int64(2) {
		t.Fatalf("read %v %v", got, err)
	}
	got, err = ask(ctx, db, `WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM r WHERE i < 5000) SELECT i FROM r`)
	if err != nil || len(got) != 1000 {
		t.Fatalf("read %d rows of 5000, want 1000: %v", len(got), err)
	}
	for _, q := range []string{
		`INSERT INTO t VALUES (3)`,
		`DELETE FROM t`,
		`CREATE TABLE u (y)`,
		`ATTACH '` + filepath.Join(dir, "other.db") + `' AS other`,
		`ATTACH '` + filepath.Join(dir, "app.db") + `' AS again`,
		`VACUUM INTO '` + filepath.Join(dir, "copy.db") + `'`,
		`VACUUM`,
	} {
		if _, err := ask(ctx, db, q); err == nil {
			t.Errorf("%s ran", q)
		}
	}
	for _, f := range []string{"other.db", "copy.db"} {
		if _, err := os.Stat(filepath.Join(dir, f)); err == nil {
			t.Errorf("%s was made", f)
		}
	}
	// A BEGIN IMMEDIATE ends with its call, and took no write lock.
	if _, err := ask(ctx, db, `BEGIN IMMEDIATE`); err != nil {
		t.Fatal(err)
	}
	if d := writeWaits(t, app); d > time.Second {
		t.Errorf("a write of the program waited %v after BEGIN IMMEDIATE", d)
	}
	// A query that never ends stops at the deadline.
	short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = ask(short, db, `WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM r) SELECT count(*) FROM r`)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("an endless query: %v", err)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Errorf("an endless query stopped after %v", d)
	}
	if n := migCount(t, app, `SELECT count(*) FROM t`); n != 3 {
		t.Fatalf("t has %d rows, want 3", n)
	}
}

// The agent of openForAgent reads both files, and its SQL cannot write,
// attach, detach, set a PRAGMA (query_only included), make a temp table or
// take the write lock with BEGIN IMMEDIATE. BeginTx works.
func TestUntrustedSQLAgent(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	app := untrustedApp(t, dir)
	migExec(t, app, `ATTACH 'aux.db' AS aux; CREATE TABLE aux.u (y INTEGER); INSERT INTO aux.u VALUES (10); DETACH aux`)
	agent, err := openForAgent()
	if err != nil {
		t.Fatal(err)
	}
	defer agent.Close()
	ctx := t.Context()

	if n := migCount(t, agent, `SELECT sum(x) + (SELECT y FROM aux.u) FROM t`); n != 13 {
		t.Fatalf("read %d, want 13", n)
	}
	for _, q := range []string{
		`INSERT INTO t VALUES (3)`,
		`UPDATE aux.u SET y = 11`,
		`DELETE FROM t`,
		`CREATE TABLE v (z)`,
		`CREATE TEMP TABLE w (z)`,
		`ATTACH 'other.db' AS other`,
		`DETACH aux`,
		`PRAGMA query_only=0`,
		`PRAGMA user_version`,
		`PRAGMA writable_schema=ON`,
	} {
		if _, err := agent.Exec(q); err == nil {
			t.Errorf("%s ran", q)
		}
	}
	conn, err := agent.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{`BEGIN IMMEDIATE`, `BEGIN EXCLUSIVE`} {
		if _, err := conn.ExecContext(ctx, q); err == nil {
			t.Errorf("%s ran on a held connection", q)
		}
	}
	if d := writeWaits(t, app); d > time.Second {
		t.Errorf("a write of the program waited %v", d)
	}
	conn.Close()
	for _, ro := range []bool{false, true} {
		tx, err := agent.BeginTx(ctx, &sql.TxOptions{ReadOnly: ro})
		if err != nil {
			t.Fatalf("BeginTx, ReadOnly %v: %v", ro, err)
		}
		var n int
		if err := tx.QueryRow(`SELECT count(*) FROM t`).Scan(&n); err != nil || n != 3 {
			t.Fatalf("in a transaction: %d %v", n, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
}

// notesOnly lets the SQL change notes, and nothing else.
func TestUntrustedSQLNotes(t *testing.T) {
	dir := t.TempDir()
	app := untrustedApp(t, dir)
	migExec(t, app, `CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)`)
	db, err := sqlite.Open(filepath.Join(dir, "app.db"), sqlite.WithAuthorizer(notesOnly), sqlite.WithLimit(sqlite.LimitAttached, 0), sqlite.WithDefensive())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		`INSERT INTO notes (body) VALUES ('a'), ('b')`,
		`UPDATE notes SET body = 'c' WHERE id = 1`,
		`DELETE FROM notes WHERE id = 2`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, q := range []string{
		`INSERT INTO t VALUES (3)`,
		`DROP TABLE notes`,
		`CREATE TABLE v (z)`,
		`ATTACH 'other.db' AS other`,
		`PRAGMA user_version=1`,
	} {
		if _, err := db.Exec(q); err == nil {
			t.Errorf("%s ran", q)
		}
	}
	tx, err := db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO notes (body) VALUES ('d')`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if n := migCount(t, app, `SELECT count(*) FROM notes WHERE body IN ('c', 'd')`); n != 2 {
		t.Fatalf("notes has %d of its 2 rows", n)
	}
}

// A table watched with cdc.Watch can be written through a database with an
// authorizer when the rules let the triggers through, and not when they are
// those of notesOnly.
func TestUntrustedSQLWatched(t *testing.T) {
	dir := t.TempDir()
	app := untrustedApp(t, dir)
	migExec(t, app, `CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT)`)
	q, err := cdc.Watch(t.Context(), app, "orders", cdc.Columns("status"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := q.Subscribe(t.Context(), "index"); err != nil {
		t.Fatal(err)
	}
	for name, rules := range map[string]sqlite.Authorizer{
		"ordersOnly": ordersOnly,
		"orders only, no triggers": func(action sqlite.AuthAction, arg3, arg4, schema, trigger string) (sqlite.AuthResult, error) {
			if trigger == "" {
				return ordersOnly(action, arg3, arg4, schema, trigger)
			}
			return sqlite.AuthDeny, nil
		},
	} {
		db, err := sqlite.Open(filepath.Join(dir, "app.db"), sqlite.WithAuthorizer(rules), sqlite.WithLimit(sqlite.LimitAttached, 0), sqlite.WithDefensive())
		if err != nil {
			t.Fatal(err)
		}
		_, err = db.Exec(`INSERT INTO orders (status) VALUES ('paid')`)
		if (err == nil) != (name == "ordersOnly") {
			t.Errorf("%s: write through the rules: %v", name, err)
		}
		db.Close()
	}
	if n := migCount(t, app, `SELECT count(*) FROM _liustack_queue WHERE queue = 'cdc:orders'`); n != 1 {
		t.Fatalf("%d changes of the one row written", n)
	}
	if n := migCount(t, app, `SELECT count(*) FROM _liustack_queue_deliveries`); n != 1 {
		t.Fatalf("%d deliveries of the one change", n)
	}
}

func TestUntrustedSQLDocExamples(t *testing.T) {
	blocks := migGoBlocks(t, filepath.Join("docs", "guides", "untrusted-sql.md"))
	if len(blocks) != 4 {
		t.Fatalf("docs/guides/untrusted-sql.md has %d Go blocks, want 4", len(blocks))
	}
	src, err := os.ReadFile("untrusted_sql_doc_test.go")
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, l := range strings.Split(string(src), "\n") {
		if l = strings.TrimSpace(l); l != "" {
			lines = append(lines, l)
		}
	}
	for _, b := range blocks {
		found := false
		for i := range lines {
			if i+len(b) <= len(lines) && slices.Equal(lines[i:i+len(b)], b) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("this block of docs/guides/untrusted-sql.md is not in untrusted_sql_doc_test.go as it is:\n%s", strings.Join(b, "\n"))
		}
	}
	zh := migGoBlocks(t, filepath.Join("docs", "guides", "untrusted-sql.zh-CN.md"))
	if len(zh) != len(blocks) {
		t.Fatalf("docs/guides/untrusted-sql.zh-CN.md has %d Go blocks, docs/guides/untrusted-sql.md %d", len(zh), len(blocks))
	}
	for i := range blocks {
		if !slices.Equal(migCode(blocks[i]), migCode(zh[i])) {
			t.Errorf("Go block %d of docs/guides/untrusted-sql.zh-CN.md is not the code of docs/guides/untrusted-sql.md:\n%s", i+1, strings.Join(migCode(zh[i]), "\n"))
		}
	}
}
