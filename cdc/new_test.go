// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package cdc

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/liustack/sqlite"
	"github.com/liustack/sqlite/queue"
)

// triggersOf gives the names and SQL of the triggers of the package, by
// name.
func triggersOf(t *testing.T, db *sql.DB) map[string]string {
	t.Helper()
	rows, err := db.Query(`SELECT name, tbl_name || ': ' || sql FROM sqlite_schema WHERE type = 'trigger' AND name LIKE '\_liustack\_cdc\_%' ESCAPE '\'`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var n, s string
		if err := rows.Scan(&n, &s); err != nil {
			t.Fatal(err)
		}
		out[n] = s
	}
	return out
}

// The tables Watch refuses: what is not a table of the main database with a
// declared primary key. A rowid is no key: VACUUM may change it.
func TestNewRefuses(t *testing.T) {
	db, _ := openDB(t)
	for _, s := range []string{
		`CREATE TABLE nokey (a, b)`,
		`CREATE TABLE rowidonly (id INT, rowid)`,
		`CREATE VIEW v AS SELECT * FROM orders`,
		`CREATE VIRTUAL TABLE ft USING fts5(body)`,
		`CREATE TABLE _liustack_mine (id INTEGER PRIMARY KEY)`,
	} {
		mustExec(t, db, s)
	}
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(t.Context(), `CREATE TEMP TABLE scratch (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	watch(t, db, "orders") // the tables of the queue and of the records
	for table, want := range map[string]string{
		"nokey":           "no declared primary key",
		"rowidonly":       "no declared primary key",
		"v":               "is a view",
		"ft":              "virtual table",
		"ft_data":         "table of a virtual table",
		"_liustack_queue": "tables of the driver",
		"_liustack_cdc":   "tables of the driver",
		"_liustack_mine":  "tables of the driver",
		"sqlite_schema":   "SQLite's own",
		"sqlite_sequence": "SQLite's own",
		"scratch":         "no such table",
		"missing":         "no such table",
	} {
		if _, err := Watch(t.Context(), db, table); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Watch(%q): %v, want an error that says %q", table, err, want)
		}
	}
	for _, opts := range [][]Option{
		{On(Op(9))},
		{On(Insert), UpdateOf("status")},
		{UpdateOf("nope")},
		{Columns("nope")},
		{Columns("")},
	} {
		if _, err := Watch(t.Context(), db, "orders", opts...); err == nil {
			t.Errorf("Watch with %d bad options: no error", len(opts))
		}
	}
	if _, err := Watch(t.Context(), db, ""); err == nil {
		t.Error("Watch with no table: no error")
	}
}

// On, UpdateOf, When and Columns choose the writes that have a change, and
// what a change carries.
func TestFilters(t *testing.T) {
	db, _ := openDB(t)
	mustExec(t, db, `CREATE TABLE items (sku TEXT, shop INTEGER, qty INTEGER, price REAL, PRIMARY KEY (shop, sku)) WITHOUT ROWID`)
	q := watch(t, db, "orders", On(Insert, Update), UpdateOf("status"), When("NEW.total IS NULL OR NEW.total > 0"), Columns("status", "id", "STATUS"))
	mustExec(t, db, `INSERT INTO orders (id, status, total) VALUES (1, 'new', 10)`)
	mustExec(t, db, `INSERT INTO orders (id, status, total) VALUES (2, 'new', -1)`) // When
	mustExec(t, db, `UPDATE orders SET note = 'x' WHERE id = 1`)                    // UpdateOf
	mustExec(t, db, `UPDATE orders SET status = 'paid' WHERE id = 1`)
	mustExec(t, db, `DELETE FROM orders WHERE id = 1`) // On
	mustExec(t, db, `INSERT INTO orders (id, status) VALUES (3, 'new')`)
	qi := watch(t, db, "items", On(Delete))
	mustExec(t, db, `INSERT INTO items VALUES ('a', 7, 1, 2.5)`)
	mustExec(t, db, `DELETE FROM items`)

	r := start(t, q, nil)
	got := r.wait(t, 3)
	want := []struct {
		op       Op
		new, old string
	}{
		{Insert, `{"id":1,"status":"new"}`, ""},
		{Update, `{"id":1,"status":"paid"}`, `{"id":1,"status":"new"}`},
		{Insert, `{"id":3,"status":"new"}`, ""},
	}
	for i, c := range got {
		if c.Op != want[i].op || string(c.New) != want[i].new || string(c.Old) != want[i].old {
			t.Errorf("change %d: %v new %s old %s, want %v new %s old %s", i, c.Op, c.New, c.Old, want[i].op, want[i].new, want[i].old)
		}
	}
	ri := start(t, qi, nil)
	gi := ri.wait(t, 1)
	if gi[0].Op != Delete || string(gi[0].Old) != `{"shop":7,"sku":"a"}` || gi[0].New != nil {
		t.Errorf("change of items: %v new %s old %s", gi[0].Op, gi[0].New, gi[0].Old)
	}
	time.Sleep(200 * time.Millisecond)
	if n := len(r.changes()) + len(ri.changes()); n != 4 {
		t.Fatalf("%d changes, want 4", n)
	}
}

// Watch with the options the triggers have writes nothing: it does not wait
// for the write lock. Watch with other options changes the triggers, and
// the last Watch wins.
func TestNewWritesNothing(t *testing.T) {
	db, path := openDB(t)
	watch(t, db, "orders", Columns("status"))
	before := triggersOf(t, db)
	if len(before) != 3 {
		t.Fatalf("%d triggers, want 3", len(before))
	}
	var version int
	if err := db.QueryRow(`PRAGMA schema_version`).Scan(&version); err != nil {
		t.Fatal(err)
	}

	// Another connection holds the write lock: a New that writes waits.
	other := openPath(t, path)
	tx, err := other.Begin()
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, tx, `INSERT INTO orders (id) VALUES (1)`)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if _, err := Watch(ctx, db, "ORDERS", Columns("STATUS", "status")); err != nil {
		t.Fatalf("Watch with the same options, while another holds the write lock: %v", err)
	}
	if _, err := Watch(ctx, db, "orders", Columns("note")); err == nil {
		t.Fatal("Watch with other options did not wait for the write lock")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	var now int
	if err := db.QueryRow(`PRAGMA schema_version`).Scan(&now); err != nil {
		t.Fatal(err)
	}
	if now != version {
		t.Fatalf("schema version %d after Watch with the same options, was %d", now, version)
	}

	watch(t, db, "orders", Columns("note"), On(Delete))
	after := triggersOf(t, db)
	if len(after) != 1 || !strings.Contains(after[triggerName("orders", Delete)], `'note'`) {
		t.Fatalf("triggers after Watch with other options: %v", after)
	}
	var opts string
	if err := db.QueryRow(`SELECT options FROM _liustack_cdc WHERE name = 'orders'`).Scan(&opts); err != nil {
		t.Fatal(err)
	}
	if opts != `{"ops":["DELETE"],"columns":["note"]}` {
		t.Fatalf("record %s", opts)
	}
}

// A When or an UpdateOf that does not compile fails Watch, which leaves the
// triggers and the record as they were.
func TestNewBadWhen(t *testing.T) {
	db, _ := openDB(t)
	watch(t, db, "orders", On(Insert, Update), When("NEW.total > 0"))
	before := triggersOf(t, db)
	for _, opts := range [][]Option{
		{When("NEW.total > 0")}, // no NEW in a DELETE
		{On(Insert), When("NEW.nope > 0")},
		{On(Insert), When("NEW.total >")},
		{On(Update), UpdateOf("status"), When("NEW.nope = 1")},
		{On(Delete), When("NEW.total > 0")}, // no NEW in a DELETE
		{On(Insert), When("OLD.total > 0")}, // no OLD in an INSERT
		{On(Insert), When("no_such_function(NEW.total)")},
		{On(Insert), When("1) BEGIN SELECT 1; END; CREATE TRIGGER x AFTER INSERT ON orders WHEN (1")},
	} {
		if _, err := Watch(t.Context(), db, "orders", opts...); err == nil {
			t.Errorf("Watch with option %d: no error", len(opts))
		}
		if after := triggersOf(t, db); len(after) != len(before) || after[triggerName("orders", Insert)] != before[triggerName("orders", Insert)] {
			t.Fatalf("a Watch that failed left triggers %v", after)
		}
	}
	if n := count(t, db, `SELECT count(*) FROM sqlite_schema WHERE type = 'trigger' AND tbl_name = 'orders'`); n != 2 {
		t.Fatalf("%d triggers", n)
	}
	var opts string
	if err := db.QueryRow(`SELECT options FROM _liustack_cdc WHERE name = 'orders'`).Scan(&opts); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(opts, "NEW.total > 0") {
		t.Fatalf("record %s after Watch failed", opts)
	}
	// A comment at the end of When.
	watch(t, db, "orders", On(Insert), When("NEW.total > 0 -- paid ones"))
	mustExec(t, db, `INSERT INTO orders (id, total) VALUES (1, 5), (2, 0)`)
	if n := pending(t, db, "orders"); n != 1 {
		t.Fatalf("%d changes, want 1", n)
	}
}

// When calls only SQLite's own functions: another program that writes the
// table, the sqlite3 shell say, has no function of this one, and its
// writes would fail.
func TestNewGoFunction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f.db")
	db := openPath(t, path, sqlite.WithFunction("cents", 1, func(args []driver.Value) (driver.Value, error) {
		return args[0], nil
	}, sqlite.Deterministic), sqlite.WithFunction("lower", 1, func(args []driver.Value) (driver.Value, error) {
		return args[0], nil
	}, sqlite.Deterministic))
	mustExec(t, db, `CREATE TABLE orders (id INTEGER PRIMARY KEY, total REAL, status TEXT)`)
	for _, when := range []string{"cents(NEW.total) > 0", "(SELECT cents(1)) = 1"} {
		_, err := Watch(t.Context(), db, "orders", On(Insert), When(when))
		if err == nil || !strings.Contains(err.Error(), "another program") {
			t.Errorf("When(%q): %v, want an error that says it calls a function of the program", when, err)
		}
	}
	if n := count(t, db, `SELECT count(*) FROM sqlite_schema WHERE type = 'trigger' AND tbl_name = 'orders'`); n != 0 {
		t.Fatalf("%d triggers after Watch failed", n)
	}
	// SQLite's own, also one the program replaced: another program has it.
	watch(t, db, "orders", On(Insert), When("abs(NEW.total) > 0 AND upper(NEW.status) = 'X' AND lower(NEW.status) = 'x'"))
}

// SQLite does not tell apart the names of a table in other cases of ASCII
// letters, and neither does the package: Watch, Consume and Unwatch of any of them
// are of the one table.
func TestTableCase(t *testing.T) {
	db, _ := openDB(t)
	mustExec(t, db, `CREATE TABLE "Ünits" (Id INTEGER PRIMARY KEY)`)
	q := watch(t, db, "Orders")
	mustExec(t, db, `INSERT INTO ORDERS (id) VALUES (1)`)
	if _, err := Watch(t.Context(), db, "oRdErS"); err != nil {
		t.Fatal(err)
	}
	if n := len(triggersOf(t, db)); n != 3 {
		t.Fatalf("%d triggers, want 3", n)
	}
	r := start(t, q, nil)
	r.wait(t, 1)
	// Only ASCII letters, as SQLite.
	if _, err := Watch(t.Context(), db, "ünits"); err == nil {
		t.Fatal("Watch of ünits found Ünits")
	}
	qu := watch(t, db, "ÜNITS")
	mustExec(t, db, `INSERT INTO "Ünits" VALUES (1)`)
	if n := pending(t, db, "Ünits"); n != 1 {
		t.Fatalf("%d changes of Ünits", n)
	}
	start(t, qu, nil).wait(t, 1)
	if err := Unwatch(t.Context(), db, "ORDERS"); err != nil {
		t.Fatal(err)
	}
	if err := r.returned(t); !errors.Is(err, queue.ErrStopped) {
		t.Fatalf("Run after Stop of the name in another case: %v", err)
	}
	if n := len(triggersOf(t, db)); n != 3 {
		t.Fatalf("%d triggers after Stop, want the 3 of Ünits", n)
	}
}

// Watch leaves alone the triggers of the program on the table, also those
// whose names start as the names of the triggers of the package do.
func TestOtherTriggers(t *testing.T) {
	db, _ := openDB(t)
	mustExec(t, db, `CREATE TABLE audit (x)`)
	names := []string{
		"_liustack_cdc_audit",
		triggerName("orders", Insert) + "_x",
		triggerPrefix + "6f7264657_ins",
		triggerPrefix + "zz_ins",
		triggerPrefix + "_ins",
	}
	for _, n := range names {
		mustExec(t, db, `CREATE TRIGGER `+ident(n)+` AFTER INSERT ON orders BEGIN INSERT INTO audit VALUES (`+literal(n)+`); END`)
	}
	q := watch(t, db, "orders")
	mustExec(t, db, `INSERT INTO orders (id) VALUES (1)`)
	if n := count(t, db, `SELECT count(*) FROM audit`); n != len(names) {
		t.Fatalf("%d of the %d triggers of the program ran", n, len(names))
	}
	start(t, q, nil).wait(t, 1)
	if err := Unwatch(t.Context(), db, "orders"); err != nil {
		t.Fatal(err)
	}
	if n := count(t, db, `SELECT count(*) FROM sqlite_schema WHERE type = 'trigger' AND tbl_name = 'orders'`); n != len(names) {
		t.Fatalf("%d triggers left on orders after Unwatch, want the %d of the program", n, len(names))
	}
}

// A first Watch that fails changes nothing in the database: no table of the
// queues, and no row of the queue of the table once they are there.
func TestFailedWatchChangesNothing(t *testing.T) {
	db, _ := openDB(t)
	schema := func() string {
		var s string
		if err := db.QueryRow(`SELECT group_concat(type || ' ' || name || ' ' || coalesce(sql, ''), char(10)) FROM sqlite_schema`).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	before := schema()
	if _, err := Watch(t.Context(), db, "orders", When("no_such_function()")); err == nil {
		t.Fatal("Watch with a When that does not compile: no error")
	}
	if after := schema(); after != before {
		t.Fatalf("a Watch that failed changed the schema to\n%s", after)
	}
	mustExec(t, db, `CREATE TABLE stock (id INTEGER PRIMARY KEY)`)
	watch(t, db, "stock")
	if _, err := Watch(t.Context(), db, "orders", When("no_such_function()")); err == nil {
		t.Fatal("Watch with a When that does not compile: no error")
	}
	if n := count(t, db, `SELECT count(*) FROM _liustack_queue_queues WHERE queue = ?`, queueName("orders")); n != 0 {
		t.Fatalf("a Watch that failed left %d rows of its queue", n)
	}
}
