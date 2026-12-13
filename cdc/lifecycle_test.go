// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package cdc

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/liustack/sqlite/queue"
)

// Unwatch is for good. A Consume of the table, here of another *sql.DB of
// the file as in another process, returns ErrStopped, and makes no trigger
// again. The changes are deleted, and a write after Unwatch has none.
// Watch again starts afresh.
func TestUnwatchIsFinal(t *testing.T) {
	db, path := openDB(t)
	other := openPath(t, path)
	q := watch(t, other, "orders")
	r := start(t, q, func(ctx context.Context, c *change) error { return errors.New("not yet") })
	mustExec(t, db, `INSERT INTO orders (id) VALUES (1), (2), (3)`)
	if err := Unwatch(t.Context(), db, "orders"); err != nil {
		t.Fatal(err)
	}
	if err := r.returned(t); !errors.Is(err, queue.ErrStopped) {
		t.Fatalf("Consume after Unwatch: %v, want ErrStopped", err)
	}
	if n := len(triggersOf(t, db)); n != 0 {
		t.Fatalf("%d triggers after Unwatch", n)
	}
	mustExec(t, db, `INSERT INTO orders (id) VALUES (4)`)
	if n := kept(t, db, "orders"); n != 0 {
		t.Fatalf("%d changes after Unwatch", n)
	}
	if n := count(t, db, `SELECT count(*) FROM _liustack_cdc`); n != 0 {
		t.Fatalf("%d records after Unwatch", n)
	}
	if l, err := List(t.Context(), db); err != nil || len(l) != 0 {
		t.Fatalf("List after Unwatch: %+v, %v", l, err)
	}
	if err := Unwatch(t.Context(), db, "orders"); err != nil {
		t.Fatalf("Unwatch again: %v", err)
	}
	q = watch(t, other, "orders")
	mustExec(t, db, `INSERT INTO orders (id) VALUES (5)`)
	if got := ids(t, start(t, q, nil).wait(t, 1)); !slices.Equal(got, []int64{5}) {
		t.Fatalf("changes of rows %v after Watch again", got)
	}
}

// Unwatch deletes the changes written before it dropped the triggers, a
// batch at a time, and not those of a Watch made while it deletes. Stopped
// part way, as when its ctx ends, Unwatch again deletes the rest.
func TestUnwatchBatches(t *testing.T) {
	db, _ := openDB(t)
	watch(t, db, "orders")
	mustExec(t, db, `WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2500) INSERT INTO orders (id) SELECT i FROM n`)
	if n := kept(t, db, "orders"); n != 2500 {
		t.Fatalf("%d changes", n)
	}
	ctx, cancel := context.WithCancel(t.Context())
	batches := 0
	stopHook = func() {
		batches++
		if batches == 2 {
			cancel()
		}
	}
	defer func() { stopHook = nil }()
	if err := Unwatch(ctx, db, "orders"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Unwatch with its ctx ended: %v", err)
	}
	if n := kept(t, db, "orders"); n != 1500 {
		t.Fatalf("%d changes after one batch, want 1500", n)
	}
	batches = 0
	stopHook = func() {
		batches++
		if batches == 1 {
			// Another process watches the table again, and writes.
			watch(t, db, "orders")
			mustExec(t, db, `INSERT INTO orders (id) VALUES (3001), (3002)`)
		}
	}
	if err := Unwatch(t.Context(), db, "orders"); err != nil {
		t.Fatal(err)
	}
	if n, p := kept(t, db, "orders"), pending(t, db, "orders"); n != 2 || p != 2 {
		t.Fatalf("%d changes, %d for the subscription, after the second Unwatch: want the 2 written after the Watch it did not see", n, p)
	}
	stopHook = nil
	if err := Unwatch(t.Context(), db, "orders"); err != nil {
		t.Fatal(err)
	}
	if n := kept(t, db, "orders"); n != 0 {
		t.Fatalf("%d changes after Unwatch", n)
	}
}

// Unwatch on a database where no table was ever watched writes nothing.
func TestUnwatchNothing(t *testing.T) {
	db, _ := openDB(t)
	if err := Unwatch(t.Context(), db, "orders"); err != nil {
		t.Fatal(err)
	}
	if n := count(t, db, `SELECT count(*) FROM sqlite_schema WHERE name LIKE '_liustack%'`); n != 0 {
		t.Fatalf("%d tables after Unwatch", n)
	}
	if l, err := List(t.Context(), db); err != nil || len(l) != 0 {
		t.Fatalf("List: %v, %v", l, err)
	}
}

// migrate rebuilds orders as a migration that SQLite's ALTER TABLE cannot
// do: its triggers go with the old table.
func migrate(t *testing.T, db *sql.DB) {
	t.Helper()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for _, s := range []string{
		`CREATE TABLE orders_new (id INTEGER PRIMARY KEY, status TEXT, total REAL, note TEXT, data BLOB)`,
		`INSERT INTO orders_new SELECT id, status, total, note, data FROM orders`,
		`DROP TABLE orders`,
		`ALTER TABLE orders_new RENAME TO orders`,
	} {
		mustExec(t, tx, s)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

// A migration that drops the table and makes it again drops its triggers.
// A Consume that runs makes them again at its next check, with a Missed
// message before them, and so does a Watch that finds them gone, as when
// the program stopped for the migration.
func TestMigration(t *testing.T) {
	db, _ := openDB(t)
	q := watch(t, db, "orders", Columns("status"))
	r := start(t, q, nil)
	mustExec(t, db, `INSERT INTO orders (id, status) VALUES (1, 'a')`)
	r.wait(t, 1)
	migrate(t, db)
	if err := r.waitLost(t, 1); !strings.Contains(err.Error(), "triggers") {
		t.Fatalf("Decode of the Missed message: %v", err)
	}
	if n := len(triggersOf(t, db)); n != 3 {
		t.Fatalf("%d triggers after Consume made them again", n)
	}
	mustExec(t, db, `INSERT INTO orders (id, status) VALUES (2, 'b')`)
	if got := r.wait(t, 2); string(got[1].New) != `{"id":2,"status":"b"}` {
		t.Fatalf("change after the migration: %s", got[1].New)
	}
	if err := r.stop(t); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}

	// The program stops, the migration runs, the program starts again.
	migrate(t, db)
	q = watch(t, db, "orders", Columns("status"))
	r = start(t, q, nil)
	r.waitLost(t, 1)
	mustExec(t, db, `INSERT INTO orders (id, status) VALUES (3, 'c')`)
	r.wait(t, 1)
	time.Sleep(3 * checkEvery)
	if n, errs := len(r.losts()), r.errors(); n != 1 || len(errs) != 0 {
		t.Fatalf("%d Missed messages, OnError got %v", n, errs)
	}
}

// A migration that drops the table and makes it again in transactions of
// their own leaves a time when the table is not there. A check then must
// not end Consume or Follow: they wait for the table, and once it is back
// make the triggers again with a Missed message before them. Consume tells
// OnError meanwhile.
func TestMigrationInSteps(t *testing.T) {
	db, _ := openDB(t)
	q := watch(t, db, "orders", Columns("status"))
	pos, err := q.Last(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	f := follow(t, q, pos)
	r := start(t, q, nil)
	mustExec(t, db, `INSERT INTO orders (id, status) VALUES (1, 'a')`)
	r.wait(t, 1)
	f.wait(t, 1)
	mustExec(t, db, `DROP TABLE orders`)
	time.Sleep(5 * checkEvery)
	mustExec(t, db, `CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT)`)
	if err := r.waitLost(t, 1); !strings.Contains(err.Error(), "triggers") {
		t.Fatalf("Decode of the Missed message: %v", err)
	}
	if _, err := Decode(f.wait(t, 2)[1]); !errors.Is(err, ErrChangesLost) {
		t.Fatalf("Decode of the message Follow got: %v", err)
	}
	if len(r.errors()) == 0 {
		t.Fatal("OnError got nothing while the table was not there")
	}
	mustExec(t, db, `INSERT INTO orders (id, status) VALUES (2, 'b')`)
	if got := r.wait(t, 2); string(got[1].New) != `{"id":2,"status":"b"}` {
		t.Fatalf("change after the migration: %s", got[1].New)
	}
	f.wait(t, 3)
}

// A table renamed takes its triggers with it, which would write changes of
// it under the old name. The package drops them: Consume ends with an
// error, and Watch of the old name says the table may have been renamed,
// until Unwatch of the old name removes what is left of it. A new table of
// the old name made before the triggers were found, as by a migration, is
// watched with a Missed message, and the table under its new name afresh.
func TestRename(t *testing.T) {
	db, _ := openDB(t)
	q := watch(t, db, "orders")
	r := start(t, q, nil)
	mustExec(t, db, `ALTER TABLE orders RENAME TO archive`)
	err := r.returned(t)
	if err == nil || !strings.Contains(err.Error(), "renamed") || !strings.Contains(err.Error(), `"archive"`) {
		t.Fatalf("Consume of a table renamed: %v", err)
	}
	if n := len(triggersOf(t, db)); n != 0 {
		t.Fatalf("%d triggers left on the table renamed", n)
	}
	mustExec(t, db, `INSERT INTO archive (id) VALUES (1)`)
	if n := kept(t, db, "orders"); n != 0 {
		t.Fatalf("%d changes of archive as orders", n)
	}
	if _, err := Watch(t.Context(), db, "orders"); err == nil || !strings.Contains(err.Error(), "renamed") {
		t.Fatalf("Watch of the old name: %v", err)
	}
	if err := Unwatch(t.Context(), db, "orders"); err != nil {
		t.Fatal(err)
	}

	// Watch of the old name finds the triggers first.
	mustExec(t, db, `ALTER TABLE archive RENAME TO orders`)
	watch(t, db, "orders")
	mustExec(t, db, `ALTER TABLE orders RENAME TO archive`)
	if _, err := Watch(t.Context(), db, "orders"); err == nil || !strings.Contains(err.Error(), "renamed") {
		t.Fatalf("Watch of the old name: %v", err)
	}
	if n := len(triggersOf(t, db)); n != 0 {
		t.Fatalf("%d triggers left on the table renamed", n)
	}

	// A new table of the old name, while the triggers are on the old table.
	mustExec(t, db, `ALTER TABLE archive RENAME TO orders`)
	watch(t, db, "orders")
	mustExec(t, db, `ALTER TABLE orders RENAME TO archive`)
	mustExec(t, db, `CREATE TABLE orders (id INTEGER PRIMARY KEY)`)
	q = watch(t, db, "orders")
	if tr := triggersOf(t, db); len(tr) != 3 || !strings.HasPrefix(tr[triggerName("orders", Insert)], "orders: ") {
		t.Fatalf("triggers %v", tr)
	}
	mustExec(t, db, `INSERT INTO archive (id) VALUES (2)`)
	mustExec(t, db, `INSERT INTO orders (id) VALUES (7)`)
	r = start(t, q, nil)
	r.waitLost(t, 1)
	if got := ids(t, r.wait(t, 1)); !slices.Equal(got, []int64{7}) {
		t.Fatalf("changes of rows %v", got)
	}

	if err := Unwatch(t.Context(), db, "orders"); err != nil {
		t.Fatal(err)
	}
	watch(t, db, "archive")
	if l, err := List(t.Context(), db); err != nil || len(l) != 1 || l[0].Table != "archive" {
		t.Fatalf("List: %+v, %v", l, err)
	}
}

// A dead change stays with its subscription until Requeue or Delete of the
// subscription, which hands it out again or deletes it, not the row.
func TestDead(t *testing.T) {
	db, _ := openDB(t)
	q := watch(t, db, "orders")
	mustExec(t, db, `INSERT INTO orders (id) VALUES (1), (2), (3), (4)`)
	r := start(t, q, func(ctx context.Context, c *change) error {
		if c.Attempt == 1 {
			return queue.NoRetry(errors.New("bad row"))
		}
		return nil
	})
	s, err := q.Subscription(t.Context(), "s")
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, 10*time.Second, "4 dead changes", func() bool {
		d, err := s.Dead(t.Context(), 10)
		return err == nil && len(d) == 4
	})
	if err := r.stop(t); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	dead, err := s.Dead(t.Context(), 10)
	if err != nil {
		t.Fatal(err)
	}
	var cs []*change
	for _, m := range dead {
		c, err := Decode(&m)
		if err != nil {
			t.Fatal(err)
		}
		cs = append(cs, &change{Change: c, ID: m.ID, Attempt: m.Attempt, Error: m.Error})
	}
	if got := ids(t, cs); !slices.Equal(got, []int64{1, 2, 3, 4}) || cs[0].Error != "bad row" || cs[0].Attempt != 1 || cs[0].Op != Insert {
		t.Fatalf("dead changes of rows %v, %+v", got, cs[0])
	}
	if n, err := s.Requeue(t.Context(), []int64{dead[0].ID}); n != 1 || err != nil {
		t.Fatalf("Requeue: %d, %v", n, err)
	}
	if n, err := s.Delete(t.Context(), []int64{dead[1].ID, dead[2].ID}); n != 2 || err != nil {
		t.Fatalf("Delete: %d, %v", n, err)
	}
	if n := count(t, db, `SELECT count(*) FROM orders`); n != 4 {
		t.Fatalf("Delete deleted rows of the table: %d left", n)
	}
	r = start(t, q, nil)
	if got := r.wait(t, 1); got[0].ID != dead[0].ID || got[0].Attempt != 1 {
		t.Fatalf("change after Requeue: %+v", got[0])
	}
}

// The gap a Watch finds is a Missed message in the queue, written as it
// makes the triggers again: a process that dies after Watch, or a program
// that only calls Watch, does not lose it, and each subscription gets it
// once.
func TestGapKept(t *testing.T) {
	db, path := openDB(t)
	watch(t, db, "orders")
	migrate(t, db)
	mustExec(t, db, `INSERT INTO orders (id) VALUES (1)`) // no change: no trigger
	watch(t, db, "orders")                                // finds the gap, and the process dies
	other := openPath(t, path)
	q := watch(t, other, "orders") // the next process: nothing to make
	r := start(t, q, nil)
	if err := r.waitLost(t, 1); !errors.Is(err, ErrChangesLost) {
		t.Fatalf("Decode: %v", err)
	}
	r.stop(t)
	r = start(t, q, nil)
	mustExec(t, db, `INSERT INTO orders (id) VALUES (2)`)
	r.wait(t, 1)
	time.Sleep(3 * checkEvery)
	if n := len(r.losts()); n != 0 {
		t.Fatalf("the gap was handed out again: %d", n)
	}
}

// Each batch of Unwatch finds the changes of its table by the index of the
// messages by queue and ID: the messages of a cdc queue are all in it.
func TestUnwatchPlan(t *testing.T) {
	db, _ := openDB(t)
	watch(t, db, "orders")
	rs, err := db.Query(`EXPLAIN QUERY PLAN `+stopSQL, queueName("orders"), 5, stopBatch)
	if err != nil {
		t.Fatal(err)
	}
	defer rs.Close()
	var steps []string
	for rs.Next() {
		var id, parent, unused int
		var detail string
		if err := rs.Scan(&id, &parent, &unused, &detail); err != nil {
			t.Fatal(err)
		}
		steps = append(steps, detail)
	}
	if err := rs.Err(); err != nil {
		t.Fatal(err)
	}
	p := strings.Join(steps, "\n")
	t.Log(p)
	if strings.Contains(p, "SCAN main.") || !strings.Contains(p, "_liustack_queue_log (queue=? AND id<?)") {
		t.Fatalf("Unwatch does not find the changes by the index of their queue:\n%s", p)
	}
}

// A Watch of the table under its new name, or of any table, drops the
// triggers the table took with it, which write the queue of the old name.
// The queue of the old name still ends with the error that says the table
// may have been renamed, and Watch of the old name says so too, until
// Unwatch of the old name.
func TestRenameThenWatch(t *testing.T) {
	db, _ := openDB(t)
	q, err := Watch(t.Context(), db, "orders")
	if err != nil {
		t.Fatal(err)
	}
	pos, err := q.Last(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `ALTER TABLE orders RENAME TO archive`)
	watch(t, db, "archive")
	if tr := triggersOf(t, db); len(tr) != 3 || tr[triggerName("orders", Insert)] != "" {
		t.Fatalf("triggers %v", tr)
	}
	mustExec(t, db, `INSERT INTO archive (id) VALUES (1)`)
	if n := kept(t, db, "orders"); n != 0 {
		t.Fatalf("%d changes of archive as orders", n)
	}
	nop := func([]*queue.Message, queue.Pos) error { return nil }
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := q.Follow(ctx, pos, nop); err == nil || !strings.Contains(err.Error(), "renamed") || !strings.Contains(err.Error(), `"archive"`) {
		t.Fatalf("Follow of the old name: %v", err)
	}
	for range 2 {
		if _, err := Watch(t.Context(), db, "orders"); err == nil || !strings.Contains(err.Error(), "renamed") {
			t.Fatalf("Watch of the old name: %v", err)
		}
	}
	if err := Unwatch(t.Context(), db, "orders"); err != nil {
		t.Fatal(err)
	}
	if _, err := Watch(t.Context(), db, "orders"); err == nil || !strings.Contains(err.Error(), "no such table") {
		t.Fatalf("Watch of the old name after its Unwatch: %v", err)
	}

	// The old name is a table without a primary key now: the triggers on
	// the table renamed go all the same, with Watch of another table.
	mustExec(t, db, `CREATE TABLE stock (id INTEGER PRIMARY KEY)`)
	watch(t, db, "stock")
	mustExec(t, db, `ALTER TABLE stock RENAME TO stock_old`)
	mustExec(t, db, `CREATE TABLE stock (name TEXT)`)
	watch(t, db, "archive")
	if tr := triggersOf(t, db); tr[triggerName("stock", Insert)] != "" {
		t.Fatalf("triggers %v", tr)
	}
	mustExec(t, db, `INSERT INTO stock_old (id) VALUES (1)`)
	if n := kept(t, db, "stock"); n != 0 {
		t.Fatalf("%d changes of stock_old as stock", n)
	}
}

// missed is how many Missed messages the queue of table has.
func missed(t *testing.T, db *sql.DB, table string) int {
	t.Helper()
	return count(t, db, `SELECT count(*) FROM _liustack_queue WHERE queue = ? AND CAST(body AS TEXT) = ?`, queueName(lower(table)), missedBody)
}

// RENAME COLUMN rewrites the triggers to read the column under its new
// name, while the change still names it as before: a column of the same
// name added then is not what the change says, and a When reads the other
// column. The triggers are not what the options of the record make: Watch
// and the check of Consume make them again, with a Missed message before
// them, as the changes since may be wrong or missing.
func TestRenameColumn(t *testing.T) {
	db, _ := openDB(t)
	renameStatus := func(db interface {
		Exec(string, ...any) (sql.Result, error)
	}) {
		mustExec(t, db, `ALTER TABLE orders RENAME COLUMN status TO old_status`)
		mustExec(t, db, `ALTER TABLE orders ADD COLUMN status TEXT`)
	}
	opts := []Option{Columns("status")}
	q := watch(t, db, "orders", opts...)
	renameStatus(db)
	mustExec(t, db, `INSERT INTO orders (id, old_status, status) VALUES (1, 'old', 'new')`)
	q = watch(t, db, "orders", opts...)
	if n := missed(t, db, "orders"); n != 1 {
		t.Fatalf("%d Missed messages after Watch made the triggers again", n)
	}
	mustExec(t, db, `INSERT INTO orders (id, old_status, status) VALUES (2, 'old', 'new')`)
	r := start(t, q, nil)
	// The change of row 1 has the column renamed, which the Missed message
	// after it says.
	r.waitLost(t, 1)
	if got := r.wait(t, 2); string(got[0].New) != `{"id":1,"status":"old"}` || string(got[1].New) != `{"id":2,"status":"new"}` {
		t.Fatalf("changes %s and %s", got[0].New, got[1].New)
	}

	// A When, and the check of a Consume that runs. The Consume above ends
	// first: it consumes the same subscription, and would take the Missed
	// message of the table made again, which the Watch below or its own
	// check writes, before the Consume below starts.
	r.stop(t)
	mustExec(t, db, `DROP TABLE orders`)
	mustExec(t, db, `CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT)`)
	opts = []Option{On(Insert), When("NEW.status IS NOT NULL")}
	q = watch(t, db, "orders", opts...)
	r = start(t, q, nil)
	r.waitLost(t, 1)
	before := missed(t, db, "orders")
	// Row 3 commits with the rename, so that no check runs in between: the
	// trigger SQLite rewrote reads the When of old_status, which is NULL,
	// and writes no change of it.
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	renameStatus(tx)
	mustExec(t, tx, `INSERT INTO orders (id, old_status, status) VALUES (3, NULL, 'new')`)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	r.waitLost(t, 2)
	if n := missed(t, db, "orders"); n != before+1 {
		t.Fatalf("%d Missed messages after the check made the triggers again, want %d", n, before+1)
	}
	mustExec(t, db, `INSERT INTO orders (id, old_status, status) VALUES (4, NULL, 'new')`)
	if got := ids(t, r.wait(t, 1)); !slices.Equal(got, []int64{4}) {
		t.Fatalf("changes of rows %v", got)
	}
}

// The record keeps the options as Watch was given them, and the check
// makes the triggers of a table made again from them: a column of Columns
// that was in the primary key is carried once it is no longer.
func TestOptionsAsGiven(t *testing.T) {
	db, _ := openDB(t)
	q := watch(t, db, "orders", Columns("ID"))
	r := start(t, q, nil)
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, tx, `DROP TABLE orders`)
	mustExec(t, tx, `CREATE TABLE orders (id INTEGER, status TEXT PRIMARY KEY)`)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	r.waitLost(t, 1)
	// The columns are named: a connection of the pool that stepped no
	// statement of its own since the migration still has the old table of 5
	// columns, and SQLite fails an INSERT whose count of values does not fit
	// it as it prepares it, without reading the schema again. Named columns
	// that the old table has too prepare, and the step prepares the INSERT
	// again for the new table.
	mustExec(t, db, `INSERT INTO orders (id, status) VALUES (1, 'v')`)
	if got := r.wait(t, 1); string(got[0].New) != `{"status":"v","id":1}` {
		t.Fatalf("change after the migration: %s", got[0].New)
	}
}

// List gives the name of the table as the schema has it, also when the
// check made its triggers again on a table made again in another case.
func TestListAfterRepair(t *testing.T) {
	db, _ := openDB(t)
	q := watch(t, db, "orders")
	r := start(t, q, nil)
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, tx, `DROP TABLE orders`)
	mustExec(t, tx, `CREATE TABLE "Orders" (id INTEGER PRIMARY KEY)`)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	r.waitLost(t, 1)
	watch(t, db, "orders")
	if l, err := List(t.Context(), db); err != nil || len(l) != 1 || l[0].Table != "Orders" {
		t.Fatalf("List: %+v, %v", l, err)
	}
}
