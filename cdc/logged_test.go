// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package cdc

import (
	"database/sql"
	"slices"
	"strings"
	"testing"

	"github.com/liustack/sqlite/internal/queuecdc"
	"github.com/liustack/sqlite/queue"
)

// The INSERT of a trigger as Watch makes it, and as it made it before the
// INSERT set logged and nonce.
const (
	newInsert = " (queue, body, published_at, run_at, logged, nonce) VALUES ("
	oldInsert = " (queue, body, published_at, run_at) VALUES ("
)

// makeOld makes the triggers of the package on table those Watch made
// before their INSERT set logged and nonce.
func makeOld(t *testing.T, db *sql.DB, table string) {
	t.Helper()
	q := literal(queueName(lower(table)))
	tail := ", " + queuecdc.LogValues(queuecdc.Table+"_queues", q) + "); END"
	rows, err := db.Query(`SELECT name, sql FROM sqlite_schema WHERE type = 'trigger' AND tbl_name = ? AND name LIKE '\_liustack\_cdc\_%' ESCAPE '\'`, table)
	if err != nil {
		t.Fatal(err)
	}
	old := map[string]string{}
	for rows.Next() {
		var name, s string
		if err := rows.Scan(&name, &s); err != nil {
			t.Fatal(err)
		}
		if strings.Count(s, newInsert) != 1 || !strings.HasSuffix(s, tail) {
			t.Fatalf("trigger %s is not as Watch makes it: %s", name, s)
		}
		old[name] = strings.TrimSuffix(strings.Replace(s, newInsert, oldInsert, 1), tail) + "); END"
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	if len(old) == 0 {
		t.Fatalf("table %s has no trigger", table)
	}
	for name, s := range old {
		mustExec(t, db, `DROP TRIGGER main.`+ident(name))
		mustExec(t, db, s)
	}
}

// insertsOld says whether every trigger of the package on table is as
// Watch made it before (true) or as it makes it now (false).
func insertsOld(t *testing.T, db *sql.DB, table string) bool {
	t.Helper()
	n := count(t, db, `SELECT count(*) FROM sqlite_schema WHERE type = 'trigger' AND tbl_name = ? AND name LIKE '\_liustack\_cdc\_%' ESCAPE '\'`, table)
	old := count(t, db, `SELECT count(*) FROM sqlite_schema WHERE type = 'trigger' AND tbl_name = ? AND name LIKE '\_liustack\_cdc\_%' ESCAPE '\' AND instr(sql, ?) > 0`, table, oldInsert)
	if old != 0 && old != n {
		t.Fatalf("%d of the %d triggers on %s are old", old, n, table)
	}
	return old > 0
}

// A change is written once: the trigger sets logged and nonce of its
// message, and the trigger _logged of the queue does not write it again.
func TestChangeWrittenOnce(t *testing.T) {
	db, _ := openDB(t)
	watch(t, db, "orders")
	mustExec(t, db, `CREATE TABLE updates (id INTEGER)`)
	mustExec(t, db, `CREATE TRIGGER count_updates AFTER UPDATE ON `+queuecdc.Table+` BEGIN INSERT INTO updates VALUES (NEW.id); END`)
	mustExec(t, db, `INSERT INTO orders (id) VALUES (1)`)
	mustExec(t, db, `UPDATE orders SET status = 'x' WHERE id = 1`)
	mustExec(t, db, `DELETE FROM orders WHERE id = 1`)
	if n := count(t, db, `SELECT count(*) FROM updates`); n != 0 {
		t.Fatalf("%d changes written again", n)
	}
	if n := count(t, db, `SELECT count(*) FROM `+queuecdc.Table+` WHERE queue = ? AND logged AND nonce != 0`, queueName("orders")); n != 3 {
		t.Fatalf("%d changes logged with a nonce, want 3", n)
	}
}

// The triggers Watch made before their INSERT set logged and nonce lose no
// change: their changes are logged by the trigger _logged, also after a
// queue.New of another queue, and Watch makes them again with no Missed
// message. A Follow and a subscription get every change.
func TestOldTriggersWatch(t *testing.T) {
	db, _ := openDB(t)
	q := watch(t, db, "orders")
	pos, err := q.Last(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `INSERT INTO orders (id) VALUES (1)`)
	makeOld(t, db, "orders")
	if !insertsOld(t, db, "orders") {
		t.Fatal("makeOld left new triggers")
	}
	if _, err := queue.New(t.Context(), db, "other"); err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `INSERT INTO orders (id) VALUES (2)`)
	if n := count(t, db, `SELECT count(*) FROM `+queuecdc.Table+` WHERE queue = ? AND logged AND nonce != 0`, queueName("orders")); n != 2 {
		t.Fatalf("%d changes logged with a nonce, want 2", n)
	}
	q = watch(t, db, "orders")
	if insertsOld(t, db, "orders") {
		t.Fatal("Watch left the old triggers")
	}
	if n := missed(t, db, "orders"); n != 0 {
		t.Fatalf("Watch wrote %d Missed messages", n)
	}
	mustExec(t, db, `INSERT INTO orders (id) VALUES (3)`)
	f := follow(t, q, pos)
	ms := f.wait(t, 3)
	var got []int64
	for _, m := range ms {
		c, err := Decode(m)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, values(t, c.New)["id"].(int64))
	}
	if !slices.Equal(got, []int64{1, 2, 3}) {
		t.Fatalf("Follow got the changes of rows %v", got)
	}
	s, err := q.Subscribe(t.Context(), "s")
	if err != nil {
		t.Fatal(err)
	}
	if got := collect(t, s, 3); !slices.Equal(got, []int64{1, 2, 3}) {
		t.Fatalf("the subscription got the changes of rows %v", got)
	}
}

// The check of a Follow makes the old triggers again too, with no Missed
// message.
func TestOldTriggersFollow(t *testing.T) {
	db, _ := openDB(t)
	q := watch(t, db, "orders")
	pos, err := q.Last(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	makeOld(t, db, "orders")
	mustExec(t, db, `INSERT INTO orders (id) VALUES (1)`)
	f := follow(t, q, pos)
	f.wait(t, 1)
	if insertsOld(t, db, "orders") {
		t.Fatal("the check of Follow left the old triggers")
	}
	mustExec(t, db, `INSERT INTO orders (id) VALUES (2)`)
	for _, m := range f.wait(t, 2) {
		if _, err := Decode(m); err != nil {
			t.Fatal(err)
		}
	}
	if n := missed(t, db, "orders"); n != 0 {
		t.Fatalf("Follow wrote %d Missed messages", n)
	}
}
