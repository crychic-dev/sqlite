// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package cdc

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/liustack/sqlite"
	"github.com/liustack/sqlite/internal/testrecord"
	"github.com/liustack/sqlite/queue"
)

// Each INSERT, UPDATE and DELETE of a row has a change, with the row after
// and before it as the change carries it: the primary key if not told
// otherwise.
func TestChanges(t *testing.T) {
	db, _ := openDB(t)
	q := watch(t, db, "orders")
	before := time.Now().Add(-time.Second)
	mustExec(t, db, `INSERT INTO orders (id, status) VALUES (1, 'new')`)
	mustExec(t, db, `UPDATE orders SET status = 'paid' WHERE id = 1`)
	mustExec(t, db, `DELETE FROM orders WHERE id = 1`)
	r := start(t, q, nil)
	got := r.wait(t, 3)
	want := []struct {
		op       Op
		new, old string
	}{
		{Insert, `{"id":1}`, ""},
		{Update, `{"id":1}`, `{"id":1}`},
		{Delete, "", `{"id":1}`},
	}
	for i, c := range got {
		if c.Op != want[i].op || string(c.New) != want[i].new || string(c.Old) != want[i].old {
			t.Errorf("change %d: %v new %s old %s, want %v new %s old %s", i, c.Op, c.New, c.Old, want[i].op, want[i].new, want[i].old)
		}
		if c.Attempt != 1 || c.Error != "" || c.At.Before(before) || c.At.After(time.Now()) {
			t.Errorf("change %d: attempt %d, error %q, at %v", i, c.Attempt, c.Error, c.At)
		}
	}
	if err := r.stop(t); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v, want the error of its context", err)
	}
	if n := pending(t, db, "orders"); n != 0 {
		t.Fatalf("%d changes left after they were handled", n)
	}
}

// A write commits with its changes, and a write that does not commit has
// none: a transaction rolled back, a statement that fails, the rows of a
// statement that fails part way, and what a ROLLBACK TO undoes.
func TestCommitOrNothing(t *testing.T) {
	db, _ := openDB(t)
	mustExec(t, db, `CREATE TABLE nope (id INTEGER PRIMARY KEY)`)
	q := watch(t, db, "orders")

	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, tx, `INSERT INTO orders (id) VALUES (100)`)
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}

	mustExec(t, db, `INSERT INTO orders (id) VALUES (1)`)
	if _, err := db.Exec(`INSERT INTO orders (id) VALUES (1)`); err == nil {
		t.Fatal("a second row with id 1")
	}
	// The first row goes in before the second fails: the statement takes
	// back both.
	if _, err := db.Exec(`INSERT INTO orders (id) VALUES (101), (1)`); err == nil {
		t.Fatal("a second row with id 1")
	}

	tx, err = db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, tx, `INSERT INTO orders (id) VALUES (2)`)
	mustExec(t, tx, `SAVEPOINT s`)
	mustExec(t, tx, `INSERT INTO orders (id) VALUES (102)`)
	mustExec(t, tx, `UPDATE orders SET status = 'x' WHERE id = 1`)
	mustExec(t, tx, `ROLLBACK TO s`)
	mustExec(t, tx, `INSERT INTO orders (id) VALUES (3)`)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	// Only the changes of committed rows are in the queue, before a Consume
	// takes any.
	if n := pending(t, db, "orders"); n != 3 {
		t.Fatalf("%d changes in the queue, want 3", n)
	}
	r := start(t, q, nil)
	if got := r.wait(t, 3); len(got) != 3 || !slices.Equal(ids(t, got), []int64{1, 2, 3}) || got[0].Op != Insert {
		t.Fatalf("changes of rows %v, want those of 1, 2 and 3", ids(t, got))
	}
}

// Writes of many goroutines at once, each on its own, have a change each,
// and those that fail beside them none: when the driver merges them into
// one transaction (group commit), a statement that fails is rolled back
// alone, its change with it.
//
// A write may get database is locked only from a disk too slow for the
// writes, a case the docs give (docs/guides/database-is-locked.md, When it can
// still come): it waits for the write lock of the process while the writer
// that holds it commits, and fails once the sync of that commit took the
// busy timeout. Its row is not written, so it has no change. The test lets
// such a write pass only when the record shows it: it waited the busy
// timeout, and the files were in a read, write or sync that took over 5ms,
// a sync mostly, for all of that time less 200 ms at most.
func TestConcurrentWrites(t *testing.T) {
	db, path := openDB(t)
	q := watch(t, db, "orders")
	var busyMS int64
	if err := db.QueryRow(`PRAGMA busy_timeout`).Scan(&busyMS); err != nil {
		t.Fatal(err)
	}
	timeout := time.Duration(busyMS) * time.Millisecond
	if timeout < time.Second {
		t.Fatalf("busy timeout %v: the rule below for database is locked needs one far longer than 200ms", timeout)
	}
	// What happened, for a write that got database is locked: calls on the
	// files that took over 5ms, the times the process did not run, the
	// pauses of the collector, and the writes that took over 100ms.
	var rec testrecord.Record
	rec.IO(t, filepath.Dir(path))
	rec.Beat(t)
	type lockedCall struct{ from, to time.Time }
	var mu sync.Mutex
	var locked []lockedCall
	// exec runs a write, and reports whether it got database is locked.
	exec := func(query string, args ...any) (bool, error) {
		from := time.Now()
		_, err := db.Exec(query, args...)
		to := time.Now()
		if to.Sub(from) > 100*time.Millisecond {
			rec.Add(from, to, "a write took %s: %v", testrecord.MS(to.Sub(from)), err)
		}
		// The driver gives plain SQLITE_BUSY when a write waited the busy
		// timeout for the write lock. SQLite gives the same code and text when
		// its own busy handler gives up, so the two cannot be told apart here:
		// the record below decides. Any other BUSY fails the test.
		if e := (*sqlite.Error)(nil); errors.As(err, &e) && e.ExtendedCode() == sqlite.BUSY {
			mu.Lock()
			locked = append(locked, lockedCall{from, to})
			mu.Unlock()
			return true, err
		}
		return false, err
	}
	begin, before := time.Now(), fileStats(t, path)
	var wrote []int64 // the ids of the rows written, under mu
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Go(func() {
			for i := range 50 {
				id := int64(g*1000 + i)
				busy, err := exec(`INSERT INTO orders (id, status) VALUES (?, 'new')`, id)
				if busy {
					continue // judged below, from the record
				}
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				wrote = append(wrote, id)
				mu.Unlock()
				// The row is there: this one fails after it wrote the first.
				if _, err := exec(`INSERT INTO orders (id, status) VALUES (?, 'dup'), (?, 'dup')`, g*1000+i+500, g*1000+i); err == nil {
					t.Error("a second row with one id")
					return
				}
			}
		})
	}
	wg.Wait()
	if len(locked) > 0 {
		rec.Pauses(begin)
		after := fileStats(t, path)
		stats := fmt.Sprintf("The writes took %v: %d commits taking %v, %d checkpoints taking %v, %d waits for the write lock taking %v",
			time.Since(begin), after.Writes.Commits-before.Writes.Commits, after.Writes.CommitTime-before.Writes.CommitTime,
			after.WAL.Checkpoints-before.WAL.Checkpoints, after.WAL.CheckpointTime-before.WAL.CheckpointTime,
			after.Writes.LockWaits-before.Writes.LockWaits, after.Writes.LockWaitTime-before.Writes.LockWaitTime)
		var slowDisk []lockedCall
		for _, l := range locked {
			d := l.to.Sub(l.from)
			if d >= timeout && d-rec.IODuring(l.from, l.to) <= 200*time.Millisecond {
				slowDisk = append(slowDisk, l)
				continue
			}
			t.Fatalf("a write got database is locked after %v, begun %v after the writes began. Reads, writes and syncs of the files over 5ms ran for %v of that time. %s. What happened while it waited, from when it began:\n%s",
				d, l.from.Sub(begin), rec.IODuring(l.from, l.to), stats, rec.During(l.from, l.to))
		}
		l := slowDisk[0]
		t.Logf("%d writes got database is locked from a disk too slow for the writes: they waited the busy timeout, %v, and reads, writes and syncs of the files took all of that time less 200 ms at most. %s. The first began %v after the writes began, and while it waited:\n%s",
			len(slowDisk), timeout, stats, l.from.Sub(begin), rec.During(l.from, l.to))
	}
	slices.Sort(wrote)
	// The rows are the writes that succeeded, no more: a write that got
	// database is locked wrote nothing.
	rows := rowIDs(t, db)
	if !slices.Equal(rows, wrote) {
		t.Fatalf("rows %v, the writes that succeeded %v", rows, wrote)
	}
	if n := pending(t, db, "orders"); n != len(wrote) {
		t.Fatalf("%d changes for %d rows", n, len(wrote))
	}
	r := start(t, q, nil, queue.Workers(8))
	got := ids(t, r.wait(t, len(wrote)))
	slices.Sort(got)
	if !slices.Equal(got, wrote) {
		t.Fatalf("changes of rows %v, the rows %v", got, wrote)
	}
}

// Rows another process writes, with the driver or the sqlite3 shell, have
// their changes.
func TestOtherProcess(t *testing.T) {
	db, path := openDB(t)
	q := watch(t, db, "orders")
	r := start(t, q, nil)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, "-test.run=^$")
	cmd.Env = append(os.Environ(), helperEnv+"=insert", dbEnv+"="+path)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("the other process: %v: %s", err, out)
	}
	got := ids(t, r.wait(t, 50))
	if got[0] != 1000 || got[49] != 1049 {
		t.Fatalf("changes of rows %v", got)
	}

	shell := os.Getenv("SQLITE3")
	if shell == "" {
		if shell, err = exec.LookPath("sqlite3"); err != nil {
			t.Skip("no sqlite3 shell on PATH, and SQLITE3 is not set")
		}
	}
	var script strings.Builder
	script.WriteString(".timeout 60000\n")
	for i := 2000; i < 2020; i++ {
		fmt.Fprintf(&script, "INSERT INTO orders (id, status, data, total) VALUES (%d, 'shell', x'00ff', 1e999);\n", i)
	}
	script.WriteString("UPDATE orders SET status = 'done' WHERE id = 2000;\nDELETE FROM orders WHERE id = 2001;\n")
	sh := exec.Command(shell, "-bail", path)
	sh.Stdin = strings.NewReader(script.String())
	if out, err := sh.CombinedOutput(); err != nil {
		t.Fatalf("sqlite3: %v: %s", err, out)
	}
	got = ids(t, r.wait(t, 72)[50:])
	if len(got) != 22 || got[0] != 2000 || got[19] != 2019 || got[20] != 2000 || got[21] != 2001 {
		t.Fatalf("changes of rows %v from the shell", got)
	}
}

// Values and the types Blob and Real decode what JSON has no way to say: a
// BLOB, a REAL that is infinite, and an integer past 2^53. A TEXT that looks
// like the encoding of a BLOB stays TEXT. A BLOB may be the primary key.
func TestValues(t *testing.T) {
	db, _ := openDB(t)
	mustExec(t, db, `CREATE TABLE files (k BLOB PRIMARY KEY, data BLOB, n INTEGER, r REAL, s TEXT, j TEXT) WITHOUT ROWID`)
	q := watch(t, db, "files", Columns("data", "n", "r", "s", "j"))
	big := int64(1<<53 + 1)
	mustExec(t, db, `INSERT INTO files VALUES (x'0001ff', x'', ?, 1e999, '{"$blob":"00"}', '{"a":1}')`, big)
	mustExec(t, db, `INSERT INTO files VALUES (x'02', NULL, -1, -1e999, 'é', NULL)`)
	mustExec(t, db, `INSERT INTO files VALUES (x'03', x'7b7d', 0, 1.5, '', '')`)
	r := start(t, q, nil)
	got := r.wait(t, 3)

	v := values(t, got[0].New)
	if !bytes.Equal(v["k"].([]byte), []byte{0, 1, 0xff}) || len(v["data"].([]byte)) != 0 || v["n"] != big ||
		v["r"] != math.Inf(1) || v["s"] != `{"$blob":"00"}` || v["j"] != `{"a":1}` {
		t.Errorf("values %#v", v)
	}
	v = values(t, got[1].New)
	if v["data"] != nil || v["n"] != int64(-1) || v["r"] != math.Inf(-1) || v["s"] != "é" || v["j"] != nil {
		t.Errorf("values %#v", v)
	}
	var row struct {
		K    Blob
		Data Blob
		N    int64
		R    Real
		S    string
	}
	for i, want := range []struct {
		k, data []byte
		r       float64
	}{{[]byte{0, 1, 0xff}, []byte{}, math.Inf(1)}, {[]byte{2}, nil, math.Inf(-1)}, {[]byte{3}, []byte("{}"), 1.5}} {
		row.Data = []byte("before")
		if err := jsonUnmarshal(got[i].New, &row); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(row.K, want.k) || !bytes.Equal(row.Data, want.data) || (row.Data == nil) != (want.data == nil) || float64(row.R) != want.r {
			t.Errorf("change %d decoded %+v", i, row)
		}
	}
	if err := jsonUnmarshal([]byte(`{"k":"AAE="}`), &row); err == nil {
		t.Error("a Blob decoded base64")
	}
}

// rowIDs is the ids of the rows of orders, in order.
func rowIDs(t *testing.T, db *sql.DB) []int64 {
	t.Helper()
	rs, err := db.Query(`SELECT id FROM orders ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rs.Close()
	var out []int64
	for rs.Next() {
		var id int64
		if err := rs.Scan(&id); err != nil {
			t.Fatal(err)
		}
		out = append(out, id)
	}
	if err := rs.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// A TEXT made by a JSON function of SQLite is a TEXT like any other: the
// change has it as a JSON string, not as the JSON it holds, in a column
// written, a generated column, and a primary key, in New and in Old alike.
// The generated columns read no value a JSON function made: SQLite computes
// a VIRTUAL one again on each read, with or without the subtype its
// argument had in the statement that wrote it.
func TestJSONText(t *testing.T) {
	db, _ := openDB(t)
	mustExec(t, db, `CREATE TABLE docs (k TEXT PRIMARY KEY, v TEXT,
		g TEXT GENERATED ALWAYS AS (json_array(length(v))) VIRTUAL,
		s TEXT GENERATED ALWAYS AS (json_object('$blob', hex(v))) STORED) WITHOUT ROWID`)
	q := watch(t, db, "docs", Columns("v", "g", "s"))
	// The row as the table has it, each column a TEXT.
	read := func() map[string]any {
		var k, v, g, s string
		if err := db.QueryRow(`SELECT k, v, g, s FROM docs WHERE typeof(k) || typeof(v) || typeof(g) || typeof(s) = 'texttexttexttext'`).Scan(&k, &v, &g, &s); err != nil {
			t.Fatal(err)
		}
		return map[string]any{"k": k, "v": v, "g": g, "s": s}
	}
	mustExec(t, db, `INSERT INTO docs (k, v) VALUES (json_array(1, 2), json_object('$blob', '41'))`)
	inserted := read()
	mustExec(t, db, `UPDATE docs SET v = json('null')`)
	updated := read()
	mustExec(t, db, `DELETE FROM docs`)
	got := start(t, q, nil).wait(t, 3)
	want := []struct{ new, old map[string]any }{{inserted, nil}, {updated, inserted}, {nil, updated}}
	for i, c := range got {
		for _, side := range []struct {
			row  json.RawMessage
			want map[string]any
		}{{c.New, want[i].new}, {c.Old, want[i].old}} {
			if side.want == nil {
				continue
			}
			if v, err := Values(side.row); err != nil || !reflect.DeepEqual(v, side.want) {
				t.Errorf("change %d: %s decoded as %#v, %v, want %#v", i, side.row, v, err, side.want)
			}
		}
	}
}
