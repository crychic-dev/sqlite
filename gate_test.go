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
	"sync"
	"testing"
	"time"

	"github.com/liustack/sqlite"
	"github.com/liustack/sqlite/internal/replhook"
)

// testGate is a replhook.Gate that records each call it is asked about, and
// gives back the error of the call as it is.
type testGate struct {
	mu     sync.Mutex
	calls  []replhook.Call
	refuse error
}

var errRefusedForTest = errors.New("refused for the test")

func (g *testGate) gate() *replhook.Gate {
	return &replhook.Gate{
		Refuse: func() error {
			g.mu.Lock()
			defer g.mu.Unlock()
			return g.refuse
		},
		Done: func(ctx context.Context, c replhook.Call) error {
			g.mu.Lock()
			g.calls = append(g.calls, c)
			g.mu.Unlock()
			return c.Err
		},
	}
}

// take gives the calls recorded since the last take.
func (g *testGate) take() []replhook.Call {
	g.mu.Lock()
	defer g.mu.Unlock()
	c := g.calls
	g.calls = nil
	return c
}

// gated opens a database whose file has the gate of g, as replica.Start
// with SyncCommit gives it.
func gated(t *testing.T, dsn string, opts ...sqlite.Option) (*sql.DB, *testGate) {
	t.Helper()
	name := filepath.Join(t.TempDir(), "g.db")
	if err := os.WriteFile(name, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	db, err := sqlite.Open(name+dsn, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	g := &testGate{}
	detach, err := replhook.AttachGated(context.Background(), name, nil, nil, g.gate())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(detach)
	return db, g
}

// Each call of the program on a gated file that may have committed asks the
// gate before it returns, and says what it did: alone or merged, in a
// transaction, a write that changed nothing, a write with rows, an error.
// A call that committed nothing does not ask.
func TestGateCalls(t *testing.T) {
	ctx := context.Background()
	db, g := gated(t, "")
	if _, err := db.Exec("CREATE TABLE t(x INTEGER PRIMARY KEY, y)"); err != nil {
		t.Fatal(err)
	}
	if c := g.take(); len(c) != 1 || !c[0].Wait || c[0].Changed {
		t.Fatalf("CREATE TABLE: %+v", c)
	}
	one := func(what string, wait, changed bool, run func() error) {
		t.Helper()
		err := run()
		c := g.take()
		if !wait {
			if len(c) != 0 {
				t.Fatalf("%s: asked the gate %+v", what, c)
			}
			return
		}
		if len(c) != 1 {
			t.Fatalf("%s: asked the gate %d times: %+v (%v)", what, len(c), c, err)
		}
		if !c[0].Wait || c[0].Changed != changed || c[0].Err != err {
			t.Fatalf("%s: %+v, error %v", what, c[0], err)
		}
	}
	one("an insert", true, true, func() error {
		_, err := db.Exec("INSERT INTO t VALUES (1, 'a')")
		return err
	})
	one("a read", false, false, func() error {
		var n int
		return db.QueryRow("SELECT count(*) FROM t").Scan(&n)
	})
	one("a write that changes nothing", true, false, func() error {
		_, err := db.Exec("INSERT INTO t VALUES (1, 'a') ON CONFLICT DO NOTHING")
		return err
	})
	one("a constraint that failed", true, false, func() error {
		_, err := db.Exec("INSERT INTO t VALUES (1, 'b')")
		if err == nil {
			t.Fatal("no constraint error")
		}
		return err
	})
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	one("an insert in a transaction", false, false, func() error {
		_, err := tx.Exec("INSERT INTO t VALUES (2, 'b')")
		return err
	})
	one("a commit", true, false, func() error { return tx.Commit() })

	// A write with rows is read whole before the call waits, and its rows
	// come after.
	var ids []int64
	one("an insert with RETURNING", true, true, func() error {
		rows, err := db.Query("INSERT INTO t(y) VALUES ('c'), ('d') RETURNING x")
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				return err
			}
			ids = append(ids, id)
		}
		return rows.Err()
	})
	if len(ids) != 2 || ids[0] != 3 || ids[1] != 4 {
		t.Fatalf("RETURNING gave %v", ids)
	}

	// Writes of many goroutines, merged or not: each call asks once.
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Go(func() {
			if _, err := db.Exec("INSERT INTO t(y) VALUES (?)", i); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	calls := g.take()
	if len(calls) != 32 {
		t.Fatalf("32 inserts asked the gate %d times", len(calls))
	}
	for _, c := range calls {
		if !c.Wait || !c.Changed || c.Err != nil {
			t.Fatalf("a merged insert: %+v", c)
		}
	}
}

// A refusal of the gate stops a write before it runs, and is told as one.
func TestGateRefuse(t *testing.T) {
	db, g := gated(t, "")
	if _, err := db.Exec("CREATE TABLE t(x)"); err != nil {
		t.Fatal(err)
	}
	g.take()
	g.mu.Lock()
	g.refuse = errRefusedForTest
	g.mu.Unlock()
	_, err := db.Exec("INSERT INTO t VALUES (1)")
	if !errors.Is(err, errRefusedForTest) {
		t.Fatalf("insert: %v", err)
	}
	if c := g.take(); len(c) != 1 || !c[0].Refused || c[0].Wait {
		t.Fatalf("the refusal: %+v", c)
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil || n != 0 {
		t.Fatalf("rows %d, %v", n, err)
	}
}

// A connection whose synchronous is below FULL writes nothing to a gated
// file: a failed sync of the WAL would take back commits that returned.
func TestGateSynchronous(t *testing.T) {
	db, g := gated(t, "?_pragma=synchronous(NORMAL)")
	_, err := db.Exec("CREATE TABLE t(x)")
	if err == nil {
		t.Fatal("a write under synchronous=NORMAL ran")
	}
	if c := g.take(); len(c) != 1 || !c[0].Refused {
		t.Fatalf("the refusal: %+v", c)
	}
	// Turned down by a PRAGMA the program runs: the next write is refused.
	db2, g2 := gated(t, "")
	conn, err := db2.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(context.Background(), "CREATE TABLE t(x)"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(context.Background(), "PRAGMA synchronous=OFF"); err != nil {
		t.Fatal(err)
	}
	g2.take()
	if _, err := conn.ExecContext(context.Background(), "INSERT INTO t VALUES (1)"); err == nil {
		t.Fatal("a write under synchronous=OFF ran")
	}
	if c := g2.take(); len(c) != 1 || !c[0].Refused || c[0].Wait {
		t.Fatalf("the refusal: %+v", c)
	}
}

// A write after the writes to a gated file stopped is refused, and told so:
// the gate says why to its caller.
func TestGateStopped(t *testing.T) {
	db, g := gated(t, "")
	if _, err := db.Exec("CREATE TABLE t(x)"); err != nil {
		t.Fatal(err)
	}
	g.take()
	var name string
	if err := db.QueryRow("SELECT file FROM pragma_database_list WHERE name = 'main'").Scan(&name); err != nil {
		t.Fatal(err)
	}
	if err := replhook.Stop(name, errRefusedForTest); err != nil {
		t.Fatal(err)
	}
	_, err := db.Exec("INSERT INTO t VALUES (1)")
	if !errors.Is(err, errRefusedForTest) {
		t.Fatalf("insert: %v", err)
	}
	if c := g.take(); len(c) != 1 || !c[0].Refused || c[0].Wait {
		t.Fatalf("the refusal: %+v", c)
	}
}

// A call that fails before it could commit asks the gate too, with its
// error and no wait, so that the gate says it committed nothing: one whose
// SQL does not prepare, one whose context ends while it waits for the
// write lock, one whose busy timeout passes meanwhile.
func TestGateNotRun(t *testing.T) {
	db, g := gated(t, "")
	if _, err := db.Exec("CREATE TABLE t(x)"); err != nil {
		t.Fatal(err)
	}
	g.take()
	notRun := func(what string, err error, is error) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s: no error", what)
		}
		if !errors.Is(err, is) {
			t.Fatalf("%s: %v, want %v under it", what, err, is)
		}
		c := g.take()
		if len(c) != 1 || c[0].Wait || c[0].Refused || c[0].Err != err {
			t.Fatalf("%s: asked the gate %+v (%v)", what, c, err)
		}
	}
	_, err := db.Exec("INSERT INTO nope VALUES (1)")
	var se *sqlite.Error
	if !errors.As(err, &se) {
		t.Fatalf("prepare: %v", err)
	}
	notRun("a write that does not prepare", err, se)
	_, err = db.Query("INSERT INTO nope VALUES (1) RETURNING *")
	if !errors.As(err, &se) {
		t.Fatalf("prepare: %v", err)
	}
	notRun("a query that does not prepare", err, se)

	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("INSERT INTO t VALUES (0)"); err != nil {
		t.Fatal(err)
	}
	g.take()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	_, err = db.ExecContext(ctx, "INSERT INTO t VALUES (1)")
	cancel()
	notRun("a write whose context ended while it waited", err, context.DeadlineExceeded)

	var name string
	if err := tx.QueryRow("SELECT file FROM pragma_database_list WHERE name = 'main'").Scan(&name); err != nil {
		t.Fatal(err)
	}
	g.take()
	bdb, err := sql.Open("sqlite", "file:"+name+"?_pragma=busy_timeout(100)")
	if err != nil {
		t.Fatal(err)
	}
	defer bdb.Close()
	_, err = bdb.Exec("INSERT INTO t VALUES (2)")
	if !errors.As(err, &se) || se.Code() != sqlite.BUSY {
		t.Fatalf("busy: %v", err)
	}
	notRun("a write whose busy timeout passed", err, se)
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
}

// The check of synchronous on a gated file is the driver's own read: the
// program's authorizer is not asked about it. One that denies or ignores
// the PRAGMAs of the program lets its writes go, and one that ignores them
// does not make a connection below FULL read as FULL.
func TestGateAuthorizer(t *testing.T) {
	for _, answer := range []sqlite.AuthResult{sqlite.AuthDeny, sqlite.AuthIgnore} {
		auth := func(action sqlite.AuthAction, arg3, arg4, schema, trigger string) (sqlite.AuthResult, error) {
			if action == sqlite.ActionPragma && !sqlite.NeededByDriver(action, arg3, arg4) {
				return answer, nil
			}
			return sqlite.AuthAllow, nil
		}
		db, g := gated(t, "", sqlite.WithAuthorizer(auth))
		if _, err := db.Exec("CREATE TABLE t(x)"); err != nil {
			t.Fatalf("%v: %v", answer, err)
		}
		if c := g.take(); len(c) != 1 || !c[0].Wait || c[0].Refused {
			t.Fatalf("%v: %+v", answer, c)
		}
		if answer != sqlite.AuthIgnore {
			continue
		}
		low, g := gated(t, "?_pragma=synchronous(NORMAL)", sqlite.WithAuthorizer(auth))
		if _, err := low.Exec("CREATE TABLE t(x)"); err == nil {
			t.Fatal("a write under synchronous=NORMAL ran")
		}
		if c := g.take(); len(c) != 1 || !c[0].Refused {
			t.Fatalf("the refusal: %+v", c)
		}
	}
}

// A read on a gated file asks the gate about nothing, row after row, and a
// COMMIT sent as a query still waits.
func TestGateReads(t *testing.T) {
	ctx := context.Background()
	db, g := gated(t, "")
	if _, err := db.Exec("CREATE TABLE t(x); INSERT INTO t VALUES (1), (2), (3)"); err != nil {
		t.Fatal(err)
	}
	g.take()
	rows, err := db.Query("SELECT x FROM t")
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for rows.Next() {
		n++
	}
	if err := rows.Close(); err != nil || n != 3 {
		t.Fatalf("%d rows, %v", n, err)
	}
	if c := g.take(); len(c) != 0 {
		t.Fatalf("a read asked the gate %+v", c)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "BEGIN; INSERT INTO t VALUES (4)"); err != nil {
		t.Fatal(err)
	}
	if c := g.take(); len(c) != 0 {
		t.Fatalf("a write in a transaction asked the gate %+v", c)
	}
	rows, err = conn.QueryContext(ctx, "COMMIT")
	if err != nil {
		t.Fatal(err)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if c := g.take(); len(c) != 1 || !c[0].Wait {
		t.Fatalf("a COMMIT as a query: %+v", c)
	}
}
