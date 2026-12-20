// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/internal/replhook"
)

// rules is WithAuthorizer of f, which never fails.
func rules(f func(action AuthAction, arg3, arg4 string) AuthResult) Option {
	return WithAuthorizer(func(action AuthAction, arg3, arg4, schema, trigger string) (AuthResult, error) {
		return f(action, arg3, arg4), nil
	})
}

// allowAll is an authorizer that allows everything.
var allowAll = rules(func(AuthAction, string, string) AuthResult { return AuthAllow })

// ruledDB opens a database of a connector with opts.
func ruledDB(t *testing.T, dsn string, opts ...Option) *sql.DB {
	t.Helper()
	cn, err := NewConnector(dsn, opts...)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(cn)
	t.Cleanup(func() { db.Close() })
	return db
}

// writesNow says a write of another connector to the file p does not wait
// for the write lock: no connection of the process holds it.
func writesNow(t *testing.T, p string) {
	t.Helper()
	db := mOpen(t, "file:"+p+"?_pragma=busy_timeout(200)")
	if _, err := db.Exec(schemaH + `; INSERT INTO h VALUES (0)`); err != nil {
		t.Fatalf("the write lock is held: %v", err)
	}
	db.Close()
}

// concurrently runs n inserts of t at once behind a transaction of db that
// holds the write lock, so that they wait together.
func concurrently(t *testing.T, db *sql.DB, n int) {
	t.Helper()
	release := holdWrites(t, db)
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := range n {
		wg.Go(func() {
			_, err := db.Exec(`INSERT INTO t VALUES (?)`, i)
			errs <- err
		})
	}
	release(n)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
}

// A connector with an authorizer never merges its writes: they wait their
// turn and commit one by one. Limits and defensive mode keep merging, but
// for LimitVDBEOp.
func TestRulesAndMerging(t *testing.T) {
	cases := []struct {
		name   string
		opts   []Option
		merges bool
	}{
		{"authorizer", []Option{allowAll}, false},
		{"limits and defensive", []Option{WithLimit(LimitAttached, 0), WithLimit(LimitLength, 1<<20), WithDefensive()}, true},
		{"vdbe op", []Option{WithLimit(LimitVDBEOp, 100000)}, false},
		{"init", []Option{WithInit(func(context.Context, InitConn) error { return nil })}, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := mPath(t)
			db := ruledDB(t, "file:"+p+"?_pragma=journal_mode(WAL)", c.opts...)
			db.SetMaxOpenConns(10)
			db.SetMaxIdleConns(10)
			mExec(t, db, schemaH+`; CREATE TABLE t(x)`)
			wl := statsOf(t, db)
			m0 := wl.stats.merged.Load()
			const n = 8
			concurrently(t, db, n)
			merged := wl.stats.merged.Load() - m0
			if (merged > 0) != c.merges {
				t.Errorf("%d writes merged", merged)
			}
			if got := mCount(t, db, `SELECT count(*) FROM t`); got != n {
				t.Errorf("%d rows", got)
			}
		})
	}
}

// The rules deny ROLLBACK. The driver still ends every transaction the
// program did not end, and gives the write lock back: a Rollback the rules
// refused, a Commit that failed, a connection that goes back to the pool in
// a transaction, and a sql.Conn the program keeps.
func TestCleanupNotAsked(t *testing.T) {
	denyRollback := rules(func(a AuthAction, arg3, _ string) AuthResult {
		if a == ActionTransaction && arg3 == "ROLLBACK" {
			return AuthDeny
		}
		return AuthAllow
	})
	open := func(t *testing.T) (*sql.DB, string) {
		p := mPath(t)
		db := ruledDB(t, "file:"+p+"?_pragma=foreign_keys(1)", denyRollback)
		mExec(t, db, `CREATE TABLE p(id INTEGER PRIMARY KEY); CREATE TABLE t(x REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED)`)
		return db, p
	}
	ctx := context.Background()
	t.Run("rollback refused", func(t *testing.T) {
		db, p := open(t)
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		mExec(t, tx, `INSERT INTO p VALUES (1)`)
		var e *Error
		if err := tx.Rollback(); !errors.As(err, &e) || e.Code() != AUTH {
			t.Errorf("Rollback: %v", err)
		}
		writesNow(t, p)
		if n := mCount(t, db, `SELECT count(*) FROM p`); n != 0 {
			t.Errorf("%d rows after the rollback", n)
		}
	})
	t.Run("commit fails on a sql.Conn", func(t *testing.T) {
		db, p := open(t)
		sc, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer sc.Close()
		tx, err := sc.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		mExec(t, tx, `INSERT INTO t VALUES (7)`)
		if err := tx.Commit(); err == nil {
			t.Fatal("a commit with a broken foreign key")
		}
		// The sql.Conn is still checked out.
		writesNow(t, p)
		mExec(t, sc, `INSERT INTO p VALUES (2)`)
		if n := mCount(t, db, `SELECT count(*) FROM t`); n != 0 {
			t.Errorf("%d rows of t", n)
		}
	})
	t.Run("connection back in the pool", func(t *testing.T) {
		db, p := open(t)
		sc, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		mExec(t, sc, `BEGIN IMMEDIATE; INSERT INTO p VALUES (3)`)
		sc.Close()
		writesNow(t, p)
		if n := mCount(t, db, `SELECT count(*) FROM p`); n != 0 {
			t.Errorf("%d rows after the connection went back", n)
		}
	})
	t.Run("sql.Conn ends on a refused rollback", func(t *testing.T) {
		db, p := open(t)
		sc, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer sc.Close()
		mExec(t, sc, `BEGIN IMMEDIATE; INSERT INTO p VALUES (4)`)
		if _, err := sc.ExecContext(ctx, `ROLLBACK`); err == nil {
			t.Fatal("a ROLLBACK the rules deny ran")
		}
		// The program's own ROLLBACK is the program's: its transaction is
		// open until the connection is done.
		if _, err := mOpen(t, "file:"+p+"?_pragma=busy_timeout(50)").Exec(`INSERT INTO p VALUES (5)`); err == nil {
			t.Fatal("a write beside an open transaction")
		}
		sc.Close()
		writesNow(t, p)
	})
}

// A COMMIT the rules ignore runs as nothing: Commit fails, and the
// transaction is rolled back.
func TestCommitIgnored(t *testing.T) {
	p := mPath(t)
	db := ruledDB(t, "file:"+p, rules(func(a AuthAction, arg3, _ string) AuthResult {
		if a == ActionTransaction && arg3 == "COMMIT" {
			return AuthIgnore
		}
		return AuthAllow
	}))
	mExec(t, db, `CREATE TABLE t(x)`)
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	mExec(t, tx, `INSERT INTO t VALUES (1)`)
	if err := tx.Commit(); !errors.Is(err, errCommitIgnored) {
		t.Fatalf("Commit: %v", err)
	}
	writesNow(t, p)
	if n := mCount(t, db, `SELECT count(*) FROM t`); n != 0 {
		t.Errorf("%d rows after an ignored COMMIT", n)
	}
}

// BeginTx fails when the rules ignore BEGIN, which SQLite runs as nothing,
// also when a SAVEPOINT of the program has a transaction open already.
func TestBeginIgnored(t *testing.T) {
	p := mPath(t)
	db := ruledDB(t, "file:"+p, rules(func(a AuthAction, arg3, _ string) AuthResult {
		if a == ActionTransaction && arg3 == "BEGIN" {
			return AuthIgnore
		}
		return AuthAllow
	}))
	mExec(t, db, `CREATE TABLE t(x)`)
	if _, err := db.Begin(); !errors.Is(err, errBeginIgnored) {
		t.Fatalf("BeginTx: %v", err)
	}
	writesNow(t, p)
	ctx := context.Background()
	sc, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sc.Close()
	mExec(t, sc, `SAVEPOINT a`)
	if _, err := sc.BeginTx(ctx, nil); !errors.Is(err, errTxOpen) {
		t.Fatalf("BeginTx in a savepoint: %v", err)
	}
	mExec(t, sc, `RELEASE a`)
}

// The driver detaches a replicated file the program attached. When the
// rules deny or ignore that DETACH, the connection runs nothing more and is
// dropped, and in a transaction, the transaction rolls back.
func TestDetachRefused(t *testing.T) {
	for _, answer := range []AuthResult{AuthDeny, AuthIgnore} {
		t.Run(map[AuthResult]string{AuthDeny: "deny", AuthIgnore: "ignore"}[answer], func(t *testing.T) {
			dir := t.TempDir()
			a, b := filepath.Join(dir, "a.db"), filepath.Join(dir, "b.db")
			setUpOutsideInternal(t, b, "CREATE TABLE u(x)")
			detach, err := replhook.AttachOpen(context.Background(), realNameInternal(t, b), nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer detach()
			db := ruledDB(t, "file:"+a, rules(func(act AuthAction, _, _ string) AuthResult {
				if act == ActionDetach {
					return answer
				}
				return AuthAllow
			}))
			mExec(t, db, `CREATE TABLE t(x)`)
			if _, err := db.Exec(`ATTACH ? AS other`, b); err == nil {
				t.Fatal("attached the replicated file")
			}
			if n := mCount(t, db, `SELECT count(*) FROM pragma_database_list WHERE name = 'other'`); n != 0 {
				t.Fatal("a connection with the replicated file attached is still in the pool")
			}
			// In a transaction.
			ctx := context.Background()
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			mExec(t, tx, `INSERT INTO t VALUES (1)`)
			if _, err := tx.Exec(`ATTACH ? AS other`, b); err == nil {
				t.Fatal("attached the replicated file in a transaction")
			}
			if err := tx.Commit(); err == nil {
				t.Fatal("committed on a connection that kept the replicated file")
			}
			writesNow(t, a)
			if n := mCount(t, db, `SELECT count(*) FROM t`); n != 0 {
				t.Errorf("%d rows of the transaction", n)
			}
		})
	}
}

// setUpOutsideInternal writes the database name from outside the driver
// (replhook_test.go's setUpOutside, in this package).
func setUpOutsideInternal(t *testing.T, name string, queries ...string) {
	t.Helper()
	c, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenCreate|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, q := range append([]string{"PRAGMA journal_mode=WAL"}, queries...) {
		if err := c.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
}

// realNameInternal is the name SQLite gives the file name.
func realNameInternal(t *testing.T, name string) string {
	t.Helper()
	c, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenCreate|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	return c.Filename("main")
}

// Replication starts and stops while connections with rules that deny
// PRAGMA wal_autocheckpoint are open: they are set up for it without a
// statement the rules see, their wal_autocheckpoint comes back after, and
// the guard refuses a PRAGMA wal_checkpoint the rules allow.
func TestReplicationWithRules(t *testing.T) {
	p := filepath.Join(t.TempDir(), "x.db")
	setUpOutsideInternal(t, p, "CREATE TABLE t(x)")
	var seen []string
	var mu sync.Mutex
	db := ruledDB(t, "file:"+p+"?_pragma=wal_autocheckpoint(77)", rules(func(a AuthAction, arg3, _ string) AuthResult {
		if a == ActionPragma {
			mu.Lock()
			seen = append(seen, arg3)
			mu.Unlock()
			if strings.EqualFold(arg3, "wal_autocheckpoint") {
				return AuthDeny
			}
		}
		return AuthAllow
	}))
	db.SetMaxOpenConns(1)
	ctx := context.Background()
	sc, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sc.Close()
	walAuto := func() int {
		var n int
		sc.Raw(func(dc any) error {
			n, _ = dc.(*conn).c.WALAutoCheckpoint()
			return nil
		})
		return n
	}
	if n := walAuto(); n != 77 {
		t.Fatalf("wal_autocheckpoint %d", n)
	}
	detach, err := replhook.AttachOpen(ctx, realNameInternal(t, p), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	mExec(t, sc, `INSERT INTO t VALUES (1)`)
	if n := walAuto(); n != 0 {
		t.Errorf("replicated: wal_autocheckpoint %d", n)
	}
	mu.Lock()
	seen = nil
	mu.Unlock()
	if _, err := sc.ExecContext(ctx, `PRAGMA wal_checkpoint`); !errors.Is(err, csqlite.ErrGuarded) {
		t.Errorf("PRAGMA wal_checkpoint: %v", err)
	}
	mu.Lock()
	if len(seen) != 1 || seen[0] != "wal_checkpoint" {
		t.Errorf("the rules saw %v", seen)
	}
	mu.Unlock()
	detach()
	mExec(t, sc, `INSERT INTO t VALUES (2)`)
	if n := walAuto(); n != 77 {
		t.Errorf("after replication: wal_autocheckpoint %d", n)
	}
}

// replica.Start binds a connection of the database it is given: one with
// an authorizer is refused before any SQL runs on it.
func TestBindRefusesRules(t *testing.T) {
	db := ruledDB(t, "file:"+mPath(t), allowAll)
	sc, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sc.Close()
	sc.Raw(func(dc any) error {
		if _, _, err := replhook.Bind(dc); err == nil || !strings.Contains(err.Error(), "authorizer") {
			t.Errorf("Bind: %v", err)
		}
		return nil
	})
}

// Register does not take the rules or the init: the connectors it reaches
// fail.
func TestRegisterRefusesRules(t *testing.T) {
	resetRegistry(t)
	clearRegistry := func() {
		registry.Lock()
		registry.opts = nil
		registry.Unlock()
	}
	for _, opt := range []Option{allowAll, WithLimit(LimitAttached, 0), WithDefensive(), WithInit(func(context.Context, InitConn) error { return nil })} {
		clearRegistry()
		Register(Join(opt))
		if _, err := NewConnector(":memory:"); err == nil || !strings.Contains(err.Error(), "Register") {
			t.Errorf("a connector after Register: %v", err)
		}
	}
	clearRegistry()
	if _, err := NewConnector(":memory:", allowAll); err != nil {
		t.Errorf("a connector of its own: %v", err)
	}
}

// WithLimit refuses values that would stop the statements the driver runs
// itself, the reads of the schema SQLite runs for them, and the LimitLength
// SQLite would raise. At those floors, in either journal mode, with a
// database attached, each of them prepares and runs, and one under fails.
// Every other limit stops none of them at 0.
func TestLimitFloors(t *testing.T) {
	// The statements of driverStatements, each in the sequence the driver
	// runs it in.
	driverSeqs := [][]string{
		{"BEGIN", "COMMIT"}, {"BEGIN IMMEDIATE", "ROLLBACK"}, {"BEGIN EXCLUSIVE", "COMMIT"},
		{"BEGIN IMMEDIATE", "SAVEPOINT merge", "ROLLBACK TO merge", "RELEASE merge", "SAVEPOINT flush", "RELEASE flush", "COMMIT"},
		{"PRAGMA main.journal_mode"},
	}
	for _, s := range driverStatements {
		if !slices.ContainsFunc(driverSeqs, func(seq []string) bool { return slices.Contains(seq, s) }) {
			t.Errorf("%s is not tested", s)
		}
	}
	floors := []struct {
		limit Limit
		n     int
	}{
		{LimitSQLLength, minSQLLength}, {LimitColumn, minColumn}, {LimitExprDepth, minExprDepth}, {LimitCompoundSelect, 0},
		{LimitVDBEOp, minVDBEOp}, {LimitFunctionArg, 0}, {LimitAttached, 0}, {LimitLikePatternLength, 0},
		{LimitVariableNumber, 0}, {LimitTriggerDepth, 0}, {LimitWorkerThreads, 0}, {LimitParserDepth, 0},
		{LimitSchema, minSchema}, {LimitTriggerSteps, 0},
	}
	for _, f := range floors {
		for _, mode := range []string{"WAL", "DELETE"} {
			for _, n := range []int{f.n, f.n - 1} {
				if n < 0 {
					break
				}
				dir := t.TempDir()
				c, err := csqlite.Open(filepath.Join(dir, "x.db"), csqlite.OpenReadWrite|csqlite.OpenCreate|csqlite.OpenNoMutex, "")
				if err != nil {
					t.Fatal(err)
				}
				setup := "PRAGMA journal_mode=" + mode + "; ATTACH '" + filepath.Join(dir, "a.db") + "' AS a"
				reads := []string{"SELECT count(*) FROM main.sqlite_master", "SELECT count(*) FROM temp.sqlite_master", "SELECT count(*) FROM a.sqlite_master"}
				if f.limit != LimitSchema {
					// LimitSchema counts what the schema holds: its floor is
					// the one of a database that holds nothing.
					setup += "; CREATE TABLE t(x); CREATE TEMP TABLE tt(x); CREATE TABLE a.u(x)"
					reads = append(reads, "SELECT 1 FROM main.t", "SELECT 1 FROM temp.tt", "SELECT 1 FROM a.u")
				}
				if err := c.Exec(setup); err != nil {
					t.Fatal(err)
				}
				if _, err := c.SetLimit(int(f.limit), n); err != nil {
					t.Fatal(err)
				}
				// SQLite reads the schema again under the limit, as the driver
				// makes it once the limits are set (setRules), and parses the
				// CREATE TABLE of the schema table itself as it does.
				if err := c.ResetSchema(); err != nil {
					t.Fatal(err)
				}
				// Each statement, prepared alone, as the driver runs it: in a
				// transaction, with the savepoints the batch needs.
				var failed []string
				for _, seq := range append([][]string{reads}, driverSeqs...) {
					for _, s := range seq {
						if err := c.Exec(s); err != nil {
							failed = append(failed, s)
						}
					}
					if !c.AutoCommit() {
						c.Exec("ROLLBACK")
					}
				}
				c.Close()
				if n == f.n && len(failed) > 0 {
					t.Errorf("limit %d at %d, %s: %v fail", f.limit, n, mode, failed)
				}
				if n < f.n && len(failed) == 0 {
					t.Errorf("limit %d at %d, %s: none fails, the floor is lower", f.limit, n, mode)
				}
			}
		}
		if _, err := NewConnector(":memory:", WithLimit(f.limit, f.n-1)); err == nil && f.n > 0 {
			t.Errorf("limit %d of %d was taken", f.limit, f.n-1)
		}
		if _, err := NewConnector(":memory:", WithLimit(f.limit, f.n)); err != nil {
			t.Errorf("limit %d of %d: %v", f.limit, f.n, err)
		}
	}
	// LimitLength: 30, the floor of SQLite, with the main database at a
	// short path. At a long one, a COMMIT of a transaction that holds two
	// databases or more not in WAL mode needs the name SQLite makes for its
	// super-journal, the path and 20 bytes: at 30 it fails, at the floor of
	// that path everything runs, and below that floor the open is refused.
	for _, long := range []bool{false, true} {
		for _, mode := range []string{"WAL", "DELETE"} {
			dir := t.TempDir()
			if long {
				dir = filepath.Join(dir, strings.Repeat("d", 60))
				if err := os.Mkdir(dir, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			p := filepath.Join(dir, "x.db")
			c, err := csqlite.Open(p, csqlite.OpenReadWrite|csqlite.OpenCreate|csqlite.OpenNoMutex, "")
			if err != nil {
				t.Fatal(err)
			}
			full := c.Filename("main")
			if !long && len(full)+20 >= 70 {
				c.Close()
				t.Logf("LimitLength at 30 not run: the temporary directory is long (%s)", full)
				continue
			}
			if err := c.Exec("PRAGMA journal_mode=" + mode + "; ATTACH '" + filepath.Join(dir, "a.db") + "' AS a; ATTACH '" + filepath.Join(dir, "b.db") + "' AS b; CREATE TABLE t(x); CREATE TABLE a.u(x); CREATE TABLE b.v(x)"); err != nil {
				t.Fatal(err)
			}
			run := func(n int) (failed []string) {
				if _, err := c.SetLimit(int(LimitLength), n); err != nil {
					t.Fatal(err)
				}
				if err := c.ResetSchema(); err != nil {
					t.Fatal(err)
				}
				for _, seq := range append([][]string{{"SELECT 1 FROM main.t", "SELECT 1 FROM a.u", "SELECT 1 FROM b.v"}}, driverSeqs...) {
					for _, s := range seq {
						if err := c.Exec(s); err != nil {
							failed = append(failed, s)
						}
					}
					if !c.AutoCommit() {
						c.Exec("ROLLBACK")
					}
				}
				return failed
			}
			floor := max(minLength, len(full)+21)
			if failed := run(floor); len(failed) > 0 {
				t.Errorf("LimitLength at %d, %s, path of %d bytes: %v fail", floor, mode, len(full), failed)
			}
			if failed := run(minLength); long && !slices.Contains(failed, "COMMIT") {
				t.Errorf("LimitLength at 30, %s, path of %d bytes: COMMIT runs", mode, len(full))
			} else if !long && len(failed) > 0 {
				t.Errorf("LimitLength at 30, %s: %v fail", mode, failed)
			}
			c.Close()
			if !long {
				continue
			}
			if err := ruledDB(t, "file:"+p, WithLimit(LimitLength, floor-1)).Ping(); err == nil {
				t.Errorf("LimitLength at %d, path of %d bytes, was taken", floor-1, len(full))
			}
			if err := ruledDB(t, "file:"+p, WithLimit(LimitLength, floor)).Ping(); err != nil {
				t.Errorf("LimitLength at %d, path of %d bytes: %v", floor, len(full), err)
			}
		}
	}
	if _, err := NewConnector(":memory:", WithLimit(LimitLength, minLength-1)); err == nil {
		t.Error("a LimitLength SQLite would raise was taken")
	}
	db := ruledDB(t, ":memory:", WithLimit(LimitLength, minLength))
	var s string
	if err := db.QueryRow(`SELECT printf('%.*c', 30, 'x')`).Scan(&s); err != nil || len(s) != 30 {
		t.Errorf("a string of 30 bytes: %q %v", s, err)
	}
	if err := db.QueryRow(`SELECT printf('%.*c', 31, 'x')`).Scan(&s); err == nil {
		t.Error("a string past LimitLength")
	}
}

// Limits on what a schema holds hold from the first statement: the driver
// read the schema as the connection opened, before the limits.
func TestSchemaLimitsFromTheStart(t *testing.T) {
	p := mPath(t)
	mExec(t, mOpen(t, "file:"+p), `CREATE TABLE a(x); CREATE TABLE b(x); CREATE TABLE c(x)`)
	db := ruledDB(t, "file:"+p, WithLimit(LimitSchema, 2))
	if _, err := db.Exec(`INSERT INTO a VALUES (1)`); err == nil {
		t.Fatal("a schema past LimitSchema was read")
	}
	ok := ruledDB(t, "file:"+p, WithLimit(LimitSchema, 10))
	mExec(t, ok, `INSERT INTO a VALUES (1)`)
}

// The reads of the table pragma_optimize run ANALYZE, and take the write
// lock, also when the rules ignore them (the columns read as NULL).
func TestOptimizeTableIgnored(t *testing.T) {
	p := mPath(t)
	plain := mOpen(t, "file:"+p)
	mExec(t, plain, schemaH+`; CREATE TABLE t(x); CREATE INDEX tx ON t(x); INSERT INTO t VALUES (1), (2), (3)`)
	db := ruledDB(t, "file:"+p, rules(func(a AuthAction, arg3, _ string) AuthResult {
		if a == ActionRead && strings.EqualFold(arg3, "pragma_optimize") {
			return AuthIgnore
		}
		return AuthAllow
	}))
	holder, err := plain.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Close()
	if err := behind(t, holder, func() error {
		rows, err := db.Query(`SELECT * FROM pragma_optimize(0x10002)`)
		if err != nil {
			return err
		}
		for rows.Next() {
		}
		rows.Close()
		return rows.Err()
	}); err != nil {
		t.Fatal(err)
	}
	if n := mCount(t, plain, `SELECT count(*) FROM sqlite_stat1 WHERE tbl = 't'`); n != 1 {
		t.Fatalf("sqlite_stat1 has %d rows for t, want 1", n)
	}
}

// FTS5 runs PRAGMA data_version as it evaluates MATCH: rules that deny
// every PRAGMA but what NeededByDriver allows keep MATCH working.
func TestMatchUnderRules(t *testing.T) {
	p := mPath(t)
	mExec(t, mOpen(t, "file:"+p), `CREATE VIRTUAL TABLE f USING fts5(body); INSERT INTO f VALUES ('hello world')`)
	for _, needed := range []bool{true, false} {
		db := ruledDB(t, "file:"+p, rules(func(a AuthAction, arg3, arg4 string) AuthResult {
			if needed && NeededByDriver(a, arg3, arg4) {
				return AuthAllow
			}
			if a == ActionPragma {
				return AuthDeny
			}
			return AuthAllow
		}))
		var n int
		err := db.QueryRow(`SELECT count(*) FROM f WHERE f MATCH 'hello'`).Scan(&n)
		if needed && (err != nil || n != 1) {
			t.Errorf("MATCH with what NeededByDriver allows: %d %v", n, err)
		}
		if !needed && err == nil {
			t.Error("MATCH with every PRAGMA denied")
		}
	}
}

func TestNeededByDriver(t *testing.T) {
	cases := []struct {
		a          AuthAction
		arg3, arg4 string
		want       bool
	}{
		{ActionTransaction, "BEGIN", "", true},
		{ActionTransaction, "COMMIT", "", true},
		{ActionTransaction, "ROLLBACK", "", true},
		{ActionPragma, "data_version", "", true},
		{ActionPragma, "DATA_VERSION", "", true},
		{ActionPragma, "data_version", "1", false},
		{ActionPragma, "user_version", "", false},
		{ActionSavepoint, "BEGIN", "merge", false},
		{ActionRead, "t", "x", false},
	}
	for _, c := range cases {
		if got := NeededByDriver(c.a, c.arg3, c.arg4); got != c.want {
			t.Errorf("NeededByDriver(%d, %q, %q) = %v", c.a, c.arg3, c.arg4, got)
		}
	}
}

// BeginTx, Commit and Rollback are asked about, as BEGIN, COMMIT and
// ROLLBACK, and an error of the rules is under the error of the call.
func TestTransactionsAsked(t *testing.T) {
	var mu sync.Mutex
	var seen []string
	boom := errors.New("boom")
	db := ruledDB(t, "file:"+mPath(t), WithAuthorizer(func(a AuthAction, arg3, arg4, schema, trigger string) (AuthResult, error) {
		if a == ActionTransaction {
			mu.Lock()
			seen = append(seen, arg3)
			mu.Unlock()
		}
		if a == ActionRead && arg4 == "boom" {
			return AuthAllow, boom
		}
		return AuthAllow, nil
	}))
	mExec(t, db, `CREATE TABLE t(x, boom)`)
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	mExec(t, tx, `INSERT INTO t VALUES (1, 2)`)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	tx, err = db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	tx.Rollback()
	mu.Lock()
	if strings.Join(seen, " ") != "BEGIN COMMIT BEGIN ROLLBACK" {
		t.Errorf("the rules saw %v", seen)
	}
	mu.Unlock()
	if err := db.QueryRow(`SELECT boom FROM t`).Scan(new(int)); !errors.Is(err, boom) {
		t.Errorf("an error of the rules: %v", err)
	}
	if n := mCount(t, db, `SELECT count(*) FROM t`); n != 1 {
		t.Errorf("%d rows", n)
	}
}

// What the init leaves of the connection: an error, a panic, or a
// transaction it left open fails the open and gives the write lock back,
// and a write of it marks the file written, so that replication cannot
// start.
func TestInit(t *testing.T) {
	ctx := context.Background()
	t.Run("error", func(t *testing.T) {
		p := mPath(t)
		mExec(t, mOpen(t, "file:"+p), `CREATE TABLE t(x)`)
		boom := errors.New("boom")
		db := ruledDB(t, "file:"+p, WithInit(func(ctx context.Context, c InitConn) error {
			if _, err := c.ExecContext(ctx, `BEGIN IMMEDIATE; INSERT INTO t VALUES (1)`); err != nil {
				return err
			}
			return boom
		}))
		if err := db.Ping(); !errors.Is(err, boom) {
			t.Fatalf("Ping: %v", err)
		}
		writesNow(t, p)
	})
	t.Run("transaction left open", func(t *testing.T) {
		p := mPath(t)
		mExec(t, mOpen(t, "file:"+p), `CREATE TABLE t(x)`)
		db := ruledDB(t, "file:"+p, WithInit(func(ctx context.Context, c InitConn) error {
			_, err := c.ExecContext(ctx, `BEGIN IMMEDIATE; INSERT INTO t VALUES (1)`)
			return err
		}))
		if err := db.Ping(); err == nil {
			t.Fatal("an init that left a transaction open")
		}
		writesNow(t, p)
		if n := mCount(t, mOpen(t, "file:"+p), `SELECT count(*) FROM t`); n != 0 {
			t.Errorf("%d rows", n)
		}
	})
	t.Run("panic", func(t *testing.T) {
		// A panic of the init is the error of the open, as one of a Go
		// function is the error of its statement: database/sql counts the
		// connection as open before Connect and gives that back only on an
		// error, so a panic through it would keep a place of the pool for
		// good.
		p := mPath(t)
		mExec(t, mOpen(t, "file:"+p), `CREATE TABLE t(x)`)
		first := true
		db := ruledDB(t, "file:"+p, WithInit(func(ctx context.Context, c InitConn) error {
			if !first {
				return nil
			}
			first = false
			if _, err := c.ExecContext(ctx, `BEGIN IMMEDIATE; INSERT INTO t VALUES (1)`); err != nil {
				return err
			}
			panic("in the init")
		}))
		db.SetMaxOpenConns(1)
		if err := db.Ping(); err == nil || !strings.Contains(err.Error(), "in the init") {
			t.Fatalf("Ping: %v", err)
		}
		writesNow(t, p)
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if _, err := db.ExecContext(ctx, `INSERT INTO t VALUES (2)`); err != nil {
			t.Fatalf("the pool after a panic of the init: %v", err)
		}
		if n := mCount(t, db, `SELECT count(*) FROM t`); n != 1 {
			t.Errorf("%d rows", n)
		}
	})
	t.Run("kept handle", func(t *testing.T) {
		var kept InitConn
		started, stop := make(chan struct{}), make(chan struct{})
		errs := make(chan error, 1)
		db := ruledDB(t, "file:"+mPath(t), WithInit(func(ctx context.Context, c InitConn) error {
			kept = c
			go func() {
				close(started)
				for {
					if _, err := c.ExecContext(ctx, `SELECT 1`); err != nil {
						errs <- err
						return
					}
					select {
					case <-stop:
						errs <- nil
						return
					default:
					}
				}
			}()
			<-started
			time.Sleep(10 * time.Millisecond)
			return nil
		}))
		db.SetMaxOpenConns(1)
		if err := db.Ping(); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-errs:
			if !errors.Is(err, errInitDone) {
				t.Errorf("a call after the init: %v", err)
			}
		case <-time.After(5 * time.Second):
			close(stop)
			t.Fatal("a kept handle still runs")
		}
		if _, err := kept.ExecContext(ctx, `SELECT 1`); !errors.Is(err, errInitDone) {
			t.Errorf("the kept handle: %v", err)
		}
		mExec(t, db, `CREATE TABLE t(x)`)
	})
	t.Run("write marks the file", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "x.db")
		setUpOutsideInternal(t, p, "CREATE TABLE t(x)")
		db := ruledDB(t, "file:"+p, WithInit(func(ctx context.Context, c InitConn) error {
			_, err := c.ExecContext(ctx, `INSERT INTO t VALUES (?)`, 1)
			return err
		}))
		if err := db.Ping(); err != nil {
			t.Fatal(err)
		}
		if _, err := replhook.AttachOpen(ctx, realNameInternal(t, p), nil, nil); !errors.Is(err, replhook.ErrWritten) {
			t.Errorf("replication after a write of the init: %v", err)
		}
	})
}

// Statements prepared as the init ran, those R*Tree keeps too (its writes
// of its node table, prepared as it connects), meet the rules once they
// hold.
func TestInitStatementsMeetRules(t *testing.T) {
	p := mPath(t)
	db := ruledDB(t, "file:"+p, WithInit(func(ctx context.Context, c InitConn) error {
		_, err := c.ExecContext(ctx, `CREATE VIRTUAL TABLE IF NOT EXISTS r USING rtree(id, x0, x1);
			INSERT INTO r VALUES (1, 0, 1)`)
		return err
	}), rules(func(a AuthAction, arg3, _ string) AuthResult {
		if a == ActionInsert && arg3 == "r_node" {
			return AuthDeny
		}
		return AuthAllow
	}))
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`INSERT INTO r VALUES (2, 1, 2)`); err == nil {
		t.Fatal("R*Tree wrote its node table past the rules")
	}
}

// On a replicated file, rules that fail on PRAGMA wal_checkpoint, which the
// guard refuses too: the program gets the guard's error, and its next
// errors are their own, not the rules' failure.
func TestRulesErrorThenGuard(t *testing.T) {
	p := filepath.Join(t.TempDir(), "x.db")
	setUpOutsideInternal(t, p, "CREATE TABLE t(x)")
	boom := errors.New("rule engine down")
	db := ruledDB(t, "file:"+p, WithAuthorizer(func(a AuthAction, arg3, _, _, _ string) (AuthResult, error) {
		if a == ActionPragma && arg3 == "wal_checkpoint" {
			return AuthDeny, boom
		}
		return AuthAllow, nil
	}))
	db.SetMaxOpenConns(1)
	ctx := context.Background()
	sc, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sc.Close()
	detach, err := replhook.AttachOpen(ctx, realNameInternal(t, p), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer detach()
	mExec(t, sc, `INSERT INTO t VALUES (1)`)
	if _, err := sc.ExecContext(ctx, `PRAGMA wal_checkpoint`); !errors.Is(err, csqlite.ErrGuarded) {
		t.Fatalf("PRAGMA wal_checkpoint: %v", err)
	}
	for _, q := range []string{`SELECT nope FROM t`, `SELECT * FROM no_such_table`} {
		_, err := sc.ExecContext(ctx, q)
		var e *Error
		if err == nil || errors.Is(err, boom) || errors.As(err, &e) && e.Code() == AUTH {
			t.Errorf("%s: %v", q, err)
		}
	}
}

// replica.Start binds a connection of the database it is given, and reads
// its journal mode with a statement: the floors of WithLimit let it run.
func TestBindUnderLimitFloors(t *testing.T) {
	db := ruledDB(t, "file:"+mPath(t), WithLimit(LimitSQLLength, minSQLLength), WithLimit(LimitVDBEOp, minVDBEOp))
	sc, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sc.Close()
	sc.Raw(func(dc any) error {
		if _, _, err := replhook.Bind(dc); err != nil {
			t.Errorf("Bind: %v", err)
		}
		return nil
	})
}

// SQLite reads the schema of an attached database with SQL it builds under
// LimitLength, and past it reads the schema as empty, with no error: its
// tables are then missing, and a CREATE TABLE makes a second table of a
// name the file has. So an alias whose SQL does not fit is refused: in the
// init, the open fails, and in the program's SQL, the ATTACH fails and the
// database is detached. That SQL is 42 bytes and the alias, and up to 69
// bytes it always fits (a buffer of SQLite's, SQLITE_PRINT_BUF_SIZE).
func TestLimitLengthAttachedSchema(t *testing.T) {
	dir := t.TempDir()
	aux := filepath.Join(dir, "aux.db")
	mExec(t, mOpen(t, "file:"+aux), `CREATE TABLE u(x); INSERT INTO u VALUES (1)`)
	tables := func() int {
		return mCount(t, mOpen(t, "file:"+aux), `SELECT count(*) FROM sqlite_schema WHERE name = 'u'`)
	}
	for _, c := range []struct {
		limit, fits int // the longest alias that fits
	}{{minLength, 27}, {64, 27}, {100, 57}, {1000, 957}} {
		for _, k := range []int{c.fits, c.fits + 1} {
			alias := strings.Repeat("a", k)
			ok := k == c.fits
			name := fmt.Sprintf("limit %d alias %d", c.limit, k)
			// The main database is in memory: one at a path takes no
			// LimitLength under the path and 21 (superJournalFits).
			db := ruledDB(t, ":memory:", WithLimit(LimitLength, c.limit),
				WithInit(func(ctx context.Context, ic InitConn) error {
					_, err := ic.ExecContext(ctx, "CREATE TEMP TABLE tt(x); ATTACH ? AS "+alias, aux)
					return err
				}))
			db.SetMaxOpenConns(1)
			var n int
			err := db.QueryRow(`SELECT count(*) FROM ` + alias + `.u`).Scan(&n)
			if ok && (err != nil || n != 1) {
				t.Errorf("%s in the init: %d %v", name, n, err)
			}
			if !ok && err == nil {
				t.Errorf("%s in the init: opened, and read %d rows", name, n)
			}
			if ok {
				mCount(t, db, `SELECT count(*) FROM temp.tt`)
			}
			db.Exec(`CREATE TABLE ` + alias + `.u(y)`)
			if n := tables(); n != 1 {
				t.Fatalf("%s in the init: the file has %d tables u", name, n)
			}
			db.Close()
			// In the program's SQL, with a limit the name of the file fits.
			if c.limit < 1000 {
				continue
			}
			db = ruledDB(t, ":memory:", WithLimit(LimitLength, c.limit))
			db.SetMaxOpenConns(1)
			_, err = db.Exec(`ATTACH ? AS `+alias, aux)
			if ok != (err == nil) {
				t.Errorf("%s with ATTACH: %v", name, err)
			}
			if !ok {
				if n := mCount(t, db, `SELECT count(*) FROM pragma_database_list WHERE name = '`+alias+`'`); n != 0 {
					t.Errorf("%s with ATTACH: still attached", name)
				}
			}
			db.Exec(`CREATE TABLE ` + alias + `.u(y)`)
			if n := tables(); n != 1 {
				t.Fatalf("%s: the file has %d tables u", name, n)
			}
		}
	}
}

// R*Tree goes on past a refused DELETE of r_node as it connects a
// table with an auxiliary column (rtreeSqlInit). The rules' error of that
// refusal is not the error of a later unrelated call.
func TestStaleAuthErr(t *testing.T) {
	p := mPath(t)
	plain := mOpen(t, "file:"+p)
	mExec(t, plain, `CREATE VIRTUAL TABLE r USING rtree(id, x0, x1, +aux); INSERT INTO r VALUES (1, 0, 1, 7)`)
	plain.Close()
	boom := errors.New("rules: no deletes of r_node")
	db := ruledDB(t, "file:"+p, WithAuthorizer(func(a AuthAction, arg3, arg4, _, _ string) (AuthResult, error) {
		if a == ActionDelete && arg3 == "r_node" {
			return AuthDeny, boom
		}
		return AuthAllow, nil
	}))
	db.SetMaxOpenConns(1)
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM r`).Scan(&n); err != nil {
		t.Fatalf("R*Tree read: %v", err)
	}
	_, err := db.Exec(`SELECT * FROM no_such_table`)
	var e *Error
	if !errors.As(err, &e) || errors.Is(err, boom) || e.Code() == AUTH {
		t.Errorf("a later 'no such table' is reported as the rules' error: %v", err)
	}
}

// The table of floors in docs/guides/untrusted-sql.md, in both languages, is what
// WithLimit refuses: below the value of each limit it names, and below 0
// for every other limit.
func TestLimitFloorsDocumented(t *testing.T) {
	names := []string{"LimitLength", "LimitSQLLength", "LimitColumn", "LimitExprDepth", "LimitCompoundSelect",
		"LimitVDBEOp", "LimitFunctionArg", "LimitAttached", "LimitLikePatternLength", "LimitVariableNumber",
		"LimitTriggerDepth", "LimitWorkerThreads", "LimitParserDepth", "LimitSchema", "LimitTriggerSteps"}
	row := regexp.MustCompile("^ *\\| `(Limit[A-Za-z]+)` \\| ([0-9]+)")
	for _, doc := range []string{"docs/guides/untrusted-sql.md", "docs/guides/untrusted-sql.zh-CN.md"} {
		b, err := os.ReadFile(doc)
		if err != nil {
			t.Fatal(err)
		}
		floors := map[string]int{}
		for _, line := range strings.Split(string(b), "\n") {
			if m := row.FindStringSubmatch(line); m != nil {
				n, _ := strconv.Atoi(m[2])
				floors[m[1]] = n
			}
		}
		if len(floors) == 0 {
			t.Fatalf("%s: no table of floors", doc)
		}
		for name := range floors {
			if !slices.Contains(names, name) {
				t.Errorf("%s: %s is no limit", doc, name)
			}
		}
		for i, name := range names {
			floor := floors[name]
			if floor > 0 {
				if _, err := NewConnector(":memory:", WithLimit(Limit(i), floor-1)); err == nil {
					t.Errorf("%s: %s of %d was taken", doc, name, floor-1)
				}
			}
			if _, err := NewConnector(":memory:", WithLimit(Limit(i), floor)); err != nil {
				t.Errorf("%s: %s of %d: %v", doc, name, floor, err)
			}
		}
	}
}

// A function the rules deny with an error fails the statement with that
// error. When SQLite then finds another error in the statement, it reports
// that one, as with a plain denial or no authorizer at all.
func TestFuncDenialThenOtherError(t *testing.T) {
	p := mPath(t)
	mExec(t, mOpen(t, "file:"+p), `CREATE TABLE t(x)`)
	boom := errors.New("rules: no abs")
	db := ruledDB(t, "file:"+p, WithAuthorizer(func(a AuthAction, arg3, arg4, _, _ string) (AuthResult, error) {
		if a == ActionFunction && arg4 == "abs" {
			return AuthDeny, boom
		}
		return AuthAllow, nil
	}))
	_, err := db.Exec(`SELECT ABS(x) FROM t`)
	var e *Error
	if !errors.Is(err, boom) || !errors.As(err, &e) || e.Code() != AUTH {
		t.Errorf("a function denied with an error: %v", err)
	}
	_, err = db.Exec(`SELECT abs(x) + nosuchcol FROM t`)
	if errors.Is(err, boom) || !errors.As(err, &e) || e.Code() != ERROR || !strings.Contains(err.Error(), "no such column") {
		t.Errorf("a missing column after a denied function: %v", err)
	}
}
