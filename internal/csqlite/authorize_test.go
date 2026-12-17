// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package csqlite

import (
	"errors"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// The action codes of sqlite3.h the tests use.
const (
	actPragma      = 19
	actRead        = 20
	actTransaction = 22
)

// The authorizer is asked about what a statement does as it is prepared:
// DENY fails the prepare with SQLITE_AUTH, IGNORE reads a column as NULL,
// and an error or a panic denies with that error under the one of the call,
// which the call after it does not get.
func TestAuthorizerAnswers(t *testing.T) {
	c := open(t, ":memory:")
	if err := c.Exec("CREATE TABLE t(a, b); INSERT INTO t VALUES (1, 2)"); err != nil {
		t.Fatal(err)
	}
	boom := errors.New("boom")
	answer := func(op int, a, b, db, trigger string) (int, error) {
		if op != actRead || a != "t" {
			return authOK, nil
		}
		switch b {
		case "a":
			return authIgnore, nil
		case "b":
			return authDeny, nil
		}
		return authOK, nil
	}
	var calls int
	if err := c.SetAuthorizer(func(op int, a, b, db, trigger string) (int, error) {
		calls++
		if op == actRead && b == "boom" {
			return authOK, boom
		}
		if op == actRead && b == "panic" {
			panic("in the rules")
		}
		return answer(op, a, b, db, trigger)
	}); err != nil {
		t.Fatal(err)
	}
	if got := mustOne(t, c, "SELECT quote(a) FROM t"); got != "NULL" {
		t.Errorf("an ignored column reads %s", got)
	}
	_, err := one(t, c, "SELECT b FROM t")
	var e *Error
	if !errors.As(err, &e) || e.Code() != sqliteAuth {
		t.Errorf("a denied column: %v", err)
	}
	if calls == 0 {
		t.Fatal("the authorizer was not asked")
	}
	if err := c.Exec("ALTER TABLE t ADD COLUMN boom; ALTER TABLE t ADD COLUMN panic"); err != nil {
		t.Fatal(err)
	}
	for _, col := range []string{"boom", "panic"} {
		_, err := one(t, c, "SELECT "+col+" FROM t")
		if !errors.As(err, &e) || e.Code() != sqliteAuth || !strings.Contains(err.Error(), map[string]string{"boom": "boom", "panic": "in the rules"}[col]) {
			t.Errorf("%s: %v", col, err)
		}
		if col == "boom" && !errors.Is(err, boom) {
			t.Errorf("the error of the authorizer is not under the error: %v", err)
		}
	}
	// The error does not stay for a later call.
	_, err = one(t, c, "SELECT b FROM t")
	if err == nil || errors.Is(err, boom) || strings.Contains(err.Error(), "in the rules") {
		t.Errorf("a later denial: %v", err)
	}
	if c.Broken() {
		t.Fatal("a panic of the authorizer broke the connection")
	}
	// Removed, it is asked no more.
	if err := c.SetAuthorizer(nil); err != nil {
		t.Fatal(err)
	}
	calls = 0
	if got := mustOne(t, c, "SELECT b FROM t"); got != "2" || calls != 0 {
		t.Errorf("with no authorizer: %s, %d calls", got, calls)
	}
}

// An authorizer is not set while a statement of Prepare is open: the step
// of one prepared before would not drop the error of a denial SQLite went
// past (asks). Once it is finalized, the authorizer is set.
func TestSetAuthorizerStatementOpen(t *testing.T) {
	c := open(t, ":memory:")
	if err := c.Exec("CREATE TABLE t(a); INSERT INTO t VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	s, _, err := c.Prepare("SELECT a FROM t")
	if err != nil {
		t.Fatal(err)
	}
	deny := func(op int, a, b, db, trigger string) (int, error) {
		if op == actRead {
			return authDeny, nil
		}
		return authOK, nil
	}
	if err := c.SetAuthorizer(deny); err == nil {
		t.Error("an authorizer was set while a statement is open")
	}
	if row, err := s.Step(); !row || err != nil {
		t.Errorf("the statement prepared before: %v %v", row, err)
	}
	if err := s.Finalize(); err != nil {
		t.Fatal(err)
	}
	if err := c.SetAuthorizer(deny); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Prepare("SELECT a FROM t"); err == nil {
		t.Error("a read the authorizer denies was prepared")
	}
}

// The driver's own check of a Go virtual table that goVtabBestIndex makes is
// not the program's: plain SQLite never asks a read of the whole table
// when a column of it is read.
func TestAuthorizerNotAskedForVtabCheck(t *testing.T) {
	c := open(t, ":memory:")
	seq := func(args []string) (VTable, error) { return seqTable{}, nil }
	if err := c.CreateModule("seq", seq, ModEponymousOnly); err != nil {
		t.Fatal(err)
	}
	var whole int
	if err := c.SetAuthorizer(func(op int, a, b, db, trigger string) (int, error) {
		if op == actRead && a == "seq" && b == "" {
			whole++
			return authDeny, nil
		}
		return authOK, nil
	}); err != nil {
		t.Fatal(err)
	}
	if got := mustOne(t, c, "SELECT group_concat(value) FROM seq(3)"); got != "1,2,3" {
		t.Errorf("seq(3) = %q", got)
	}
	if whole != 0 {
		t.Errorf("the authorizer was asked %d times about the whole table", whole)
	}
}

// On a replicated database the program's authorizer is asked about a
// guarded PRAGMA first, and the guard's refusal wins over its answer.
func TestAuthorizerThenGuard(t *testing.T) {
	c := open(t, filepath.Join(t.TempDir(), "x.db"))
	if err := c.Exec("PRAGMA journal_mode=WAL"); err != nil {
		t.Fatal(err)
	}
	var seen []string
	var denyRead bool
	if err := c.SetAuthorizer(func(op int, a, b, db, trigger string) (int, error) {
		if op == actPragma {
			seen = append(seen, a)
		}
		if denyRead && op == actRead {
			return authDeny, nil
		}
		return authOK, nil
	}); err != nil {
		t.Fatal(err)
	}
	c.SetGuard(true)
	defer c.SetGuard(false)
	if err := c.Exec("PRAGMA wal_checkpoint"); !errors.Is(err, ErrGuarded) {
		t.Errorf("PRAGMA wal_checkpoint allowed by the program: %v", err)
	}
	if len(seen) != 1 || seen[0] != "wal_checkpoint" {
		t.Errorf("the program saw %v", seen)
	}
	// A refusal of the program in a later step is the program's, not the
	// guard's: the steps of two statements SQLite prepares again, the
	// first refused by the guard.
	c.SetGuard(false)
	if err := c.Exec("CREATE TABLE t(a)"); err != nil {
		t.Fatal(err)
	}
	guarded, _, err := c.Prepare("PRAGMA wal_checkpoint")
	if err != nil {
		t.Fatal(err)
	}
	defer guarded.Finalize()
	read, _, err := c.Prepare("SELECT a FROM t")
	if err != nil {
		t.Fatal(err)
	}
	defer read.Finalize()
	c.SetGuard(true)
	denyRead = true
	if err := c.Expire(); err != nil {
		t.Fatal(err)
	}
	if _, err := guarded.Step(); !errors.Is(err, ErrGuarded) {
		t.Fatalf("the guarded PRAGMA prepared again: %v", err)
	}
	if _, err := read.Step(); err == nil || errors.Is(err, ErrGuarded) {
		t.Errorf("a read the program refused: %v", err)
	}
}

// RollbackUnasked ends a transaction whose ROLLBACK the program refuses,
// and the program is not asked about it.
func TestRollbackUnasked(t *testing.T) {
	c := open(t, filepath.Join(t.TempDir(), "x.db"))
	if err := c.Exec("CREATE TABLE t(a)"); err != nil {
		t.Fatal(err)
	}
	var asked []string
	if err := c.SetAuthorizer(func(op int, a, b, db, trigger string) (int, error) {
		if op == actTransaction {
			asked = append(asked, a)
			if a == "ROLLBACK" {
				return authDeny, nil
			}
		}
		return authOK, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.Exec("BEGIN; INSERT INTO t VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	if err := c.Exec("ROLLBACK"); err == nil || c.AutoCommit() {
		t.Fatalf("a refused ROLLBACK: %v, in a transaction %v", err, !c.AutoCommit())
	}
	asked = nil
	if err := c.RollbackUnasked(); err != nil {
		t.Fatal(err)
	}
	if !c.AutoCommit() || len(asked) != 0 {
		t.Fatalf("in a transaction %v, asked %v", !c.AutoCommit(), asked)
	}
	if got := mustOne(t, c, "SELECT count(*) FROM t"); got != "0" {
		t.Errorf("%s rows after the rollback", got)
	}
	// The program is asked again after it.
	if err := c.Exec("BEGIN"); err != nil {
		t.Fatal(err)
	}
	if err := c.Exec("ROLLBACK"); err == nil || len(asked) != 2 {
		t.Fatalf("ROLLBACK after: %v, asked %v", err, asked)
	}
	if err := c.RollbackUnasked(); err != nil {
		t.Fatal(err)
	}
}

// SetLimit sets a limit as sqlite3_limit does, with SQLite's floor for
// SQLITE_LIMIT_LENGTH.
func TestSetLimit(t *testing.T) {
	c := open(t, ":memory:")
	const length, sqlLength = 0, 1
	if n, err := c.SetLimit(sqlLength, 20); err != nil || n != 20 || c.Limit(sqlLength) != 20 {
		t.Fatalf("SQL length %d %v", n, err)
	}
	if _, _, err := c.Prepare("SELECT 1 + 2 + 3 + 4 + 5 + 6"); err == nil {
		t.Error("a statement past the SQL length prepared")
	}
	if n, err := c.SetLimit(length, 5); err != nil || n != 30 {
		t.Errorf("length 5 gives %d %v", n, err)
	}
	if _, err := c.SetLimit(length, -1); err == nil {
		t.Error("a negative limit was taken")
	}
}

// SetDefensive turns defensive mode on: PRAGMA writable_schema=ON then
// does nothing.
func TestSetDefensive(t *testing.T) {
	c := open(t, ":memory:")
	if c.Defensive() {
		t.Fatal("defensive at first")
	}
	if err := c.SetDefensive(); err != nil {
		t.Fatal(err)
	}
	if !c.Defensive() {
		t.Fatal("not defensive")
	}
	if err := c.Exec("PRAGMA writable_schema=ON"); err != nil {
		t.Fatal(err)
	}
	if got := mustOne(t, c, "PRAGMA writable_schema"); got != "0" {
		t.Errorf("writable_schema %s", got)
	}
}

// PageSize and WALAutoCheckpoint read what the PRAGMAs read, the second
// also while the driver has the automatic checkpoints, and
// SetWALAutoCheckpoint sets what the PRAGMA sets.
func TestSettingsRead(t *testing.T) {
	c := open(t, filepath.Join(t.TempDir(), "x.db"))
	if err := c.Exec("PRAGMA page_size=8192; PRAGMA journal_mode=WAL; CREATE TABLE t(a)"); err != nil {
		t.Fatal(err)
	}
	if n := c.PageSize(); n != 8192 || mustOne(t, c, "PRAGMA page_size") != "8192" {
		t.Errorf("page size %d", n)
	}
	read := func() string {
		n, err := c.WALAutoCheckpoint()
		if err != nil {
			t.Fatal(err)
		}
		return strconv.Itoa(n)
	}
	if got, want := read(), mustOne(t, c, "PRAGMA wal_autocheckpoint"); got != want || got != "1000" {
		t.Errorf("wal_autocheckpoint %s, the PRAGMA %s", got, want)
	}
	if err := c.SetWALAutoCheckpoint(77); err != nil {
		t.Fatal(err)
	}
	if got, want := read(), mustOne(t, c, "PRAGMA wal_autocheckpoint"); got != want || got != "77" {
		t.Errorf("wal_autocheckpoint %s, the PRAGMA %s", got, want)
	}
	if n, ok := c.TakeAutoCheckpoint(); !ok || n != 77 {
		t.Fatalf("taken %d %v", n, ok)
	}
	if got, want := read(), mustOne(t, c, "PRAGMA wal_autocheckpoint"); got != want || got != "77" {
		t.Errorf("taken: wal_autocheckpoint %s, the PRAGMA %s", got, want)
	}
	if err := c.SetWALAutoCheckpoint(0); err != nil {
		t.Fatal(err)
	}
	if got, want := read(), mustOne(t, c, "PRAGMA wal_autocheckpoint"); got != want || got != "0" {
		t.Errorf("wal_autocheckpoint %s, the PRAGMA %s", got, want)
	}
}

// ResetSchema makes the connection read the schema again: a limit on what
// a schema holds, set after it was read, then holds.
func TestResetSchema(t *testing.T) {
	c := open(t, filepath.Join(t.TempDir(), "x.db"))
	if err := c.Exec("CREATE TABLE a(x); CREATE TABLE b(x); CREATE TABLE d(x)"); err != nil {
		t.Fatal(err)
	}
	const schema = 13
	if _, err := c.SetLimit(schema, 2); err != nil {
		t.Fatal(err)
	}
	// The schema was read before the limit.
	if got := mustOne(t, c, "SELECT count(*) FROM a"); got != "0" {
		t.Fatal(got)
	}
	if err := c.ResetSchema(); err != nil {
		t.Fatal(err)
	}
	if _, err := one(t, c, "SELECT count(*) FROM a"); err == nil {
		t.Error("a schema past the limit was read")
	}
}

// An error of the authorizer about a PRAGMA the guard then refuses is taken
// by the guard's error: a later error of the connection, a syntax error or
// a missing column, is not reported as it. So for Exec, Prepare and a Step
// that prepares again.
func TestAuthErrTakenByGuard(t *testing.T) {
	c := open(t, filepath.Join(t.TempDir(), "x.db"))
	if err := c.Exec("PRAGMA journal_mode=WAL; CREATE TABLE t(a)"); err != nil {
		t.Fatal(err)
	}
	boom := errors.New("rule engine down")
	failing := false
	if err := c.SetAuthorizer(func(op int, a, b, db, trigger string) (int, error) {
		if failing && op == actPragma && a == "wal_checkpoint" {
			return authOK, boom
		}
		return authOK, nil
	}); err != nil {
		t.Fatal(err)
	}
	s, _, err := c.Prepare("PRAGMA wal_checkpoint")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Finalize()
	failing = true
	c.SetGuard(true)
	defer c.SetGuard(false)
	later := func(what string) {
		t.Helper()
		for _, q := range []string{"SELEC 1", "SELECT nope FROM t"} {
			_, _, err := c.Prepare(q)
			if err == nil || errors.Is(err, boom) {
				t.Errorf("%s, then %s: %v", what, q, err)
			}
			if err := c.Exec(q); err == nil || errors.Is(err, boom) {
				t.Errorf("%s, then Exec %s: %v", what, q, err)
			}
		}
	}
	if err := c.Exec("PRAGMA wal_checkpoint"); !errors.Is(err, ErrGuarded) {
		t.Fatalf("Exec: %v", err)
	}
	later("Exec")
	if _, _, err := c.Prepare("PRAGMA wal_checkpoint"); !errors.Is(err, ErrGuarded) {
		t.Fatalf("Prepare: %v", err)
	}
	later("Prepare")
	if _, err := s.Step(); !errors.Is(err, ErrGuarded) {
		t.Fatalf("Step: %v", err)
	}
	later("Step")
}

// On a replicated database the guard's refusal wins over every answer of the
// program, IGNORE included: an IGNORE would skip the PRAGMA with no error,
// and the program would think the checkpoint ran.
func TestGuardWinsOverIgnore(t *testing.T) {
	c := open(t, filepath.Join(t.TempDir(), "x.db"))
	if err := c.Exec("PRAGMA journal_mode=WAL"); err != nil {
		t.Fatal(err)
	}
	if err := c.SetAuthorizer(func(op int, a, b, db, trigger string) (int, error) {
		if op == actPragma {
			return authIgnore, nil
		}
		return authOK, nil
	}); err != nil {
		t.Fatal(err)
	}
	c.SetGuard(true)
	defer c.SetGuard(false)
	if err := c.Exec("PRAGMA wal_checkpoint"); !errors.Is(err, ErrGuarded) {
		t.Errorf("PRAGMA wal_checkpoint ignored by the program: %v", err)
	}
	s, _, err := c.Prepare("PRAGMA wal_autocheckpoint=100")
	if s != nil {
		s.Finalize()
	}
	if !errors.Is(err, ErrGuarded) {
		t.Errorf("PRAGMA wal_autocheckpoint=100 ignored by the program: %v", err)
	}
}

// An error of the authorizer is the error of the call it was made in, and
// only of the error its denial makes. R*Tree prepares a DELETE of r_node as
// it connects a table with an auxiliary column and goes on when that fails
// (rtreeSqlInit): the call succeeds, and the authorizer's error must not
// be the error of a later call, nor of an error of another cause in the
// same call. So for Exec, Prepare and a Step that prepares again.
func TestAuthErrStaysInItsCall(t *testing.T) {
	const actDelete = 9
	p := filepath.Join(t.TempDir(), "x.db")
	c0 := open(t, p)
	if err := c0.Exec(`CREATE VIRTUAL TABLE r USING rtree(id, x0, x1, +aux);
		INSERT INTO r VALUES (1, 0, 1, 7); CREATE TABLE t(x, y)`); err != nil {
		t.Fatal(err)
	}
	boom, boom2 := errors.New("no deletes of r_node"), errors.New("rule engine down")
	var denyT bool
	rules := func(op int, a, b, db, trigger string) (int, error) {
		switch {
		case op == actDelete && a == "r_node":
			return authDeny, boom
		case denyT && op == actRead && a == "t" && b == "x":
			return authDeny, boom2
		case denyT && op == actRead && a == "t" && b == "y":
			return authDeny, nil
		}
		return authOK, nil
	}
	conn := func() *Conn {
		c := open(t, p)
		if err := c.SetAuthorizer(rules); err != nil {
			t.Fatal(err)
		}
		return c
	}
	notBoom := func(what string, err error, want error) {
		t.Helper()
		if err == nil {
			t.Errorf("%s: no error", what)
		} else if errors.Is(err, boom) || want == nil && errors.Is(err, boom2) || want != nil && !errors.Is(err, want) {
			t.Errorf("%s: %v", what, err)
		}
	}

	// A later call, by Exec and by Prepare.
	c := conn()
	if err := c.Exec("SELECT count(*) FROM r"); err != nil {
		t.Fatalf("R*Tree read: %v", err)
	}
	notBoom("Exec, then Exec of a missing table", c.Exec("SELECT * FROM no_such_table"), nil)
	c = conn()
	if err := c.Exec("SELECT count(*) FROM r"); err != nil {
		t.Fatal(err)
	}
	_, _, err := c.Prepare("SELECT * FROM no_such_table")
	notBoom("Exec, then Prepare of a missing table", err, nil)

	// A later call's own error of the authorizer.
	c = conn()
	if err := c.Exec("SELECT count(*) FROM r"); err != nil {
		t.Fatal(err)
	}
	denyT = true
	_, _, err = c.Prepare("SELECT x FROM t")
	notBoom("Exec, then Prepare its rules fail", err, boom2)
	denyT = false

	// An error of another cause in the same call.
	c = conn()
	_, _, err = c.Prepare("SELECT nope FROM r")
	notBoom("Prepare of a missing column of r", err, nil)

	// A Step: the first statement connects r once more as it is prepared
	// again, and the second is then refused, with SQLITE_AUTH, by no denial
	// of the program: by group commit, as a trigger made it private.
	if err := c0.Exec("CREATE TABLE u(v); CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO u VALUES (new.x); END"); err != nil {
		t.Fatal(err)
	}
	c = conn()
	s1, _, err := c.Prepare("SELECT count(*) FROM r")
	if err != nil {
		t.Fatal(err)
	}
	defer s1.Finalize()
	s2, _, err := c.Prepare("INSERT INTO t VALUES (1, 1)")
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Finalize()
	if err := c0.Exec("DROP TRIGGER tr; CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO u VALUES (changes()); END"); err != nil {
		t.Fatal(err)
	}
	if err := c.ResetSchema(); err != nil {
		t.Fatal(err)
	}
	c.SetMerging(true)
	if _, err := s1.Step(); err != nil {
		t.Fatalf("Step of the R*Tree read: %v", err)
	}
	_, err = s2.Step()
	if !c.SetMerging(false) {
		t.Fatalf("the INSERT was not refused: %v", err)
	}
	notBoom("Step, then a Step group commit refused", err, nil)
}

// Synchronous reads what PRAGMA synchronous reads without asking the
// authorizer, which denies or ignores every PRAGMA here, and the
// authorizer is asked again after it.
func TestSynchronousUnasked(t *testing.T) {
	c := open(t, filepath.Join(t.TempDir(), "x.db"))
	if err := c.Exec("PRAGMA synchronous=NORMAL"); err != nil {
		t.Fatal(err)
	}
	for _, answer := range []int{authDeny, authIgnore} {
		if err := c.SetAuthorizer(func(op int, a, b, db, trigger string) (int, error) {
			if op == 19 { // SQLITE_PRAGMA
				return answer, nil
			}
			return authOK, nil
		}); err != nil {
			t.Fatal(err)
		}
		if n, err := c.Synchronous(); err != nil || n != 1 {
			t.Fatalf("answer %d: synchronous %d, %v", answer, n, err)
		}
		if answer == authDeny {
			if s, _, err := c.Prepare("PRAGMA synchronous"); err == nil {
				s.Finalize()
				t.Fatal("the authorizer was not asked after Synchronous")
			}
		}
	}
	if err := c.SetAuthorizer(nil); err != nil {
		t.Fatal(err)
	}
	if err := c.Exec("PRAGMA synchronous=FULL"); err != nil {
		t.Fatal(err)
	}
	if n, err := c.Synchronous(); err != nil || n != 2 {
		t.Fatalf("synchronous %d, %v", n, err)
	}
}
