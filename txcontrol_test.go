// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package sqlite

import (
	"context"
	"database/sql/driver"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/csqlite"
)

// txConn opens a connection of the driver on the file name with the query
// of a DSN, and makes it change itself (a PRAGMA that sets something) when
// changed is true.
func txConn(t *testing.T, name, query string, changed bool) *conn {
	t.Helper()
	dc, err := (&Driver{}).Open("file:" + filepath.ToSlash(name) + query)
	if err != nil {
		t.Fatal(err)
	}
	c := dc.(*conn)
	t.Cleanup(func() { c.Close() })
	if changed {
		mustExec(t, c, `PRAGMA cache_size = -4000`)
		if !c.c.ChangedItself() {
			t.Fatal("the PRAGMA did not change the connection")
		}
	}
	return c
}

// rawConn opens a connection to name that the driver does not see, as
// another program's.
func rawConn(t *testing.T, name string) *csqlite.Conn {
	t.Helper()
	o, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenCreate|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { o.Close() })
	return o
}

// A transaction of a connection that never changed itself begins and ends
// with statements the connection keeps: BEGIN, COMMIT and ROLLBACK are not
// prepared again on every call.
func TestTxControlKept(t *testing.T) {
	ctx := context.Background()
	for _, lock := range []string{"default", "deferred", "exclusive"} {
		query := ""
		if lock != "default" {
			query = "?_txlock=" + lock
		}
		t.Run(lock, func(t *testing.T) {
			c := txConn(t, filepath.Join(t.TempDir(), "k.db"), query, false)
			mustExec(t, c, `CREATE TABLE t(x)`)
			for _, end := range []string{"COMMIT", "ROLLBACK"} {
				for _, ro := range []bool{false, true} {
					tx, err := c.BeginTx(ctx, driver.TxOptions{ReadOnly: ro})
					if err != nil {
						t.Fatal(err)
					}
					if end == "COMMIT" {
						err = tx.Commit()
					} else {
						err = tx.Rollback()
					}
					if err != nil {
						t.Fatal(err)
					}
				}
			}
			for _, sql := range []string{c.begin, "BEGIN", "COMMIT", "ROLLBACK"} {
				if c.control[sql] == nil {
					t.Errorf("%s was not kept", sql)
				}
			}
		})
	}
}

// After an ATTACH a BEGIN IMMEDIATE takes the write lock of the attached
// file too. SQLite codes the databases of the connection into the statement
// as it prepares it, so one kept from before the ATTACH would leave the
// attached file to other writers: the connection changed itself, and
// prepares its BEGIN again, as it did before it kept any.
func TestTxBeginAfterAttach(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	c := txConn(t, filepath.Join(dir, "main.db"), "", false)
	mustExec(t, c, `CREATE TABLE t(x)`)
	// The BEGIN IMMEDIATE of the connection is kept before the ATTACH.
	for range 2 {
		tx, err := c.BeginTx(ctx, driver.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	if c.control["BEGIN IMMEDIATE"] == nil {
		t.Fatal("BEGIN IMMEDIATE was not kept")
	}
	aux := filepath.Join(dir, "aux.db")
	o := rawConn(t, aux)
	if err := o.Exec(`PRAGMA journal_mode=WAL; CREATE TABLE u(y)`); err != nil {
		t.Fatal(err)
	}
	mustExec(t, c, fmt.Sprintf(`ATTACH '%s' AS aux`, aux))
	tx, err := c.BeginTx(ctx, driver.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := o.BusyTimeout(0); err != nil {
		t.Fatal(err)
	}
	err = o.Exec(`INSERT INTO u VALUES (1)`)
	if code := errCode(err); code != BUSY {
		t.Errorf("a write to the attached file beside BEGIN IMMEDIATE: %v, want SQLITE_BUSY", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	// And so after a DETACH, and for DETACH and ATTACH again.
	mustExec(t, c, `DETACH aux`)
	mustExec(t, c, fmt.Sprintf(`ATTACH '%s' AS aux`, aux))
	tx, err = c.BeginTx(ctx, driver.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if code := errCode(o.Exec(`INSERT INTO u VALUES (2)`)); code != BUSY {
		t.Errorf("a write to the file attached again beside BEGIN IMMEDIATE: code %d, want SQLITE_BUSY", code)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := o.Exec(`INSERT INTO u VALUES (3)`); err != nil {
		t.Fatalf("a write once the transaction ended: %v", err)
	}
}

// errCode is the primary result code of err, 0 for none and -1 for an error
// that is not SQLite's.
func errCode(err error) int {
	if err == nil {
		return 0
	}
	e, ok := err.(*csqlite.Error)
	if !ok {
		return -1
	}
	return e.Code()
}

// A transaction gives the same errors and leaves the connection in the same
// state with BEGIN, COMMIT and ROLLBACK kept as with them prepared on every
// call: each case runs on a connection that keeps them, and on one that
// changed itself and prepares them each time.
func TestTxControlSameAsPrepared(t *testing.T) {
	ctx := context.Background()
	type outcome struct {
		steps []string
	}
	note := func(o *outcome, c *conn, what string, err error) {
		o.steps = append(o.steps, fmt.Sprintf("%s: err=%v autocommit=%v", what, err, c.c.AutoCommit()))
	}
	cases := []struct {
		name  string
		query string
		run   func(t *testing.T, c *conn, name string, o *outcome)
	}{
		{"commit and rollback", "", func(t *testing.T, c *conn, name string, o *outcome) {
			tx, err := c.BeginTx(ctx, driver.TxOptions{})
			note(o, c, "begin", err)
			_, err = c.ExecContext(ctx, `INSERT INTO t VALUES (1)`, nil)
			note(o, c, "insert", err)
			note(o, c, "commit", tx.Commit())
			tx, err = c.BeginTx(ctx, driver.TxOptions{})
			note(o, c, "begin", err)
			_, err = c.ExecContext(ctx, `INSERT INTO t VALUES (2)`, nil)
			note(o, c, "insert", err)
			note(o, c, "rollback", tx.Rollback())
			o.steps = append(o.steps, fmt.Sprint(queryOne(t, c, `SELECT group_concat(x) FROM t`)))
		}},
		{"begin in a savepoint", "", func(t *testing.T, c *conn, name string, o *outcome) {
			mustExec(t, c, `SAVEPOINT s`)
			_, err := c.BeginTx(ctx, driver.TxOptions{})
			note(o, c, "begin", err)
			mustExec(t, c, `RELEASE s`)
		}},
		{"deferred foreign key", "?_pragma=foreign_keys(1)", func(t *testing.T, c *conn, name string, o *outcome) {
			mustExec(t, c, `CREATE TABLE p(id INTEGER PRIMARY KEY); CREATE TABLE ch(pid REFERENCES p DEFERRABLE INITIALLY DEFERRED)`)
			tx, err := c.BeginTx(ctx, driver.TxOptions{})
			note(o, c, "begin", err)
			_, err = c.ExecContext(ctx, `INSERT INTO ch VALUES (5)`, nil)
			note(o, c, "insert", err)
			note(o, c, "commit", tx.Commit())
			o.steps = append(o.steps, fmt.Sprint(queryOne(t, c, `SELECT count(*) FROM ch`)))
		}},
		{"begin beside another program's write", "?_pragma=busy_timeout(50)", func(t *testing.T, c *conn, name string, o *outcome) {
			other := rawConn(t, name)
			if err := other.Exec(`BEGIN IMMEDIATE`); err != nil {
				t.Fatal(err)
			}
			_, err := c.BeginTx(ctx, driver.TxOptions{})
			note(o, c, "begin", err)
			if err := other.Exec(`COMMIT`); err != nil {
				t.Fatal(err)
			}
			tx, err := c.BeginTx(ctx, driver.TxOptions{})
			note(o, c, "begin again", err)
			note(o, c, "commit", tx.Commit())
		}},
		{"begin with its context done", "?_pragma=busy_timeout(5000)", func(t *testing.T, c *conn, name string, o *outcome) {
			other := rawConn(t, name)
			if err := other.Exec(`BEGIN IMMEDIATE`); err != nil {
				t.Fatal(err)
			}
			cctx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
			defer cancel()
			_, err := c.BeginTx(cctx, driver.TxOptions{})
			note(o, c, "begin", err)
			if err := other.Exec(`COMMIT`); err != nil {
				t.Fatal(err)
			}
		}},
		{"commit beside a reader in rollback journal mode", "?_pragma=journal_mode(delete)&_pragma=busy_timeout(50)", func(t *testing.T, c *conn, name string, o *outcome) {
			mustExec(t, c, `INSERT INTO t VALUES (1)`)
			other := rawConn(t, name)
			s, _, err := other.Prepare(`SELECT x FROM t`)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.Step(); err != nil { // holds SHARED until reset
				t.Fatal(err)
			}
			tx, err := c.BeginTx(ctx, driver.TxOptions{})
			note(o, c, "begin", err)
			_, err = c.ExecContext(ctx, `INSERT INTO t VALUES (2)`, nil)
			note(o, c, "insert", err)
			note(o, c, "commit", tx.Commit())
			o.steps = append(o.steps, fmt.Sprintf("bad=%v", c.bad))
			s.Finalize()
			o.steps = append(o.steps, fmt.Sprint(queryOne(t, c, `SELECT group_concat(x) FROM t`)))
		}},
		{"read-only", "", func(t *testing.T, c *conn, name string, o *outcome) {
			tx, err := c.BeginTx(ctx, driver.TxOptions{ReadOnly: true})
			note(o, c, "begin", err)
			_, err = c.ExecContext(ctx, `INSERT INTO t VALUES (1)`, nil)
			note(o, c, "insert", err)
			note(o, c, "commit", tx.Commit())
			on, err := c.c.QueryOnly()
			o.steps = append(o.steps, fmt.Sprintf("query_only=%v %v", on, err))
		}},
		{"exclusive", "?_txlock=exclusive&_pragma=journal_mode(delete)&_pragma=busy_timeout(50)", func(t *testing.T, c *conn, name string, o *outcome) {
			mustExec(t, c, `INSERT INTO t VALUES (1)`)
			other := rawConn(t, name)
			s, _, err := other.Prepare(`SELECT x FROM t`)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.Step(); err != nil {
				t.Fatal(err)
			}
			tx, err := c.BeginTx(ctx, driver.TxOptions{})
			note(o, c, "begin beside a reader", err)
			if err == nil {
				tx.Rollback()
			}
			s.Finalize()
			tx, err = c.BeginTx(ctx, driver.TxOptions{})
			note(o, c, "begin", err)
			if err == nil {
				note(o, c, "rollback", tx.Rollback())
			}
		}},
		{"deferred, then a write beside another program's", "?_txlock=deferred&_pragma=busy_timeout(50)", func(t *testing.T, c *conn, name string, o *outcome) {
			tx, err := c.BeginTx(ctx, driver.TxOptions{})
			note(o, c, "begin", err)
			o.steps = append(o.steps, fmt.Sprint(queryOne(t, c, `SELECT count(*) FROM t`)))
			other := rawConn(t, name)
			if err := other.Exec(`INSERT INTO t VALUES (7)`); err != nil {
				t.Fatal(err)
			}
			_, err = c.ExecContext(ctx, `INSERT INTO t VALUES (1)`, nil)
			note(o, c, "insert", err)
			note(o, c, "rollback", tx.Rollback())
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got [2]outcome
			for i, changed := range []bool{false, true} {
				name := filepath.Join(t.TempDir(), "x.db")
				c := txConn(t, name, tc.query, changed)
				mustExec(t, c, `CREATE TABLE t(x)`)
				tc.run(t, c, name, &got[i])
				if kept := c.control["COMMIT"] != nil || c.control["ROLLBACK"] != nil || c.control[c.begin] != nil; kept == changed {
					t.Errorf("changed %v: kept control statements %v", changed, kept)
				}
			}
			if fmt.Sprint(got[0].steps) != fmt.Sprint(got[1].steps) {
				t.Errorf("kept:\n%v\nprepared each time:\n%v", got[0].steps, got[1].steps)
			}
			t.Log(got[0].steps)
		})
	}
}
