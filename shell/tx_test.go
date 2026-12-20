// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package shell

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/liustack/sqlite"
)

// A plain BEGIN typed in the shell begins as the driver's transactions do,
// with the write lock: a write of the program waits for it, and the write
// of the transaction after a read does not fail with "database is locked".
func TestBeginTakesTheWriteLock(t *testing.T) {
	var db *sql.DB
	// write writes on another connection of the pool, waiting at most a
	// little for the lock, and says whether it wrote.
	write := sqlite.WithFunction("write", 0, func([]driver.Value) (driver.Value, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		if _, err := db.ExecContext(ctx, "INSERT INTO t VALUES (100)"); err != nil {
			return int64(0), nil
		}
		return int64(1), nil
	})
	db = openDB(t, filepath.Join(t.TempDir(), "test.db"), write)
	if _, err := db.Exec("CREATE TABLE t(a)"); err != nil {
		t.Fatal(err)
	}
	for _, begin := range []string{"BEGIN", "begin deferred", "BEGIN TRANSACTION", "BEGIN /* x */ DEFERRED TRANSACTION tx"} {
		in := begin + ";\nSELECT count(*) FROM t;\nSELECT write();\nINSERT INTO t VALUES (1);\nCOMMIT;\n"
		out, errOut, err := runShell(t, db, nil, in)
		if err != nil || errOut != "" {
			t.Errorf("%s: Run %v %q", begin, err, errOut)
		}
		if lines := strings.Split(out, "\n"); len(lines) < 2 || lines[1] != "0" {
			t.Errorf("%s: the write of another connection did not wait for the transaction: %q", begin, out)
		}
	}
}

// A session that cannot write begins its transactions with BEGIN, which
// takes no lock.
func TestBeginReadOnly(t *testing.T) {
	db := openDB(t, filepath.Join(t.TempDir(), "test.db"))
	out, errOut, err := runShell(t, db, []string{"-readonly"}, "BEGIN;\nSELECT 1;\nCOMMIT;\n")
	if err != nil || errOut != "" || out != "1\n" {
		t.Errorf("Run %v, stdout %q, stderr %q", err, out, errOut)
	}
}

// A statement that failed and ended the transaction says so, a COMMIT that
// failed and left it open says so, and a session that ends with one open
// says it was rolled back.
func TestTransactionNotes(t *testing.T) {
	opt, begun := started()
	db := openDB(t, filepath.Join(t.TempDir(), "test.db"), opt)
	interrupt := make(chan struct{})
	interruptOnce(interrupt, begun)
	ctx := WithInterrupt(context.Background(), interrupt)
	in := `PRAGMA foreign_keys = ON;
CREATE TABLE u(a UNIQUE ON CONFLICT ROLLBACK);
CREATE TABLE p(id PRIMARY KEY);
CREATE TABLE c(p REFERENCES p DEFERRABLE INITIALLY DEFERRED);
BEGIN;
INSERT INTO u VALUES (1);
INSERT INTO u VALUES (1);
SELECT count(*) FROM u;
BEGIN;
INSERT INTO u VALUES (2);
INSERT INTO u SELECT started() + i FROM (WITH RECURSIVE r(i) AS (SELECT 10 UNION ALL SELECT i+1 FROM r) SELECT i FROM r);
SELECT count(*) FROM u;
BEGIN;
INSERT INTO u VALUES (3);
SELECT 'x' FROM nosuch;
INSERT INTO c VALUES (1);
COMMIT;
`
	out, errOut, err := runShellCtx(ctx, db, []string{"-interactive", "-list"}, in)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if strings.Count(out, "> 0\n") != 2 {
		t.Errorf("stdout %q", out)
	}
	want := `Error near line 7: UNIQUE constraint failed: u.a
Note: the transaction was rolled back.
Error near line 11: interrupted
Note: the transaction was rolled back.
Parse error near line 15: no such table: nosuch
Error near line 17: FOREIGN KEY constraint failed
Note: the transaction is still open.
Note: the open transaction was rolled back.
`
	if errOut != want {
		t.Errorf("stderr:\n%s\nwant:\n%s", errOut, want)
	}
}
