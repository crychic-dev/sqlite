// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package shell

import (
	"bytes"
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/liustack/sqlite"
)

// The connection of a session is closed at the end, not given back to the
// pool: what the session changed on it (a temp table, a PRAGMA) stays out
// of the program's other calls.
func TestRunClosesItsConnection(t *testing.T) {
	db := openDB(t, filepath.Join(t.TempDir(), "test.db"))
	db.SetMaxOpenConns(1)
	if _, errOut, err := runShell(t, db, nil, "CREATE TEMP TABLE tt(a);\nPRAGMA query_only = 1;\n"); err != nil || errOut != "" {
		t.Fatalf("Run: %v %q", err, errOut)
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM sqlite_temp_schema").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Errorf("the temp table of the session is on a connection of the pool")
	}
	if _, err := db.Exec("CREATE TABLE x(a)"); err != nil {
		t.Errorf("query_only of the session is on a connection of the pool: %v", err)
	}
}

// An interrupt ends the statement that runs, not the session.
func TestInterrupt(t *testing.T) {
	db := openDB(t, filepath.Join(t.TempDir(), "test.db"))
	interrupt := make(chan struct{})
	go func() { interrupt <- struct{}{} }()
	ctx := WithInterrupt(context.Background(), interrupt)
	endless := "WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM r) SELECT count(*) FROM r;\n"
	out, errOut, err := runShellCtx(ctx, db, []string{"-interactive"}, endless+"SELECT 'after';\n")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !strings.Contains(errOut, "Error near line 1: interrupted\n") {
		t.Errorf("stderr %q, want the interrupt", errOut)
	}
	if !strings.Contains(out, "after") {
		t.Errorf("the session ended at the interrupt: %q", out)
	}
}

// A function of the program is there in the shell, in a statement, a view
// and an index on an expression, which it reads and writes.
func TestProgramFunction(t *testing.T) {
	double := sqlite.WithFunction("double", 1, func(args []driver.Value) (driver.Value, error) {
		n, _ := args[0].(int64)
		return 2 * n, nil
	}, sqlite.Deterministic, sqlite.Innocuous)
	db := openDB(t, filepath.Join(t.TempDir(), "test.db"), double)
	in := `CREATE TABLE t(a INTEGER);
CREATE INDEX td ON t(double(a));
CREATE VIEW v AS SELECT a, double(a) AS d FROM t;
INSERT INTO t VALUES (1), (2), (3);
UPDATE t SET a = 10 WHERE double(a) = 4;
SELECT * FROM v ORDER BY a;
SELECT a FROM t WHERE double(a) = 20;
EXPLAIN QUERY PLAN SELECT a FROM t WHERE double(a) = 20;
`
	out, errOut, err := runShell(t, db, nil, in)
	if err != nil || errOut != "" {
		t.Fatalf("Run: %v %q", err, errOut)
	}
	want := "1|2\n3|6\n10|20\n10\nQUERY PLAN\n`--SEARCH t USING INDEX td (<expr>=?)\n"
	if out != want {
		t.Errorf("output %q, want %q", out, want)
	}
}

// lines is a line editor of tests: it gives its lines one a call and keeps
// the prompts it was given.
type lines struct {
	lines   []string
	prompts []string
}

func (l *lines) Read([]byte) (int, error) { return 0, errors.New("read of a line editor") }

func (l *lines) ReadLine(prompt string) (string, error) {
	l.prompts = append(l.prompts, prompt)
	if len(l.lines) == 0 {
		return "", io.EOF
	}
	line := l.lines[0]
	l.lines = l.lines[1:]
	return line, nil
}

// An interactive session gives the prompts to a line editor, which shows
// them, in place of writing them.
func TestLineReader(t *testing.T) {
	db := openDB(t, filepath.Join(t.TempDir(), "test.db"))
	in := &lines{lines: []string{"SELECT 1;", "SELECT", "2;", ".print x", "SELECT 3; SELECT"}}
	var out, errOut bytes.Buffer
	if err := Run(context.Background(), db, []string{"-interactive", "-list"}, in, &out, &errOut); err != nil {
		t.Fatal(err)
	}
	want := []string{"sqlite> ", "sqlite> ", "   ...> ", "sqlite> ", "sqlite> ", "   ...> "}
	if !slices.Equal(in.prompts, want) {
		t.Errorf("prompts %q, want %q", in.prompts, want)
	}
	if got := out.String(); strings.Contains(got, ">") || !strings.HasSuffix(got, "\n1\n2\nx\n\n3\n") {
		t.Errorf("stdout %q", got)
	}
	if errOut.String() != "Parse error near line 5: incomplete input\n" {
		t.Errorf("stderr %q", errOut.String())
	}
}
