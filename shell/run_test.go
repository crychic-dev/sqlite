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
	"syscall"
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
	if got := out.String(); strings.Contains(got, ">") || !strings.HasSuffix(got, "\n1\n2\nx\n\n") {
		t.Errorf("stdout %q", got)
	}
	if errOut.String() != "Error near line 5: not run: the input ended before the statement did\n" {
		t.Errorf("stderr %q", errOut.String())
	}
}

// terminal is a stdout that the shell takes for a terminal.
type terminal struct{ bytes.Buffer }

func (*terminal) isTerminal() bool { return true }

// The default output mode is qbox when stdout is a terminal, and list
// otherwise, whatever stdin is: a session typed on a terminal with its
// output in a file writes it as list (sqlite3 3.54.1 writes qbox then).
func TestDefaultModeFollowsStdout(t *testing.T) {
	db := openDB(t, filepath.Join(t.TempDir(), "test.db"))
	out, _, err := runShell(t, db, []string{"-interactive"}, "SELECT 1;\n")
	if err != nil || !strings.Contains(out, "sqlite> 1\n") {
		t.Errorf("an interactive session into a file: %v %q, want list", err, out)
	}
	var tty terminal
	if err := Run(context.Background(), db, nil, strings.NewReader("SELECT 1;\n"), &tty, io.Discard); err != nil || !strings.Contains(tty.String(), "╭") {
		t.Errorf("input from a file onto a terminal: %v %q, want qbox", err, tty.String())
	}
	tty.Reset()
	if err := Run(context.Background(), db, []string{"-batch"}, strings.NewReader("SELECT 1;\n"), &tty, io.Discard); err != nil || tty.String() != "1\n" {
		t.Errorf("-batch onto a terminal: %v %q, want list", err, tty.String())
	}
}

// fullWriter is a stdout on a disk that is full.
type fullWriter struct{}

func (fullWriter) Write([]byte) (int, error) { return 0, syscall.ENOSPC }

// What cannot be written to stdout is an error, and the exit status says
// so, interactive or not.
func TestStdoutFull(t *testing.T) {
	db := openDB(t, filepath.Join(t.TempDir(), "test.db"))
	for _, args := range [][]string{nil, {"-interactive"}, {"-cmd", "SELECT 2"}} {
		var errOut bytes.Buffer
		err := Run(context.Background(), db, args, strings.NewReader("SELECT 1;\nSELECT 3;\n"), fullWriter{}, &errOut)
		if exitText(err) != "exit 1" {
			t.Errorf("%q: Run %v, want exit 1", args, err)
		}
		if errOut.String() != "Error: cannot write to stdout: no space left on device\n" {
			t.Errorf("%q: stderr %q", args, errOut.String())
		}
	}
	var errOut bytes.Buffer
	if err := Run(context.Background(), db, []string{"-help"}, strings.NewReader(""), fullWriter{}, &errOut); exitText(err) != "exit 1" {
		t.Errorf("-help: Run %v, want exit 1", err)
	}
}

// csv and tabs write empty text as "", so that it is not read back as NULL,
// as the sqlite3 shell does.
func TestCSVEmptyText(t *testing.T) {
	db := openDB(t, filepath.Join(t.TempDir(), "test.db"))
	for mode, want := range map[string]string{"-csv": "\"\",,a\r\n", "-tabs": "\"\"\t\ta\n"} {
		out, errOut, err := runShell(t, db, []string{mode}, "SELECT '', NULL, 'a';\n")
		if err != nil || errOut != "" || out != want {
			t.Errorf("%s: %v %q, stdout %q, want %q", mode, err, errOut, out, want)
		}
	}
}

// SQL text has no NUL character: SQLite reads up to it. A statement or a
// command with one does not run, and what follows it does.
func TestNUL(t *testing.T) {
	for _, c := range []struct{ name, in, err string }{
		{"in a statement", "DELETE FROM t \x00 WHERE a = 1;\n",
			"Error near line 1: not run: line 1 has a NUL character, which SQL cannot hold\n"},
		{"on a line of its own", "DELETE FROM t\n\x00\nWHERE a = '\n;\nDELETE FROM t;\n';\n",
			"Error near line 1: not run: line 2 has a NUL character, which SQL cannot hold\n"},
		{"in text", "DELETE FROM t; SELECT 'a\x00';\n",
			"Error near line 1: not run: line 1 has a NUL character, which SQL cannot hold\n"},
		{"in a command", ".print shown\x00\n",
			"Error near line 1: not run: line 1 has a NUL character, which SQL cannot hold\n"},
		{"in a comment", "-- \x00\n", ""},
	} {
		for _, args := range [][]string{nil, {"-interactive"}} {
			db := openDB(t, filepath.Join(t.TempDir(), "test.db"))
			fill(t, db, 3)
			out, errOut, _ := runShell(t, db, args, c.in+"SELECT 'rows', count(*) FROM t;\n")
			if errOut != c.err || !strings.Contains(out, "rows|3") || strings.Contains(out, "shown") {
				t.Errorf("%s, args %q: stdout %q, stderr %q", c.name, args, out, errOut)
			}
		}
	}
	// At the end of the input, with no end of the statement.
	db := openDB(t, filepath.Join(t.TempDir(), "test.db"))
	fill(t, db, 3)
	runShell(t, db, nil, "DELETE FROM t \x00 WHERE a = 1")
	var n int
	if err := db.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil || n != 3 {
		t.Errorf("%d rows left, %v", n, err)
	}
}

// SQL and commands given as arguments are refused with a NUL too, and end the
// session as an argument with an error does.
func TestNULArgument(t *testing.T) {
	for _, c := range []struct {
		args []string
		err  string
	}{
		{[]string{"DELETE FROM t\x00 WHERE a = 1;"}, "2nd"},
		{[]string{"SELECT 1", "DELETE FROM t \x00"}, "3rd"},
		{[]string{"-cmd", "DELETE FROM t\x00 WHERE a = 1", "-bail"}, "3rd"},
		{[]string{"-cmd", ".print shown\x00", "-bail"}, "3rd"},
	} {
		db := openDB(t, filepath.Join(t.TempDir(), "test.db"))
		fill(t, db, 3)
		out, errOut, err := runShell(t, db, c.args, "")
		var n int
		if err := db.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil || n != 3 {
			t.Errorf("args %q: %d rows left, %v", c.args, n, err)
		}
		want := "Error in " + c.err + " command line argument: not run: it has a NUL character, which SQL cannot hold\n"
		if errOut != want || exitText(err) != "exit 1" || strings.Contains(out, "shown") {
			t.Errorf("args %q: Run %v, stdout %q, stderr %q, want %q", c.args, err, out, errOut, want)
		}
	}
}

// At the end of an interactive session, Ctrl-D, a statement with no end does
// not run. sqlite3 runs it. From a file it runs, as in sqlite3.
func TestHalfStatement(t *testing.T) {
	for _, c := range []struct {
		args []string
		rows int
		err  string
	}{
		{[]string{"-interactive"}, 3, "Error near line 2: not run: the input ended before the statement did\n"},
		{nil, 0, ""},
	} {
		db := openDB(t, filepath.Join(t.TempDir(), "test.db"))
		fill(t, db, 3)
		_, errOut, err := runShell(t, db, c.args, "SELECT 1;\nDELETE\nFROM t\n")
		var n int
		if err := db.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil || n != c.rows {
			t.Errorf("args %q: %d rows left, want %d: %v", c.args, n, c.rows, err)
		}
		if errOut != c.err || err != nil {
			t.Errorf("args %q: Run %v, stderr %q", c.args, err, errOut)
		}
	}
}

// failingReader gives its text and then an error, as a file on a disk that
// fails does.
type failingReader struct{ text string }

func (r *failingReader) Read(p []byte) (int, error) {
	if r.text == "" {
		return 0, errors.New("the disk failed")
	}
	n := copy(p, r.text)
	r.text = r.text[n:]
	return n, nil
}

// The start of a statement does not run when the rest of it could not be
// read.
func TestReadError(t *testing.T) {
	for _, in := range []string{"SELECT 1;\nDELETE FROM t\n", "SELECT 1;\nDELETE FROM t", "SELECT 1;\nDELETE FROM t; -- to"} {
		for _, args := range [][]string{nil, {"-interactive"}} {
			db := openDB(t, filepath.Join(t.TempDir(), "test.db"))
			fill(t, db, 3)
			var out, errOut bytes.Buffer
			Run(context.Background(), db, args, &failingReader{in}, &out, &errOut)
			if want := "Error: reading <stdin>: the disk failed\n"; errOut.String() != want {
				t.Errorf("%q: stderr %q, want %q", in, errOut.String(), want)
			}
			var n int
			if err := db.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil || n != 3 || !strings.Contains(out.String(), "1\n") {
				t.Errorf("%q: %d rows left, %v, stdout %q", in, n, err, out.String())
			}
		}
	}
}
