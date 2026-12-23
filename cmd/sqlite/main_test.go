// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package main

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/liustack/sqlite"
)

// mainEnv makes the test binary the command, for the tests on a terminal.
const mainEnv = "SQLITE_CMD_TEST_MAIN"

func TestMain(m *testing.M) {
	if os.Getenv(mainEnv) == "1" {
		main()
	}
	os.Exit(m.Run())
}

func runCmd(t *testing.T, stdin string, args ...string) (string, string, int) {
	t.Helper()
	var out, errOut bytes.Buffer
	code := run(args, strings.NewReader(stdin), &out, &errOut, false)
	return out.String(), errOut.String(), code
}

// The functions of every package of ext/ are there, also in a view and an
// index on an expression, which the command reads and writes.
func TestExtFunctions(t *testing.T) {
	file := filepath.Join(t.TempDir(), "test.db")
	in := `SELECT hex(md5('a')), crc32('a'), length(uuid()), unicode_upper('ä'), regexp_like('abc', 'b+');
SELECT group_concat(value) FROM generate_series(1, 5);
SELECT printf('%.4f', stddev(value)) FROM generate_series(1, 5);
SELECT vec_length(vec_f32('[1, 2, 3]'));
CREATE VIRTUAL TABLE temp.p USING csv(data='name,age
Ada,36', header=1);
SELECT name FROM p;
CREATE TABLE w(word TEXT);
CREATE INDEX wl ON w(unicode_lower(word));
CREATE VIEW v AS SELECT word FROM w WHERE regexp_like(word, '^[A-Z]');
INSERT INTO w VALUES ('Äpfel'), ('birne'), ('Kiwi');
UPDATE w SET word = 'Birne' WHERE unicode_lower(word) = 'birne';
SELECT word FROM v ORDER BY word;
SELECT word FROM w WHERE unicode_lower(word) = 'äpfel';
`
	out, errOut, code := runCmd(t, in, file)
	if code != 0 || errOut != "" {
		t.Fatalf("exit %d, stderr:\n%s", code, errOut)
	}
	want := "0CC175B9C0F1B6A831C399E269772661|3904355907|36|Ä|1\n1,2,3,4,5\n1.5811\n3\nAda\nBirne\nKiwi\nÄpfel\n"
	if out != want {
		t.Errorf("output:\n%s\nwant:\n%s", out, want)
	}
	// The index is the one the query takes.
	out, _, _ = runCmd(t, "", file, "EXPLAIN QUERY PLAN SELECT word FROM w WHERE unicode_lower(word) = 'kiwi'")
	if !strings.Contains(out, "USING INDEX wl") {
		t.Errorf("plan:\n%s", out)
	}
}

// The command has the search tables of the driver: those of multilingual1,
// and those of chinese1 with its dictionary. A table made with words of a
// program is the program's: the command says so, and still reads the rest.
func TestSearchTables(t *testing.T) {
	file := filepath.Join(t.TempDir(), "test.db")
	in := `CREATE VIRTUAL TABLE zh USING fts5(b, tokenize='chinese1');
CREATE VIRTUAL TABLE any USING fts5(b, tokenize='multilingual1');
INSERT INTO zh VALUES ('美国总统布什访问北京'), ('他宣布什么时候出发');
INSERT INTO any SELECT b FROM zh;
SELECT rowid FROM zh WHERE zh MATCH '布什';
SELECT group_concat(rowid) FROM any WHERE any MATCH '布什';
`
	out, errOut, code := runCmd(t, in, file)
	if code != 0 || errOut != "" || out != "1\n1,2\n" {
		t.Fatalf("exit %d, output:\n%s\nstderr:\n%s", code, out, errOut)
	}
	runCmd(t, "PRAGMA writable_schema = ON;\nUPDATE sqlite_schema SET sql = replace(sql, 'chinese1', 'chinese1 shop_8c1f2a3b9d0e') WHERE name = 'zh';\n", file)
	out, errOut, _ = runCmd(t, "SELECT count(*) FROM any;\nSELECT rowid FROM zh WHERE zh MATCH '布什';\n", file)
	if out != "2\n" || !strings.Contains(errOut, "does not have the set of words shop_8c1f2a3b9d0e") {
		t.Errorf("output:\n%s\nstderr:\n%s", out, errOut)
	}
}

// -readonly opens the file read-only: reads go, writes fail with SQLite's
// error.
func TestReadOnly(t *testing.T) {
	file := filepath.Join(t.TempDir(), "a b%#.db")
	if _, errOut, code := runCmd(t, "", file, "CREATE TABLE t(a)", "INSERT INTO t VALUES (1)"); code != 0 {
		t.Fatalf("exit %d: %s", code, errOut)
	}
	out, errOut, code := runCmd(t, "SELECT a FROM t;\nINSERT INTO t VALUES (2);\n", "-readonly", file)
	if out != "1\n" || code != 1 || !strings.Contains(errOut, "attempt to write a readonly database") {
		t.Errorf("exit %d, stdout %q, stderr %q", code, out, errOut)
	}
}

func TestParse(t *testing.T) {
	for _, c := range []struct {
		args []string
		file string
		rest []string
	}{
		{nil, ":memory:", nil},
		{[]string{"x.db"}, "x.db", nil},
		{[]string{"-json", "x.db", "SELECT 1", "-csv"}, "x.db", []string{"-json", "SELECT 1", "-csv"}},
		{[]string{"-cmd", "y.db", "x.db"}, "x.db", []string{"-cmd", "y.db"}},
		{[]string{"--separator", ",", "x.db"}, "x.db", []string{"--separator", ","}},
		{[]string{"--", "-x.db", "SELECT 1"}, "-x.db", []string{"--", "SELECT 1"}},
		{[]string{"x.db", "-cmd", "y.db", "-mmap", "1", "SELECT 1"}, "x.db", []string{"-cmd", "y.db", "-mmap", "1", "SELECT 1"}},
		{[]string{"x.db", "--", "-json"}, "x.db", []string{"--", "-json"}},
	} {
		file, rest, _, _ := parse(c.args)
		if file != c.file || !slices.Equal(rest, c.rest) {
			t.Errorf("parse(%q) = %q %q, want %q %q", c.args, file, rest, c.file, c.rest)
		}
	}
}

// An option the command does not have fails before anything is opened,
// and the value of one is not taken for the file name: no file is made.
func TestOptionsCheckedFirst(t *testing.T) {
	for _, args := range [][]string{
		{"-init", "setup.sql", "app.db"},
		{"-vfs", "unix-none", "app.db"},
		{"-mmap", "10", "app.db"},
		{"-pagecache", "1", "2", "app.db"},
		{"--lookaside", "1", "2", "app.db", "SELECT 1"},
		{"app.db", "-nosuch"},
	} {
		dir := t.TempDir()
		t.Chdir(dir)
		_, errOut, code := runCmd(t, "", args...)
		if code != 1 || !strings.Contains(errOut, "not supported here") && !strings.Contains(errOut, "unknown option") {
			t.Errorf("%q: exit %d, stderr %q", args, code, errOut)
		}
		if names, _ := os.ReadDir(dir); len(names) > 0 {
			t.Errorf("%q made %s", args, names[0].Name())
		}
	}
	if file, _, _, _ := parse([]string{"-pagecache", "1", "2", "x.db"}); file != "x.db" {
		t.Errorf("-pagecache 1 2 x.db: file %q", file)
	}
}

// The command keeps the journal mode of a database that exists, and a
// file it makes gets the driver's, WAL.
func TestJournalModeKept(t *testing.T) {
	dir := t.TempDir()
	old := filepath.Join(dir, "old db%.db")
	db, err := sqlite.Open("file:" + filepath.ToSlash(strings.ReplaceAll(old, "%", "%25")) + "?_pragma=journal_mode(delete)")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE TABLE t(a)"); err != nil {
		t.Fatal(err)
	}
	db.Close()
	for _, args := range [][]string{{old}, {"-readonly", old}, {old, "-readonly"}} {
		out, errOut, code := runCmd(t, "PRAGMA journal_mode;\nSELECT count(*) FROM t;\n", args...)
		if code != 0 || errOut != "" || out != "delete\n0\n" {
			t.Errorf("%q: exit %d, stdout %q, stderr %q", args, code, out, errOut)
		}
		if mode := headerMode(t, old); mode != 1 {
			t.Errorf("%q: the file is in mode %d of its header, want 1 (rollback journal)", args, mode)
		}
	}
	made := filepath.Join(dir, "new.db")
	out, errOut, code := runCmd(t, "CREATE TABLE t(a);\nPRAGMA journal_mode;\n", made)
	if code != 0 || errOut != "" || out != "wal\n" {
		t.Errorf("new file: exit %d, stdout %q, stderr %q", code, out, errOut)
	}
}

// headerMode is byte 18 of the header of the database file: 1 for a
// rollback journal, 2 for WAL.
func headerMode(t *testing.T, path string) byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil || len(b) < 100 {
		t.Fatalf("%s: %v, %d bytes", path, err, len(b))
	}
	return b[18]
}

// -version gives the version of SQLite as sqlite3 does, then the version of
// the command, which a bug report needs.
func TestVersion(t *testing.T) {
	for _, arg := range []string{"-version", "--version"} {
		out, errOut, code := runCmd(t, "", arg)
		if code != 0 || errOut != "" {
			t.Fatalf("%s: exit %d, stderr:\n%s", arg, code, errOut)
		}
		lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
		if len(lines) != 2 || !strings.HasPrefix(lines[0], "3.") || lines[1] != "liustack/sqlite "+version() {
			t.Fatalf("%s:\n%s", arg, out)
		}
	}
}
