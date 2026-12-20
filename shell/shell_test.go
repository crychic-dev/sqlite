// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package shell

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	flagpkg "flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/liustack/sqlite"
)

// -update writes the golden files from what the shell gives now. Each was
// held against the sqlite3 shell 3.54.1 when written: where this shell
// differs, the case says so.
var update = flagpkg.Bool("update", false, "write the golden files of testdata from the output")

// setup is the table of the cases, as they make it.
const setup = `CREATE TABLE t(a INTEGER, b TEXT, c REAL, d BLOB, e);
INSERT INTO t VALUES (1, 'hello', 1.5, x'00ff', NULL), (22, 'wide 世界', -2.0, NULL, 'x"y'), (333, 'a,b', 1e100, x'', 'it''s');
`

// values are what each output mode writes in its case.
const values = `SELECT * FROM t;
.headers on
SELECT a, e AS 'x y' FROM t WHERE a < 100;
SELECT 'a'||char(10)||'b' AS m, 'tab'||char(9)||'x' AS t, char(27) AS z, 12 AS n, 9e999 AS i, 1.0/3 AS th;
SELECT 1 AS a WHERE 0;
.headers off
SELECT 1 AS a, 'x' AS b;
SELECT 1 AS a WHERE 0;
`

// A golden case runs the shell with args and stdin on a database of its
// own, and its output must be testdata/<name>.golden.
type golden struct {
	name  string
	args  []string
	stdin string
	files []string // files the case writes in DIR, shown after the output
	tty   bool     // stdout is a terminal
}

var goldens = []golden{
	// Every output mode, and the default of an interactive session.
	{name: "mode-box", stdin: setup + ".mode box\n" + values},
	{name: "mode-column", stdin: setup + ".mode column\n" + values},
	{name: "mode-count", stdin: setup + ".mode count\n" + values + "CREATE TABLE x(a);\n"},
	{name: "mode-csv", stdin: setup + ".mode csv\n" + values},
	{name: "mode-insert", stdin: setup + ".mode insert\n" + values + ".mode insert \"my table\"\nSELECT 1 AS \"select\", 2 AS ok;\n"},
	{name: "mode-json", stdin: setup + ".mode json\n" + values},
	{name: "mode-line", stdin: setup + ".mode line\n" + values},
	{name: "mode-list", stdin: setup + ".mode list\n" + values},
	{name: "mode-markdown", stdin: setup + ".mode markdown\n" + values},
	{name: "mode-off", stdin: setup + ".mode off\n" + values},
	{name: "mode-qbox", stdin: setup + ".mode qbox\n" + values},
	{name: "mode-quote", stdin: setup + ".mode quote\n" + values},
	{name: "mode-table", stdin: setup + ".mode table\n" + values},
	{name: "mode-tabs", stdin: setup + ".mode tabs\n" + values},
	{name: "mode-default-batch", stdin: setup + values + ".mode\n"},
	// The sqlite3 shell's prompt differs: it names the database.
	{name: "mode-default-interactive", args: []string{"-interactive"}, tty: true, stdin: setup + values +
		"SELECT 'hello' AS a, '12' AS b, ' x' AS c, '' AS d, NULL AS e, 'NULL' AS n, x'01' AS g, 'it''s' AS i, 'a very long column name that goes on' AS p;\n" +
		"SELECT 'l1'||char(10)||'l2'||char(10)||'l3'||char(10)||'l4'||char(10)||'l5'||char(10)||'l6' AS many, 1 AS n;\n" +
		"SELECT printf('%.310c', 'x') AS wide;\n.mode\n.mode list\nSELECT printf('%.310c', 'y');\n"},
	{name: "mode-multiline", stdin: "SELECT 'a'||char(10)||'b' AS x UNION ALL SELECT 'c';\n.mode table\nSELECT 'a'||char(10)||'b' AS x UNION ALL SELECT 'c';\n" +
		".mode column\nSELECT 'a'||char(10)||'b' AS x UNION ALL SELECT 'c';\n.mode markdown\nSELECT 'a'||char(10)||'b' AS x UNION ALL SELECT 'c';\n" +
		".mode box\nSELECT 'a'||char(10)||'b' AS x UNION ALL SELECT 'c';\n.headers off\nSELECT 'a'||char(10)||'b' AS x UNION ALL SELECT 'c';\n"},
	{name: "mode-errors", stdin: ".mode nosuch\n.mode\n.mode list x y\n"},
	{name: "reals", stdin: ".mode list\nSELECT 0.1+0.2, 1e-5, 1e15, 1e16, 1e17, 123456789012345678.0, -9e999, 2.5e-300, 100.0, -0.0, 49.47;\n.mode json\nSELECT 0.1+0.2 AS a, 1e15 AS b, 1e21 AS c, 100.0 AS d, 9e999 AS e;\n"},

	// Dot commands.
	{name: "dot-bail", stdin: ".bail on\nSELECT 1;\nSELECT x;\nSELECT 2;\n"},
	{name: "dot-bail-off", stdin: ".bail off\nSELECT 1;\nSELECT x;\nSELECT 2;\n.bail\n"},
	{name: "dot-changes", stdin: "CREATE TABLE x(a);\n.changes on\nINSERT INTO x VALUES (1), (2);\nSELECT 1; SELECT 2;\nUPDATE x SET a = 3;\n.changes off\nDELETE FROM x;\n"},
	{name: "dot-databases", stdin: "ATTACH ':memory:' AS aux;\n.databases\n"},
	{name: "dot-dump", stdin: setup + "CREATE TABLE \"order\"(x INTEGER PRIMARY KEY AUTOINCREMENT, \"y z\");\nINSERT INTO \"order\"(\"y z\") VALUES ('a'), ('b');\nDELETE FROM \"order\" WHERE x = 1;\n" +
		"CREATE INDEX ta ON t(a);\nCREATE VIEW v AS SELECT a FROM t -- a view\n;\nCREATE TRIGGER r AFTER INSERT ON t BEGIN SELECT 1; END;\nCREATE VIRTUAL TABLE f USING fts5(body);\nINSERT INTO f VALUES ('hi');\nANALYZE;\n" +
		".dump\n.dump t\n.dump --data-only o%\n.dump --nosys --preserve-rowids order\n.dump --nosuch\nSELECT 0.1 + 0.2;\n"},
	{name: "dot-echo", stdin: ".echo on\nSELECT 1;\n-- a comment\n.print hi\nSELECT\n  2;\n.echo off\nSELECT 3;\n"},
	{name: "dot-exit", stdin: "SELECT 1;\n.exit 3\nSELECT 2;\n"},
	{name: "dot-exit-zero", stdin: "SELECT x;\n.exit\nSELECT 2;\n"},
	{name: "dot-headers", stdin: "SELECT 1 AS a;\n.headers on\nSELECT 1 AS a;\n.mode box\nSELECT 1 AS a WHERE 0;\n.headers always\n.mode list\nSELECT 1 AS a WHERE 0;\n.headers maybe\nSELECT 1 AS a;\n.headers\n"},
	{name: "dot-help", stdin: ".help\n.help ta\n.help nosuch\n"},
	{name: "dot-indexes", stdin: setup + "CREATE INDEX ta ON t(a);\nCREATE INDEX tb ON t(b);\nCREATE TABLE u(x PRIMARY KEY);\n.indexes\n.indices tb\n.indexes nosuch\n"},
	{name: "dot-nullvalue", stdin: setup + ".nullvalue (null)\nSELECT e FROM t;\n.mode box\nSELECT e FROM t;\n.nullvalue\n"},
	{name: "dot-once", stdin: ".once DIR/once.txt\nSELECT 1;\nSELECT 2;\n.once\n", files: []string{"once.txt"}},
	// .once ends after the next command of any kind, as in sqlite3.
	{name: "dot-once-dot", stdin: "CREATE TABLE t(a);\n.once DIR/a.txt\n.print one\n.print two\n.once DIR/b.txt\n.dump\nSELECT 'three';\n", files: []string{"a.txt", "b.txt"}},
	{name: "dot-output", stdin: ".output DIR/out.txt\nSELECT 1;\n.print printed\nSELECT 2;\n.output\nSELECT 3;\n.output stdout\n.output |cat\n", files: []string{"out.txt"}},
	{name: "dot-print", stdin: ".print a b 'c d' \"e\\tf\"\n.print\n"},
	{name: "dot-quit", stdin: "SELECT 1;\n.quit\nSELECT 2;\n"},
	{name: "dot-read", stdin: ".read DIR/script.sql\nSELECT 'after';\n.read DIR/no\\such.sql\n.read\n"},
	{name: "dot-schema", stdin: setup + "CREATE INDEX ta ON t(a);\nCREATE VIEW v AS SELECT a, b AS \"b b\" FROM t;\nCREATE TEMP TABLE tt(z);\n" +
		"CREATE TRIGGER r AFTER INSERT ON t BEGIN SELECT 1; END;\n.schema\n.schema t\n.schema tt\n.schema v*\n.schema --nosys\n.schema --indent\n"},
	{name: "dot-separator", stdin: setup + ".separator ,\nSELECT a, b FROM t;\n.separator \" : \" \"\\n--\\n\"\nSELECT a, b FROM t;\n.separator\n"},
	{name: "dot-show", stdin: ".show\n.mode csv\n.headers on\n.nullvalue x\n.echo on\n.show\n"},
	{name: "dot-tables", stdin: setup + "CREATE TABLE u(x);\nCREATE VIEW v AS SELECT 1;\nCREATE TEMP TABLE tt(z);\nATTACH ':memory:' AS aux;\nCREATE TABLE aux.w(x);\n.tables\n.tables t%\n.tables nosuch\n"},
	{name: "dot-tables-many", stdin: "WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM r WHERE i < 30) SELECT count(*) FROM (SELECT 1 FROM r);\n" +
		"CREATE TABLE a1(x); CREATE TABLE a2(x); CREATE TABLE a3(x); CREATE TABLE a4(x); CREATE TABLE a5(x); CREATE TABLE a6(x); CREATE TABLE a7(x); CREATE TABLE a8(x);\n" +
		"CREATE TABLE a_table_with_a_longer_name(x); CREATE TABLE b1(x); CREATE TABLE b2(x); CREATE TABLE b3(x); CREATE TABLE b4(x);\n.tables\n"},
	{name: "dot-timeout", stdin: ".timeout 1234\nPRAGMA busy_timeout;\n.timeout\n.timeout x\n"},
	{name: "dot-timer", stdin: ".timer on\nSELECT 1; SELECT 2;\n.timer off\nSELECT 3;\n.timer once\nSELECT 4;\nSELECT 5;\n"},
	{name: "dot-unknown", stdin: ".nosuch\n.dump\n.recover\n.tab\n.h on\nSELECT 1 AS a;\n"},

	// Options.
	{name: "opt-bail", args: []string{"-bail"}, stdin: "SELECT 1;\nSELECT x;\nSELECT 2;\n"},
	{name: "opt-cmd", args: []string{"-cmd", ".mode csv", "-cmd", "SELECT 0"}, stdin: "SELECT 1, 'a b';\n"},
	{name: "opt-echo", args: []string{"-echo"}, stdin: "SELECT 1;\n"},
	{name: "opt-header", args: []string{"-header", "-csv"}, stdin: "SELECT 1 AS a;\nSELECT 1 AS b WHERE 0;\n"},
	{name: "opt-noheader", args: []string{"-box", "-noheader"}, stdin: "SELECT 1 AS a;\n"},
	{name: "opt-modes", args: []string{"-json", "SELECT 1 AS a", ".mode", "-line"}},
	{name: "opt-separator", args: []string{"-separator", "\\t", "-nullvalue", "-", "SELECT 1, NULL"}},
	{name: "opt-sql", args: []string{"SELECT 1", "SELECT x", "SELECT 2"}},
	{name: "opt-sql-dot", args: []string{".mode csv", "SELECT 1, 'a b'"}},
	{name: "opt-batch", args: []string{"-interactive", "-batch"}, stdin: "SELECT 1;\n"},
	{name: "opt-unknown", args: []string{"-nosuch"}},
	{name: "opt-unsupported", args: []string{"-init", "x.sql"}},
	{name: "opt-missing", args: []string{"-cmd"}},
	{name: "opt-help", args: []string{"-help"}},

	// Input.
	{name: "input-statements", stdin: "CREATE TABLE x(a);\nINSERT INTO x\nVALUES (1),\n(2);\nSELECT * FROM x; SELECT y; SELECT 2;\n-- a comment\n\n# not a comment here\n" +
		"SELECT 3 /* c\n; */ ;\nCREATE TRIGGER r AFTER INSERT ON x BEGIN\n  INSERT INTO x VALUES (99);\n  SELECT 1;\nEND;\nINSERT INTO x VALUES (5);\nSELECT count(*) FROM x;\n" +
		"SELECT 1; /* open\n*/ SELECT 4;\n   ;;\nSELECT 5 -- no end"},
	{name: "input-transaction", stdin: "CREATE TABLE x(a);\nCREATE TEMP TABLE tt(b);\nBEGIN;\nINSERT INTO x VALUES (1);\nINSERT INTO tt VALUES (2);\nSELECT * FROM x, tt;\nROLLBACK;\n" +
		"SELECT count(*) FROM x;\nSELECT count(*) FROM tt;\nBEGIN IMMEDIATE;\nINSERT INTO x VALUES (3);\nCOMMIT;\nSELECT * FROM x;\nSAVEPOINT s;\nINSERT INTO x VALUES (4);\nRELEASE s;\nSELECT count(*) FROM x;\n"},
	{name: "input-rows", stdin: "CREATE TABLE x(a INTEGER PRIMARY KEY, b);\nINSERT INTO x(b) VALUES ('p'), ('q') RETURNING a, b;\nPRAGMA table_info(x);\nPRAGMA user_version = 7;\nPRAGMA user_version;\nEXPLAIN QUERY PLAN SELECT * FROM x WHERE a = 1;\n"},
	{name: "input-errors", stdin: "SELECT * FROM nosuch;\nCREATE TABLE x(a UNIQUE);\nINSERT INTO x VALUES (1);\nINSERT INTO x VALUES (1);\nSELECT abs(-9223372036854775808);\nSELECT 'still here';\n"},
	{name: "input-explain", stdin: "CREATE TABLE x(a INTEGER PRIMARY KEY, b);\nCREATE INDEX xb ON x(b);\nCREATE TABLE y(c);\n" +
		"EXPLAIN QUERY PLAN SELECT * FROM x WHERE b IN (SELECT c FROM y) ORDER BY a;\n" +
		"/* c */ explain query plan SELECT * FROM x, y WHERE x.b = y.c UNION SELECT 1, 2, 3;\n.mode box\nEXPLAIN QUERY PLAN SELECT * FROM x WHERE a = 1;\n" +
		"EXPLAIN SELECT b FROM x WHERE b > 2;\n.mode list\nEXPLAIN INSERT INTO y SELECT b FROM x;\nSELECT 1 AS addr, 2 AS opcode;\n"},
	{name: "input-time", stdin: "CREATE TABLE e(a DATETIME, b TIMESTAMP, c DATE);\nINSERT INTO e VALUES ('2024-01-02 03:04', 1700000000, '2024-01-02');\nSELECT * FROM e;\n"},
	{name: "input-readonly", args: []string{"-readonly"}, stdin: "SELECT 1;\nCREATE TABLE x(a);\n"},
}

func TestGolden(t *testing.T) {
	for _, g := range goldens {
		t.Run(g.name, func(t *testing.T) {
			dir := t.TempDir()
			script := "SELECT 'from the script';\n.print printed\nSELECT x;\n"
			if err := os.WriteFile(filepath.Join(dir, "script.sql"), []byte(script), 0o644); err != nil {
				t.Fatal(err)
			}
			db := openDB(t, filepath.Join(dir, "test.db"))
			in := strings.ReplaceAll(g.stdin, "DIR", dir)
			args := make([]string, len(g.args))
			for i, a := range g.args {
				args[i] = strings.ReplaceAll(a, "DIR", dir)
			}
			var stdout interface {
				io.Writer
				String() string
			} = new(bytes.Buffer)
			if g.tty {
				stdout = new(terminal)
			}
			var stderr bytes.Buffer
			err := Run(context.Background(), db, args, strings.NewReader(in), stdout, &stderr)
			out, errOut := stdout.String(), stderr.String()
			got := out + "--- stderr\n" + errOut + "--- " + exitText(err) + "\n"
			for _, f := range g.files {
				b, err := os.ReadFile(filepath.Join(dir, f))
				if err != nil {
					t.Fatal(err)
				}
				got += "--- " + f + "\n" + string(b)
			}
			got = normalize(got, dir)
			path := filepath.Join("testdata", g.name+".golden")
			if *update {
				if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
					t.Fatal(err)
				}
				return
			}
			want, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("%v (go test -run TestGolden -update writes it)", err)
			}
			if got != string(want) {
				t.Errorf("output of %s:\n%s\nwant (%s):\n%s", g.name, got, path, want)
			}
		})
	}
}

// normalize takes out what changes from run to run: the folder of the
// case, the times of .timer.
func normalize(s, dir string) string {
	if real, err := filepath.EvalSymlinks(dir); err == nil {
		s = strings.ReplaceAll(s, real, "DIR")
	}
	s = strings.ReplaceAll(s, dir, "DIR")
	s = strings.ReplaceAll(s, "DIR"+string(filepath.Separator), "DIR/")
	return regexp.MustCompile(`Run Time: real [0-9.]+`).ReplaceAllString(s, "Run Time: real T")
}

func exitText(err error) string {
	var e *ExitError
	switch {
	case err == nil:
		return "exit 0"
	case errors.As(err, &e):
		return fmt.Sprintf("exit %d", e.Code)
	}
	return "error " + err.Error()
}

func openDB(t *testing.T, path string, opts ...sqlite.Option) *sql.DB {
	t.Helper()
	db, err := sqlite.Open(path, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func runShell(t *testing.T, db *sql.DB, args []string, stdin string) (string, string, error) {
	t.Helper()
	return runShellCtx(context.Background(), db, args, stdin)
}

func runShellCtx(ctx context.Context, db *sql.DB, args []string, stdin string) (string, string, error) {
	var out, errOut bytes.Buffer
	err := Run(ctx, db, args, strings.NewReader(stdin), &out, &errOut)
	return out.String(), errOut.String(), err
}
