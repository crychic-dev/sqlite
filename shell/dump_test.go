// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package shell

import (
	"database/sql"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// everything makes in db an object of each kind and a value of each kind.
func everything(t *testing.T, db *sql.DB) {
	t.Helper()
	q := []string{
		`CREATE TABLE parent(id INTEGER PRIMARY KEY, name TEXT UNIQUE)`,
		`CREATE TABLE child(id INTEGER PRIMARY KEY AUTOINCREMENT, parent INTEGER REFERENCES parent(id), note TEXT)`,
		`CREATE TABLE v(i INTEGER, r REAL, t TEXT, b BLOB, x)`,
		`CREATE TABLE "order"("select" TEXT, "a ""b""" INTEGER, [c d])`,
		`CREATE TABLE kv(k TEXT PRIMARY KEY, v) WITHOUT ROWID`,
		`CREATE TABLE gen(a INTEGER, b INTEGER GENERATED ALWAYS AS (a * 2) VIRTUAL, c TEXT AS (upper(t)) STORED, t TEXT)`,
		`CREATE TABLE holes(a)`, // rowids with gaps, for --preserve-rowids
		`CREATE INDEX v_i ON v(i)`,
		`CREATE UNIQUE INDEX order_c ON "order"([c d]) WHERE [c d] IS NOT NULL`,
		`CREATE INDEX v_expr ON v(lower(t))`,
		`CREATE VIEW kids AS SELECT p.name, c.note FROM parent p JOIN child c ON c.parent = p.id`,
		`CREATE TRIGGER child_note AFTER INSERT ON child WHEN NEW.note IS NULL BEGIN UPDATE child SET note = 'none' WHERE id = NEW.id; END`,
		`CREATE VIRTUAL TABLE docs USING fts5(title, body)`,
		`CREATE VIRTUAL TABLE box USING rtree(id, x0, x1)`,
		`INSERT INTO parent VALUES (1, 'ann'), (2, 'it''s')`,
		`INSERT INTO child(parent, note) VALUES (1, 'a'), (2, NULL), (1, 'line one` + "\n" + `line two')`,
		`DELETE FROM child WHERE id = 1`,
		`INSERT INTO "order" VALUES ('x', 1, NULL), ('y', 2, 'z')`,
		`INSERT INTO kv VALUES ('b', x''), ('a', x'00ff10'), ('c', NULL)`,
		`INSERT INTO gen(a, t) VALUES (1, 'q'), (NULL, NULL)`,
		`INSERT INTO holes VALUES (1), (2), (3), (4)`,
		`DELETE FROM holes WHERE a IN (1, 3)`,
		`INSERT INTO docs VALUES ('hello', 'the world'), ('bye', 'it''s "quoted"')`,
		`INSERT INTO box VALUES (1, 0.5, 2.25)`,
		`ANALYZE`,
	}
	for _, s := range q {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	// Values of each kind, reals that need all 17 digits among them.
	ins, err := db.Prepare(`INSERT INTO v VALUES (?, ?, ?, ?, ?)`)
	if err != nil {
		t.Fatal(err)
	}
	defer ins.Close()
	reals := []float64{0, math.Copysign(0, -1), 0.1 + 0.2, 1.0 / 3, 1e308, 5e-324, 2.2250738585072014e-308, math.MaxFloat64,
		-1.5, 100, 1e15, 1e16, 1e17, 123456789012345678, math.Inf(1), math.Inf(-1), 0.30000000000000004}
	r := rand.New(rand.NewPCG(1, 2))
	for len(reals) < 400 {
		f := math.Float64frombits(r.Uint64())
		if !math.IsNaN(f) && !math.IsInf(f, 0) {
			reals = append(reals, f)
		}
	}
	texts := []string{"", "plain", "it's", `"double"`, "two\nlines", "tab\there", "cr\r\nlf", "nul\x00byte", "\x01\x1f", `back\slash`, "unistr('x')", "é世界🙂", "--", "/*", ";"}
	ints := []int64{0, -1, 1, math.MaxInt64, math.MinInt64, 1 << 53}
	for i, f := range reals {
		var x any
		switch i % 5 {
		case 0:
			x = texts[i%len(texts)]
		case 1:
			x = ints[i%len(ints)]
		case 2:
			x = f
		case 3:
			x = []byte{byte(i), 0, 0xff}
		}
		if _, err := ins.Exec(ints[i%len(ints)], f, texts[i%len(texts)], []byte(texts[i%len(texts)]), x); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := ins.Exec(nil, nil, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
}

// contents is what a database holds: its schema, and the rows of each
// table with the type and the exact value of each column, and the rowid
// when rowid is set and the table has one.
func contents(t *testing.T, db *sql.DB, rowid bool) string {
	t.Helper()
	var b strings.Builder
	rows, err := db.Query(`SELECT type, name, tbl_name, sql FROM sqlite_schema ORDER BY type, name`)
	if err != nil {
		t.Fatal(err)
	}
	var tables []string
	for rows.Next() {
		var typ, name, tbl string
		var q sql.NullString
		if err := rows.Scan(&typ, &name, &tbl, &q); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&b, "%s %s %s %s\n", typ, name, tbl, q.String)
		if typ == "table" && !strings.HasPrefix(q.String, "CREATE VIRTUAL") {
			tables = append(tables, name)
		}
	}
	rows.Close()
	for _, tb := range tables {
		q := "SELECT * FROM " + quoteName(tb)
		if rowid {
			if _, err := db.Exec("SELECT rowid FROM " + quoteName(tb) + " LIMIT 0"); err == nil {
				q = "SELECT rowid, * FROM " + quoteName(tb)
			}
		}
		rows, err := db.Query(q)
		if err != nil {
			t.Fatal(err)
		}
		cols, _ := rows.Columns()
		var lines []string
		vals := make([]any, len(cols))
		dest := make([]any, len(cols))
		for i := range vals {
			dest[i] = &vals[i]
		}
		for rows.Next() {
			if err := rows.Scan(dest...); err != nil {
				t.Fatal(err)
			}
			var l []string
			for _, v := range vals {
				switch v := v.(type) {
				case float64:
					l = append(l, "real "+strconv.FormatUint(math.Float64bits(v), 16))
				default:
					l = append(l, fmt.Sprintf("%T %q", v, v))
				}
			}
			lines = append(lines, strings.Join(l, " | "))
		}
		rows.Close()
		slices.Sort(lines)
		fmt.Fprintf(&b, "table %s: %d rows\n%s\n", tb, len(lines), strings.Join(lines, "\n"))
	}
	var ok string
	if err := db.QueryRow(`PRAGMA integrity_check`).Scan(&ok); err != nil || ok != "ok" {
		t.Fatalf("integrity_check: %q %v", ok, err)
	}
	return b.String()
}

// dumpOf is the .dump of db by the shell, with args.
func dumpOf(t *testing.T, db *sql.DB, args string) string {
	t.Helper()
	out, errOut, err := runShell(t, db, nil, ".dump"+args+"\n")
	if err != nil || errOut != "" {
		t.Fatalf(".dump%s: %v %s", args, err, errOut)
	}
	return out
}

// load runs a dump in a new database with the shell.
func load(t *testing.T, dump string) *sql.DB {
	t.Helper()
	db := openDB(t, filepath.Join(t.TempDir(), "load.db"))
	if _, errOut, err := runShell(t, db, nil, dump); err != nil || errOut != "" {
		t.Fatalf("loading the dump: %v\n%s", err, errOut)
	}
	return db
}

// The dump of a database with every kind of object and value loads into an
// empty database as the same schema and the same rows, value for value.
func TestDumpRoundTrip(t *testing.T) {
	db := openDB(t, filepath.Join(t.TempDir(), "test.db"))
	everything(t, db)
	want := contents(t, db, false)
	got := load(t, dumpOf(t, db, ""))
	if c := contents(t, got, false); c != want {
		t.Errorf("after the dump:\n%s\nbefore:\n%s", c, want)
	}
	// The virtual tables work in the copy.
	var title string
	if err := got.QueryRow(`SELECT title FROM docs WHERE docs MATCH 'world'`).Scan(&title); err != nil || title != "hello" {
		t.Errorf("fts5 in the copy: %q %v", title, err)
	}

	// With --preserve-rowids the rowids are the same too.
	want = contents(t, db, true)
	got = load(t, dumpOf(t, db, " --preserve-rowids"))
	if c := contents(t, got, true); c != want {
		t.Errorf("after the dump with --preserve-rowids:\n%s\nbefore:\n%s", c, want)
	}
}

// officialEnv names a sqlite3 shell to hold .dump against, built from the
// sources of the SQLite of the driver with FTS5 and RTREE.
const officialEnv = "SQLITE_TEST_SQLITE3"

// The dump loads in the sqlite3 shell as in this one, and the dump of the
// sqlite3 shell loads in this one as in it.
func TestDumpSqlite3(t *testing.T) {
	bin := os.Getenv(officialEnv)
	if bin == "" {
		t.Skip("set " + officialEnv + " to a sqlite3 shell")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "test.db")
	db := openDB(t, path)
	everything(t, db)
	want := contents(t, db, false)

	// Ours into sqlite3.
	theirs := filepath.Join(dir, "theirs.db")
	sqlite3(t, bin, theirs, dumpOf(t, db, ""))
	if c := contents(t, openDB(t, theirs), false); c != want {
		t.Errorf("our dump loaded by sqlite3:\n%s\nwant:\n%s", c, want)
	}

	// Theirs into ours, against theirs into sqlite3: its reals have 16
	// digits, so the copy is not the database.
	dump := sqlite3(t, bin, path, ".dump\n")
	them := filepath.Join(dir, "them.db")
	sqlite3(t, bin, them, dump)
	if c, w := contents(t, load(t, dump), false), contents(t, openDB(t, them), false); c != w {
		t.Errorf("the dump of sqlite3 loaded by this shell:\n%s\nby sqlite3:\n%s", c, w)
	}
}

func sqlite3(t *testing.T, bin, path, stdin string) string {
	t.Helper()
	cmd := exec.Command(bin, "-bail", path)
	cmd.Stdin = strings.NewReader(stdin)
	var errOut strings.Builder
	cmd.Stderr = &errOut
	out, err := cmd.Output()
	if err != nil || errOut.Len() > 0 {
		t.Fatalf("sqlite3: %v\n%s", err, errOut.String())
	}
	return string(out)
}

// The dump keeps PRAGMA user_version and application_id, which a program
// may read to know what the file is and which migrations it ran. A dump of
// some tables, or of the rows alone, keeps neither.
func TestDumpHeaderPragmas(t *testing.T) {
	db := openDB(t, filepath.Join(t.TempDir(), "test.db"))
	if _, err := db.Exec("CREATE TABLE t(a); PRAGMA user_version = 7; PRAGMA application_id = 1179015245"); err != nil {
		t.Fatal(err)
	}
	dump := dumpOf(t, db, "")
	if !strings.Contains(dump, "BEGIN TRANSACTION;\nPRAGMA user_version=7;\nPRAGMA application_id=1179015245;\n") {
		t.Errorf("dump:\n%s", dump)
	}
	var version, id int64
	if err := load(t, dump).QueryRow("SELECT user_version, application_id FROM pragma_user_version, pragma_application_id").Scan(&version, &id); err != nil {
		t.Fatal(err)
	}
	if version != 7 || id != 1179015245 {
		t.Errorf("after the dump: user_version %d, application_id %d", version, id)
	}
	for _, args := range []string{" t", " --data-only"} {
		if d := dumpOf(t, db, args); strings.Contains(d, "PRAGMA user_version") || strings.Contains(d, "application_id") {
			t.Errorf(".dump%s:\n%s", args, d)
		}
	}
	if _, err := db.Exec("PRAGMA user_version = 0; PRAGMA application_id = 0"); err != nil {
		t.Fatal(err)
	}
	if d := dumpOf(t, db, ""); strings.Contains(d, "PRAGMA user_version") || strings.Contains(d, "application_id") {
		t.Errorf("dump with both 0:\n%s", d)
	}
}
