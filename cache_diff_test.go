// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package sqlite_test

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/liustack/sqlite"
)

// The statement cache promises that a kept statement gives what a statement
// prepared there and then would give (docs/how-it-works/query-cache.md). These tests hold
// it to that on a long mixed stream of SQL. Two databases get the same
// stream on one connection each. On the first the SQL goes through
// db.Query and db.Exec, so the driver keeps its statements. On the second
// each statement is prepared as a *sql.Stmt of its own and closed after the
// call, which the driver never keeps. Every call must give the same column
// names, declared types, rows, error, RowsAffected and LastInsertId.

// diffSide is one database with one connection.
type diffSide struct {
	c      *sql.Conn
	db     *sql.DB
	fresh  bool // prepare a *sql.Stmt for each call
	aux    string
	state  *int // what the Go table "plan" reports as SQLite prepares a query of it
	dir    string
	opened []*diffRows
}

// diffRows is a query whose rows are still open.
type diffRows struct {
	side *diffSide
	rows *sql.Rows
	st   *sql.Stmt
}

func newDiffSide(t testing.TB, fresh bool) *diffSide {
	// Not t.TempDir: a run of thousands of seeds would keep every database
	// until it ends. The side removes its directory in close.
	dir, err := os.MkdirTemp("", "cachediff")
	if err != nil {
		t.Fatal(err)
	}
	state := new(int)
	cn, err := sqlite.NewConnector("file:"+filepath.Join(dir, "main.db"), sqlite.WithModule("plan", func([]string) (sqlite.VTable, error) { return planTable{state}, nil }))
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(cn)
	db.SetMaxOpenConns(1)
	c, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return &diffSide{c: c, db: db, fresh: fresh, aux: filepath.Join(dir, "aux.db"), dir: dir, state: state}
}

// close closes the connection, so that its rows must be closed already, and
// removes the files.
func (s *diffSide) close() {
	s.c.Close()
	s.db.Close()
	os.RemoveAll(s.dir)
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// exec runs q and says what it gave.
func (s *diffSide) exec(q string, args []any) string {
	return s.norm(s.exec1(q, args))
}

// norm hides the directory of the side, the one thing the two differ in.
var diffOK, diffErr int

func (s *diffSide) norm(x string) string { return strings.ReplaceAll(x, s.dir, "DIR") }

func (s *diffSide) exec1(q string, args []any) string {
	if s.fresh && strings.Contains(q, "; ") && !strings.Contains(q, " BEGIN ") {
		// An Exec of several statements: *sql.Stmt takes one, so each is
		// prepared on its own, with the arguments the driver gives it.
		parts := strings.Split(q, "; ")
		var out string
		for i, p := range parts {
			n := min(strings.Count(p, "?"), len(args))
			if i == len(parts)-1 {
				n = len(args)
			}
			out = s.exec1(p, args[:n])
			args = args[n:]
			if strings.HasPrefix(out, "err") {
				return out
			}
		}
		return out
	}
	ctx := context.Background()
	var res sql.Result
	var err error
	if s.fresh {
		var st *sql.Stmt
		if st, err = s.c.PrepareContext(ctx, q); err == nil {
			res, err = st.ExecContext(ctx, args...)
			if cerr := st.Close(); err == nil && cerr != nil {
				err = cerr
			}
		}
	} else {
		res, err = s.c.ExecContext(ctx, q, args...)
	}
	if err != nil {
		return "err: " + err.Error()
	}
	n, nerr := res.RowsAffected()
	id, ierr := res.LastInsertId()
	return fmt.Sprintf("ok affected=%d,%s last=%d,%s", n, errText(nerr), id, errText(ierr))
}

// query runs q and returns its open rows with what they gave so far (the
// columns), or the error.
func (s *diffSide) query(q string, args []any) (*diffRows, string) {
	r, x := s.query1(q, args)
	if r != nil {
		r.side = s
	}
	return r, s.norm(x)
}

func (s *diffSide) query1(q string, args []any) (*diffRows, string) {
	ctx := context.Background()
	var r diffRows
	var err error
	if s.fresh {
		if r.st, err = s.c.PrepareContext(ctx, q); err != nil {
			return nil, "err: " + err.Error()
		}
		r.rows, err = r.st.QueryContext(ctx, args...)
		if err != nil {
			r.st.Close()
			return nil, "err: " + err.Error()
		}
	} else if r.rows, err = s.c.QueryContext(ctx, q, args...); err != nil {
		return nil, "err: " + err.Error()
	}
	var b strings.Builder
	cols, err := r.rows.Columns()
	fmt.Fprintf(&b, "cols=%q %s", cols, errText(err))
	types, err := r.rows.ColumnTypes()
	for _, t := range types {
		fmt.Fprintf(&b, " %s:%s", t.Name(), t.DatabaseTypeName())
	}
	b.WriteString(errText(err))
	return &r, b.String()
}

// drain reads every row of r, closes it and says what it saw.
func (r *diffRows) drain() string {
	var b strings.Builder
	cols, _ := r.rows.Columns()
	for r.rows.Next() {
		dest := make([]any, len(cols))
		ptr := make([]any, len(cols))
		for i := range dest {
			ptr[i] = &dest[i]
		}
		if err := r.rows.Scan(ptr...); err != nil {
			fmt.Fprintf(&b, "scan err: %v;", err)
			continue
		}
		for _, v := range dest {
			switch v := v.(type) {
			case []byte:
				fmt.Fprintf(&b, "b%s,", hex.EncodeToString(v))
			default:
				fmt.Fprintf(&b, "%T%v,", v, v)
			}
		}
		b.WriteString("|")
	}
	fmt.Fprintf(&b, " rows.Err=%s", errText(r.rows.Err()))
	fmt.Fprintf(&b, " close=%s", errText(r.rows.Close()))
	if r.st != nil {
		r.st.Close()
	}
	return r.side.norm(b.String())
}

// diffOp is one call of the stream.
type diffOp struct {
	kind string // "exec", "query" or "hold" (a query kept open while the next ops run) or "drain"
	sql  string
	args []any
}

func (o diffOp) String() string {
	return fmt.Sprintf("%s %q %v", o.kind, o.sql, o.args)
}

// diffGen makes the stream from a seed.
type diffGen struct {
	r     *rand.Rand
	n     int      // counter for fresh names and values
	queue []diffOp // the rest of a scenario
}

func (g *diffGen) pick(xs []string) string { return xs[g.r.Intn(len(xs))] }

var diffTables = []string{"t1", "t2", "t3", "aux.t4", "temp.tt", "v1", "main.t1"}

func (g *diffGen) val() any {
	switch g.r.Intn(9) {
	case 0:
		return nil
	case 1:
		return g.r.Intn(5)
	case 2:
		return g.r.Float64() * 10
	case 3:
		return []byte{byte(g.r.Intn(256)), 1}
	case 4:
		return g.pick([]string{"a", "ab", "abc", "b%", "%c", "a_", "", "A"})
	case 5:
		return int64(g.r.Intn(1 << 20))
	case 6:
		return g.r.Intn(2) == 0
	default:
		return g.r.Intn(20)
	}
}

func (g *diffGen) vals(n int) []any {
	a := make([]any, n)
	for i := range a {
		a[i] = g.val()
	}
	return a
}

// A statement template is its SQL and how many arguments it takes. The
// reads and the writes both name tables that may or may not exist, columns
// that may or may not exist, and so fail now and then.
var diffReads = []string{
	`SELECT * FROM gt`,
	`SELECT * FROM gt`,
	`SELECT value FROM gt`,
	`SELECT * FROM gt`,
	`SELECT value FROM gt WHERE value = ?`,
	`SELECT count(*) FROM gt`,
	`SELECT t1.a, gt.value FROM t1, gt`,
	`SELECT * FROM t1`,
	`SELECT * FROM t1 WHERE a = ?`,
	`SELECT a, b FROM t1 WHERE a > ? ORDER BY b LIMIT ?`,
	`SELECT a FROM t1 ORDER BY a LIMIT ?`,
	`SELECT * FROM t1 WHERE b LIKE ?`,
	`SELECT * FROM t1 WHERE c = ?`,
	`SELECT * FROM t1 WHERE a = ? ORDER BY b`,
	`SELECT min(a), max(b), count(*) FROM t1 WHERE a = ?`,
	`SELECT * FROM t2`,
	`SELECT t1.*, t2.* FROM t1 JOIN t2 USING (a)`,
	`SELECT * FROM t1 NATURAL JOIN t2`,
	`SELECT * FROM t3 WHERE x = ?`,
	`SELECT * FROM t3`,
	`SELECT * FROM aux.t4`,
	`SELECT * FROM t4`,
	`SELECT * FROM temp.tt`,
	`SELECT * FROM tt`,
	`SELECT * FROM v1`,
	`SELECT * FROM v1 WHERE a = ?`,
	`SELECT a, typeof(b), b + 0 FROM t1`,
	`SELECT * FROM t1 WHERE a IN (SELECT x FROM t3)`,
	`SELECT ?, ?, ?`,
	`SELECT ?1 + ?1, ?2`,
	`SELECT 1, 'a' AS "c d", NULL, 2.5, x'00'`,
	`SELECT CAST(? AS INTEGER), typeof(?)`,
	`SELECT * FROM t1 WHERE rowid = ?`,
	`SELECT * FROM sqlite_master ORDER BY name`,
	`SELECT name, type FROM sqlite_temp_master ORDER BY name`,
	`SELECT name FROM pragma_table_info('t1')`,
	`SELECT * FROM pragma_foreign_keys`,
	`SELECT count(*) FROM t1, t1 AS u WHERE t1.a < u.a`,
	`PRAGMA foreign_keys`,
	`PRAGMA defer_foreign_keys`,
	`PRAGMA table_info(t1)`,
	`PRAGMA table_info(t3)`,
	`PRAGMA index_list(t1)`,
	`PRAGMA foreign_key_list(t3)`,
	`PRAGMA foreign_key_check`,
	`PRAGMA user_version`,
	`PRAGMA database_list`,
	`PRAGMA main.table_list`,
	`EXPLAIN SELECT * FROM t1 WHERE a = ?`,
	`EXPLAIN QUERY PLAN SELECT * FROM t1 WHERE a = ?`,
	`EXPLAIN SELECT * FROM t3`,
	`EXPLAIN QUERY PLAN SELECT * FROM t1 WHERE b LIKE ?`,
	`EXPLAIN INSERT INTO t1(a) VALUES (?)`,
	`SELECT * FROM t1 WHERE`, // syntax error
	`SELECT 1; SELECT 2`,     // two statements
	`   SELECT * FROM t1   `,
	`SELECT * FROM t1 -- comment`,
	`INSERT INTO t1(a, b) VALUES (?, ?) RETURNING rowid, a, b`,
	`INSERT INTO t3(x) VALUES (?) RETURNING x`,
	`DELETE FROM t1 WHERE a = ? RETURNING *`,
	`UPDATE t1 SET b = ? WHERE a = ? RETURNING a, b`,
	`INSERT INTO t3(x) SELECT a FROM t1 RETURNING x`,
}

var diffWrites = []string{
	`INSERT INTO gt(value) VALUES (?)`,
	`DELETE FROM gt WHERE value = ?`,
	`INSERT INTO t1(a, b) VALUES (?, ?)`,
	`INSERT INTO t1(a) VALUES (?)`,
	`INSERT INTO t1(a, b, c) VALUES (?, ?, ?)`,
	`INSERT OR REPLACE INTO t1(a, b) VALUES (?, ?)`,
	`INSERT OR IGNORE INTO t1(a, b) VALUES (?, ?)`,
	`INSERT INTO t2(a) VALUES (?)`,
	`INSERT INTO t3(x) VALUES (?)`,
	`INSERT INTO t3(x, y) VALUES (?, ?)`,
	`INSERT INTO aux.t4(k) VALUES (?)`,
	`INSERT INTO temp.tt(k) VALUES (?)`,
	`INSERT INTO tt(k) VALUES (?)`,
	`UPDATE t1 SET b = ? WHERE a = ?`,
	`UPDATE t1 SET b = b || ?`,
	`UPDATE t1 SET a = a + 1 WHERE a < ?`,
	`DELETE FROM t1 WHERE a = ?`,
	`DELETE FROM t1 WHERE a < ?`,
	`DELETE FROM t3 WHERE x = ?`,
	`DELETE FROM t1`,
	`DELETE FROM t3`,
	`UPDATE t1 SET a = ? LIMIT ?`,
	`DELETE FROM t1 WHERE b LIKE ?`,
	`UPDATE t1 SET b = ? WHERE b LIKE ?`,
	`INSERT INTO t1(a) SELECT x FROM t3 LIMIT ?`,
	`INSERT INTO t2(a) SELECT a FROM t1 WHERE a > ? ORDER BY b LIMIT 3`,
	`REPLACE INTO t2(a) VALUES (?)`,
	`INSERT INTO t1(a, b) VALUES (?, ?), (?, ?)`,
	`INSERT INTO t1(a, b) VALUES (?, ?); INSERT INTO t1(a, b) VALUES (?, ?)`,
	`INSERT INTO nosuch VALUES (?)`,
	`INSERT INTO t1(a, b) VALUES (?)`,
	`INSERT INTO t1 VALUES`,
	`INSERT INTO t1(a, b) VALUES (?, ?) ON CONFLICT(a) DO UPDATE SET b = excluded.b`,
	`INSERT INTO t1(a, b) VALUES (?, ?) ON CONFLICT DO NOTHING`,
	`UPDATE t3 SET x = x + ?`,
	`DELETE FROM v1 WHERE a = ?`,
	`INSERT INTO v1(a, b) VALUES (?, ?)`,
	`UPDATE OR FAIL t1 SET a = ? WHERE a = ?`,
	`SELECT 1`, // a read through Exec
	`SELECT * FROM t1 WHERE a = ?`,
}

// diffSetup are the statements an episode starts with.
var diffSetup = []string{
	`CREATE TABLE IF NOT EXISTS t1(a INTEGER, b TEXT, c)`,
	`CREATE TABLE IF NOT EXISTS t1(a INTEGER PRIMARY KEY, b TEXT)`,
	`CREATE TABLE IF NOT EXISTS t2(a)`,
	`CREATE TABLE IF NOT EXISTS t3(x INTEGER REFERENCES t1(a) ON DELETE RESTRICT, y)`,
	`CREATE TABLE IF NOT EXISTS t3(x INTEGER REFERENCES t2(a), y)`,
	`CREATE TABLE IF NOT EXISTS aux.t4(k INTEGER PRIMARY KEY, v)`,
	`CREATE TEMP TABLE IF NOT EXISTS tt(k, v)`,
	`CREATE TABLE IF NOT EXISTS gt(value)`,
	`CREATE VIRTUAL TABLE IF NOT EXISTS gt USING plan`,
	`CREATE VIEW IF NOT EXISTS v1 AS SELECT a, b FROM t1`,
	`ATTACH DATABASE '%s' AS aux`,
}

var diffDDL = []string{
	`DROP TABLE IF EXISTS gt`,
	`CREATE TABLE IF NOT EXISTS gt(value)`,
	`CREATE VIRTUAL TABLE IF NOT EXISTS gt USING plan`,
	`CREATE VIRTUAL TABLE IF NOT EXISTS gt USING plan`,
	`CREATE TABLE IF NOT EXISTS gt(value)`,
	`DROP TABLE IF EXISTS gt`,
	`CREATE TABLE IF NOT EXISTS t1(a INTEGER, b TEXT, c)`,
	`CREATE TABLE IF NOT EXISTS t1(a INTEGER PRIMARY KEY, b TEXT)`,
	`CREATE TABLE IF NOT EXISTS t2(a)`,
	`CREATE TABLE IF NOT EXISTS t3(x INTEGER REFERENCES t1(a) ON DELETE RESTRICT, y)`,
	`CREATE TABLE IF NOT EXISTS t3(x INTEGER REFERENCES t2(a), y)`,
	`CREATE TABLE IF NOT EXISTS t3(x DEFERRABLE INITIALLY DEFERRED REFERENCES t1(a))`,
	`CREATE TABLE IF NOT EXISTS aux.t4(k INTEGER PRIMARY KEY, v)`,
	`CREATE TEMP TABLE IF NOT EXISTS tt(k, v)`,
	`CREATE TEMP TABLE IF NOT EXISTS t1(a, b, c, d)`,
	`CREATE TEMP TABLE IF NOT EXISTS t3(x)`,
	`DROP TABLE IF EXISTS t1`,
	`DROP TABLE IF EXISTS t2`,
	`DROP TABLE IF EXISTS t3`,
	`DROP TABLE IF EXISTS aux.t4`,
	`DROP TABLE IF EXISTS temp.tt`,
	`DROP TABLE IF EXISTS temp.t1`,
	`DROP TABLE IF EXISTS temp.t3`,
	`DROP TABLE t1`,
	`ALTER TABLE t1 ADD COLUMN c`,
	`ALTER TABLE t1 ADD COLUMN d TEXT DEFAULT 'x'`,
	`ALTER TABLE t1 RENAME COLUMN b TO bb`,
	`ALTER TABLE t1 RENAME COLUMN bb TO b`,
	`ALTER TABLE t1 DROP COLUMN c`,
	`ALTER TABLE t1 DROP COLUMN d`,
	`ALTER TABLE t2 RENAME TO t2x`,
	`ALTER TABLE t2x RENAME TO t2`,
	`ALTER TABLE t3 RENAME TO t3x`,
	`ALTER TABLE t3x RENAME TO t3`,
	`CREATE INDEX IF NOT EXISTS i1 ON t1(a)`,
	`CREATE INDEX IF NOT EXISTS i2 ON t1(a, b)`,
	`CREATE INDEX IF NOT EXISTS i3 ON t1(b) WHERE a > 5`,
	`CREATE INDEX IF NOT EXISTS i4 ON t1(a) WHERE b LIKE 'a%'`,
	`CREATE INDEX IF NOT EXISTS i5 ON t1(b COLLATE NOCASE)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS i6 ON t1(b)`,
	`DROP INDEX IF EXISTS i1`,
	`DROP INDEX IF EXISTS i2`,
	`DROP INDEX IF EXISTS i3`,
	`DROP INDEX IF EXISTS i4`,
	`DROP INDEX IF EXISTS i5`,
	`DROP INDEX IF EXISTS i6`,
	`CREATE VIEW IF NOT EXISTS v1 AS SELECT a, b FROM t1`,
	`CREATE VIEW IF NOT EXISTS v1 AS SELECT a, b, 1 AS one FROM t1`,
	`CREATE VIEW IF NOT EXISTS v1 AS SELECT x AS a, y AS b FROM t3`,
	`DROP VIEW IF EXISTS v1`,
	`CREATE TRIGGER IF NOT EXISTS g1 AFTER INSERT ON t1 BEGIN INSERT INTO t3(x) VALUES (new.a); END`,
	`CREATE TRIGGER IF NOT EXISTS g2 AFTER DELETE ON t1 BEGIN DELETE FROM t3 WHERE x = old.a; END`,
	`CREATE TRIGGER IF NOT EXISTS g3 BEFORE INSERT ON t1 WHEN new.a IS NULL BEGIN SELECT RAISE(ABORT, 'no null'); END`,
	`CREATE TEMP TRIGGER IF NOT EXISTS g4 AFTER INSERT ON t1 BEGIN INSERT INTO tt(k) VALUES (new.a); END`,
	`DROP TRIGGER IF EXISTS g1`,
	`DROP TRIGGER IF EXISTS g2`,
	`DROP TRIGGER IF EXISTS g3`,
	`DROP TRIGGER IF EXISTS g4`,
	`CREATE TEMP VIEW IF NOT EXISTS v1 AS SELECT 1 AS a, 2 AS b`,
	`DROP VIEW IF EXISTS temp.v1`,
	`ANALYZE`,
	`ANALYZE t1`,
	`VACUUM`,
	`REINDEX`,
	`CREATE TABLE IF NOT EXISTS t1(a`, // syntax error
	`DROP TABLE nosuch`,
}

var diffControl = []string{
	`ATTACH DATABASE '%s' AS aux`,
	`ATTACH DATABASE '%s2' AS aux2`,
	`ATTACH DATABASE ':memory:' AS aux`,
	`DETACH DATABASE aux`,
	`DETACH DATABASE aux2`,
	`PRAGMA foreign_keys = ON`,
	`PRAGMA foreign_keys = OFF`,
	`PRAGMA defer_foreign_keys = ON`,
	`PRAGMA defer_foreign_keys = OFF`,
	`PRAGMA user_version = %d`,
	`PRAGMA recursive_triggers = ON`,
	`PRAGMA recursive_triggers = OFF`,
	`PRAGMA case_sensitive_like = ON`,
	`PRAGMA case_sensitive_like = OFF`,
	`PRAGMA reverse_unordered_selects = ON`,
	`PRAGMA reverse_unordered_selects = OFF`,
	`PRAGMA ignore_check_constraints = ON`,
	`PRAGMA ignore_check_constraints = OFF`,
	`PRAGMA optimize`,
	`PRAGMA main.table_list`,
	`PRAGMA wal_checkpoint(PASSIVE)`,
	`PRAGMA nosuch = 1`,
	`PRAGMA foreign_keys = ON; PRAGMA foreign_keys = OFF`,
	`BEGIN`,
	`BEGIN IMMEDIATE`,
	`BEGIN DEFERRED`,
	`COMMIT`,
	`ROLLBACK`,
	`SAVEPOINT sp`,
	`RELEASE sp`,
	`ROLLBACK TO sp`,
}

// next makes the next op. A hold keeps a query's rows open while the ops
// after it run, and a drain reads the oldest held ones.
func (g *diffGen) next(auxPath string, held int) diffOp {
	if len(g.queue) == 0 && g.r.Intn(16) == 0 {
		g.queue = g.scenario(auxPath)
	}
	if len(g.queue) > 0 {
		o := g.queue[0]
		g.queue = g.queue[1:]
		if o.kind == "drain" && held == 0 {
			return g.next(auxPath, held)
		}
		return o
	}
	g.n++
	switch x := g.r.Intn(100); {
	case x < 38:
		q := g.pick(diffReads)
		kind := "query"
		if g.r.Intn(8) == 0 && held < 3 && strings.HasPrefix(q, "SELECT") {
			kind = "hold"
		}
		return diffOp{kind, q, g.argsFor(q)}
	case x < 68:
		q := g.pick(diffWrites)
		return diffOp{"exec", q, g.argsFor(q)}
	case x < 72:
		return diffOp{kind: "state", args: []any{g.r.Intn(4)}}
	case x < 82:
		return diffOp{"exec", g.pick(diffDDL), nil}
	case x < 94:
		q := g.pick(diffControl)
		switch {
		case strings.Contains(q, "%s"):
			q = strings.ReplaceAll(q, "%s", auxPath)
		case strings.Contains(q, "%d"):
			q = fmt.Sprintf(q, g.r.Intn(10))
		}
		return diffOp{"exec", q, nil}
	default:
		if held > 0 {
			return diffOp{kind: "drain"}
		}
		q := g.pick(diffReads)
		return diffOp{"query", q, g.argsFor(q)}
	}
}

// argsFor gives the arguments a statement takes, now and then one too many
// or too few.
func (g *diffGen) argsFor(q string) []any {
	n := strings.Count(q, "?")
	if strings.Contains(q, "?1") {
		n = 2
	}
	switch g.r.Intn(30) {
	case 0:
		n++
	case 1:
		if n > 0 {
			n--
		}
	}
	return g.vals(n)
}

// diffRun plays steps ops of seed on both sides and fails at the first
// difference, with the ops that led to it.
func diffRun(t testing.TB, seed int64, steps int) int {
	t.Helper()
	g := &diffGen{r: rand.New(rand.NewSource(seed))}
	for done := 0; done < steps; {
		n := min(steps-done, 30+g.r.Intn(270))
		diffEpisode(t, g, seed, n)
		done += n
	}
	return steps
}

// diffEpisode plays n ops on two new databases. It starts with a few
// statements that make tables, so that the writes and the PRAGMAs after them
// meet a schema while the connections have not changed themselves yet.
func diffEpisode(t testing.TB, g *diffGen, seed int64, steps int) {
	t.Helper()
	cached, fresh := newDiffSide(t, false), newDiffSide(t, true)
	defer cached.close()
	defer fresh.close()
	setup := make([]diffOp, 2+g.r.Intn(5))
	for i := range setup {
		setup[i] = diffOp{kind: "exec", sql: strings.ReplaceAll(g.pick(diffSetup), "%s", cached.aux)}
	}
	var trace []string
	var heldC, heldF []*diffRows
	fail := func(what, a, b string) {
		t.Helper()
		for _, r := range append(heldC, heldF...) {
			r.rows.Close() // or the connections cannot close
		}
		from := max(0, len(trace)-40)
		t.Fatalf("seed %d: the cache gave another result\nop: %s\ncached: %s\nfresh:  %s\nthe ops before it:\n  %s", seed, what, a, b, strings.Join(trace[from:], "\n  "))
	}
	for i := 0; i < steps; i++ {
		// The two files of aux differ in the directory only: each side gets its own.
		var opC diffOp
		if i < len(setup) {
			opC = setup[i]
		} else {
			opC = g.next(cached.aux, len(heldC))
		}
		opF := opC
		opF.sql = strings.ReplaceAll(opC.sql, cached.aux, fresh.aux)
		trace = append(trace, fmt.Sprintf("%d: %s", i, opC))
		switch opC.kind {
		case "state":
			*cached.state, *fresh.state = opC.args[0].(int), opC.args[0].(int)
		case "exec":
			a, b := cached.exec(opC.sql, opC.args), fresh.exec(opF.sql, opF.args)
			if strings.HasPrefix(a, "err") {
				diffErr++
			} else {
				diffOK++
			}
			a, b = strings.ReplaceAll(a, cached.aux, "AUX"), strings.ReplaceAll(b, fresh.aux, "AUX")
			if !sameOutcome(opC.sql, a, b) {
				fail(opC.String(), a, b)
			}
		case "query", "hold":
			rc, a := cached.query(opC.sql, opC.args)
			rf, b := fresh.query(opF.sql, opF.args)
			if !sameOutcome(opC.sql, a, b) {
				if rc != nil {
					rc.drain()
				}
				if rf != nil {
					rf.drain()
				}
				fail(opC.String(), a, b)
			}
			if rc == nil {
				diffErr++
				continue
			}
			diffOK++
			if opC.kind == "hold" {
				heldC, heldF = append(heldC, rc), append(heldF, rf)
				continue
			}
			if a, b := rc.drain(), rf.drain(); a != b {
				fail(opC.String(), a, b)
			}
		case "drain":
			a, b := heldC[0].drain(), heldF[0].drain()
			heldC, heldF = heldC[1:], heldF[1:]
			if a != b {
				fail(opC.String(), a, b)
			}
		}
	}
	for i := range heldC {
		if a, b := heldC[i].drain(), heldF[i].drain(); a != b {
			fail("final drain", a, b)
		}
	}
	// What is left in the database is the same.
	for _, q := range []string{`SELECT type, name, sql FROM sqlite_master ORDER BY name`, `SELECT * FROM t1 ORDER BY 1, 2`} {
		rc, a := cached.query(q, nil)
		rf, b := fresh.query(q, nil)
		if rc != nil && rf != nil {
			a += rc.drain()
			b += rf.drain()
		}
		if a != b {
			fail("final "+q, a, b)
		}
	}
}

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return v
	}
	return def
}

// TestStatementCacheDifferential runs seeds of ops against both sides.
// SQLITE_CACHEDIFF_SEEDS and SQLITE_CACHEDIFF_STEPS make it longer.
func TestStatementCacheDifferential(t *testing.T) {
	seeds, steps := envInt("SQLITE_CACHEDIFF_SEEDS", 20), envInt("SQLITE_CACHEDIFF_STEPS", 1500)
	first := int64(envInt("SQLITE_CACHEDIFF_FIRST", 1))
	total := 0
	for s := int64(0); s < int64(seeds); s++ {
		total += diffRun(t, first+s, steps)
	}
	t.Logf("%d statements, %d ran, %d failed", total, diffOK, diffErr)
}

// FuzzStatementCache lets the fuzzer choose the seed and the length.
func FuzzStatementCache(f *testing.F) {
	for _, s := range []int64{1, 2, 3, 42} {
		f.Add(s, uint16(400))
	}
	f.Fuzz(func(t *testing.T, seed int64, steps uint16) {
		diffRun(t, seed, int(steps%2000)+1)
	})
}

// scenario makes a short run of calls built to meet the rules of the cache:
// the same SQL text runs before and after something that could make a kept
// statement wrong.
func (g *diffGen) scenario(auxPath string) []diffOp {
	ex := func(q string) diffOp { return diffOp{kind: "exec", sql: q} }
	qu := func(q string, args ...any) diffOp { return diffOp{kind: "query", sql: q, args: args} }
	wr := func(q string, args ...any) diffOp { return diffOp{kind: "exec", sql: q, args: args} }
	st := func() diffOp { return diffOp{kind: "state", args: []any{g.r.Intn(4)}} }
	n := func() int { return g.r.Intn(20) }
	switch g.r.Intn(8) {
	case 0: // a table becomes a Go table and back, and what the Go table reports changes
		return []diffOp{ex(`DROP TABLE IF EXISTS gt`), ex(`CREATE TABLE gt(value)`), wr(`INSERT INTO gt(value) VALUES (?)`, n()), qu(`SELECT value FROM gt`),
			ex(`DROP TABLE gt`), ex(`CREATE VIRTUAL TABLE gt USING plan`), qu(`SELECT value FROM gt`), st(), qu(`SELECT value FROM gt`), st(), qu(`SELECT value FROM gt`),
			ex(`DROP TABLE gt`), ex(`CREATE TABLE gt(value)`), qu(`SELECT value FROM gt`), qu(`SELECT value FROM gt`)}
	case 1: // foreign keys switched on and off between runs of the same write
		return []diffOp{ex(`DROP TABLE IF EXISTS t3`), ex(`DROP TABLE IF EXISTS t2`),
			ex(`CREATE TABLE t2(a PRIMARY KEY)`), ex(`CREATE TABLE t3(x REFERENCES t2(a), y)`),
			wr(`INSERT INTO t3(x) VALUES (?)`, 1), wr(`INSERT INTO t3(x) VALUES (?)`, 2), wr(`INSERT INTO t3(x) VALUES (?)`, 2), ex(`PRAGMA foreign_keys = ON`),
			wr(`INSERT INTO t3(x) VALUES (?)`, 3), wr(`INSERT INTO t3(x) VALUES (?)`, 4), ex(`PRAGMA foreign_keys = OFF`),
			wr(`INSERT INTO t3(x) VALUES (?)`, 5), wr(`DELETE FROM t2`)}
	case 2: // deferred foreign keys
		return []diffOp{ex(`DROP TABLE IF EXISTS t3`), ex(`DROP TABLE IF EXISTS t2`),
			ex(`CREATE TABLE t2(a PRIMARY KEY)`), ex(`CREATE TABLE t3(x REFERENCES t2(a), y)`), wr(`INSERT INTO t2(a) VALUES (?)`, 1), wr(`INSERT INTO t3(x) VALUES (?)`, 1),
			wr(`DELETE FROM t2 WHERE a = ?`, 1), wr(`INSERT INTO t2(a) VALUES (?)`, 1), wr(`INSERT INTO t3(x) VALUES (?)`, 1), ex(`PRAGMA foreign_keys = ON`), ex(`BEGIN`), ex(`PRAGMA defer_foreign_keys = ON`), wr(`DELETE FROM t2 WHERE a = ?`, 1), ex(`COMMIT`),
			wr(`DELETE FROM t2 WHERE a = ?`, 1), qu(`SELECT * FROM t3`)}
	case 3: // columns change under a query that stays the same
		return []diffOp{ex(`DROP TABLE IF EXISTS t1`), ex(`CREATE TABLE t1(a INTEGER, b TEXT)`), wr(`INSERT INTO t1(a, b) VALUES (?, ?)`, n(), "x"), qu(`SELECT * FROM t1`), qu(`EXPLAIN SELECT * FROM t1`),
			ex(`ALTER TABLE t1 ADD COLUMN c DEFAULT 7`), qu(`SELECT * FROM t1`), qu(`EXPLAIN SELECT * FROM t1`), ex(`ALTER TABLE t1 RENAME COLUMN b TO bb`), qu(`SELECT * FROM t1`),
			ex(`ALTER TABLE t1 DROP COLUMN a`), qu(`SELECT * FROM t1`), wr(`INSERT INTO t1(bb, c) VALUES (?, ?)`, "q", 1), qu(`SELECT * FROM t1`)}
	case 4: // a temp table or an attached one hides the table of main
		return []diffOp{ex(`DROP TABLE IF EXISTS t1`), ex(`CREATE TABLE t1(a, b, c)`), wr(`INSERT INTO t1(a) VALUES (?)`, 1), qu(`SELECT * FROM t1`), wr(`INSERT INTO t1(a) VALUES (?)`, 2),
			ex(`CREATE TEMP TABLE t1(a, b, c, d)`), qu(`SELECT * FROM t1`), wr(`INSERT INTO t1(a) VALUES (?)`, 3), qu(`SELECT * FROM t1`),
			ex(`DROP TABLE temp.t1`), qu(`SELECT * FROM t1`), wr(`INSERT INTO t1(a) VALUES (?)`, 4), qu(`SELECT * FROM t1`)}
	case 5: // a plan that looks at an argument, with an index that comes and goes
		return []diffOp{ex(`DROP TABLE IF EXISTS t1`), ex(`CREATE TABLE t1(a INTEGER, b TEXT)`), wr(`INSERT INTO t1(a, b) VALUES (?, ?)`, 1, "ab"), wr(`INSERT INTO t1(a, b) VALUES (?, ?)`, 9, "bc"),
			qu(`SELECT a FROM t1 WHERE b LIKE ?`, "a%"), qu(`SELECT a FROM t1 WHERE b LIKE ?`, "b%"), ex(`CREATE INDEX i3 ON t1(b) WHERE a > 5`), qu(`EXPLAIN QUERY PLAN SELECT a FROM t1 WHERE a > ? AND b = ?`, 3, "bc"),
			wr(`DELETE FROM t1 WHERE a > ? AND b = ?`, 3, "zz"), wr(`DELETE FROM t1 WHERE a > ? AND b = ?`, 10, "bc"), wr(`UPDATE t1 SET b = ? WHERE a > ? AND b = ?`, "q", 3, "ab"), wr(`UPDATE t1 SET b = ? WHERE a > ? AND b = ?`, "r", 0, "q"),
			wr(`INSERT INTO t1(a, b) VALUES (?, ?)`, 20, "bc"), wr(`INSERT INTO t1(a, b) VALUES (?, ?)`, 1, "bc"),
			qu(`SELECT a FROM t1 WHERE a > ? AND b = ?`, 3, "bc"), qu(`SELECT a FROM t1 WHERE a > ? AND b = ?`, 10, "bc"), qu(`SELECT a FROM t1 WHERE a > ? AND b = ?`, 3, "ab"),
			ex(`PRAGMA case_sensitive_like = ON`), qu(`SELECT a FROM t1 WHERE b LIKE ?`, "A%"), qu(`SELECT a FROM t1 ORDER BY a LIMIT ?`, 1), qu(`SELECT a FROM t1 ORDER BY a LIMIT ?`, 5),
			wr(`UPDATE t1 SET b = ? WHERE a = ?`, "zz", 1), wr(`UPDATE t1 SET b = ? WHERE a = ?`, "yy", 9), qu(`SELECT a FROM t1 WHERE b LIKE ?`, "z%")}
	case 6: // a read held open while the same SQL runs again, and the schema changes
		return []diffOp{ex(`DROP TABLE IF EXISTS t1`), ex(`CREATE TABLE t1(a, b)`), wr(`INSERT INTO t1(a, b) VALUES (?, ?)`, 1, 2), wr(`INSERT INTO t1(a, b) VALUES (?, ?)`, 3, 4),
			{kind: "hold", sql: `SELECT * FROM t1`}, qu(`SELECT * FROM t1`), {kind: "hold", sql: `SELECT * FROM t1`}, qu(`SELECT * FROM t1`),
			ex(`CREATE INDEX IF NOT EXISTS i1 ON t1(a)`), qu(`EXPLAIN QUERY PLAN SELECT * FROM t1 WHERE a = ?`, 1), {kind: "drain"}, qu(`SELECT * FROM t1`), {kind: "drain"}, qu(`SELECT * FROM t1`)}
	default: // a statement that fails, then runs again once it can
		return []diffOp{ex(`DROP TABLE IF EXISTS t2`), qu(`SELECT * FROM t2`), wr(`INSERT INTO t2(a) VALUES (?)`, 1), ex(`CREATE TABLE t2(a UNIQUE)`),
			wr(`INSERT INTO t2(a) VALUES (?)`, 1), wr(`INSERT INTO t2(a) VALUES (?)`, 1), qu(`SELECT * FROM t2`), qu(`SELECT * FROM t2`), ex(`DROP TABLE t2`), qu(`SELECT * FROM t2`)}
	}
}

// argCount is the error of a call with more or fewer arguments than the
// statement has parameters.
var argCount = regexp.MustCompile(`^err: sqlite: \d+ arguments for \d+ parameters$`)

// sameOutcome says what the cached side gave and what the fresh side gave
// are the same. Two differences are known and allowed, each in a call whose
// outcome depends on SQLite, not on what the driver kept.
//
// 1. A call that fails on both sides for two reasons. A kept statement
// checks the number of arguments first, against the program it was prepared
// with, while SQLite has not yet prepared it again for a schema that
// changed under it (a table dropped). A statement prepared now meets the
// schema first. Each says the reason it met first.
//
// 2. PRAGMA wal_checkpoint after a kept statement failed on its first step
// because its table was dropped, while the connection has another statement
// open. SQLite starts the read transaction of a kept statement as it runs
// it, finds the schema changed and fails. With another statement open, it
// keeps that read transaction until all of them are done, and a checkpoint
// on a connection in a transaction answers SQLITE_LOCKED. A statement
// prepared now fails to prepare and starts no transaction. The checkpoint
// works again once the other statement closes.
func sameOutcome(sql, cached, fresh string) bool {
	switch {
	case cached == fresh:
		return true
	case argCount.MatchString(cached):
		return strings.HasPrefix(fresh, "err: ")
	case strings.HasPrefix(sql, "PRAGMA wal_checkpoint"):
		return cached == "err: sqlite: database table is locked (6)" && strings.HasPrefix(fresh, "ok")
	}
	return false
}
