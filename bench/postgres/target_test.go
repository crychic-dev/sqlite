// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package postgres

import (
	"database/sql"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/liustack/sqlite"
)

// target is one database and one durability setting (see doc.go).
type target struct {
	name string
	pg   bool // PostgreSQL, or this driver
	sync bool // FULL or synchronous_commit=on: a returned commit is on the disk
	tcp  bool // PostgreSQL over TCP and not its unix socket
}

var allTargets = map[string]target{
	"sqlite-full":   {name: "sqlite-full", sync: true},
	"sqlite-normal": {name: "sqlite-normal"},
	"pg-sync":       {name: "pg-sync", pg: true, sync: true},
	"pg-async":      {name: "pg-async", pg: true},
	"pgtcp-sync":    {name: "pgtcp-sync", pg: true, sync: true, tcp: true},
	"pgtcp-async":   {name: "pgtcp-async", pg: true, tcp: true},
}

// targets are the targets PGBENCH lists, in its order. With PGBENCH unset
// the test skips.
func targets(tb testing.TB) []target {
	tb.Helper()
	list := os.Getenv("PGBENCH")
	if list == "" {
		tb.Skip("PGBENCH lists no targets (see docs/performance/postgres.md)")
	}
	var ts []target
	for _, n := range strings.Split(list, ",") {
		t, ok := allTargets[strings.TrimSpace(n)]
		if !ok {
			tb.Fatalf("PGBENCH: no target %q", n)
		}
		ts = append(ts, t)
	}
	return ts
}

// each runs f as a sub-benchmark db=<target> for each target.
func each(b *testing.B, f func(b *testing.B, t target)) {
	for _, t := range targets(b) {
		b.Run("db="+t.name, func(b *testing.B) { f(b, t) })
	}
}

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func (t target) server() string {
	if t.tcp {
		return env("PGBENCH_TCP", "host=127.0.0.1 port=5432 sslmode=disable")
	}
	return env("PGBENCH_SOCKET", "host=/var/run/postgresql")
}

func pgPool(tb testing.TB) int {
	n, err := strconv.Atoi(env("PGBENCH_POOL", "64"))
	if err != nil || n < 1 {
		tb.Fatalf("PGBENCH_POOL: %q", os.Getenv("PGBENCH_POOL"))
	}
	return n
}

// q is the SQL text q, written with ? for its parameters, in the dialect of
// t: $1, $2 and on for PostgreSQL.
func (t target) q(q string) string {
	if !t.pg {
		return q
	}
	var b strings.Builder
	n := 0
	for _, r := range q {
		if r == '?' {
			n++
			fmt.Fprintf(&b, "$%d", n)
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// open opens the database db of t (a file for this driver) with the pool
// each side's docs give, and checks the durability setting.
func (t target) open(tb testing.TB, db string) *sql.DB {
	tb.Helper()
	var (
		d   *sql.DB
		err error
	)
	if t.pg {
		sc := "off"
		if t.sync {
			sc = "on"
		}
		d, err = sql.Open("pgx", t.server()+" dbname="+db+" synchronous_commit="+sc)
		if err == nil {
			d.SetMaxOpenConns(pgPool(tb))
			d.SetMaxIdleConns(pgPool(tb))
		}
	} else if t.sync {
		// As the docs open a database.
		d, err = sqlite.Open(db)
	} else {
		d, err = sqlite.Open("file:" + db + "?_pragma=synchronous(NORMAL)")
	}
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { d.Close() })
	t.check(tb, d)
	return d
}

// check fails tb unless d has the durability setting of t.
func (t target) check(tb testing.TB, d *sql.DB) {
	tb.Helper()
	if t.pg {
		var sc, fsync string
		if err := d.QueryRow(`SELECT current_setting('synchronous_commit'), current_setting('fsync')`).Scan(&sc, &fsync); err != nil {
			tb.Fatal(err)
		}
		if want := map[bool]string{true: "on", false: "off"}[t.sync]; sc != want || fsync != "on" {
			tb.Fatalf("%s: synchronous_commit=%s fsync=%s, want %s on", t.name, sc, fsync, want)
		}
		return
	}
	var mode string
	var syn int
	if err := d.QueryRow(`PRAGMA journal_mode`).Scan(&mode); err != nil {
		tb.Fatal(err)
	}
	if err := d.QueryRow(`PRAGMA synchronous`).Scan(&syn); err != nil {
		tb.Fatal(err)
	}
	if want := map[bool]int{true: 2, false: 1}[t.sync]; mode != "wal" || syn != want {
		tb.Fatalf("%s: journal_mode=%s synchronous=%d, want wal %d", t.name, mode, syn, want)
	}
}

// The databases the workloads start from, made once per process for each
// side: a file of this driver, a database of PostgreSQL named lsbench_<name>.
var fixtures struct {
	sync.Mutex
	dir  string
	done map[string]bool // "sqlite/<name>" or "pg/<name>"
}

func TestMain(m *testing.M) {
	code := m.Run()
	if fixtures.dir != "" {
		os.RemoveAll(fixtures.dir)
	}
	os.Exit(code)
}

// fill makes the tables of a workload and their rows, the same rows on each
// side.
type fill func(tb testing.TB, t target, db *sql.DB)

// fixture opens the database name, made by fill the first time. The
// workloads that open it only read.
func (t target) fixture(tb testing.TB, name string, f fill) *sql.DB {
	tb.Helper()
	return t.open(tb, t.makeFixture(tb, name, f))
}

// fixtureCopy opens a new copy of the database name, for a workload that
// writes to it.
func (t target) fixtureCopy(tb testing.TB, name string, f fill) *sql.DB {
	tb.Helper()
	src := t.makeFixture(tb, name, f)
	if t.pg {
		admin(tb, t, `DROP DATABASE IF EXISTS lsbench_copy WITH (FORCE)`)
		admin(tb, t, `CREATE DATABASE lsbench_copy TEMPLATE `+src)
		return t.open(tb, "lsbench_copy")
	}
	dst := filepath.Join(tb.TempDir(), "copy.db")
	copyFile(tb, src, dst)
	d := t.open(tb, dst)
	usedWAL(tb, d)
	return d
}

// empty opens an empty database with schema, for a workload that writes.
func (t target) empty(tb testing.TB, schema string) *sql.DB {
	tb.Helper()
	if !t.pg {
		d := t.open(tb, filepath.Join(tb.TempDir(), "bench.db"))
		usedWAL(tb, d)
		makeSchema(tb, d, schema)
		return d
	}
	fixtures.Lock()
	if !fixtures.done["pg/scratch"] {
		admin(tb, t, `DROP DATABASE IF EXISTS lsbench_scratch WITH (FORCE)`)
		admin(tb, t, `CREATE DATABASE lsbench_scratch`)
		mark("pg/scratch")
	}
	fixtures.Unlock()
	d := t.open(tb, "lsbench_scratch")
	exec(tb, d, `DROP SCHEMA public CASCADE`)
	exec(tb, d, `CREATE SCHEMA public`)
	makeSchema(tb, d, schema)
	return d
}

func mark(k string) {
	if fixtures.done == nil {
		fixtures.done = map[string]bool{}
	}
	fixtures.done[k] = true
}

// makeFixture makes the database name with f once per process, and gives
// its path or its name.
func (t target) makeFixture(tb testing.TB, name string, f fill) string {
	tb.Helper()
	fixtures.Lock()
	defer fixtures.Unlock()
	if t.pg {
		db := "lsbench_" + name
		if fixtures.done["pg/"+name] {
			return db
		}
		admin(tb, t, `DROP DATABASE IF EXISTS `+db+` WITH (FORCE)`)
		admin(tb, t, `CREATE DATABASE `+db)
		// Filled over the unix socket without waiting for the disk, as
		// the rows are the same whoever reads them.
		maker := allTargets["pg-async"]
		d, err := sql.Open("pgx", maker.server()+" dbname="+db+" synchronous_commit=off")
		if err != nil {
			tb.Fatal(err)
		}
		d.SetMaxOpenConns(1)
		f(tb, maker, d)
		// What autovacuum would do in time: the statistics of the
		// planner and the visibility map.
		exec(tb, d, `VACUUM ANALYZE`)
		exec(tb, d, `CHECKPOINT`)
		if err := d.Close(); err != nil {
			tb.Fatal(err)
		}
		mark("pg/" + name)
		return db
	}
	if fixtures.dir == "" {
		dir, err := os.MkdirTemp("", "pgbench-fixtures-")
		if err != nil {
			tb.Fatal(err)
		}
		fixtures.dir = dir
	}
	p := filepath.Join(fixtures.dir, name+".db")
	if fixtures.done["sqlite/"+name] {
		return p
	}
	d, err := sqlite.Open("file:" + p + "?_pragma=synchronous(NORMAL)")
	if err != nil {
		tb.Fatal(err)
	}
	d.SetMaxOpenConns(1)
	f(tb, allTargets["sqlite-normal"], d)
	// The statistics of the planner, as on the other side.
	exec(tb, d, `ANALYZE`)
	// Everything into the main file, so that a copy of it alone is whole.
	exec(tb, d, `PRAGMA wal_checkpoint(TRUNCATE)`)
	if err := d.Close(); err != nil {
		tb.Fatal(err)
	}
	mark("sqlite/" + name)
	return p
}

// admin runs q on the database postgres of the server of t.
func admin(tb testing.TB, t target, q string) {
	tb.Helper()
	d, err := sql.Open("pgx", t.server()+" dbname=postgres")
	if err != nil {
		tb.Fatal(err)
	}
	defer d.Close()
	exec(tb, d, q)
}

func exec(tb testing.TB, db interface {
	Exec(string, ...any) (sql.Result, error)
}, q string, args ...any) {
	tb.Helper()
	if _, err := db.Exec(q, args...); err != nil {
		tb.Fatalf("%s: %v", q, err)
	}
}

func prepare(tb testing.TB, t target, db *sql.DB, q string) *sql.Stmt {
	tb.Helper()
	st, err := db.Prepare(t.q(q))
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { st.Close() })
	return st
}

func copyFile(tb testing.TB, src, dst string) {
	tb.Helper()
	in, err := os.Open(src)
	if err != nil {
		tb.Fatal(err)
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		tb.Fatal(err)
	}
	if _, err := io.Copy(out, in); err != nil {
		tb.Fatal(err)
	}
	if err := out.Close(); err != nil {
		tb.Fatal(err)
	}
}

// makeSchema runs each statement of schema, one at a time.
func makeSchema(tb testing.TB, db *sql.DB, schema string) {
	tb.Helper()
	for _, s := range strings.Split(schema, ";") {
		if strings.TrimSpace(s) != "" {
			exec(tb, db, s)
		}
	}
}

// usedWAL gives the WAL of d, a new file of this driver, the length it
// keeps once a program has written for a while: it writes 2000 pages in
// one transaction and frees them. The driver then checkpoints, and the
// commits after it write over the start of the WAL, where a new file
// would grow it with each commit. On ext4 a sync of a file that grew also
// writes the new length, which made each commit with synchronous=FULL cost
// about three times as much. PostgreSQL makes its WAL files at their full
// length before it writes to them, so it never pays that. PGBENCH_WAL=new
// leaves the WAL new.
func usedWAL(tb testing.TB, d *sql.DB) {
	tb.Helper()
	if os.Getenv("PGBENCH_WAL") == "new" {
		return
	}
	exec(tb, d, `CREATE TABLE pad (b BLOB)`)
	exec(tb, d, `WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2000)
		INSERT INTO pad SELECT zeroblob(3000) FROM n`)
	exec(tb, d, `DROP TABLE pad`)
}
