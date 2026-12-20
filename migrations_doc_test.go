// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package sqlite_test

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/liustack/sqlite"
)

// The examples of docs/guides/migrations.md, each run by a test below.
// TestMigrationsDocExamples checks that each Go block of the doc is in this
// file as it is.

// backfill fills price_cents, a column added with ADD COLUMN, 1000 rows at a time.
func backfill(ctx context.Context, db *sql.DB) error {
	for {
		res, err := db.ExecContext(ctx, `UPDATE items SET price_cents = CAST(price * 100 AS INTEGER)
			WHERE id IN (SELECT id FROM items WHERE price_cents IS NULL LIMIT 1000)`)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
	}
}

// rebuildUsers changes users.age from TEXT to INTEGER, as SQLite's
// ALTER TABLE page describes.
func rebuildUsers(ctx context.Context, db *sql.DB) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	// Returning driver.ErrBadConn closes conn and takes it out of the pool.
	defer conn.Raw(func(any) error { return driver.ErrBadConn })
	if _, err := conn.ExecContext(ctx, "PRAGMA foreign_keys=OFF"); err != nil {
		return err
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, q := range []string{
		`CREATE TABLE users_new (id INTEGER PRIMARY KEY, name TEXT NOT NULL, age INTEGER)`,
		`INSERT INTO users_new SELECT id, name, CAST(age AS INTEGER) FROM users`,
		`DROP TABLE users`,
		`ALTER TABLE users_new RENAME TO users`,
		`CREATE INDEX users_name ON users (name)`,
	} {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	rows, err := tx.QueryContext(ctx, "PRAGMA foreign_key_check")
	if err != nil {
		return err
	}
	broken := rows.Next()
	if err := rows.Close(); err != nil {
		return err
	}
	if broken {
		return errors.New("the rebuild broke a foreign key")
	}
	return tx.Commit()
}

func migDB(t *testing.T, query string) *sql.DB {
	t.Helper()
	db, err := sqlite.Open(filepath.Join(t.TempDir(), "app.db") + query)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func migExec(t *testing.T, db *sql.DB, q string, args ...any) {
	t.Helper()
	if _, err := db.Exec(q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func migCount(t *testing.T, db *sql.DB, q string) int {
	t.Helper()
	var n int
	if err := db.QueryRow(q).Scan(&n); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return n
}

// The backfill runs beside a writer that never stops, and neither fails.
// The writer goes in between the pieces: each of its rows says how many
// pieces were done as it wrote, and of the 5 times between two of the 6
// pieces that fill rows, it writes in 3 or more. Not in each one, as it
// may: a goroutine of the test can get no CPU for a few pieces, which take
// about a millisecond each.
func TestMigrationsBackfill(t *testing.T) {
	db := migDB(t, "")
	migExec(t, db, `CREATE TABLE items (id INTEGER PRIMARY KEY, price REAL)`)
	migExec(t, db, `INSERT INTO items (price) SELECT 1.25 FROM (WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 5500) SELECT i FROM n)`)
	migExec(t, db, `CREATE TABLE log (id INTEGER PRIMARY KEY, done INTEGER)`)
	migExec(t, db, `ALTER TABLE items ADD COLUMN price_cents INTEGER`)

	stop := make(chan struct{})
	ready := make(chan struct{})
	wrote := sync.OnceFunc(func() { close(ready) })
	var wg sync.WaitGroup
	var werr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer wrote()
		for {
			select {
			case <-stop:
				return
			default:
			}
			// The pieces fill the rows in the order of id, 1000 at a time.
			if _, err := db.Exec(`INSERT INTO log (done) SELECT count(*) FROM items
				WHERE id IN (1000, 2000, 3000, 4000, 5000, 5500) AND price_cents IS NOT NULL`); err != nil {
				werr = err
				return
			}
			wrote()
		}
	}()
	// The first write of the writer opens a connection of its own, and the
	// goroutine may start late: the backfill starts once the writer wrote,
	// so that it writes beside the backfill from the first piece on.
	<-ready
	err := backfill(t.Context(), db)
	close(stop)
	wg.Wait()
	if err != nil {
		t.Fatal(err)
	}
	if werr != nil {
		t.Fatalf("the writer beside the backfill failed: %v", werr)
	}
	if n := migCount(t, db, `SELECT count(DISTINCT done) FROM log WHERE done BETWEEN 1 AND 5`); n < 3 {
		t.Fatalf("the writer got in %d of the 5 times between two pieces of the backfill, want 3 or more", n)
	}
	if n := migCount(t, db, `SELECT count(*) FROM items WHERE price_cents IS NOT 125`); n != 0 {
		t.Fatalf("%d rows are not filled", n)
	}
	// Run again: nothing is left, nothing breaks.
	if err := backfill(t.Context(), db); err != nil {
		t.Fatal(err)
	}
}

// The rebuild keeps the rows of the tables that refer to the table with
// ON DELETE CASCADE, also when the database has foreign keys on, and leaves
// the pool with connections that have them on.
func TestMigrationsRebuild(t *testing.T) {
	db := migDB(t, "?_pragma=foreign_keys(1)")
	migExec(t, db, `CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, age TEXT)`)
	migExec(t, db, `CREATE TABLE posts (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE)`)
	migExec(t, db, `INSERT INTO users VALUES (1, 'a', '30'), (2, 'b', '41')`)
	migExec(t, db, `INSERT INTO posts (user_id) VALUES (1), (1), (2)`)

	if err := rebuildUsers(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	if n := migCount(t, db, `SELECT count(*) FROM posts`); n != 3 {
		t.Fatalf("posts has %d rows after the rebuild, want 3", n)
	}
	if n := migCount(t, db, `SELECT count(*) FROM users WHERE typeof(age) = 'integer'`); n != 2 {
		t.Fatalf("%d users have an integer age, want 2", n)
	}
	if n := migCount(t, db, `SELECT count(*) FROM pragma_index_list('users') WHERE name = 'users_name'`); n != 1 {
		t.Fatal("the index was not made")
	}
	// No connection of the pool has foreign keys off.
	var conns []*sql.Conn
	for range 4 {
		c, err := db.Conn(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, c)
		var on int
		if err := c.QueryRowContext(t.Context(), `PRAGMA foreign_keys`).Scan(&on); err != nil {
			t.Fatal(err)
		}
		if on != 1 {
			t.Fatal("a connection of the pool has foreign keys off")
		}
	}
	for _, c := range conns {
		c.Close()
	}
}

// A rebuild that leaves a row without its parent fails, and nothing of it stays.
func TestMigrationsRebuildBroken(t *testing.T) {
	db := migDB(t, "")
	migExec(t, db, `CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, age TEXT)`)
	migExec(t, db, `CREATE TABLE posts (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES users(id))`)
	migExec(t, db, `INSERT INTO users VALUES (1, 'a', '30')`)
	migExec(t, db, `INSERT INTO posts (user_id) VALUES (1)`)
	migExec(t, db, `INSERT INTO posts (user_id) VALUES (9)`)
	// Foreign keys are off as in SQLite, so the orphan went in.
	if err := rebuildUsers(t.Context(), db); err == nil {
		t.Fatal("the rebuild did not see the row without a parent")
	}
	if n := migCount(t, db, `SELECT count(*) FROM pragma_table_info('users') WHERE name = 'age' AND type = 'INTEGER'`); n != 0 {
		t.Fatal("the failed rebuild stayed")
	}
}

func TestMigrationsDocExamples(t *testing.T) {
	blocks := migGoBlocks(t, filepath.Join("docs", "guides", "migrations.md"))
	if len(blocks) != 2 {
		t.Fatalf("docs/guides/migrations.md has %d Go blocks, want 2", len(blocks))
	}
	src, err := os.ReadFile("migrations_doc_test.go")
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, l := range strings.Split(string(src), "\n") {
		if l = strings.TrimSpace(l); l != "" {
			lines = append(lines, l)
		}
	}
	for _, b := range blocks {
		found := false
		for i := range lines {
			if i+len(b) <= len(lines) && slices.Equal(lines[i:i+len(b)], b) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("this block of docs/guides/migrations.md is not in migrations_doc_test.go as it is:\n%s", strings.Join(b, "\n"))
		}
	}
	zh := migGoBlocks(t, filepath.Join("docs", "guides", "migrations.zh-CN.md"))
	if len(zh) != len(blocks) {
		t.Fatalf("docs/guides/migrations.zh-CN.md has %d Go blocks, docs/guides/migrations.md %d", len(zh), len(blocks))
	}
	for i := range blocks {
		if !slices.Equal(migCode(blocks[i]), migCode(zh[i])) {
			t.Errorf("Go block %d of docs/guides/migrations.zh-CN.md is not the code of docs/guides/migrations.md:\n%s", i+1, strings.Join(migCode(zh[i]), "\n"))
		}
	}
}

// migGoBlocks gives the lines of each Go block of a doc, trimmed, without blank lines.
func migGoBlocks(t *testing.T, path string) [][]string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var blocks [][]string
	var block []string
	in := false
	s := bufio.NewScanner(bytes.NewReader(data))
	for s.Scan() {
		line := strings.TrimSpace(s.Text())
		switch {
		case !in && line == "```go":
			in, block = true, nil
		case in && line == "```":
			in = false
			blocks = append(blocks, block)
		case in && line != "":
			block = append(block, line)
		}
	}
	if err := s.Err(); err != nil {
		t.Fatal(err)
	}
	return blocks
}

// migCode gives the lines of a block without their comments.
func migCode(block []string) []string {
	var out []string
	for _, l := range block {
		if strings.HasPrefix(l, "//") {
			continue
		}
		if i := strings.Index(l, " //"); i >= 0 {
			l = l[:i]
		}
		out = append(out, l)
	}
	return out
}
