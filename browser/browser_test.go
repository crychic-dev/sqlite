// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build js && wasm

package browser

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"syscall/js"
	"testing"
	"time"

	"github.com/liustack/sqlite/browser/internal/wire"
	"github.com/liustack/sqlite/browser/remote"
	_ "github.com/liustack/sqlite/chinese"
)

var pools atomic.Int64

// install takes a pool of its own for the test.
func install(t *testing.T) (*Pool, string) {
	t.Helper()
	name := fmt.Sprintf("test%d", pools.Add(1))
	p, err := Install(context.Background(), name, 8)
	if err != nil {
		t.Fatal(err)
	}
	return p, name
}

// An opener opens databases as a Pool does in the worker, or as a remote.Pool
// does from a page.
type opener interface {
	Open(dsn string) (*sql.DB, error)
	OpenEncrypted(dsn string, key []byte) (*sql.DB, error)
}

// eachOpener runs f on a pool of its own, opening the databases with the
// pool, then with a remote.Pool that Serve answers over a pipe.
func eachOpener(t *testing.T, f func(t *testing.T, o opener, p *Pool)) {
	t.Run("pool", func(t *testing.T) {
		p, _ := install(t)
		f(t, p, p)
	})
	t.Run("remote", func(t *testing.T) {
		p, _ := install(t)
		f(t, serve(t, p), p)
	})
}

// serve serves p over a pipe and dials it. The pipe closes as the test ends,
// after the test's databases have.
func serve(t testing.TB, p *Pool) *remote.Pool {
	t.Helper()
	page, worker := pipe()
	done := make(chan error, 1)
	go func() { done <- Serve(context.Background(), p, worker) }()
	t.Cleanup(func() {
		close(page.out)
		if err := <-done; err != nil {
			t.Errorf("Serve: %v", err)
		}
		close(worker.out)
	})
	return remote.Dial(page)
}

// pipeEnd is one end of a pipe: it posts to out and reads from in.
type pipeEnd struct{ in, out chan []byte }

func pipe() (a, b pipeEnd) {
	ab, ba := make(chan []byte, 16), make(chan []byte, 16)
	return pipeEnd{in: ba, out: ab}, pipeEnd{in: ab, out: ba}
}

func (e pipeEnd) Post(msg []byte) error {
	e.out <- append([]byte{}, msg...)
	return nil
}

func (e pipeEnd) Messages() <-chan []byte { return e.in }

func open(t *testing.T, o opener, dsn string) *sql.DB {
	t.Helper()
	db, err := o.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func TestValuesRoundTrip(t *testing.T) { eachOpener(t, testValuesRoundTrip) }

func testValuesRoundTrip(t *testing.T, o opener, p *Pool) {
	db := open(t, o, "file:/v.db")
	if _, err := db.Exec("CREATE TABLE v (i INTEGER, j INTEGER, f REAL, s TEXT, b BLOB, n TEXT, at DATETIME, ok INTEGER)"); err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 31, 23, 59, 58, 123456789, time.UTC)
	text := "héllo 世界\x00after"
	blob := []byte{0, 1, 0xff, 0}
	if _, err := db.Exec("INSERT INTO v VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
		int64(math.MaxInt64), int64(math.MinInt64), 3.25, text, blob, nil, at, true); err != nil {
		t.Fatal(err)
	}
	var (
		i, j, ok int64
		f        float64
		s        string
		b        []byte
		n        sql.NullString
		got      time.Time
	)
	if err := db.QueryRow("SELECT i, j, f, s, b, n, at, ok FROM v").Scan(&i, &j, &f, &s, &b, &n, &got, &ok); err != nil {
		t.Fatal(err)
	}
	if i != math.MaxInt64 || j != math.MinInt64 || f != 3.25 || s != text || !bytes.Equal(b, blob) || n.Valid || !got.Equal(at) || ok != 1 {
		t.Fatalf("got %d %d %v %q %x %v %v %d", i, j, f, s, b, n, got, ok)
	}
}

func TestResultAndNamedParameters(t *testing.T) { eachOpener(t, testResultAndNamedParameters) }

func testResultAndNamedParameters(t *testing.T, o opener, p *Pool) {
	db := open(t, o, "/r.db")
	if _, err := db.Exec("CREATE TABLE r (id INTEGER PRIMARY KEY, x)"); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, err := db.Exec("INSERT INTO r (x) VALUES (1)"); err != nil {
			t.Fatal(err)
		}
	}
	res, err := db.Exec("INSERT INTO r (x) VALUES (?)", 2)
	if err != nil {
		t.Fatal(err)
	}
	if id, _ := res.LastInsertId(); id != 4 {
		t.Fatalf("LastInsertId = %d, want 4", id)
	}
	res, err = db.Exec("UPDATE r SET x = :x WHERE x = :old", sql.Named("x", 5), sql.Named("old", 1))
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := res.RowsAffected(); n != 3 {
		t.Fatalf("RowsAffected = %d, want 3", n)
	}
}

func TestTransactions(t *testing.T) { eachOpener(t, testTransactions) }

func testTransactions(t *testing.T, o opener, p *Pool) {
	db := open(t, o, "/t.db")
	if _, err := db.Exec("CREATE TABLE t (x)"); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("INSERT INTO t VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	tx, err = db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("INSERT INTO t VALUES (2)"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var sum int
	if err := db.QueryRow("SELECT sum(x) FROM t").Scan(&sum); err != nil || sum != 2 {
		t.Fatalf("sum = %d, %v, want 2", sum, err)
	}
}

func TestStatements(t *testing.T) { eachOpener(t, testStatements) }

func testStatements(t *testing.T, o opener, p *Pool) {
	db := open(t, o, "/s.db")
	if _, err := db.Exec("CREATE TABLE a (x); CREATE TABLE b (y); INSERT INTO a VALUES (1); -- done"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Query("SELECT 1; SELECT 2"); !errors.Is(err, wire.ErrMultiple) {
		t.Fatalf("a query of two statements: %v", err)
	}
	if _, err := db.Exec("INSERT INTO a VALUES (?); INSERT INTO b VALUES (?)", 1, 2); !errors.Is(err, wire.ErrMultiple) {
		t.Fatalf("two statements with arguments: %v", err)
	}
	var e *Error
	if _, err := db.Exec("INSERT INTO nowhere VALUES (1)"); !errors.As(err, &e) || e.Code() != 1 {
		t.Fatalf("a table that does not exist: %v", err)
	}
	if _, err := db.Exec("CREATE UNIQUE INDEX ax ON a (x)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO a VALUES (?)", 1); !errors.As(err, &e) || e.ExtendedCode() != 2067 {
		t.Fatalf("a duplicate: %v, want SQLITE_CONSTRAINT_UNIQUE", err)
	}
	// A statement SQLite prepared again after the schema changed gives its new columns.
	st, err := db.Prepare("SELECT * FROM a")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, err := db.Exec("ALTER TABLE a ADD COLUMN z"); err != nil {
		t.Fatal(err)
	}
	rows, err := st.Query()
	if err != nil {
		t.Fatal(err)
	}
	cols, _ := rows.Columns()
	rows.Close()
	if !slices.Equal(cols, []string{"x", "z"}) {
		t.Fatalf("columns after ALTER TABLE = %q", cols)
	}
}

func TestWALPersists(t *testing.T) { eachOpener(t, testWALPersists) }

func testWALPersists(t *testing.T, o opener, p *Pool) {
	db, err := o.Open("/w.db?_pragma=foreign_keys(1)")
	if err != nil {
		t.Fatal(err)
	}
	var mode string
	if err := db.QueryRow("PRAGMA journal_mode").Scan(&mode); err != nil || mode != "wal" {
		t.Fatalf("journal_mode = %q, %v, want wal", mode, err)
	}
	if _, err := db.Exec("CREATE TABLE w (x); INSERT INTO w VALUES (7)"); err != nil {
		t.Fatal(err)
	}
	db.Close()
	db = open(t, o, "file:/w.db?mode=ro")
	var x int
	if err := db.QueryRow("SELECT x FROM w").Scan(&x); err != nil || x != 7 {
		t.Fatalf("x = %d, %v after reopening", x, err)
	}
	if _, err := db.Exec("INSERT INTO w VALUES (8)"); err == nil {
		t.Fatal("mode=ro wrote")
	}
	if !slices.Contains(p.Files(), "/w.db") {
		t.Fatalf("Files() = %q, want /w.db in it", p.Files())
	}
}

func TestEncrypted(t *testing.T) { eachOpener(t, testEncrypted) }

func testEncrypted(t *testing.T, o opener, p *Pool) {
	key := bytes.Repeat([]byte{7}, 32)
	db, err := o.OpenEncrypted("/e.db", key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE TABLE e (secret TEXT); INSERT INTO e VALUES ('hidden words')"); err != nil {
		t.Fatal(err)
	}
	db.Close()
	raw := p.util.Call("exportFile", "/e.db")
	file := make([]byte, raw.Length())
	js.CopyBytesToGo(file, raw)
	if bytes.HasPrefix(file, []byte("SQLite format 3\x00")) || bytes.Contains(file, []byte("hidden words")) {
		t.Fatal("the file on disk is plain SQLite")
	}
	if db, err := o.Open("/e.db"); err == nil {
		db.Close()
		t.Fatal("opened the encrypted database without its key")
	}
	if db, err := o.OpenEncrypted("/e.db", bytes.Repeat([]byte{8}, 32)); err == nil {
		db.Close()
		t.Fatal("opened the encrypted database with another key")
	}
	db, err = o.OpenEncrypted("/e.db", key)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var s string
	if err := db.QueryRow("SELECT secret FROM e").Scan(&s); err != nil || s != "hidden words" {
		t.Fatalf("secret = %q, %v", s, err)
	}
}

func TestRemove(t *testing.T) {
	p, _ := install(t)
	db := open(t, p, "/gone.db?_pragma=journal_mode(delete)")
	if _, err := db.Exec("CREATE TABLE g (x)"); err != nil {
		t.Fatal(err)
	}
	db.Close()
	if err := p.Remove("gone.db"); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(p.Files(), "/gone.db") {
		t.Fatal("the file is still there")
	}
	if err := p.Remove("/gone.db"); err == nil {
		t.Fatal("removed a file twice")
	}
}

func TestPauseResume(t *testing.T) {
	p, _ := install(t)
	db := open(t, p, "/p.db")
	if _, err := db.Exec("CREATE TABLE p (x)"); err != nil {
		t.Fatal(err)
	}
	if err := p.Pause(); err == nil {
		t.Fatal("paused with a database open")
	}
	db.Close()
	if err := p.Pause(); err != nil {
		t.Fatal(err)
	}
	if err := p.Resume(context.Background()); err != nil {
		t.Fatal(err)
	}
	db = open(t, p, "/p.db")
	if _, err := db.Exec("INSERT INTO p VALUES (1)"); err != nil {
		t.Fatal(err)
	}
}

// holder runs in a worker of its own: it writes a database into a pool and
// holds the pool until told to let it go.
const holder = `self.onmessage = async (e) => {
  importScripts(e.data.script);
  const sqlite3 = await sqlite3InitModule({ locateFile: () => e.data.wasm, print: () => {} });
  const pool = await sqlite3.installOpfsSAHPoolVfs({ name: e.data.name });
  const db = new pool.OpfsSAHPoolDb("/kept.db");
  db.exec("CREATE TABLE k (x); INSERT INTO k VALUES (42)");
  db.close();
  self.onmessage = () => { pool.pauseVfs(); postMessage("released"); };
  postMessage("held");
};
`

func TestBusyWhileAnotherWorkerHoldsThePool(t *testing.T) {
	name := fmt.Sprintf("held%d", pools.Add(1))
	script := blobURL(engineJS, "text/javascript")
	wasm := blobURL(engineWasm, "application/wasm")
	boot := blobURL([]byte(holder), "text/javascript")
	defer revoke(script)
	defer revoke(wasm)
	defer revoke(boot)
	w := js.Global().Get("Worker").New(boot)
	defer w.Call("terminate")
	said := make(chan string, 2)
	onMessage := js.FuncOf(func(_ js.Value, args []js.Value) any {
		said <- args[0].Get("data").String()
		return nil
	})
	defer onMessage.Release()
	w.Set("onmessage", onMessage)
	w.Call("postMessage", map[string]any{"script": script, "wasm": wasm, "name": name})
	wait := func(want string) {
		t.Helper()
		select {
		case got := <-said:
			if got != want {
				t.Fatalf("the holder said %q, want %q", got, want)
			}
		case <-time.After(20 * time.Second):
			t.Fatalf("the holder did not say %q", want)
		}
	}
	wait("held")
	if _, err := Install(context.Background(), name, 8); !errors.Is(err, ErrBusy) {
		t.Fatalf("Install while another worker holds the pool: %v, want ErrBusy", err)
	}
	w.Call("postMessage", "release")
	wait("released")
	p, err := Install(context.Background(), name, 8)
	if err != nil {
		t.Fatalf("Install once the other worker let go: %v", err)
	}
	// The Install that failed kept the pool's files.
	db := open(t, p, "/kept.db")
	var x int
	if err := db.QueryRow("SELECT x FROM k").Scan(&x); err != nil || x != 42 {
		t.Fatalf("x = %d, %v, want 42", x, err)
	}
}

func TestTokenizers(t *testing.T) { eachOpener(t, testTokenizers) }

func testTokenizers(t *testing.T, o opener, p *Pool) {
	db := open(t, o, "/fts.db")
	if _, err := db.Exec("CREATE VIRTUAL TABLE zh USING fts5(body, tokenize='porter chinese1'); CREATE VIRTUAL TABLE ml USING fts5(body, tokenize='multilingual1')"); err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{"我们明天在北京开会", "the servers were running", "今天天气很好"} {
		if _, err := db.Exec("INSERT INTO zh VALUES (?)", body); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec("INSERT INTO ml VALUES (?)", body); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct{ table, query, want string }{
		{"zh", "北京", "我们明天在北京开会"},
		{"zh", "天气", "今天天气很好"},
		{"zh", "server", "the servers were running"},
		{"ml", "running", "the servers were running"},
	} {
		var got string
		if err := db.QueryRow("SELECT body FROM "+c.table+" WHERE "+c.table+" MATCH ?", c.query).Scan(&got); err != nil || got != c.want {
			t.Errorf("%s MATCH %q = %q, %v, want %q", c.table, c.query, got, err, c.want)
		}
	}
	// The offsets FTS5 marks are the tokenizer's, as package sqlite gives them
	// for the same text.
	var snippet string
	if err := db.QueryRow("SELECT highlight(zh, 0, '[', ']') FROM zh WHERE zh MATCH '北京'").Scan(&snippet); err != nil || snippet != "我们明天在[北]京开会" {
		t.Errorf("highlight = %q, %v", snippet, err)
	}
	if _, err := db.Exec("INSERT INTO zh(zh) VALUES ('integrity-check')"); err != nil {
		t.Errorf("integrity-check: %v", err)
	}
}

func TestRemoteBatches(t *testing.T) {
	p, _ := install(t)
	db := open(t, serve(t, p), "/batch.db")
	if _, err := db.Exec("CREATE TABLE n (i INTEGER PRIMARY KEY, s TEXT)"); err != nil {
		t.Fatal(err)
	}
	const count = 3*wire.BatchRows + 7
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for i := range count {
		if _, err := tx.Exec("INSERT INTO n VALUES (?, ?)", i, strings.Repeat("x", i%300)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	// Two queries of the same SQL at once: the second cannot take the first's
	// statement from the cache.
	outer, err := db.Query("SELECT i, s FROM n ORDER BY i")
	if err != nil {
		t.Fatal(err)
	}
	seen := 0
	for outer.Next() {
		var i int
		var s string
		if err := outer.Scan(&i, &s); err != nil {
			t.Fatal(err)
		}
		if i != seen || len(s) != i%300 {
			t.Fatalf("row %d = %d, %d bytes", seen, i, len(s))
		}
		seen++
		if seen == wire.BatchRows+1 {
			break
		}
	}
	outer.Close()
	for range 3 {
		var last int
		if err := db.QueryRow("SELECT i FROM n ORDER BY i DESC").Scan(&last); err != nil || last != count-1 {
			t.Fatalf("last = %d, %v", last, err)
		}
	}
	rows, err := db.Query("SELECT i FROM n ORDER BY i")
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for rows.Next() {
		n++
	}
	if err := rows.Err(); err != nil || n != count {
		t.Fatalf("read %d rows, %v, want %d", n, err, count)
	}
	// A prepared statement, queried and run more than once.
	st, err := db.Prepare("SELECT s FROM n WHERE i = ?")
	if err != nil {
		t.Fatal(err)
	}
	for _, i := range []int{5, 299, 301} {
		var s string
		if err := st.QueryRow(i).Scan(&s); err != nil || len(s) != i%300 {
			t.Fatalf("row %d: %d bytes, %v", i, len(s), err)
		}
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestRemoteFiles(t *testing.T) {
	p, _ := install(t)
	r := serve(t, p)
	ctx := context.Background()
	db := open(t, r, "/f.db?_pragma=journal_mode(delete)")
	if _, err := db.Exec("CREATE TABLE f (x)"); err != nil {
		t.Fatal(err)
	}
	db.Close()
	if err := r.Reserve(ctx, 12); err != nil {
		t.Fatal(err)
	}
	names, err := r.Files(ctx)
	if err != nil || !slices.Contains(names, "/f.db") {
		t.Fatalf("Files() = %q, %v", names, err)
	}
	if err := r.Remove(ctx, "f.db"); err != nil {
		t.Fatal(err)
	}
	if err := r.Remove(ctx, "f.db"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Remove of a file that is gone: %v, want fs.ErrNotExist", err)
	}
}

func TestRemoteWorkerGone(t *testing.T) {
	p, _ := install(t)
	page, worker := pipe()
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Serve(ctx, p, worker) }()
	r := remote.Dial(page)
	db, err := r.Open("/gone.db")
	if err != nil {
		t.Fatal(err)
	}
	stop()
	<-done
	close(worker.out)
	if _, err := db.Exec("CREATE TABLE g (x)"); !errors.Is(err, remote.ErrWorkerGone) {
		t.Fatalf("Exec after the worker went: %v, want remote.ErrWorkerGone", err)
	}
	db.Close()
}
