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
	dir := fmt.Sprintf("test%d", pools.Add(1))
	p, err := Install(context.Background(), dir)
	if err != nil {
		t.Fatal(err)
	}
	return p, dir
}

// An opener opens databases as a Pool does in the worker, or as a remote.Pool
// does from a page.
type opener interface {
	Open(dsn string) (*sql.DB, error)
	OpenEncrypted(dsn string, key []byte) (*sql.DB, error)
}

// eachOpener runs f on a directory of its own, opening the databases with a
// Pool of it, then with a remote.Pool that Serve answers over a pipe.
func eachOpener(t *testing.T, f func(t *testing.T, o opener, dir string)) {
	t.Run("pool", func(t *testing.T) {
		p, dir := install(t)
		f(t, p, dir)
	})
	t.Run("remote", func(t *testing.T) {
		p, dir := install(t)
		f(t, serve(t, p), dir)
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

func testValuesRoundTrip(t *testing.T, o opener, dir string) {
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

func testResultAndNamedParameters(t *testing.T, o opener, dir string) {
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

func testTransactions(t *testing.T, o opener, dir string) {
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

func testStatements(t *testing.T, o opener, dir string) {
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

func testWALPersists(t *testing.T, o opener, dir string) {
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
	if names := opfsNames(t, dir); !slices.Contains(names, "w.db") {
		t.Fatalf("the directory holds %q, want w.db", names)
	}
}

func TestEncrypted(t *testing.T) { eachOpener(t, testEncrypted) }

func testEncrypted(t *testing.T, o opener, dir string) {
	key := bytes.Repeat([]byte{7}, 32)
	db, err := o.OpenEncrypted("/e.db", key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE TABLE e (secret TEXT); INSERT INTO e VALUES ('hidden words')"); err != nil {
		t.Fatal(err)
	}
	db.Close()
	file := opfsRead(t, dir, "e.db")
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

// A database's files are files of the directory at their paths, and its
// journal and WAL go when it closes.
func TestFilesAtTheirPaths(t *testing.T) {
	p, dir := install(t)
	for _, dsn := range []string{"/rollback.db?_pragma=journal_mode(delete)", "/wal.db"} {
		db := open(t, p, dsn)
		if _, err := db.Exec("CREATE TABLE g (x); INSERT INTO g VALUES (1)"); err != nil {
			t.Fatal(err)
		}
		db.Close()
	}
	// A file: URI's path is percent-encoded.
	open(t, p, "file:/a%25b%3f.db?_pragma=journal_mode(delete)#fragment").Close()
	if names := opfsNames(t, dir); !slices.Equal(names, []string{"a%b?.db", "rollback.db", "wal.db"}) {
		t.Fatalf("the directory holds %q, want the three databases alone", names)
	}
	if _, err := p.Open("/missing/dir.db"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Open in a directory that is not there: %v, want fs.ErrNotExist", err)
	}
	if _, err := p.Open("file:/absent.db?mode=ro"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Open of an absent file with mode=ro: %v, want fs.ErrNotExist", err)
	}
}

// A directory that another context removes and makes again holds the
// databases made in it after: the VFS keeps directory handles, which name
// paths.
func TestDirectoryMadeAgain(t *testing.T) {
	p, dir := install(t)
	ctx := context.Background()
	d := opfsDir(t, dir)
	if _, err := await(ctx, d.Call("getDirectoryHandle", "acct", map[string]any{"create": true})); err != nil {
		t.Fatal(err)
	}
	db := open(t, p, "/acct/a.db")
	if _, err := db.Exec("CREATE TABLE a (x)"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := await(ctx, d.Call("removeEntry", "acct", map[string]any{"recursive": true})); err != nil {
		t.Fatal(err)
	}
	if _, err := await(ctx, d.Call("getDirectoryHandle", "acct", map[string]any{"create": true})); err != nil {
		t.Fatal(err)
	}
	db = open(t, p, "/acct/a.db")
	var n int
	if err := db.QueryRow("SELECT count(*) FROM sqlite_schema").Scan(&n); err != nil || n != 0 {
		t.Fatalf("%d tables, %v in the database made again, want 0", n, err)
	}
}

// A connection holds its database in the exclusive locking mode, as a
// connection of a process does, and lets it go as it closes.
func TestConnectionsShareTheFile(t *testing.T) {
	p, _ := install(t)
	a := open(t, p, "/two.db?_pragma=journal_mode(delete)")
	if _, err := a.Exec("CREATE TABLE s (x)"); err != nil {
		t.Fatal(err)
	}
	var e *Error
	if _, err := p.Open("/two.db?_pragma=journal_mode(delete)"); !errors.As(err, &e) || e.Code() != 5 {
		t.Fatalf("a second connection beside one in the exclusive locking mode: %v, want SQLITE_BUSY", err)
	}
	a.Close()
	b := open(t, p, "/two.db?_pragma=journal_mode(delete)")
	if _, err := b.Exec("INSERT INTO s VALUES (1)"); err != nil {
		t.Fatalf("a write once the first closed: %v", err)
	}
}

func TestAttach(t *testing.T) {
	p, _ := install(t)
	db := open(t, p, "/main.db")
	// The statements before ATTACH run once.
	if _, err := db.Exec("CREATE TABLE m (x); INSERT INTO m VALUES (1); ATTACH '/other.db' AS other; CREATE TABLE other.o (x); INSERT INTO other.o VALUES (5); DETACH other"); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM m").Scan(&n); err != nil || n != 1 {
		t.Fatalf("%d rows before ATTACH, %v, want 1", n, err)
	}
	// Temporary files, as a large sort or VACUUM makes, are in memory.
	if _, err := db.Exec("CREATE TEMP TABLE tmp (x); VACUUM"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("VACUUM INTO '/copy.db'"); err != nil {
		t.Fatalf("VACUUM INTO: %v", err)
	}
	if _, err := db.Exec("ATTACH ? AS again", "/again.db"); err != nil {
		t.Fatalf("ATTACH with an argument: %v", err)
	}
	db.Close()
	other := open(t, p, "/other.db")
	var x int
	if err := other.QueryRow("SELECT x FROM o").Scan(&x); err != nil || x != 5 {
		t.Fatalf("x = %d, %v in the attached database", x, err)
	}
	cp := open(t, p, "/copy.db")
	if err := cp.QueryRow("SELECT count(*) FROM m").Scan(&n); err != nil || n != 1 {
		t.Fatalf("%d rows in the copy, %v, want 1", n, err)
	}
}

// holder runs in a worker of its own and holds the file it is told of.
const holder = `self.onmessage = async (e) => {
  const dir = await (await navigator.storage.getDirectory()).getDirectoryHandle(e.data.dir);
  const sah = await (await dir.getFileHandle(e.data.name)).createSyncAccessHandle();
  self.onmessage = () => { sah.close(); postMessage("released"); };
  postMessage("held");
};
`

func TestBusyWhileAnotherContextHoldsTheFile(t *testing.T) {
	p, dir := install(t)
	db := open(t, p, "/kept.db")
	if _, err := db.Exec("CREATE TABLE k (x); INSERT INTO k VALUES (42)"); err != nil {
		t.Fatal(err)
	}
	db.Close()
	w, said := startWorker(t, holder)
	w.Call("postMessage", map[string]any{"dir": dir, "name": "kept.db"})
	said.wait(t, "held")
	if _, err := p.Open("/kept.db"); !errors.Is(err, ErrBusy) {
		t.Fatalf("Open while another worker holds the file: %v, want ErrBusy", err)
	}
	w.Call("postMessage", "release")
	said.wait(t, "released")
	db = open(t, p, "/kept.db")
	var x int
	if err := db.QueryRow("SELECT x FROM k").Scan(&x); err != nil || x != 42 {
		t.Fatalf("x = %d, %v, want 42", x, err)
	}
}

// crasher runs the engine in a worker of its own, runs the statements it is
// given on a database and stops there, for the test to end the worker with
// the database open, as a tab that is closed or crashes ends it.
const crasher = `self.onmessage = async (e) => {
  importScripts(e.data.script);
  const sqlite3 = await sqlite3InitModule({ locateFile: () => e.data.wasm, print: () => {} });
  const b = liustackSQLiteBridge(sqlite3);
  const vfs = await b.install(e.data.dir);
  const path = "/crash.db";
  await b.prepareFile(vfs, path, true, false);
  for (const s of ["-wal", "-journal"]) await b.prepareFile(vfs, path + s, true, true);
  const [rc, db] = b.open(path, 6, vfs);
  if (rc) return postMessage("open failed " + rc);
  for (const sql of e.data.sql) {
    if (b.exec(db, sql)[0]) return postMessage(sql + ": " + b.error(db)[1]);
  }
  postMessage("done");
};
`

// A database whose worker ended in the middle of a write opens as SQLite
// recovers it: a transaction that did not commit rolls back from the hot
// journal, and one that committed to the WAL stays.
func TestCrashRecovery(t *testing.T) {
	for _, c := range []struct {
		name string
		sql  []string
		want int
	}{
		{"journal", []string{
			"PRAGMA locking_mode=EXCLUSIVE", "PRAGMA journal_mode=DELETE", "PRAGMA cache_size=2",
			"CREATE TABLE t (x)", "INSERT INTO t VALUES (1)",
			"BEGIN", "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 2000) INSERT INTO t SELECT randomblob(500) FROM n",
		}, 1},
		{"wal", []string{
			"PRAGMA locking_mode=EXCLUSIVE", "PRAGMA journal_mode=WAL", "PRAGMA wal_autocheckpoint=0",
			"CREATE TABLE t (x)", "INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (2)",
		}, 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			p, dir := install(t)
			script := blobURL(append(append(append([]byte{}, engineJS...), '\n'), bridgeJS...), "text/javascript")
			wasm := blobURL(engineWasm, "application/wasm")
			defer revoke(script)
			defer revoke(wasm)
			w, said := startWorker(t, crasher)
			stmts := make([]any, len(c.sql))
			for i, s := range c.sql {
				stmts[i] = s
			}
			w.Call("postMessage", map[string]any{"script": script, "wasm": wasm, "dir": dir, "sql": stmts})
			said.wait(t, "done")
			w.Call("terminate")
			if c.name == "journal" {
				if names := opfsNames(t, dir); !slices.Contains(names, "crash.db-journal") || len(opfsRead(t, dir, "crash.db-journal")) == 0 {
					t.Fatalf("no hot journal after the crash: %q", names)
				}
			}
			// The ended worker's handles go a moment after.
			var db *sql.DB
			var err error
			for range 50 {
				if db, err = p.Open("/crash.db?_pragma=journal_mode"); !errors.Is(err, ErrBusy) {
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			var n int
			if err := db.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil || n != c.want {
				t.Fatalf("count = %d, %v, want %d", n, err, c.want)
			}
			var ok string
			if err := db.QueryRow("PRAGMA integrity_check").Scan(&ok); err != nil || ok != "ok" {
				t.Fatalf("integrity_check = %q, %v", ok, err)
			}
		})
	}
}

// said holds what a worker of startWorker posts.
type said chan string

func (s said) wait(t *testing.T, want string) {
	t.Helper()
	select {
	case got := <-s:
		if got != want {
			t.Fatalf("the worker said %q, want %q", got, want)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("the worker did not say %q", want)
	}
}

// startWorker starts a worker of source, ended as the test ends.
func startWorker(t *testing.T, source string) (js.Value, said) {
	t.Helper()
	boot := blobURL([]byte(source), "text/javascript")
	t.Cleanup(func() { revoke(boot) })
	w := js.Global().Get("Worker").New(boot)
	s := make(said, 4)
	onMessage := js.FuncOf(func(_ js.Value, args []js.Value) any {
		s <- args[0].Get("data").String()
		return nil
	})
	w.Set("onmessage", onMessage)
	t.Cleanup(func() {
		w.Call("terminate")
		onMessage.Release()
	})
	return w, s
}

// opfsDir is the directory dir of the origin private file system.
func opfsDir(t *testing.T, dir string) js.Value {
	t.Helper()
	ctx := context.Background()
	root, err := await(ctx, js.Global().Get("navigator").Get("storage").Call("getDirectory"))
	if err != nil {
		t.Fatal(err)
	}
	d, err := await(ctx, root.Call("getDirectoryHandle", dir))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// opfsNames lists the names in the directory dir, sorted.
func opfsNames(t *testing.T, dir string) []string {
	t.Helper()
	it := opfsDir(t, dir).Call("keys")
	var names []string
	for {
		next, err := await(context.Background(), it.Call("next"))
		if err != nil {
			t.Fatal(err)
		}
		if next.Get("done").Bool() {
			break
		}
		names = append(names, next.Get("value").String())
	}
	slices.Sort(names)
	return names
}

// opfsRead reads the file name of the directory dir, also one a handle holds.
func opfsRead(t *testing.T, dir, name string) []byte {
	t.Helper()
	ctx := context.Background()
	fh, err := await(ctx, opfsDir(t, dir).Call("getFileHandle", name))
	if err != nil {
		t.Fatal(err)
	}
	f, err := await(ctx, fh.Call("getFile"))
	if err != nil {
		t.Fatal(err)
	}
	buf, err := await(ctx, f.Call("arrayBuffer"))
	if err != nil {
		t.Fatal(err)
	}
	arr := js.Global().Get("Uint8Array").New(buf)
	out := make([]byte, arr.Length())
	js.CopyBytesToGo(out, arr)
	return out
}

func TestTokenizers(t *testing.T) { eachOpener(t, testTokenizers) }

func testTokenizers(t *testing.T, o opener, dir string) {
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
