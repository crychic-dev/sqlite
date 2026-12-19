// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package sqlite_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/liustack/sqlite"
)

func filePath(t *testing.T, name string) string {
	t.Helper()
	return filepath.ToSlash(filepath.Join(t.TempDir(), name))
}

func journalMode(t *testing.T, db *sql.DB) string {
	t.Helper()
	var mode string
	if err := db.QueryRow("PRAGMA journal_mode").Scan(&mode); err != nil {
		t.Fatal(err)
	}
	return mode
}

// A database opened with nothing but its name is in WAL mode. A DSN that
// names a journal mode gets that one.
func TestDefaultJournalMode(t *testing.T) {
	for _, c := range []struct{ query, want string }{
		{"", "wal"},
		{"?_pragma=journal_mode(delete)", "delete"},
		{"?_pragma=main.journal_mode(truncate)", "truncate"},
		{"?_pragma=JOURNAL_MODE(wal)", "wal"},
		{"?_pragma=synchronous(normal)", "wal"},
	} {
		db := openDB(t, "file:"+filePath(t, "j.db")+c.query)
		if _, err := db.Exec("CREATE TABLE t(a)"); err != nil {
			t.Fatal(err)
		}
		if got := journalMode(t, db); got != c.want {
			t.Errorf("%q: journal_mode is %s, want %s", c.query, got, c.want)
		}
	}
	// A bare file name, not a URI.
	db := openDB(t, filePath(t, "bare.db"))
	if got := journalMode(t, db); got != "wal" {
		t.Errorf("a bare file name: journal_mode is %s, want wal", got)
	}
	// A DSN that only asks for the journal mode leaves the file as it is.
	path := filePath(t, "asis.db")
	old := openDB(t, "file:"+path+"?_pragma=journal_mode(delete)")
	if _, err := old.Exec("CREATE TABLE t(a)"); err != nil {
		t.Fatal(err)
	}
	asis := openDB(t, "file:"+path+"?_pragma=journal_mode")
	if _, err := asis.Exec("INSERT INTO t VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	if got := journalMode(t, asis); got != "delete" {
		t.Errorf("_pragma=journal_mode: journal_mode is %s, want delete", got)
	}
}

// Connections that open a file at the same time, a new one or one with a
// rollback journal, all open: each asks for WAL, and SQLite gives a second
// one that asks meanwhile SQLITE_BUSY without waiting. So it is when the
// driver asks, and when the DSN does, in any spelling.
func TestJournalModeWALOpenedAtOnce(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{"new", "rollback", "new?_pragma=journal_mode(WAL)", "rollback?_pragma=journal_mode(WAL)", "new?_pragma=main.JOURNAL_MODE%20=%20'wal'"} {
		kind, query, _ := strings.Cut(kind, "?")
		if query != "" {
			query = "?" + query
		}
		for round := range 10 {
			path := filePath(t, "n.db")
			if kind == "rollback" {
				old := openDB(t, "file:"+path+"?_pragma=journal_mode(delete)")
				if _, err := old.Exec("CREATE TABLE t(a)"); err != nil {
					t.Fatal(err)
				}
				old.Close()
			}
			db := openDB(t, "file:"+path+query)
			start := make(chan struct{})
			errs := make(chan error, 32)
			var wg sync.WaitGroup
			for range 32 {
				wg.Go(func() {
					<-start
					c, err := db.Conn(ctx)
					if err == nil {
						_, err = c.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS t(a); INSERT INTO t VALUES (1)")
						c.Close()
					}
					errs <- err
				})
			}
			close(start)
			wg.Wait()
			close(errs)
			for err := range errs {
				if err != nil {
					t.Fatalf("%s file%s, round %d: %v", kind, query, round, err)
				}
			}
			if got := journalMode(t, db); got != "wal" {
				t.Fatalf("%s file%s, round %d: journal_mode is %s, want wal", kind, query, round, got)
			}
			db.Close()
		}
	}
}

// buy reads and then writes in one transaction.
func buy(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var n int
	if err := tx.QueryRow("SELECT n FROM stock").Scan(&n); err != nil {
		return err
	}
	if _, err := tx.Exec("UPDATE stock SET n = ?", n+1); err != nil {
		return err
	}
	return tx.Commit()
}

// With nothing but the name of the file, transactions that read and then
// write wait their turn: none fails and none is lost.
func TestDefaultTransactionsWaitTheirTurn(t *testing.T) {
	db := openDB(t, filePath(t, "t.db"))
	if _, err := db.Exec("CREATE TABLE stock(n); INSERT INTO stock VALUES (0)"); err != nil {
		t.Fatal(err)
	}
	const goroutines, each = 32, 20
	var wg sync.WaitGroup
	errs := make(chan error, goroutines*each)
	for range goroutines {
		wg.Go(func() {
			for range each {
				if err := buy(db); err != nil {
					errs <- err
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("a transaction that read and then wrote: %v", err)
	}
	var n int
	if err := db.QueryRow("SELECT n FROM stock").Scan(&n); err != nil || n != goroutines*each {
		t.Fatalf("stock is %d, %v: want %d", n, err, goroutines*each)
	}
}

// _txlock=deferred starts a transaction as SQLite does: one that read
// before another connection committed cannot write.
func TestTxlockDeferredStaysDeferred(t *testing.T) {
	db := openDB(t, "file:"+filePath(t, "d.db")+"?_txlock=deferred")
	if _, err := db.Exec("CREATE TABLE stock(n); INSERT INTO stock VALUES (0)"); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var n int
	if err := tx.QueryRow("SELECT n FROM stock").Scan(&n); err != nil {
		t.Fatal(err)
	}
	// It holds no write lock: another connection commits.
	if _, err := db.Exec("UPDATE stock SET n = 7"); err != nil {
		t.Fatalf("a write beside a deferred transaction that only read: %v", err)
	}
	_, err = tx.Exec("UPDATE stock SET n = ?", n+1)
	var e *sqlite.Error
	if !errors.As(err, &e) || e.Code() != sqlite.BUSY {
		t.Fatalf("a write from an old snapshot: %v, want SQLITE_BUSY", err)
	}
}

// A read-only transaction takes no write lock, and waits for no writer.
func TestDefaultReadOnlyTxBesideAWriter(t *testing.T) {
	db := openDB(t, filePath(t, "r.db"))
	if _, err := db.Exec("CREATE TABLE stock(n); INSERT INTO stock VALUES (3)"); err != nil {
		t.Fatal(err)
	}
	w, err := db.Begin() // holds the write lock
	if err != nil {
		t.Fatal(err)
	}
	defer w.Rollback()
	if _, err := w.Exec("UPDATE stock SET n = 4"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for range 2 { // two at once: neither holds what the other needs
		r, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			t.Fatalf("a read-only transaction beside a writer: %v", err)
		}
		defer r.Rollback()
		var n int
		if err := r.QueryRowContext(ctx, "SELECT n FROM stock").Scan(&n); err != nil || n != 3 {
			t.Fatalf("read %d, %v: want 3, what was committed", n, err)
		}
	}
}

// A connection SQLite opened read-only opens, reads and begins as before:
// the driver's settings ask it for nothing it cannot do, and its
// transactions wait for no writer.
func TestDefaultsOnAReadOnlyDatabase(t *testing.T) {
	path := filePath(t, "ro.db")
	setup := openDB(t, "file:"+path+"?_pragma=journal_mode(delete)")
	if _, err := setup.Exec("CREATE TABLE stock(n); INSERT INTO stock VALUES (3)"); err != nil {
		t.Fatal(err)
	}
	setup.Close()
	locked := filePath(t, "0444.db")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(locked, b, 0o444); err != nil {
		t.Fatal(err)
	}
	for _, dsn := range []string{
		"file:" + path + "?mode=ro",
		"file:" + path + "?immutable=1",
		"file:" + locked,
	} {
		db := openDB(t, dsn)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		// Two transactions at once: with a write lock each, the second
		// would wait for the first.
		var txs []*sql.Tx
		for range 2 {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("%s: Begin: %v", dsn, err)
			}
			var n int
			if err := tx.QueryRow("SELECT n FROM stock").Scan(&n); err != nil || n != 3 {
				t.Fatalf("%s: read %d, %v", dsn, n, err)
			}
			txs = append(txs, tx)
		}
		for _, tx := range txs {
			if err := tx.Commit(); err != nil {
				t.Fatalf("%s: Commit: %v", dsn, err)
			}
		}
		if got := journalMode(t, db); got != "delete" {
			t.Errorf("%s: journal_mode is %s: a read-only connection changed the file", dsn, got)
		}
		cancel()
		db.Close()
	}
}

// A database without a file keeps its own journal mode, and transactions
// work as before.
func TestDefaultsWithoutAFile(t *testing.T) {
	for _, c := range []struct{ dsn, mode string }{
		{":memory:", "memory"},
		{"", "memory"}, // SQLCipher requires SQLITE_TEMP_STORE=2 or 3.
		{"file:/defaults-memdb?vfs=memdb", "memory"},
	} {
		db := openDB(t, c.dsn)
		db.SetMaxOpenConns(1)
		if _, err := db.Exec("CREATE TABLE stock(n); INSERT INTO stock VALUES (0)"); err != nil {
			t.Fatalf("%q: %v", c.dsn, err)
		}
		if err := buy(db); err != nil {
			t.Fatalf("%q: %v", c.dsn, err)
		}
		if got := journalMode(t, db); got != c.mode {
			t.Errorf("%q: journal_mode is %s, want %s", c.dsn, got, c.mode)
		}
	}
}

// The PRAGMAs of the DSN run before the driver asks for WAL: a page size
// given for a new file is the page size of the file.
func TestDefaultJournalModeAfterThePragmas(t *testing.T) {
	db := openDB(t, "file:"+filePath(t, "p.db")+"?_pragma=page_size(8192)&_pragma=auto_vacuum(incremental)&_pragma=encoding('UTF-16le')")
	if _, err := db.Exec("CREATE TABLE t(a)"); err != nil {
		t.Fatal(err)
	}
	var size, vacuum int
	var encoding string
	if err := db.QueryRow("PRAGMA page_size").Scan(&size); err != nil || size != 8192 {
		t.Errorf("page_size is %d, %v: want 8192", size, err)
	}
	if err := db.QueryRow("PRAGMA auto_vacuum").Scan(&vacuum); err != nil || vacuum != 2 {
		t.Errorf("auto_vacuum is %d, %v: want 2", vacuum, err)
	}
	if err := db.QueryRow("PRAGMA encoding").Scan(&encoding); err != nil || encoding != "UTF-16le" {
		t.Errorf("encoding is %s, %v: want UTF-16le", encoding, err)
	}
	if got := journalMode(t, db); got != "wal" {
		t.Errorf("journal_mode is %s, want wal", got)
	}
}

// A file that cannot be put in WAL mode opens as it is: what the driver
// chooses never fails an open that SQLite's own settings would not.
func TestDefaultJournalModeThatCannotBeSet(t *testing.T) {
	if runtime.GOOS == "windows" || os.Getuid() == 0 {
		t.Skip("needs a directory that cannot be written")
	}
	dir := filepath.Join(t.TempDir(), "ro")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.ToSlash(filepath.Join(dir, "a.db"))
	setup := openDB(t, "file:"+path+"?_pragma=journal_mode(delete)")
	if _, err := setup.Exec("CREATE TABLE stock(n); INSERT INTO stock VALUES (3)"); err != nil {
		t.Fatal(err)
	}
	setup.Close()
	if err := os.Chmod(dir, 0o555); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(dir, 0o755)
	db := openDB(t, "file:"+path)
	var n int
	if err := db.QueryRow("SELECT n FROM stock").Scan(&n); err != nil || n != 3 {
		t.Fatalf("read %d, %v", n, err)
	}
	if got := journalMode(t, db); got != "delete" {
		t.Errorf("journal_mode is %s, want delete", got)
	}
}

// While another connection keeps the file to itself, a connection with a
// busy timeout of its own opens within that timeout.
func TestDefaultJournalModeBesideALock(t *testing.T) {
	path := filePath(t, "l.db")
	holder := openDB(t, "file:"+path+"?_pragma=journal_mode(delete)")
	ctx := context.Background()
	hc, err := holder.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer hc.Close()
	if _, err := hc.ExecContext(ctx, "CREATE TABLE t(a); BEGIN EXCLUSIVE"); err != nil {
		t.Fatal(err)
	}
	defer hc.ExecContext(ctx, "ROLLBACK")
	db := openDB(t, "file:"+path+"?_pragma=busy_timeout(0)")
	start := time.Now()
	c, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("a connection beside a lock: %v", err)
	}
	c.Close()
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("the connection took %v to open with busy_timeout(0)", d)
	}
}

// A connection that only reads (PRAGMA query_only) begins a transaction and
// reads in it, as with BEGIN. Its writes fail as before.
func TestDefaultBeginWithQueryOnly(t *testing.T) {
	path := filePath(t, "q.db")
	setup := openDB(t, "file:"+path)
	if _, err := setup.Exec("CREATE TABLE stock(n); INSERT INTO stock VALUES (3)"); err != nil {
		t.Fatal(err)
	}
	db := openDB(t, "file:"+path+"?_pragma=query_only(1)")
	// The writer goes on beside it: the transaction holds no write lock.
	w, err := setup.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer w.Rollback()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("Begin with query_only: %v", err)
	}
	defer tx.Rollback()
	var n int
	if err := tx.QueryRow("SELECT n FROM stock").Scan(&n); err != nil || n != 3 {
		t.Fatalf("read %d, %v", n, err)
	}
	w.Rollback()
	_, err = tx.Exec("UPDATE stock SET n = 4")
	var e *sqlite.Error
	if !errors.As(err, &e) || e.Code() != sqlite.READONLY {
		t.Fatalf("a write with query_only: %v, want SQLITE_READONLY", err)
	}
	tx.Rollback()
	// The file is as it was: a connection that only reads changes no
	// journal mode.
	plain := filePath(t, "plain.db")
	old := openDB(t, "file:"+plain+"?_pragma=journal_mode(delete)")
	if _, err := old.Exec("CREATE TABLE stock(n)"); err != nil {
		t.Fatal(err)
	}
	ro := openDB(t, "file:"+plain+"?_pragma=query_only(1)")
	if got := journalMode(t, ro); got != "delete" {
		t.Errorf("journal_mode after a connection with query_only is %s, want delete", got)
	}

	// PRAGMA query_only on a connection that is open: Begin goes on too,
	// beside a writer that holds the write lock.
	c, err := setup.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.ExecContext(ctx, "PRAGMA query_only=1"); err != nil {
		t.Fatal(err)
	}
	w, err = setup.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer w.Rollback()
	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	tx2, err := c.BeginTx(ctx2, nil)
	if err != nil {
		t.Fatalf("Begin after PRAGMA query_only: %v", err)
	}
	if err := tx2.QueryRow("SELECT n FROM stock").Scan(&n); err != nil || n != 3 {
		t.Fatalf("read %d, %v", n, err)
	}
	tx2.Rollback()
	w.Rollback()

	// With query_only off again, the transactions of the connection wait
	// their turn again: while one is open, another writer waits. Also on a
	// connection that had query_only from its DSN.
	held := func(c *sql.Conn) {
		t.Helper()
		if _, err := c.ExecContext(ctx, "PRAGMA query_only=0"); err != nil {
			t.Fatal(err)
		}
		tx, err := c.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		if _, err := setup.ExecContext(short, "UPDATE stock SET n = 9"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("a writer beside a transaction after query_only=0: %v, want it to wait", err)
		}
		if _, err := tx.Exec("UPDATE stock SET n = 5"); err != nil {
			t.Fatal(err)
		}
	}
	held(c)
	fromDSN, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer fromDSN.Close()
	held(fromDSN)
}

// The PRAGMAs of the DSN hold after the driver asked for WAL, which runs a
// transaction: SQLite turns defer_foreign_keys off at the end of each.
func TestDefaultJournalModeKeepsDeferForeignKeys(t *testing.T) {
	path := filePath(t, "f.db")
	old := openDB(t, "file:"+path+"?_pragma=journal_mode(delete)")
	if _, err := old.Exec("CREATE TABLE parent(id INTEGER PRIMARY KEY); CREATE TABLE child(p REFERENCES parent(id))"); err != nil {
		t.Fatal(err)
	}
	old.Close()
	for _, kind := range []string{"a rollback journal", "WAL"} {
		db := openDB(t, "file:"+path+"?_pragma=foreign_keys(1)&_pragma=defer_foreign_keys(1)")
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec("INSERT INTO child VALUES (1); INSERT INTO parent VALUES (1); DELETE FROM child; DELETE FROM parent"); err != nil {
			t.Fatalf("a file with %s, the first transaction of a connection: %v", kind, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		db.Close()
	}
}
