// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package shell

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/liustack/sqlite"
)

// started is a function of SQL, started(), that closes the channel it
// gives once the first time it is called, so that a test interrupts a
// statement that runs.
func started() (sqlite.Option, <-chan struct{}) {
	c := make(chan struct{})
	var once sync.Once
	return sqlite.WithFunction("started", 0, func([]driver.Value) (driver.Value, error) {
		once.Do(func() { close(c) })
		return int64(1), nil
	}), c
}

// endless never ends until it is interrupted, once it called started().
const endless = "WITH RECURSIVE r(i) AS (SELECT started() UNION ALL SELECT i+1 FROM r) SELECT count(*) FROM r;\n"

// interruptOnce sends one interrupt on c once begun is closed, and gives
// it again so that it returns only once the session took the first.
func interruptOnce(c chan<- struct{}, begun <-chan struct{}) {
	go func() {
		<-begun
		c <- struct{}{}
		select {
		case c <- struct{}{}:
		case <-time.After(time.Second):
		}
	}()
}

// An interrupt ends the statement that runs, not the session.
func TestInterrupt(t *testing.T) {
	opt, begun := started()
	db := openDB(t, filepath.Join(t.TempDir(), "test.db"), opt)
	interrupt := make(chan struct{})
	interruptOnce(interrupt, begun)
	ctx := WithInterrupt(context.Background(), interrupt)
	out, errOut, err := runShellCtx(ctx, db, []string{"-interactive"}, endless+"SELECT 'after';\n")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !strings.Contains(errOut, "Error near line 1: interrupted\n") {
		t.Errorf("stderr %q, want the interrupt", errOut)
	}
	if !strings.Contains(out, "after") {
		t.Errorf("the session ended at the interrupt: %q", out)
	}
}

// An interrupt stops a .read, and every .read it is in, as in the sqlite3
// shell: the lines after the interrupted statement do not run.
func TestInterruptRead(t *testing.T) {
	opt, begun := started()
	dir := t.TempDir()
	db := openDB(t, filepath.Join(dir, "test.db"), opt)
	inner := filepath.Join(dir, "inner.sql")
	outer := filepath.Join(dir, "outer.sql")
	if err := os.WriteFile(inner, []byte(endless+"SELECT 'after inner';\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(outer, []byte(".read "+inner+"\nSELECT 'after outer';\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	interrupt := make(chan struct{})
	interruptOnce(interrupt, begun)
	ctx := WithInterrupt(context.Background(), interrupt)
	out, errOut, err := runShellCtx(ctx, db, []string{"-interactive"}, ".read "+outer+"\nSELECT 'next line';\n")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if strings.Contains(out, "after") {
		t.Errorf("lines after the interrupt ran: %q", out)
	}
	if !strings.Contains(out, "next line") {
		t.Errorf("the session ended at the interrupt: %q", out)
	}
	if !strings.Contains(errOut, "interrupted") {
		t.Errorf("stderr %q, want the interrupt", errOut)
	}
}

// interruptingWriter sends an interrupt on its second write, as a person
// who presses Ctrl-C while the rows go by.
type interruptingWriter struct {
	mu        sync.Mutex
	n         int
	interrupt chan<- struct{}
	b         bytes.Buffer
}

func (w *interruptingWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.n++
	if w.n == 2 {
		begun := make(chan struct{})
		close(begun)
		interruptOnce(w.interrupt, begun)
		// Long enough for the statement to see the interrupt.
		time.Sleep(100 * time.Millisecond)
	}
	return w.b.Write(p)
}

func fill(t *testing.T, db *sql.DB, n int) {
	t.Helper()
	if _, err := db.Exec("CREATE TABLE t(a INTEGER)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < ?) INSERT INTO t SELECT x FROM c", n); err != nil {
		t.Fatal(err)
	}
}

// A write the shell shows as interrupted wrote nothing, and one it shows
// as done wrote all: an interrupt as its rows are shown stops them, and does
// not leave the shell saying the write failed when it committed.
func TestInterruptReturning(t *testing.T) {
	db := openDB(t, filepath.Join(t.TempDir(), "test.db"))
	const n = 20000
	fill(t, db, n)
	interrupt := make(chan struct{})
	w := &interruptingWriter{interrupt: interrupt}
	var errOut bytes.Buffer
	ctx := WithInterrupt(context.Background(), interrupt)
	err := Run(ctx, db, nil, strings.NewReader("UPDATE t SET a = a + 1 RETURNING a;\n"), w, &errOut)
	var sum int64
	if err := db.QueryRow("SELECT sum(a) FROM t").Scan(&sum); err != nil {
		t.Fatal(err)
	}
	before := int64(n) * (n + 1) / 2
	shown := strings.Count(w.b.String(), "\n")
	if strings.Contains(errOut.String(), "near line 1: interrupted") {
		if sum != before {
			t.Errorf("shown as interrupted (%v, %q), but the update committed", err, errOut.String())
		}
		return
	}
	if note := strings.Contains(errOut.String(), "The statement ran to its end."); sum != before+n || shown >= n || !note {
		t.Errorf("Run %v %q: sum %d (before %d), %d rows shown of %d", err, errOut.String(), sum, before, shown, n)
	}
}

// An interrupt while the rows of a statement that ran to its end are shown
// stops the output. A read is then interrupted, and of a write the shell says
// that it is done.
func TestInterruptOutput(t *testing.T) {
	const n = 50000
	for sql, want := range map[string]string{
		"SELECT a FROM t;\n":                    "Error near line 1: interrupted\n",
		"UPDATE t SET a = a + 1 RETURNING a;\n": "Note: the output was stopped. The statement ran to its end.\n",
	} {
		for _, mode := range []string{"-box", "-list"} {
			db := openDB(t, filepath.Join(t.TempDir(), "test.db"))
			fill(t, db, n)
			interrupt := make(chan struct{})
			w := &interruptingWriter{interrupt: interrupt}
			var errOut bytes.Buffer
			ctx := WithInterrupt(context.Background(), interrupt)
			if err := Run(ctx, db, []string{"-interactive", mode}, strings.NewReader(sql+"SELECT 'next';\n"), w, &errOut); err != nil {
				t.Errorf("%s: Run %v", sql, err)
			}
			if errOut.String() != want {
				t.Errorf("%s %s: stderr %q, want %q", sql, mode, errOut.String(), want)
			}
			if out := w.b.String(); len(out) > 20000 || !strings.Contains(out[strings.LastIndex(out, "sqlite> ")-60:], "next") {
				t.Errorf("%s %s: %d bytes shown, the last %q", sql, mode, len(out), tail(out))
			}
			var sum int64
			if err := db.QueryRow("SELECT sum(a) FROM t").Scan(&sum); err != nil || (sum == n*(n+1)/2) != (sql[0] == 'S') {
				t.Errorf("%s: sum %d %v", sql, sum, err)
			}
		}
	}
}

// An interrupt stops .dump, which then ends as after an error.
func TestInterruptDump(t *testing.T) {
	db := openDB(t, filepath.Join(t.TempDir(), "test.db"))
	fill(t, db, 200000)
	interrupt := make(chan struct{})
	w := &interruptingWriter{interrupt: interrupt}
	var errOut bytes.Buffer
	ctx := WithInterrupt(context.Background(), interrupt)
	err := Run(ctx, db, nil, strings.NewReader(".dump\n"), w, &errOut)
	if exitText(err) != "exit 1" {
		t.Errorf("Run: %v, want exit 1", err)
	}
	if !strings.HasSuffix(w.b.String(), "ROLLBACK; -- due to errors\n") {
		t.Errorf("the dump does not end with a rollback: %q", tail(w.b.String()))
	}
	if errOut.String() != "Error: interrupted\nProgram interrupted.\n" {
		t.Errorf("stderr %q", errOut.String())
	}
}

func tail(s string) string {
	if len(s) > 200 {
		return s[len(s)-200:]
	}
	return s
}
