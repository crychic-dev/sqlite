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
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite"
)

// helperEnv names the database a helper process runs the shell on, with
// its standard input, as the command does.
const helperEnv = "SQLITE_SHELL_TEST_DB"

func TestMain(m *testing.M) {
	if dsn := os.Getenv(helperEnv); dsn != "" {
		os.Exit(helper(dsn))
	}
	os.Exit(m.Run())
}

func helper(dsn string) int {
	db, err := sqlite.Open(dsn)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer db.Close()
	err = Run(context.Background(), db, nil, os.Stdin, os.Stdout, os.Stderr)
	var e *ExitError
	if errors.As(err, &e) {
		return e.Code
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

// The shell of another process writes while the server writes from 64
// goroutines with no pause, and neither gets database is locked: the
// shell's writes go through the driver as the server's do, autocommit, in
// BEGIN IMMEDIATE, and in a BEGIN that writes first.
//
// Both commit with synchronous=NORMAL, as the tests of the root package
// across processes do: with FULL each commit waits for the disk.
func TestOtherProcessShellWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	dsn := "file:" + path + "?_pragma=synchronous(normal)"
	db := openDB(t, dsn)
	for _, q := range []string{`CREATE TABLE s(x INTEGER)`, `CREATE TABLE c(x INTEGER)`} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), helperEnv+"="+dsn)
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}

	w := startWriters(db, 64)
	time.Sleep(300 * time.Millisecond)
	const n = 30
	for i := range n {
		var q string
		switch i % 3 {
		case 0:
			q = "INSERT INTO c VALUES (1);\n"
		case 1:
			q = "BEGIN IMMEDIATE;\nINSERT INTO c VALUES (2);\nCOMMIT;\n"
		case 2:
			q = "BEGIN;\nINSERT INTO c VALUES (3);\nUPDATE c SET x = x + 0 WHERE x = 3;\nCOMMIT;\n"
		}
		if _, err := in.Write([]byte(q)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	in.Write([]byte("SELECT count(*) FROM c;\n"))
	in.Close()
	waitErr := cmd.Wait()
	w.end(t)
	t.Logf("this process wrote %d rows and got database is locked %d times", w.writes.Load(), w.locked.Load())
	if waitErr != nil || errOut.Len() > 0 {
		t.Errorf("the shell: %v, stderr:\n%s", waitErr, errOut.String())
	}
	if want := fmt.Sprintf("%d\n", n); out.String() != want {
		t.Errorf("the shell wrote %q, want %q", out.String(), want)
	}
	if k := w.locked.Load(); k > 0 {
		t.Errorf("this process got database is locked %d times", k)
	}
}

// writers are goroutines that insert a row into s each, again and again,
// until end.
type writers struct {
	stop   chan struct{}
	wg     sync.WaitGroup
	writes atomic.Int64
	locked atomic.Int64
	failed atomic.Value // the first error that is not database is locked
}

func startWriters(db *sql.DB, n int) *writers {
	w := &writers{stop: make(chan struct{})}
	for range n {
		w.wg.Go(func() {
			for {
				select {
				case <-w.stop:
					return
				default:
				}
				_, err := db.Exec(`INSERT INTO s VALUES (1)`)
				var e *sqlite.Error
				switch {
				case err == nil:
					w.writes.Add(1)
				case errors.As(err, &e) && e.Code() == sqlite.BUSY:
					w.locked.Add(1)
				default:
					w.failed.CompareAndSwap(nil, err)
					return
				}
			}
		})
	}
	return w
}

func (w *writers) end(t *testing.T) {
	t.Helper()
	close(w.stop)
	w.wg.Wait()
	if err := w.failed.Load(); err != nil {
		t.Fatalf("a writer of this process: %v", err)
	}
}

// A statement of many lines, with a ';' in the strings of each, is read
// once when it ends, not again at every line: one sqlite3_complete for each
// line with a ';', and one Split.
func TestLongStatementReadOnce(t *testing.T) {
	db := openDB(t, filepath.Join(t.TempDir(), "test.db"))
	var completes, splits int
	defer func(c func(string) (bool, error), s func(string) ([]string, string, bool, error)) {
		completeSQL, splitSQL = c, s
	}(completeSQL, splitSQL)
	c, s := completeSQL, splitSQL
	completeSQL = func(sql string) (bool, error) { completes++; return c(sql) }
	splitSQL = func(sql string) ([]string, string, bool, error) { splits++; return s(sql) }
	const lines = 2000
	var in strings.Builder
	in.WriteString("CREATE TABLE t(a);\nINSERT INTO t VALUES\n")
	for i := range lines {
		fmt.Fprintf(&in, "('row %d; with a semicolon'),\n", i)
	}
	in.WriteString("('last');\nSELECT count(*) FROM t;\n")
	out, errOut, err := runShell(t, db, nil, in.String())
	if err != nil || errOut != "" || out != fmt.Sprintf("%d\n", lines+1) {
		t.Fatalf("Run %v, stdout %q, stderr %q", err, out, errOut)
	}
	if completes > lines+3 || splits != 3 {
		t.Errorf("%d sqlite3_complete and %d Split for %d lines", completes, splits, lines+3)
	}
}
