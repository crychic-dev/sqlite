// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package shell

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"io"
	"net"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// A far is the terminal at the other end of a connection: what the test
// types, and what the session wrote.
type far struct {
	t    *testing.T
	conn net.Conn
	term *Terminal
	db   *sql.DB
	stop context.CancelFunc // ends the context of the session
	done chan error         // what Run gave

	mu  sync.Mutex
	out strings.Builder
	pos int // what expect read up to
}

// startFar runs a session on a new database over a connection in memory, as
// the doc of Terminal has it. started() of the database is as in started.
func startFar(t *testing.T, args ...string) (*far, <-chan struct{}) {
	t.Helper()
	opt, begun := started()
	db := openDB(t, filepath.Join(t.TempDir(), "test.db"), opt)
	fill(t, db, 3)
	near, conn := net.Pipe()
	ctx, stop := context.WithCancel(context.Background())
	f := &far{t: t, conn: conn, term: NewTerminal(near), db: db, stop: stop, done: make(chan error, 1)}
	go func() {
		b := make([]byte, 4096)
		for {
			n, err := conn.Read(b)
			f.mu.Lock()
			f.out.Write(b[:n])
			f.mu.Unlock()
			if err != nil {
				return
			}
		}
	}()
	go func() {
		f.done <- Run(WithoutFiles(ctx), db, args, f.term, f.term, f.term)
		near.Close()
	}()
	t.Cleanup(func() {
		stop()
		conn.Close()
		noListener(t)
	})
	return f, begun
}

// noListener waits until no goroutine reads a connection.
func noListener(t *testing.T) {
	t.Helper()
	b := make([]byte, 1<<20)
	for range 100 {
		if !bytes.Contains(b[:runtime.Stack(b, true)], []byte("lineedit.(*input)")) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Errorf("a goroutine still reads the connection:\n%s", b[:runtime.Stack(b, true)])
}

func (f *far) typed(s string) {
	f.t.Helper()
	if _, err := io.WriteString(f.conn, s); err != nil {
		f.t.Fatal(err)
	}
}

func (f *far) output() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.out.String()
}

// expect waits for text after the text of the expect before.
func (f *far) expect(text string) {
	f.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		out := f.output()
		if i := strings.Index(out[f.pos:], text); i >= 0 {
			f.pos += i + len(text)
			return
		}
		if time.Now().After(deadline) {
			f.t.Fatalf("no %q in what the session wrote:\n%q", text, tail(out))
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// ended waits for the end of the session.
func (f *far) ended() {
	f.t.Helper()
	select {
	case err := <-f.done:
		// What it writes to a connection that ended is lost, which is 1.
		if err != nil && exitText(err) != "exit 1" {
			f.t.Errorf("Run: %v", err)
		}
	case <-time.After(20 * time.Second):
		f.t.Fatalf("the session goes on: %q", tail(f.output()))
	}
}

// rows fails the test unless t has n rows and the write lock is free.
func (f *far) rows(n int) {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := f.db.ExecContext(ctx, "CREATE TABLE after(a)"); err != nil {
		f.t.Errorf("a write after the session: %v", err)
	}
	var got int
	if err := f.db.QueryRowContext(ctx, "SELECT count(*) FROM t").Scan(&got); err != nil || got != n {
		f.t.Errorf("%d rows, want %d: %v", got, n, err)
	}
}

// endlessLine is endless as it is typed.
var endlessLine = strings.TrimSuffix(endless, "\n") + "\r"

// A session over a connection: prompts, boxes, line ends of a terminal,
// Ctrl-C at the prompt, what is held of a statement, tabs, and Ctrl-D.
func TestTerminalSession(t *testing.T) {
	f, _ := startFar(t)
	f.expect("sqlite> ")
	f.typed("SELECT 1;\r")
	f.expect("│ 1 │\r\n")
	f.expect("sqlite> ")
	f.typed("SELECT junk\x03")
	f.expect("^C\r\n")
	f.expect("sqlite> ")
	f.typed("SELECT 'a\tb' ||\r")
	f.expect("   ...> ")
	f.typed("junk\x03")
	f.expect("^C\r\n")
	f.expect("   ...> ")
	f.typed("'c' AS x, length('" + strings.Repeat("\t", 5000) + "') AS n;\r")
	f.expect("│ a       bc │ 5000 │\r\n")
	f.typed("nonsense;\r")
	f.expect("Parse error near line 4: near \"nonsense\": syntax error\r\n")
	f.typed("INSERT INTO t VALUES (4);\r\x04")
	if err := <-f.done; err != nil {
		t.Errorf("Run: %v", err)
	}
	f.rows(4)
	if out := strings.ReplaceAll(f.output(), "\r\n", ""); strings.Contains(out, "\n") {
		t.Errorf("a line end without \\r: %q", out)
	}
}

// Ctrl-C while a statement runs interrupts it, and drops what was typed
// before it. What was typed after it, or with no Ctrl-C, is read next.
func TestTerminalInterrupt(t *testing.T) {
	f, begun := startFar(t)
	f.expect("sqlite> ")
	f.typed(endlessLine)
	<-begun
	f.typed("DELETE FROM t;\rDELETE ")
	f.typed("FROM t;\x03SELECT 'next';\r")
	f.expect("Error near line 1: interrupted\r\n")
	f.expect("│ next   │\r\n")
	// Lines typed ahead of a statement that ends run.
	f.typed("WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM r LIMIT 1000000) SELECT count(*) FROM r;\r")
	f.typed("INSERT INTO t VALUES (4);\rINSERT INTO t")
	f.expect("│  1000000 │\r\n")
	f.expect("sqlite> INSERT INTO t VALUES (4);")
	f.expect("sqlite> INSERT INTO t")
	f.typed(" VALUES (5);\r\x04")
	f.ended()
	f.rows(5)
}

// A Ctrl-C that comes in one read with the statement before it interrupts
// it. In a paste it is text, whenever it comes.
func TestTerminalInterruptOneRead(t *testing.T) {
	f, begun := startFar(t)
	f.expect("sqlite> ")
	f.typed(endlessLine + "\x03")
	f.expect("interrupted\r\n")
	f.typed(endlessLine)
	<-begun
	f.typed("\x1b[200~INSERT INTO t VALUES ('\x03')")
	f.typed(";\r\x1b[20")
	time.Sleep(50 * time.Millisecond)
	if strings.Contains(f.output()[f.pos:], "interrupted") {
		t.Error("a Ctrl-C in a paste interrupted the statement")
	}
	f.typed("1~")
	f.conn.Close()
	f.ended()
	f.rows(3)
}

// The end of the connection ends the session at once: the statement that
// runs is interrupted, its transaction is rolled back, and what was typed
// ahead does not run.
func TestTerminalHangup(t *testing.T) {
	f, begun := startFar(t)
	f.expect("sqlite> ")
	f.typed("BEGIN;\rDELETE FROM t;\r" + endlessLine)
	<-begun
	f.typed("COMMIT;\r")
	f.conn.Close()
	f.ended()
	f.rows(3)
}

// The connection ends as the session waits for the rest of a statement:
// what it holds does not run.
func TestTerminalHangupAtPrompt(t *testing.T) {
	f, _ := startFar(t)
	f.typed("DELETE FROM t\r")
	f.expect("...> ")
	f.typed("WHERE a")
	f.conn.Close()
	f.ended()
	f.rows(3)
}

// The context ends while a long result is shown to someone who reads slowly:
// the output stops after the piece under way, and the transaction is rolled
// back before the session writes anything more, which may wait for long.
func TestTerminalContextInOutput(t *testing.T) {
	db := openDB(t, filepath.Join(t.TempDir(), "test.db"))
	fill(t, db, 3)
	near, conn := net.Pipe()
	defer conn.Close()
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	done := make(chan error, 1)
	go func() {
		term := NewTerminal(near)
		done <- Run(ctx, db, nil, term, term, term)
		near.Close()
	}()
	go io.WriteString(conn, "BEGIN;\rDELETE FROM t;\r"+
		"WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM r LIMIT 200000) SELECT i, 'xxxxxxxxxx' FROM r;\r")
	r := bufio.NewReaderSize(conn, 16)
	for i := 0; i < 1000; {
		if b, err := r.ReadByte(); err != nil {
			t.Fatal(err)
		} else if b == 'x' {
			i++
		}
	}
	stop()
	time.Sleep(50 * time.Millisecond)
	// Up to the end of the marked pastes, the first thing after the rows.
	n := 0
	for {
		b, err := r.ReadByte()
		if err != nil {
			t.Fatal(err)
		}
		if b == 0x1b {
			break
		}
		n++
	}
	if n > 32<<10 {
		t.Errorf("%d bytes written after the end of the context", n)
	}
	f := &far{t: t, db: db}
	f.rows(3)
	select {
	case err := <-done:
		t.Errorf("Run ended with its last output not read: %v", err)
	default:
	}
	rest, _ := io.ReadAll(r)
	if err := <-done; err != nil || !strings.HasSuffix(string(rest), "\r\nNote: the open transaction was rolled back.\r\n") {
		t.Errorf("Run %v, the end %q", err, rest)
	}
	noListener(t)
}

// Ctrl-C while a result that is computed is shown stops it.
func TestTerminalInterruptOutput(t *testing.T) {
	f, _ := startFar(t)
	f.expect("sqlite> ")
	f.typed("WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM r LIMIT 300000) SELECT i, 'xxxxxxxxxx' FROM r;\r")
	f.expect("│ xxxxxxxxxx   │")
	f.typed("\x03SELECT 'next';\r")
	f.expect("\r\nError near line 1: interrupted\r\n")
	f.expect("│ next   │")
	if n := len(f.output()); n > 5<<20 {
		t.Errorf("%d bytes written", n)
	}
}

// The connection ends in the middle of a key, or of what looks like one that
// never ends: the session ends too.
func TestTerminalHangupInKey(t *testing.T) {
	for _, key := range []string{"\x1b", "\x1b[", "\x1b[" + strings.Repeat("0", 5<<20)} {
		f, _ := startFar(t)
		f.expect("sqlite> ")
		f.typed("BEGIN;\rDELETE FROM t;\r")
		f.expect("sqlite> DELETE FROM t;")
		f.expect("sqlite> ")
		sent := make(chan struct{})
		go func() { io.WriteString(f.conn, key); close(sent) }()
		select {
		case <-sent:
		case <-time.After(2 * time.Second):
		}
		f.conn.Close()
		f.ended()
		f.rows(3)
	}
}

// The end of the context ends the session also while it waits for a line.
func TestTerminalContext(t *testing.T) {
	f, _ := startFar(t)
	f.typed("BEGIN;\rDELETE FROM t;\rDELETE FROM t\r")
	f.expect("...> ")
	f.stop()
	f.ended()
	f.rows(3)
	if !strings.HasSuffix(f.output(), "\r\nNote: the open transaction was rolled back.\r\n") {
		t.Errorf("output %q", tail(f.output()))
	}
}

// More typed ahead than the Terminal holds waits in the connection, and is
// all there once the session reads on.
func TestTerminalAheadBound(t *testing.T) {
	f, _ := startFar(t, "-list")
	f.expect("sqlite> ")
	f.typed("WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM r LIMIT 3000000) SELECT count(*) FROM r;\r")
	const lines, size = 100, 60_000
	for range lines {
		f.typed("INSERT INTO t VALUES ('" + strings.Repeat("x", size) + "');\r")
	}
	f.typed("SELECT 'n' || count(*) || '-' || sum(length(a)) FROM t WHERE length(a) > 1;\r")
	f.expect("n100-6000000\r\n")

	// Hold more than that, and go: the goroutine that reads is gone too.
	f.typed(endlessLine)
	go io.WriteString(f.conn, strings.Repeat("x", 6<<20))
	time.Sleep(200 * time.Millisecond)
	f.stop()
	f.ended()
}

// With more typed ahead than the Terminal holds, the end of the connection and
// a Ctrl-C are seen as the lines before them run, not once all of them did.
func TestTerminalPastBound(t *testing.T) {
	for _, end := range []string{"close", "\x03"} {
		f, _ := startFar(t)
		f.expect("sqlite> ")
		f.typed("WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM r LIMIT 5000000) SELECT count(*) FROM r;\r")
		f.expect("count(*) FROM r;")
		const lines = 5000
		line := "INSERT INTO t VALUES ('" + strings.Repeat("x", 970) + "');\r"
		sent := make(chan struct{})
		go func() {
			defer close(sent)
			for range lines {
				if _, err := io.WriteString(f.conn, line); err != nil {
					return
				}
			}
			io.WriteString(f.conn, end)
		}()
		if end == "close" {
			// The Terminal is full, and the statement still runs.
			time.Sleep(200 * time.Millisecond)
			f.conn.Close()
		} else {
			<-sent
			f.typed("SELECT 'next';\r\x04")
		}
		f.ended()
		<-sent
		var n int
		if err := f.db.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil {
			t.Fatal(err)
		}
		n -= 3 // those of fill
		// What was past the bound as Ctrl-C came is 5000 lines less 4 MiB.
		most := 50
		if end != "close" {
			most = lines - 3500
		}
		if n > most {
			t.Errorf("%q: %d lines of %d ran, want at most %d", end, n, lines, most)
		}
		t.Logf("%q: %d lines ran", end, n)
	}
}

// With -batch the lines come through Read, with no prompt.
func TestTerminalBatch(t *testing.T) {
	f, begun := startFar(t, "-batch", "-csv")
	f.typed("SELECT 'a\tb',\r2;\r" + endlessLine)
	f.expect("\"a\tb\",2\r")
	<-begun
	f.typed("\x03DELETE FROM t;\r")
	f.expect("Program interrupted.\r\n")
	f.ended()
	f.rows(3)
	if strings.Contains(f.output(), "sqlite>") {
		t.Errorf("a prompt: %q", f.output())
	}
}

// While a line is read the program can write to the terminal, and the size
// can change.
func TestTerminalWrite(t *testing.T) {
	f, _ := startFar(t)
	f.expect("sqlite> ")
	f.typed("SELECT 12345")
	f.expect("12345")
	if _, err := io.WriteString(f.term, "the server stops\n"); err != nil {
		t.Fatal(err)
	}
	f.expect("\x1b[Jthe server stops\r\nsqlite> SELECT 12345")
	f.term.SetSize(0, 0)
	f.term.SetSize(10, 4)
	f.expect("\x1b[Jsqlite> SELECT 12345")
	f.typed("6;\r")
	f.expect("│ 123456 │\r\n")
}

// The other end is asked to mark what is pasted for the whole session, also
// while a statement runs, and no longer after it, or after a line read
// without a session.
func TestTerminalPasteMode(t *testing.T) {
	const on, off = "\x1b[?2004h", "\x1b[?2004l"
	for end, typed := range map[string]string{
		".quit": ".quit\r", "Ctrl-D": "\x04", "ctx": "", "ctx in a transaction": "BEGIN;\r",
	} {
		f, _ := startFar(t)
		f.expect(on + "sqlite> ")
		f.typed("SELECT 1;\rSELECT\r\x032;\r")
		f.expect("│ 2 │")
		f.expect("sqlite> ")
		if out := f.output(); strings.Contains(out, off) || strings.Count(out, on) != 1 {
			t.Errorf("the mode changed in the session: %q", out)
		}
		f.typed(typed)
		if strings.HasPrefix(end, "ctx") {
			if typed != "" {
				f.expect("sqlite> ")
			}
			f.stop()
		}
		f.ended()
		if out := f.output(); strings.Count(out, off) != 1 || strings.Contains(out[strings.Index(out, off):], on) {
			t.Errorf("%s: the mode is left on: %q", end, tail(out))
		}
	}

	near, conn := net.Pipe()
	go io.WriteString(conn, "main\r")
	read := make(chan string)
	go func() { b, _ := io.ReadAll(conn); read <- string(b) }()
	if _, err := NewTerminal(near).ReadLine("> "); err != nil {
		t.Error(err)
	}
	near.Close()
	if out := <-read; out != on+"> main\r\n"+off {
		t.Errorf("a line without a session: %q", out)
	}
}

// SetSize never waits, also while a write waits for the other end to read: a
// program calls it where it reads what the other end says.
func TestTerminalSetSizeBlocked(t *testing.T) {
	near, conn := net.Pipe()
	defer conn.Close()
	term := NewTerminal(near)
	written := make(chan error, 1)
	go func() {
		_, err := io.WriteString(term, "nobody reads this")
		written <- err
	}()
	time.Sleep(50 * time.Millisecond)
	set := make(chan struct{})
	go func() {
		for i := range 100 {
			term.SetSize(100+i, 24)
		}
		close(set)
	}()
	select {
	case <-set:
	case <-time.After(5 * time.Second):
		t.Error("SetSize waits for the write")
	}
	near.Close()
	if err := <-written; err == nil {
		t.Error("the write that nobody read gave no error")
	}
}

// Without a session a Terminal reads lines too, such as the name of the
// database to open, and its type may be of the program.
func TestTerminalEmbedded(t *testing.T) {
	near, conn := net.Pipe()
	term := struct{ *Terminal }{NewTerminal(near)}
	var out bytes.Buffer
	read := make(chan struct{})
	go func() { io.Copy(&out, conn); close(read) }()
	go io.WriteString(conn, "main\rSELECT 7;\r\x04")
	if name, err := term.ReadLine("database: "); name != "main" || err != nil {
		t.Errorf("ReadLine: %q %v", name, err)
	}
	db := openDB(t, filepath.Join(t.TempDir(), "test.db"))
	if err := Run(context.Background(), db, []string{"-list"}, term, term, term); err != nil {
		t.Errorf("Run: %v", err)
	}
	conn.Close()
	<-read
	noListener(t)
	if !strings.Contains(out.String(), "database: main\r\n") || !strings.Contains(out.String(), "\r\n7\r\n") {
		t.Errorf("output %q", out.String())
	}
}
