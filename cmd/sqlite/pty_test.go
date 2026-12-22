// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build linux || darwin

package main

import (
	"errors"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/liustack/sqlite"

	"golang.org/x/sys/unix"
)

// A session is the command run on the slave of a pseudo terminal, as a
// person runs it, and what it wrote there.
type session struct {
	t      *testing.T
	m, s   *os.File
	cmd    *exec.Cmd
	db     string // the database
	before *unix.Termios
	// closing ends the goroutine that reads m, which closes read.
	closing, read chan struct{}
	mu            sync.Mutex
	out           strings.Builder
	pos           int // what expect read up to
}

func startSession(t *testing.T, hist string) *session {
	return startCommand(t, hist, func(db string) *exec.Cmd { return exec.Command(os.Args[0], db) })
}

// startCommand is startSession with the command that command gives for the
// database.
func startCommand(t *testing.T, hist string, command func(db string) *exec.Cmd) *session {
	m, s := openPTY(t)
	t.Cleanup(func() { m.Close(); s.Close() })
	before, err := unix.IoctlGetTermios(int(m.Fd()), getTermios)
	if err != nil {
		t.Fatal(err)
	}
	db := filepath.Join(t.TempDir(), "test.db")
	cmd := command(db)
	cmd.Env = append(os.Environ(), mainEnv+"=1", "SQLITE_HISTORY="+hist)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = s, s, s
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Setctty: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p := &session{t: t, m: m, s: s, cmd: cmd, db: db, before: before,
		closing: make(chan struct{}), read: make(chan struct{})}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	})
	fds := []unix.PollFd{{Fd: int32(m.Fd()), Events: unix.POLLIN}}
	go func() {
		defer close(p.read)
		b := make([]byte, 4096)
		for {
			// A Read under way would keep the file open past its Close.
			for {
				select {
				case <-p.closing:
					return
				default:
				}
				if n, err := unix.Poll(fds, 20); n > 0 || err != nil && err != unix.EINTR {
					break
				}
			}
			n, err := m.Read(b)
			p.mu.Lock()
			p.out.Write(b[:n])
			p.mu.Unlock()
			if err != nil {
				return
			}
		}
	}()
	return p
}

// expect waits for text in what the command wrote after the text of the
// expect before.
func (p *session) expect(text string) {
	p.t.Helper()
	p.until(text, nil)
}

// until waits for text, and calls each 100ms while it waits.
func (p *session) until(text string, each func()) {
	p.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		p.mu.Lock()
		out := p.out.String()
		p.mu.Unlock()
		if i := strings.Index(out[p.pos:], text); i >= 0 {
			p.pos += i + len(text)
			return
		}
		if time.Now().After(deadline) {
			p.t.Fatalf("no %q in what the command wrote:\n%q", text, out)
		}
		if each != nil {
			each()
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// pasteOff fails the test unless the command, which ended, asked the terminal
// to mark what is pasted once, and then to stop.
func (p *session) pasteOff() {
	p.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		p.mu.Lock()
		out := p.out.String()
		p.mu.Unlock()
		on, off := strings.LastIndex(out, "\x1b[?2004h"), strings.LastIndex(out, "\x1b[?2004l")
		if off > on && on >= 0 && strings.Count(out, "\x1b[?2004h") == 1 {
			return
		}
		if time.Now().After(deadline) {
			p.t.Errorf("the terminal is left marking what is pasted: %q", out)
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// closeWindow closes the terminal, as a person closes its window.
func (p *session) closeWindow() {
	close(p.closing)
	<-p.read
	p.s.Close()
	p.m.Close()
}

func (p *session) typed(text string) {
	p.t.Helper()
	if _, err := p.m.WriteString(text); err != nil {
		p.t.Fatal(err)
	}
}

// restored fails the test when the terminal is not as it was before the
// command. It reads the mode through the master: the slave is revoked
// once the command, which leads its session, ended.
func (p *session) restored() {
	p.t.Helper()
	now, err := unix.IoctlGetTermios(int(p.m.Fd()), getTermios)
	if err != nil {
		p.t.Fatal(err)
	}
	if now.Iflag != p.before.Iflag || now.Oflag != p.before.Oflag || now.Lflag != p.before.Lflag || now.Cflag != p.before.Cflag {
		p.t.Errorf("the terminal is left in another mode: %+v, before %+v", now, p.before)
	}
}

// On a terminal: the prompts, a statement on two lines, the history,
// Ctrl-C at the prompt, Ctrl-C while a statement runs and Ctrl-D, and the
// terminal is as it was after.
func TestTerminal(t *testing.T) {
	hist := filepath.Join(t.TempDir(), "history")
	p := startSession(t, hist)
	p.expect("sqlite> ")
	p.typed(".mode list\r")
	p.expect("sqlite> ")
	p.typed("SELECT 1+1;\r")
	p.expect("2\r\n")
	p.expect("sqlite> ")
	p.typed("SELECT\r")
	p.expect("   ...> ")
	p.typed("3;\r")
	p.expect("3\r\n")
	p.expect("sqlite> ")
	// Up twice is "SELECT".
	p.typed("\x1b[A\x1b[A\r")
	p.expect("   ...> ")
	p.typed("4;\r")
	p.expect("4\r\n")
	p.expect("sqlite> ")
	p.typed("SELECT junk")
	p.expect("junk")
	p.typed("\x03")
	p.expect("^C\r\n")
	p.expect("sqlite> ")
	p.typed("SELECT 5;\r")
	p.expect("5\r\n")
	p.expect("sqlite> ")
	p.typed("WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM r) SELECT count(*) FROM r;\r")
	// Ctrl-C until it lands while the statement runs: one typed before
	// the terminal left raw mode is read at the next prompt.
	p.until("interrupted", func() { p.typed("\x03") })
	p.typed("SELECT 6;\r")
	p.expect("6\r\n")
	p.expect("sqlite> ")
	p.typed("\x04")
	if err := p.cmd.Wait(); err != nil {
		t.Errorf("the command: %v", err)
	}
	p.restored()
	p.pasteOff()
	b, err := os.ReadFile(hist)
	if err != nil {
		t.Fatal(err)
	}
	if h := string(b); !strings.HasPrefix(h, ".mode list\nSELECT 1+1;\nSELECT\n3;\nSELECT\n4;\nSELECT 5;\nWITH RECURSIVE") || strings.Contains(h, "junk") {
		t.Errorf("history:\n%s", h)
	}
}

// A signal that ends the command at the prompt, in raw mode, leaves the
// terminal as it was. A signal the command started with ignored, as SIGHUP
// under nohup, stays ignored.
func TestTerminalSignal(t *testing.T) {
	for _, sig := range []syscall.Signal{syscall.SIGTERM, syscall.SIGHUP} {
		p := startSession(t, filepath.Join(t.TempDir(), "history"))
		p.expect("sqlite> ")
		p.typed("SELECT")
		p.expect("SELECT")
		p.cmd.Process.Signal(sig)
		if signal.Ignored(sig) {
			// The command inherits what this process ignores. A handler of
			// the signal would have ended it within a second.
			time.Sleep(1500 * time.Millisecond)
			p.typed(" 7;\r")
			p.expect("│ 7 │\r\n")
			p.expect("sqlite> ")
			p.typed("\x04")
			if err := p.cmd.Wait(); err != nil {
				t.Errorf("the command after %v: %v", sig, err)
			}
			p.restored()
			continue
		}
		err := p.cmd.Wait()
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != sig {
			t.Errorf("the command ended with %v, want by %v", err, sig)
		}
		p.restored()
		p.pasteOff()
	}
}

// SIGQUIT ends the command with the stacks of its goroutines, as it ends a
// Go program, and leaves the terminal as it was, also while a statement
// runs.
func TestTerminalQuit(t *testing.T) {
	p := startSession(t, filepath.Join(t.TempDir(), "history"))
	p.expect("sqlite> ")
	p.typed("SELECT 1;\rWITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM r) SELECT count(*) FROM r;\r")
	p.until("goroutine 1", func() { p.typed("\x1c") })
	p.cmd.Wait()
	p.restored()
	p.pasteOff()
}

// What is pasted is what the database gets: tabs, control characters, long
// lines, a text of many lines, and lines that come while a statement runs,
// in a terminal that marks a paste and in one that does not.
func TestTerminalPaste(t *testing.T) {
	long := strings.Repeat("0123456\t9 abcde", 1<<16)
	want := []string{"a\tb\tc", "bell\x07 and \x1b[1mbold", long, "x\ty\n\n\tz" + long[:5000]}
	// slow runs for long enough that the lines after it come meanwhile.
	const slow = "WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM r LIMIT 1000000) SELECT count(*) FROM r;\r"
	text := "CREATE TABLE t(a);\r"
	for _, w := range want {
		text += slow + "INSERT INTO t VALUES ('" + strings.ReplaceAll(w, "\n", "\r") + "');\r"
	}
	for _, marked := range []bool{false, true} {
		p := startSession(t, filepath.Join(t.TempDir(), "history"))
		// A command that lost the end of the paste waits for more.
		late := time.AfterFunc(40*time.Second, func() { p.cmd.Process.Kill() })
		defer late.Stop()
		p.expect("sqlite> ")
		if marked {
			p.typed("\x1b[200~" + text + "\x1b[201~")
		} else {
			p.typed(text)
		}
		p.typed(".print the end\r\x04")
		if err := p.cmd.Wait(); err != nil {
			t.Errorf("the command: %v", err)
		}
		p.restored()
		db, err := sqlite.Open(p.db)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		for i, w := range want {
			var got string
			if err := db.QueryRow("SELECT a FROM t WHERE rowid = ?", i+1).Scan(&got); err != nil {
				t.Fatalf("marked %v, row %d: %v", marked, i, err)
			}
			if got != w {
				t.Errorf("marked %v, row %d has %d bytes that begin %.40q, pasted %d that begin %.40q", marked, i, len(got), got, len(w), w)
			}
		}
	}
}

// A long line that comes while a statement runs is whole: a terminal in the
// mode of a line at a time drops the end of it.
func TestTerminalPasteAhead(t *testing.T) {
	p := startSession(t, filepath.Join(t.TempDir(), "history"))
	p.expect("sqlite> ")
	p.typed("SELECT 'one';\rWITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM r LIMIT 8000000) SELECT count(*) FROM r;\r")
	p.expect("FROM r;\r\n")
	time.Sleep(100 * time.Millisecond)
	// Characters that a terminal acts on are text too: it marks the paste.
	p.typed("\x1b[200~CREATE TABLE t AS SELECT '" + strings.Repeat("\tx", 4998) + "\x13\x11\x15\x7f' AS a;\r\x1b[201~")
	p.expect("8000000")
	p.expect("sqlite> ")
	p.expect("sqlite> ")
	p.typed("SELECT 'n' || length(a) FROM t;\r")
	p.expect("n10000 ")
	p.typed("SELECT hex(substr(a, 9997)) FROM t;\r")
	p.expect("1311157F")
	p.typed("\x04")
	if err := p.cmd.Wait(); err != nil {
		t.Errorf("the command: %v", err)
	}
}

// The window of the terminal is closed with half a statement typed: that
// half does not run. SIGHUP is ignored here, as under nohup, or it would end
// the command first, most of the time.
func TestTerminalClosed(t *testing.T) {
	for _, args := range []string{"", "-batch"} {
		p := startCommand(t, filepath.Join(t.TempDir(), "history"), func(db string) *exec.Cmd {
			return exec.Command("/bin/sh", "-c", `trap "" HUP; exec "$0" $1 "$2"`, os.Args[0], args, db)
		})
		// What the command has not read is lost with the window: the table is
		// there first.
		p.typed("CREATE TABLE t AS SELECT 1 AS a; SELECT 'ma' || 'de';\r")
		p.expect("made")
		p.typed("DELETE FROM t\r")
		p.expect("DELETE FROM t\r\n")
		if args == "" {
			p.expect("...> ")
		}
		p.typed("WHERE a")
		p.expect("WHERE a")
		p.closeWindow()
		p.cmd.Wait()
		db, err := sqlite.Open(p.db)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		var n int
		if err := db.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil || n != 1 {
			t.Errorf("%q: %d rows left of 1: %v", args, n, err)
		}
	}
}
