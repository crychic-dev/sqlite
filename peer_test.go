// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package sqlite

import (
	"bufio"
	"context"
	"database/sql"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/testrecord"
	"github.com/liustack/sqlite/internal/vfs"
)

// The peer helper runs the statements it reads from its standard input, one
// per line, on one connection to the database named in its environment. For
// each it prints the rows, the columns of a row joined by "|", or the
// error, and then peerDone.
//
// The line peerCheckpoints is not a statement: the first one has the helper
// watch the checkpoints the driver runs in its process (watchCheckpoints),
// and each prints how many it saw and the longest, in nanoseconds, joined
// by "|".
//
// With peerRecordEnv set, the helper sends what happened in it as it runs
// (testrecord), mixed with what it prints: the waits of its connection in the
// busy handler, the sleeps SQLite asks between tries to start a read of the
// WAL, its checkpoints, its calls on the files of the database over 5ms, the
// stalls of the process and the pauses of the collector. The line
// peerRecordEnd sends what is left, and the helper sends no more.
//
// The helper runs peerHooks first, when it is set: a build with the tag
// sqlite_testhooks sets the hooks of the VFS there (hooks_test.go).
const (
	peerEnv         = "SQLITE_TEST_PEER_DB"
	peerRecordEnv   = "SQLITE_TEST_PEER_RECORD"
	peerDone        = "--done--"
	peerCheckpoints = "--checkpoints--"
	peerRecordEnd   = "--record-end--"
)

// PeerEnv and PeerHelper are for TestMain, which is in the other test package.
const PeerEnv = peerEnv

var PeerHelper = peerHelper

// peerHooks is run by the helper first, nil for nothing.
var peerHooks func()

// peerBeforeIO, when peerHooks sets it, is run by a recorded helper before
// each call on the files of the database (vfs.SetIOWatch), and may hold it
// up there.
var peerBeforeIO func(path string, op vfs.Op)

func peerHelper(dsn string) int {
	ctx := context.Background()
	if peerHooks != nil {
		peerHooks()
	}
	var rec *peerRecord
	if os.Getenv(peerRecordEnv) != "" {
		rec = startPeerRecord(dsn)
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		fmt.Println(err)
		return 1
	}
	var conn *sql.Conn
	var watch *checkpointWatch
	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		switch in.Text() {
		case peerCheckpoints:
			if watch == nil {
				watch = watchCheckpoints("")
				if rec != nil {
					watch.recordTo(&rec.Record)
				}
			}
			c := watch.now()
			fmt.Printf("%d|%d\n%s\n", c.n, int64(c.longest), peerDone)
			continue
		case peerRecordEnd:
			if rec != nil {
				rec.end()
				rec = nil
			}
			fmt.Println(peerDone)
			continue
		}
		// A connection that failed is dropped by database/sql: the next
		// statement takes a new one.
		if conn == nil {
			if conn, err = db.Conn(ctx); err != nil {
				fmt.Printf("error: %v\n%s\n", err, peerDone)
				conn = nil
				continue
			}
			if rec != nil {
				rec.watch(conn)
			}
		}
		err := peerRun(ctx, conn, in.Text())
		if rec != nil {
			rec.sleeps.flush(&rec.Record)
		}
		if err != nil {
			fmt.Printf("error: %v\n", err)
			conn.Close()
			conn = nil
		}
		fmt.Println(peerDone)
	}
	return 0
}

// A peerRecord is what the peer helper sends of what happened in it
// (peerRecordEnv).
type peerRecord struct {
	testrecord.Record
	stop   func()
	sleeps sleepRun
}

// startPeerRecord starts the record of the peer helper of dsn: the stalls of
// the process, the calls on the files in the directory of the database, and
// what is added later, sent on the standard output each 5ms.
func startPeerRecord(dsn string) *peerRecord {
	r := &peerRecord{}
	name, _, _ := strings.Cut(strings.TrimPrefix(dsn, "file:"), "?")
	ended, began := r.IOWatch(filepath.Dir(name))
	if before := peerBeforeIO; before != nil {
		record := began
		began = func(path string, op vfs.Op, start time.Time) {
			before(path, op)
			record(path, op, start)
		}
	}
	vfs.SetIOWatch(ended, began)
	stopBeat := r.StartBeat()
	stopSend := r.SendAs(os.Stdout, "the other process: ")
	r.stop = func() {
		stopBeat()
		stopSend()
	}
	return r
}

// watch has the record tell of the waits of sc in the busy handler and of
// the sleeps SQLite asks of it.
func (r *peerRecord) watch(sc *sql.Conn) {
	w := &connWaits{who: "its connection"}
	sc.Raw(func(dc any) error {
		c := dc.(*conn)
		c.c.SetBusy(func(sleep time.Duration, late bool, interrupted <-chan struct{}, reserve func() bool) (bool, bool) {
			start := time.Now()
			again, polled := c.busyWait(sleep, late, interrupted, reserve)
			w.note(&r.Record, start, time.Now(), polled)
			return again, polled
		}, c.noteLock)
		c.c.SetSleep(func(d time.Duration, reserve func() bool) {
			start, took := time.Now(), false
			// A step that does not write main gets a nil reserve, and
			// sleepRead must see that nil, not a wrapper around it.
			watched := reserve
			if reserve != nil {
				watched = func() bool {
					ok := reserve()
					took = took || ok
					return ok
				}
			}
			c.sleepRead(d, watched)
			r.sleeps.note(&r.Record, start, time.Now(), took)
		})
		return nil
	})
}

// end sends what is left, and stops the record.
func (r *peerRecord) end() {
	r.sleeps.flush(&r.Record)
	r.stop()
}

// A sleepRun is the run of sleeps SQLite asks of a connection between tries
// to start a read of the WAL: those that follow each other within 5ms are
// one, as a try between two takes the time of the locks it takes.
type sleepRun struct {
	from, to time.Time
	n        int
	longest  time.Duration
	took     bool // the connection took WAL_WRITE_LOCK as it slept
}

func (s *sleepRun) note(rec *testrecord.Record, from, to time.Time, took bool) {
	if s.n == 0 || from.Sub(s.to) >= 5*time.Millisecond {
		s.flush(rec)
		s.from = from
	}
	s.to, s.n, s.longest, s.took = to, s.n+1, max(s.longest, to.Sub(from)), s.took || took
}

func (s *sleepRun) flush(rec *testrecord.Record) {
	if s.n == 0 {
		return
	}
	what := ""
	if s.took {
		what = ", and its connection took WAL_WRITE_LOCK as it slept"
	}
	rec.Add(s.from, s.to, "SQLite slept %d times between tries to start a read of the WAL, the longest %s%s", s.n, testrecord.MS(s.longest), what)
	*s = sleepRun{}
}

func peerRun(ctx context.Context, conn *sql.Conn, q string) error {
	rows, err := conn.QueryContext(ctx, q)
	if err != nil {
		return err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return err
	}
	vals := make([]any, len(cols))
	for i := range vals {
		vals[i] = new(sql.NullString)
	}
	for rows.Next() {
		if err := rows.Scan(vals...); err != nil {
			return err
		}
		out := make([]string, len(vals))
		for i, v := range vals {
			out[i] = v.(*sql.NullString).String
		}
		fmt.Println(strings.Join(out, "|"))
	}
	return rows.Err()
}

// A peer is another process with the database open: this driver in the
// test binary run again, or the sqlite3 shell, which is SQLite's own VFS.
type peer struct {
	t       *testing.T
	cmd     *exec.Cmd
	in      io.WriteCloser
	out     *bufio.Reader
	stopped bool
	// rec, when not nil, gets what the peer sends of what happened in it
	// (startPeerRecorded).
	rec *record
}

// peerKinds are the peers the machine has.
func peerKinds() []string {
	kinds := []string{"driver"}
	if _, err := exec.LookPath("sqlite3"); err == nil {
		kinds = append(kinds, "sqlite3")
	}
	return kinds
}

func startPeer(t *testing.T, kind, path string) *peer {
	t.Helper()
	// It leaves the journal mode of the file as the test made it.
	return startPeerDSN(t, kind, path, "file:"+path+"?_pragma=journal_mode")
}

// startPeerDSN starts a peer that opens path, the driver with dsn.
func startPeerDSN(t *testing.T, kind, path, dsn string) *peer {
	t.Helper()
	return startPeerEnv(t, kind, path, dsn)
}

// startPeerRecorded starts a peer of this driver that opens dsn, with env
// added to its environment, and sends rec what happened in it
// (peerRecordEnv), each event told as of the other process.
func startPeerRecorded(t *testing.T, path, dsn string, rec *record, env ...string) *peer {
	t.Helper()
	p := startPeerEnv(t, "driver", path, dsn, append(env, peerRecordEnv+"=1")...)
	p.rec = rec
	return p
}

// startPeerEnv starts a peer that opens path, the driver with dsn and env
// added to its environment.
func startPeerEnv(t *testing.T, kind, path, dsn string, env ...string) *peer {
	t.Helper()
	var cmd *exec.Cmd
	if kind == "sqlite3" {
		// It waits for a lock as long as this driver does by default (5 s):
		// the shell alone waits for none, and gives "database is locked" as
		// soon as it meets one, as while a connection here closes and locks
		// the database to checkpoint.
		cmd = exec.Command("sqlite3", "-batch", "-cmd", ".timeout 5000", path)
	} else {
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		cmd = exec.Command(exe)
		// Every goroutine in the dump of a peer that hangs (stop).
		cmd.Env = append(os.Environ(), peerEnv+"="+dsn, "GOTRACEBACK=all")
		cmd.Env = append(cmd.Env, env...)
	}
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p := &peer{t: t, cmd: cmd, in: in, out: bufio.NewReader(out)}
	t.Cleanup(p.stop)
	return p
}

// do runs one statement in the peer and returns what it printed.
func (p *peer) do(q string) string {
	p.t.Helper()
	end := ""
	if p.cmd.Args[0] == "sqlite3" {
		end = ";\n.print " + peerDone
	}
	if _, err := io.WriteString(p.in, q+end+"\n"); err != nil {
		p.t.Fatalf("peer: %s: %v", q, err)
	}
	var b strings.Builder
	for {
		line, err := p.out.ReadString('\n')
		if err != nil {
			p.t.Fatalf("peer: %s: %v after %q", q, err, b.String())
		}
		if p.rec != nil && p.rec.Receive(strings.TrimSuffix(line, "\n")) {
			continue
		}
		if line == peerDone+"\n" {
			break
		}
		b.WriteString(line)
	}
	return strings.TrimSpace(b.String())
}

// endRecord has the peer send the rest of its record, and no more.
func (p *peer) endRecord() {
	p.t.Helper()
	p.want(peerRecordEnd, "")
}

// many runs q n times in the peer with no pause in between: they are sent
// without waiting for what the peer prints. It returns what the peer
// printed for each that printed something, an error or rows, and the
// longest time between the ends of two statements, or from the call to the
// end of the first: as the peer always has the next statement to run, that
// is about how long its slowest statement took.
func (p *peer) many(q string, n int) (printed []string, slowest time.Duration) {
	p.t.Helper()
	end := ""
	if p.cmd.Args[0] == "sqlite3" {
		end = ";\n.print " + peerDone
	}
	go func() {
		// A write that fails leaves the peer short of statements: the
		// reads below fail then.
		w := bufio.NewWriter(p.in)
		for range n {
			w.WriteString(q + end + "\n")
		}
		w.Flush()
	}()
	last := time.Now()
	for i := range n {
		var b strings.Builder
		for {
			line, err := p.out.ReadString('\n')
			if err != nil {
				p.t.Fatalf("peer: %s, %d of %d: %v after %q", q, i, n, err, b.String())
			}
			if p.rec != nil && p.rec.Receive(strings.TrimSuffix(line, "\n")) {
				continue
			}
			if line == peerDone+"\n" {
				break
			}
			b.WriteString(line)
		}
		now := time.Now()
		slowest = max(slowest, now.Sub(last))
		last = now
		if s := strings.TrimSpace(b.String()); s != "" {
			printed = append(printed, s)
		}
	}
	return printed, slowest
}

// up waits until the shell runs, before it reads the database: a newer
// shell reads it at its first statement, also one like SELECT 1.
func (p *peer) up() {
	p.t.Helper()
	if _, err := io.WriteString(p.in, ".print "+peerDone+"\n"); err != nil {
		p.t.Fatalf("peer: %v", err)
	}
	if line, err := p.out.ReadString('\n'); err != nil || line != peerDone+"\n" {
		p.t.Fatalf("peer: %q %v", line, err)
	}
}

// want runs one statement in the peer, which must print want.
func (p *peer) want(q, want string) {
	p.t.Helper()
	if got := p.do(q); got != want {
		p.t.Fatalf("peer: %s: %q, want %q", q, got, want)
	}
}

// stop ends the peer, which closes its connection. A peer still running
// 10 s after its input closed fails the test: it gets SIGQUIT where there
// is one, so that the test shows where its goroutines were, and is killed
// where there is none.
func (p *peer) stop() {
	if p.stopped {
		return
	}
	p.stopped = true
	p.in.Close()
	exited := make(chan struct{})
	go func() {
		p.cmd.Process.Wait()
		close(exited)
	}()
	select {
	case <-exited:
	case <-time.After(10 * time.Second):
		if err := p.cmd.Process.Signal(syscall.SIGQUIT); err != nil {
			p.cmd.Process.Kill()
		}
		// One that SIGQUIT does not end is killed. The output ends as the
		// peer exits.
		kill := time.AfterFunc(10*time.Second, func() { p.cmd.Process.Kill() })
		rest, _ := io.ReadAll(p.out)
		kill.Stop()
		<-exited
		p.cmd.Wait() // closes the pipes
		p.t.Fatalf("peer %d did not exit 10 s after its input closed:\n%s", p.cmd.Process.Pid, rest)
	}
	p.cmd.Wait() // closes the pipes
}
