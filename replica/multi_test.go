// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite"
	"github.com/liustack/sqlite/internal/replhook"
	"github.com/liustack/sqlite/internal/vfs"
	"github.com/liustack/sqlite/replica/internal/capture"
)

// procEnv names the variable that makes the test binary a proc: another
// process of the machine, which a test drives.
const procEnv = "REPLICA_TEST_PROC"

// A proc is another process of the test binary. It runs the commands a test
// sends it, one a line, and answers each with a line: "ok <result>" or
// "error <message>".
type proc struct {
	t   *testing.T
	cmd *exec.Cmd
	in  io.WriteCloser
	out *bufio.Scanner
}

// startProc starts a proc, with the credentials of cfg in its environment.
func startProc(t *testing.T, cfg config) *proc {
	t.Helper()
	otherProcess(t, cfg)
	cr, err := cfg.Credentials.Credentials(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, "-test.run=^$")
	cmd.Env = append(os.Environ(), procEnv+"=1",
		"AWS_ACCESS_KEY_ID="+cr.AccessKeyID, "AWS_SECRET_ACCESS_KEY="+cr.SecretAccessKey, "AWS_SESSION_TOKEN=")
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p := &proc{t: t, cmd: cmd, in: in, out: bufio.NewScanner(out)}
	t.Cleanup(p.kill)
	return p
}

// do runs a command in p and returns its result.
func (p *proc) do(command string) (string, error) {
	if _, err := fmt.Fprintln(p.in, command); err != nil {
		return "", err
	}
	if !p.out.Scan() {
		return "", fmt.Errorf("the proc ended: %v", p.out.Err())
	}
	line := p.out.Text()
	if rest, ok := strings.CutPrefix(line, "ok"); ok {
		return strings.TrimSpace(rest), nil
	}
	return "", errors.New(strings.TrimPrefix(line, "error "))
}

// must runs a command in p, which must succeed.
func (p *proc) must(command string) string {
	p.t.Helper()
	out, err := p.do(command)
	if err != nil {
		p.t.Fatalf("%s: %v", command, err)
	}
	return out
}

// kill kills p, and waits for it to end.
func (p *proc) kill() {
	if p.cmd.ProcessState == nil {
		p.cmd.Process.Kill()
		p.cmd.Wait()
	}
}

// exit ends p as it would end on its own.
func (p *proc) exit() {
	p.t.Helper()
	p.in.Close()
	if err := p.cmd.Wait(); err != nil {
		p.t.Fatalf("the proc: %v", err)
	}
}

// procStatus is State as a proc prints it.
type procStatus struct {
	Phase      string
	Replicator int
	TXID       uint64
	Err        string
	Stopped    bool
}

// procHelper is the proc. Commands:
//
//	open NAME           sqlite.Open
//	start URL           Start, SyncInterval 20ms, credentials from the environment
//	start-trap URL      Start, with credentials that fail the proc when read
//	start-hang URL      Start that answers "ok restoring" once it restored the replica, and hangs
//	start-kill-copy URL Start that kills the proc as it copies the restored replica into the database
//	start-kill-page1 URL Start that kills the proc once it copied, as it stages page 1
//	start-kill-first URL Start of a new replica that kills the proc once its head is made, before its first file is in the staging folder
//	exec SQL            Exec
//	query SQL           the one value a query gives
//	sync MS             Sync, with a timeout: "ok TXID"
//	status              Status, as JSON of procStatus
//	probe MS            opens a connection again and again for MS milliseconds
//	remove-hang NAME    RemoveLocal with the store down, hangs as it moves the WAL: "ok moving"
//	close               db.Close
func procHelper() int {
	ctx := context.Background()
	var db *sql.DB
	var opened string // the name of db
	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		command, arg, _ := strings.Cut(in.Text(), " ")
		var out string
		var err error
		switch command {
		case "open":
			db, err = sqlite.Open(arg)
			opened = arg
		case "start", "start-trap", "start-hang", "start-kill-copy", "start-kill-page1", "start-kill-first":
			store := Store{URL: arg, AllowHTTP: true}
			// A new machine, whose empty database takes the replica over.
			opts := []Option{SyncInterval(20 * time.Millisecond), RestoreIfEmpty()}
			switch command {
			case "start-trap":
				store.Credentials = trapCredentials{}
			case "start-hang":
				opts = append(opts, func(o *options) {
					o.restoredHook = func() {
						fmt.Println("ok restoring")
						// Until the test kills the proc.
						time.Sleep(time.Hour)
					}
				})
			case "start-kill-copy":
				opts = append(opts, func(o *options) { o.restoredHook = func() { killAsItCopies(opened) } })
			case "start-kill-page1":
				opts = append(opts, func(o *options) { o.restoredHook = killAsItStages })
			case "start-kill-first":
				killAsItPlacesFirst()
			}
			err = Start(ctx, db, store, opts...)
		case "exec":
			_, err = db.Exec(arg)
		case "query":
			var v any
			if err = db.QueryRow(arg).Scan(&v); err == nil {
				out = fmt.Sprint(v)
			}
		case "sync":
			ms, _ := strconv.Atoi(arg)
			sctx, cancel := context.WithTimeout(ctx, time.Duration(ms)*time.Millisecond)
			var p Point
			p, err = Sync(sctx, db)
			cancel()
			out = fmt.Sprint(p.TXID)
		case "status":
			var s State
			if s, err = Status(db); err == nil {
				ps := procStatus{Phase: s.Phase.String(), Replicator: s.Replicator, TXID: s.Latest.TXID, Stopped: errors.Is(s.Err, ErrStopped)}
				if s.Err != nil {
					ps.Err = s.Err.Error()
				}
				b, _ := json.Marshal(ps)
				out = string(b)
			}
		case "remove-hang":
			// RemoveLocal of the database arg, with a store that cannot be
			// reached, which answers once it is about to move the WAL aside,
			// and hangs there until the test kills the proc.
			movingHook = func(f string) error {
				if strings.HasSuffix(f, "-wal") {
					fmt.Println("ok moving")
					select {}
				}
				return nil
			}
			_, err = RemoveLocal(ctx, arg, Store{URL: "s3://bucket/app.db?endpoint=http://127.0.0.1:1&region=us-east-1"})
		case "hold-staging":
			// The lock of the staging of the database arg alone, as a
			// process that starts holds it once the lock of the start went.
			var f *os.File
			if f, err = os.OpenFile(filepath.Join(arg+"-replica", "lock"), os.O_RDWR|os.O_CREATE, 0o600); err == nil {
				var ok bool
				if ok, err = replhook.LockExclusive(f); ok {
					out = "held"
				} else if err == nil {
					err = errors.New("the lock of the staging is held")
				}
			}
		case "probe":
			ms, _ := strconv.Atoi(arg)
			db.SetMaxIdleConns(0)
			for end := time.Now().Add(time.Duration(ms) * time.Millisecond); time.Now().Before(end) && err == nil; {
				err = db.Ping()
			}
		case "close":
			err = db.Close()
		default:
			err = errors.New("no command " + command)
		}
		if err != nil {
			fmt.Println("error", strings.ReplaceAll(err.Error(), "\n", " "))
		} else {
			fmt.Println("ok", out)
		}
	}
	return 0
}

// trapCredentials fail the proc when they are read.
type trapCredentials struct{}

func (trapCredentials) Credentials(context.Context) (Credentials, error) {
	fmt.Println("error credentials read")
	os.Exit(3)
	return Credentials{}, nil
}

// trap listens on a port of this machine, and counts the connections made
// to it.
func trap(t *testing.T) (endpoint string, conns *atomic.Int64) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	conns = new(atomic.Int64)
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			conns.Add(1)
			c.Close()
		}
	}()
	return "http://" + l.Addr().String(), conns
}

// withEndpoint is the URL u of a replica with another endpoint.
func withEndpoint(t *testing.T, u, endpoint string) string {
	t.Helper()
	p, err := url.Parse(u)
	if err != nil {
		t.Fatal(err)
	}
	q := p.Query()
	q.Set("endpoint", endpoint)
	p.RawQuery = q.Encode()
	return p.String()
}

// count is the rows of table in the replica, restored into a file of its
// own.
func count(t *testing.T, cfg config, table string) int {
	t.Helper()
	name := filepath.Join(t.TempDir(), "check.db")
	if _, err := restoreOut(context.Background(), name, cfg, restoreAt{}); err != nil {
		t.Fatal(err)
	}
	db := openDB(t, name)
	var n int
	if err := db.QueryRow("SELECT count(*) FROM " + table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	db.Close()
	return n
}

// holderOf is the replicator of db, once this process replicates it,
// waiting up to d.
func holderOf(t *testing.T, db *sql.DB, d time.Duration) *replicator {
	t.Helper()
	for deadline := time.Now().Add(d); ; time.Sleep(10 * time.Millisecond) {
		running.Lock()
		n := running.dbs[db]
		running.Unlock()
		if n != nil {
			if r := n.holder(); r != nil {
				return r
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("this process did not take over in %v", d)
		}
	}
}

// following says Start made db follow another process.
func following(t *testing.T, db *sql.DB) bool {
	t.Helper()
	running.Lock()
	defer running.Unlock()
	n := running.dbs[db]
	if n == nil {
		t.Fatal("not started")
	}
	return n.holder() == nil
}

// multiConfig is testConfig with uploads in the background.
func multiConfig(t *testing.T) config {
	cfg := testConfig(t)
	otherProcess(t, cfg)
	cfg.SyncInterval = 20 * time.Millisecond
	return cfg
}

// A process that does not hold the lock of the staging makes no request and
// reads no credentials: not in Start, not as it writes, not in db.Close.
// The holder uploads its writes.
func TestStartNonHolderNoNetwork(t *testing.T) {
	cfg := multiConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	db := openApp(t, name)
	startOn(t, db, cfg)
	endpoint, conns := trap(t)
	b := startProc(t, cfg)
	b.must("open " + name)
	b.must("start-trap " + withEndpoint(t, cfg.URL, endpoint))
	b.must("exec CREATE TABLE b(x)")
	b.must("exec INSERT INTO b VALUES (1), (2)")
	b.must("close")
	b.exit()
	if _, err := Sync(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	if n := count(t, cfg, "b"); n != 2 {
		t.Fatalf("%d rows of the other process in the replica", n)
	}
	if n := conns.Load(); n != 0 {
		t.Fatalf("the process that does not hold the lock made %d connections", n)
	}
}

// A process whose replica is not the holder's fails in Start, with no
// request, and says which process replicates where.
func TestStartNonHolderURLMismatch(t *testing.T) {
	cfg := multiConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, name)
	startOn(t, db, cfg)
	endpoint, conns := trap(t)
	other := strings.Replace(withEndpoint(t, cfg.URL, endpoint), "?", "-other?", 1)
	b := startProc(t, cfg)
	b.must("open " + name)
	_, err := b.do("start-trap " + other)
	if err == nil {
		t.Fatal("Start with another replica")
	}
	for _, want := range []string{strconv.Itoa(os.Getpid()), cfg.URL, other} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error does not say %s: %v", want, err)
		}
	}
	if n := conns.Load(); n != 0 {
		t.Fatalf("%d connections", n)
	}
}

// Status in a process that does not hold the lock is the holder's.
func TestNonHolderStatus(t *testing.T) {
	cfg := multiConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, name)
	startOn(t, db, cfg)
	run(t, db, "CREATE TABLE t(x)")
	p, err := Sync(context.Background(), db)
	if err != nil {
		t.Fatal(err)
	}
	b := startProc(t, cfg)
	b.must("open " + name)
	b.must("start " + cfg.URL)
	var s procStatus
	if err := json.Unmarshal([]byte(b.must("status")), &s); err != nil {
		t.Fatal(err)
	}
	if s.Replicator != os.Getpid() || s.TXID < p.TXID || s.Err != "" || s.Phase != "following" {
		t.Fatalf("status %+v, want replicator %d, TXID %d or more", s, os.Getpid(), p.TXID)
	}
	if mine, err := Status(db); err != nil || mine.Replicator != os.Getpid() {
		t.Fatalf("Status of the holder: %+v %v", mine, err)
	}
}

// Sync in a process that does not hold the lock fails at once with
// ErrNotReplicator, which says to call it where the database is
// replicated, and makes no request.
func TestNonHolderSync(t *testing.T) {
	cfg := multiConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, name)
	startOn(t, db, cfg)
	run(t, db, "CREATE TABLE t(x)")
	b := startProc(t, cfg)
	b.must("open " + name)
	b.must("start " + cfg.URL)
	b.must("exec CREATE TABLE b(x)")
	start := time.Now()
	_, err := b.do("sync 10000")
	if err == nil || !strings.Contains(err.Error(), ErrNotReplicator.Error()) {
		t.Fatalf("Sync in the process that follows: %v", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("Sync waited %v", d)
	}
}

// A process that started while another held the lock takes over once that
// one closes, goes on from its staging, and uploads no full copy.
func TestTakeoverAfterClose(t *testing.T) {
	cfg := multiConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	a := startProc(t, cfg)
	a.must("open " + name)
	a.must("start " + cfg.URL)
	a.must("exec CREATE TABLE a(x)")
	db := openApp(t, name)
	var got events
	if err := Start(context.Background(), db, cfg.store(), append(cfg.options(), OnEvent(got.add))...); err != nil {
		t.Fatal(err)
	}
	if !following(t, db) {
		t.Fatal("Start took the lock the other process holds")
	}
	run(t, db, "CREATE TABLE b(x)", "INSERT INTO b VALUES (1)")
	a.must("exec INSERT INTO a VALUES (1)")
	a.must("close")
	a.exit()
	r := holderOf(t, db, 5*time.Second)
	run(t, db, "INSERT INTO b VALUES (2)")
	got.wait(t, EventTookOver)
	if _, err := Sync(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	if n := r.c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies after taking over", n)
	}
	if a, b := count(t, cfg, "a"), count(t, cfg, "b"); a != 1 || b != 2 {
		t.Fatalf("rows in the replica: a %d, b %d", a, b)
	}
	if s, err := Status(db); err != nil || s.Replicator != os.Getpid() {
		t.Fatalf("Status after taking over: %+v %v", s, err)
	}
}

// The holder is killed: the process that waits takes over, and what both
// committed reaches the replica.
func TestTakeoverAfterKill(t *testing.T) {
	cfg := multiConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	a := startProc(t, cfg)
	a.must("open " + name)
	a.must("start " + cfg.URL)
	db := openApp(t, name)
	if err := Start(context.Background(), db, cfg.store(), cfg.options()...); err != nil {
		t.Fatal(err)
	}
	run(t, db, "CREATE TABLE b(x)", "INSERT INTO b VALUES (1)")
	a.must("exec CREATE TABLE a(x)")
	a.must("exec INSERT INTO a VALUES (1), (2)")
	a.kill()
	holderOf(t, db, 5*time.Second)
	run(t, db, "INSERT INTO b VALUES (2)")
	if _, err := Sync(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	if a, b := count(t, cfg, "a"), count(t, cfg, "b"); a != 2 || b != 2 {
		t.Fatalf("rows in the replica: a %d, b %d", a, b)
	}
}

// The store cannot be reached as the process would take over: taking over
// reads and writes the head, so it waits, and Status says why no process
// replicates. Writes go on meanwhile, into the WAL, and once the store is
// back the process takes over and uploads them.
func TestTakeoverStoreDown(t *testing.T) {
	cfg, cnt := countingStore(t, multiConfig(t))
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	a := startProc(t, cfg)
	a.must("open " + name)
	a.must("start " + cfg.URL)
	db := openApp(t, name)
	if err := Start(context.Background(), db, cfg.store(), cfg.options()...); err != nil {
		t.Fatal(err)
	}
	cnt.down.Store(1)
	a.kill()
	run(t, db, "CREATE TABLE b(x)", "INSERT INTO b VALUES (1)")
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if s, err := Status(db); err == nil && s.Err != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Status has no error while the store is down")
		}
	}
	running.Lock()
	r := running.dbs[db].holder()
	running.Unlock()
	if r != nil {
		t.Fatal("took over with the store down")
	}
	cnt.down.Store(0)
	holderOf(t, db, 30*time.Second)
	if _, err := Sync(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	if n := count(t, cfg, "b"); n != 1 {
		t.Fatalf("%d rows", n)
	}
}

// Another machine, made from an image of the disk, wrote to the replica
// before this process took over: the takeover is refused with
// ErrOtherWriter and uploads nothing, Status says so, and it is tried
// again later.
func TestTakeoverDiverged(t *testing.T) {
	cfg := multiConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	a := startProc(t, cfg)
	a.must("open " + name)
	a.must("start " + cfg.URL)
	a.must("exec CREATE TABLE a(x)")
	a.must("sync 10000")
	db := openApp(t, name)
	took := make(chan struct{})
	var got events
	if err := Start(context.Background(), db, cfg.store(), append(cfg.options(), OnEvent(got.add), func(o *options) {
		o.takeoverHook = func() error { <-took; return nil }
	})...); err != nil {
		t.Fatal(err)
	}
	a.must("close")
	a.exit()
	// The other machine: an image of the disk, which goes on from the
	// replica's end with a history of its own.
	other := copyDB(t, name)
	odb := openApp(t, other)
	startOn(t, odb, cfg)
	run(t, odb, "CREATE TABLE theirs(x)")
	p, err := Sync(context.Background(), odb)
	if err != nil {
		t.Fatal(err)
	}
	odb.Close()
	close(took)
	run(t, db, "CREATE TABLE b(x)")
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if s, _ := Status(db); errors.Is(s.Err, ErrOtherWriter) && s.Phase == PhaseFollowing {
			break
		}
		if time.Now().After(deadline) {
			s, _ := Status(db)
			t.Fatalf("Status after a takeover of a replica another machine wrote: %+v", s)
		}
	}
	got.wait(t, EventTakeoverFailed)
	if h := head(t, cfg); h.End.TXID != p.TXID {
		t.Fatalf("the replica ends at TXID %d, the other machine's end is %d", h.End.TXID, p.TXID)
	}
}

// Start waits while the holder restores the replica into the new
// database, so the waiting process never writes into it empty, and stale
// state files of dead processes do not end the wait.
func TestStartWaitsReady(t *testing.T) {
	cfg := multiConfig(t)
	want, _ := history0(t, cfg)
	cfg = cfg.with(RestoreIfEmpty()) // a new machine, which takes the replica over
	name := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, name)
	reached, goOn := make(chan struct{}), make(chan struct{})
	started := make(chan error, 1)
	go func() {
		_, err := start(context.Background(), db, cfg.store(), append(cfg.options(), func(o *options) {
			o.restoredHook = func() {
				close(reached)
				<-goOn
			}
		}))
		started <- err
	}()
	<-reached
	// A state file of a dead process that says it was ready.
	dead := exec.Command(os.Args[0], "-test.run=^$")
	if err := dead.Run(); err != nil {
		t.Fatal(err)
	}
	stale := stateFile{PID: dead.Process.Pid, ID: "stale", Phase: phaseReady, URL: cfg.URL}
	if err := writeStateFile(name, stale); err != nil {
		t.Fatal(err)
	}
	b := startProc(t, cfg)
	b.must("open " + name)
	done := make(chan error, 1)
	go func() {
		_, err := b.do("start " + cfg.URL)
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("Start returned while the holder restores: %v", err)
	case <-time.After(500 * time.Millisecond):
	}
	close(goOn)
	if err := <-started; err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("Start of the waiting process: %v", err)
	}
	if n := b.must("query SELECT count(*) FROM t"); n != "3" {
		t.Fatalf("the waiting process reads %s rows", n)
	}
	if got := dump(t, name); got != want {
		t.Fatalf("restored %q, want %q", got, want)
	}
}

// The holder is killed while it restores: the waiting process takes the
// lock and restores in its own Start.
func TestStartHolderDiesWhileRestoring(t *testing.T) {
	cfg := multiConfig(t)
	want, _ := history0(t, cfg)
	cfg = cfg.with(RestoreIfEmpty()) // a new machine, which takes the replica over
	name := filepath.Join(t.TempDir(), "app.db")
	a := startProc(t, cfg)
	a.must("open " + name)
	if out := a.must("start-hang " + cfg.URL); out != "restoring" {
		t.Fatalf("start-hang: %q", out)
	}
	db := openApp(t, name)
	started := make(chan error, 1)
	go func() { started <- Start(context.Background(), db, cfg.store(), cfg.options()...) }()
	time.Sleep(200 * time.Millisecond)
	a.kill()
	if err := <-started; err != nil {
		t.Fatal(err)
	}
	holderOf(t, db, time.Second)
	if got := dump(t, name); got != want {
		t.Fatalf("restored %q, want %q", got, want)
	}
}

// A process that never called Start tries the lock as it opens
// connections: one that Starts meanwhile still becomes the holder soon.
func TestLockProbeDoesNotStick(t *testing.T) {
	cfg := multiConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	c := startProc(t, cfg)
	c.must("open " + name)
	probing := make(chan error, 1)
	go func() {
		_, err := c.do("probe 3000")
		probing <- err
	}()
	for range 20 {
		db, err := sqlite.Open(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := Start(context.Background(), db, cfg.store(), cfg.options()...); err != nil {
			t.Fatal(err)
		}
		holderOf(t, db, time.Second)
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := <-probing; err != nil {
		t.Fatal(err)
	}
}

// A process that never called Start writes as a follower while another
// replicates: no checkpoint of its own, so the holder stages its frames
// with no full copy.
func TestUnstartedProcessFollows(t *testing.T) {
	cfg := multiConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	db := openApp(t, name)
	r := startOn(t, db, cfg)
	c := startProc(t, cfg)
	c.must("open " + name)
	c.must("exec CREATE TABLE c(x)")
	wal, err := os.ReadFile(name + "-wal")
	if err != nil {
		t.Fatal(err)
	}
	salt := string(wal[16:24])
	for range 12 {
		c.must("exec WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 300) INSERT INTO c SELECT randomblob(3000) FROM s")
	}
	if wal, err = os.ReadFile(name + "-wal"); err != nil || string(wal[16:24]) != salt {
		t.Fatalf("the WAL started over while another process replicates: %v", err)
	}
	// The holder checkpoints at 4000 frames: nothing of the 3600 was copied
	// into the database.
	if st, err := os.Stat(name); err != nil || st.Size() > 1<<20 {
		t.Fatalf("the process that does not replicate checkpointed: %v", err)
	}
	c.must("close")
	if _, err := Sync(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	if n := r.c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies for a process that wrote beside the holder", n)
	}
	if n := count(t, cfg, "c"); n != 3600 {
		t.Fatalf("%d rows", n)
	}
}

// A process that follows refuses ATTACH of the file, as the holder does:
// writes through it would take no write lock of the file in the process,
// and the attachment would keep the process from taking over.
func TestFollowerRefusesAttach(t *testing.T) {
	cfg := multiConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	a := startProc(t, cfg)
	a.must("open " + name)
	a.must("start " + cfg.URL)
	db := openApp(t, name)
	if r := startOn(t, db, cfg); r != nil {
		t.Fatal("this process holds the lock")
	}
	other := openApp(t, filepath.Join(t.TempDir(), "other.db"))
	ctx := context.Background()
	c, err := other.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.ExecContext(ctx, "ATTACH ? AS r", name); err == nil {
		c.ExecContext(ctx, "CREATE TABLE r.v(x)")
		t.Fatal("ATTACH of a followed file")
	}
}

// Sync right after a write that group commit merged with others, in the
// process that replicates, returns a state that holds the write: the
// caller of a merged write is woken once the batch committed, and Sync
// reads the WAL as SQLite sees it then.
func TestHolderSyncAfterMergedWrite(t *testing.T) {
	cfg := multiConfig(t)
	cfg.SyncInterval = time.Hour
	name := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, name)
	startOn(t, db, cfg)
	run(t, db, "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	const n = 32
	txids := make([]uint64, n)
	errs := make(chan error, n)
	for i := range n {
		go func() {
			if _, err := db.Exec("INSERT INTO t VALUES (?)", i); err != nil {
				errs <- err
				return
			}
			p, err := Sync(context.Background(), db)
			txids[i] = p.TXID
			errs <- err
		}()
	}
	for range n {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	at := map[uint64]map[int]bool{}
	for i, txid := range txids {
		if at[txid] == nil {
			name := filepath.Join(t.TempDir(), "check.db")
			if _, err := restoreOut(context.Background(), name, cfg, restoreAt{TXID: txid}); err != nil {
				t.Fatal(err)
			}
			rows, err := openDB(t, name).Query("SELECT id FROM t")
			if err != nil {
				t.Fatal(err)
			}
			at[txid] = map[int]bool{}
			for rows.Next() {
				var id int
				rows.Scan(&id)
				at[txid][id] = true
			}
			rows.Close()
		}
		if !at[txid][i] {
			t.Errorf("write %d is not in TXID %d, which its Sync returned", i, txid)
		}
	}
}

// db.Close while Start waits for the holder ends Start with an error, and
// leaves nothing behind: no node, and no waiter that takes over later.
func TestCloseWhileStartWaits(t *testing.T) {
	cfg := multiConfig(t)
	history0(t, cfg)
	cfg = cfg.with(RestoreIfEmpty()) // a new machine, which takes the replica over
	name := filepath.Join(t.TempDir(), "app.db")
	a := startProc(t, cfg)
	a.must("open " + name)
	if out := a.must("start-hang " + cfg.URL); out != "restoring" {
		t.Fatalf("start-hang: %q", out)
	}
	db, err := sqlite.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan error, 1)
	go func() { started <- Start(context.Background(), db, cfg.store(), cfg.options()...) }()
	time.Sleep(200 * time.Millisecond)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-started:
		if err == nil {
			t.Fatal("Start returned nil on a database closed as it waited")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Start still waits after db.Close")
	}
	a.kill()
	time.Sleep(500 * time.Millisecond)
	running.Lock()
	n := running.dbs[db]
	running.Unlock()
	if n != nil {
		t.Fatal("a node of the closed database is left")
	}
	if capture.Replicated(name) {
		t.Fatal("a process replicates the closed database")
	}
}

// A state file that says ready, of a process that still runs but no longer
// holds the lock (one killed and not reaped yet, or one whose last write of
// the state file failed), does not end the wait of Start while the process
// that holds the lock now starts.
func TestStartIgnoresReadyOfAnother(t *testing.T) {
	cfg := multiConfig(t)
	history0(t, cfg)
	cfg = cfg.with(RestoreIfEmpty()) // a new machine, which takes the replica over
	name := filepath.Join(t.TempDir(), "app.db")
	a := startProc(t, cfg)
	a.must("open " + name)
	if out := a.must("start-hang " + cfg.URL); out != "restoring" {
		t.Fatalf("start-hang: %q", out)
	}
	real, err := filepath.EvalSymlinks(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeStateFile(real, stateFile{PID: os.Getppid(), ID: "old", Phase: phaseReady, URL: cfg.URL}); err != nil {
		t.Fatal(err)
	}
	db := openApp(t, name)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := Start(ctx, db, cfg.store(), cfg.options()...); err == nil {
		t.Fatal("Start returned while the process that holds the lock restores")
	}
}

// A process that takes over from a holder that staged nothing, as when its
// Start found the database where the replica ends, goes on from that end:
// no conflict, and its writes are uploaded.
func TestTakeoverEmptyStaging(t *testing.T) {
	cfg := multiConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	r := newReplica(t, name, cfg)
	run(t, openDB(t, name), "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(capture.StageDir(r.name)); err != nil {
		t.Fatal(err)
	}
	a := startProc(t, cfg)
	a.must("open " + name)
	a.must("start " + cfg.URL)
	db := openApp(t, name)
	if r := startOn(t, db, cfg); r != nil {
		t.Fatal("this process holds the lock")
	}
	a.must("close")
	a.exit()
	holderOf(t, db, 5*time.Second)
	run(t, db, "INSERT INTO t VALUES (2)")
	if _, err := Sync(context.Background(), db); err != nil {
		t.Fatalf("Sync after taking over: %v", err)
	}
	if n := count(t, cfg, "t"); n != 2 {
		t.Fatalf("%d rows in the replica", n)
	}
	if s, _ := Status(db); s.Err != nil || s.FullCopies != 0 {
		t.Fatalf("Status: %+v", s)
	}
}

// A state file that could not be written after an upload is written again
// later, though the database is idle: the processes that follow see the
// upload. The failure goes to OnEvent.
func TestStateWrittenAgain(t *testing.T) {
	cfg := multiConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	db := openApp(t, name)
	var got events
	r := startOn(t, db, cfg, OnEvent(got.add))
	tmp := blockStateFile(t, r)
	run(t, db, "INSERT INTO t VALUES (1)")
	p, err := Sync(context.Background(), db)
	if err != nil {
		t.Fatal(err)
	}
	got.wait(t, EventUploadFailed)
	if err := os.Remove(tmp); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		st, ok, err := readStateFile(r.name)
		if err == nil && ok && st.Latest >= p.TXID {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the state file says TXID %d, the replica is at %d", st.Latest, p.TXID)
		}
	}
}

// A process that follows checks in Start what it would need to take over:
// an http:// endpoint on another host without AllowHTTP fails there, and
// not on each try to take over.
func TestFollowerChecksStore(t *testing.T) {
	cfg := multiConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	a := startProc(t, cfg)
	a.must("open " + name)
	a.must("start " + cfg.URL)
	db := openApp(t, name)
	store := cfg.store()
	store.URL = withEndpoint(t, cfg.URL, "http://192.0.2.1:9000")
	store.AllowHTTP = false
	if err := Start(context.Background(), db, store, cfg.options()...); err == nil {
		t.Fatal("Start of a process that follows, with an http endpoint it would refuse to use")
	}
}

// A takeover that fails shows in Status, and goes to OnEvent, while it is
// tried again.
func TestTakeoverFails(t *testing.T) {
	cfg := multiConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	a := startProc(t, cfg)
	a.must("open " + name)
	a.must("start " + cfg.URL)
	db := openApp(t, name)
	var got events
	fail := errors.New("no takeover for the test")
	if err := Start(context.Background(), db, cfg.store(), append(cfg.options(), OnEvent(got.add), func(o *options) {
		o.takeoverHook = func() error { return fail }
	})...); err != nil {
		t.Fatal(err)
	}
	a.must("close")
	a.exit()
	e := got.wait(t, EventTakeoverFailed)
	if !errors.Is(e.Err, fail) {
		t.Fatalf("the event: %+v", e)
	}
	if s, _ := Status(db); !errors.Is(s.Err, fail) {
		t.Fatalf("Status: %+v", s)
	}
}

// A process that took over from a holder that staged nothing stages a
// commit of its own as it reads the head: that commit is not taken for
// another process's history.
func TestTakeoverStagesAsItChecks(t *testing.T) {
	cfg := multiConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	r := newReplica(t, name, cfg)
	run(t, openDB(t, name), "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(capture.StageDir(r.name)); err != nil {
		t.Fatal(err)
	}
	a := startProc(t, cfg)
	a.must("open " + name)
	a.must("start " + cfg.URL)
	db := openApp(t, name)
	var hooked atomic.Bool
	hook := func() {
		if hooked.Load() {
			return
		}
		hooked.Store(true)
		if _, err := db.Exec("INSERT INTO t VALUES (2)"); err != nil {
			t.Error(err)
		}
	}
	if r := startOn(t, db, cfg, func(o *options) { o.planHook = hook }); r != nil {
		t.Fatal("this process holds the lock")
	}
	a.must("close")
	a.exit()
	holderOf(t, db, 5*time.Second)
	if _, err := Sync(context.Background(), db); err != nil {
		t.Fatalf("Sync after taking over: %v", err)
	}
	if !hooked.Load() {
		t.Fatal("the hook of the start did not run")
	}
	if n := count(t, cfg, "t"); n != 2 {
		t.Fatalf("%d rows in the replica", n)
	}
}

// The lock of the staging held by a process that has not got ready, with
// the lock of the start let go, as when a Start that failed let the locks go
// or a process that starts was killed and the system let its locks go one
// after the other: a state file that says ready, of the holder before, is
// not taken for the one of this process.
func TestReadyNotOfTheHolder(t *testing.T) {
	cfg := multiConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	real, err := filepath.EvalSymlinks(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(real+"-replica", 0o755); err != nil {
		t.Fatal(err)
	}
	// The files of the holder before.
	for _, f := range []string{capture.StartFile(real), capture.ReadyFile(real)} {
		if err := os.WriteFile(f, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := writeStateFile(real, stateFile{PID: os.Getpid(), ID: "dead", Phase: phaseReady, URL: cfg.URL}); err != nil {
		t.Fatal(err)
	}
	a := startProc(t, cfg)
	if out := a.must("hold-staging " + real); out != "held" {
		t.Fatalf("hold-staging: %q", out)
	}
	if _, ready, err := readyState(real); err != nil || ready {
		t.Fatalf("a process that holds the lock of the staging and never got ready is taken for ready (%v)", err)
	}
}

// A process that follows closes its last connection while the holder ends
// replication, its capturer closed and its last upload to come: SQLite
// would checkpoint the WAL as the last connection of the database closes,
// with no lock of the shared memory, and drop a commit not staged from it.
// It leaves the WAL, and the next holder stages the commit from there.
func TestFollowerClosesLast(t *testing.T) {
	cfg := multiConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	db := openApp(t, name)
	paused, goOn := make(chan struct{}), make(chan struct{})
	startOn(t, db, cfg, func(o *options) {
		o.closeHook = func() {
			close(paused)
			<-goOn
		}
	})
	b := startProc(t, cfg)
	b.must("open " + name)
	b.must("start " + cfg.URL)
	closed := make(chan error, 1)
	go func() { closed <- db.Close() }()
	<-paused
	b.must("exec INSERT INTO t VALUES (1)")
	b.must("close")
	close(goOn)
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	b.exit()
	db = openApp(t, name)
	startOn(t, db, cfg)
	if _, err := Sync(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	if s, _ := Status(db); s.FullCopies != 0 {
		t.Fatalf("%d full copies: the commit of the process that followed was checkpointed unstaged", s.FullCopies)
	}
	if n := count(t, cfg, "t"); n != 1 {
		t.Fatalf("%d rows in the replica", n)
	}
}

// killAsItCopies kills the process at the 20th write to the WAL of the
// database name from now on: as Start copies the replica it restored into
// the database, before the copy commits.
func killAsItCopies(name string) {
	var writes atomic.Int32
	vfs.SetFault(func(path string, op vfs.Op) int {
		if op == vfs.OpWrite && strings.HasSuffix(path, filepath.Base(name)+"-wal") && writes.Add(1) == 20 {
			p, err := os.FindProcess(os.Getpid())
			if err == nil {
				err = p.Kill()
			}
			panic(fmt.Sprintf("the proc did not die: %v", err))
		}
		return vfs.OK
	})
}

// killAsItStages kills the process as it makes the next staged file: once
// Start copied the replica it restored into the database, the file of its
// page 1.
func killAsItStages() {
	capture.SetTrace(func(c capture.Change) {
		if c.Kind == capture.ChangeCreate {
			p, err := os.FindProcess(os.Getpid())
			if err == nil {
				err = p.Kill()
			}
			panic(fmt.Sprintf("the proc did not die: %v", err))
		}
	})
}

// killAsItPlacesFirst kills the process as a start of a new replica syncs
// the staging folder, its head made, before its first file, in the
// folder of a new replica, takes its name there.
func killAsItPlacesFirst() {
	capture.SetTrace(func(c capture.Change) {
		if c.Kind != capture.ChangeDirSync || filepath.Base(c.Path) != "stage" {
			return
		}
		if _, err := os.Stat(filepath.Join(filepath.Dir(c.Path), "new", capture.FileName(1, 1))); err != nil {
			return
		}
		p, err := os.FindProcess(os.Getpid())
		if err == nil {
			err = p.Kill()
		}
		panic(fmt.Sprintf("the proc did not die: %v", err))
	})
}
