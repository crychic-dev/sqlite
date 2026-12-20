// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/liustack/sqlite"
	"github.com/liustack/sqlite/internal/replhook"
	"github.com/liustack/sqlite/replica/internal/capture"
)

// openSync opens the database name and starts replicating it with cfg and
// SyncCommit. Nothing is staged in the background (testConfig): each call
// that returns is in the replica only by the wait of SyncCommit.
func openSync(t *testing.T, name string, cfg config) *testReplica {
	t.Helper()
	r, err := startReplica(context.Background(), name, cfg.with(SyncCommit()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	return r
}

// count is the rows of table t in the latest state of the replica of cfg.
func countInReplica(t *testing.T, cfg config, table string) int {
	t.Helper()
	out, _ := rebuild(t, cfg)
	db := openDB(t, out)
	var n int
	if err := db.QueryRow("SELECT count(*) FROM " + table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// With SyncCommit, each way a program commits returns once the commit is
// in the replica: a restore made right after, with the database still
// open, holds it. Writes of many goroutines too, which group commit
// merges.
func TestSyncCommit(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "db")
	r := openSync(t, name, cfg)
	db := r.db
	run(t, db, "CREATE TABLE t(x INTEGER PRIMARY KEY, y)")
	want := 0
	check := func(what string) {
		t.Helper()
		if got := countInReplica(t, cfg, "t"); got != want {
			t.Fatalf("after %s the replica holds %d rows, want %d", what, got, want)
		}
	}
	if _, err := db.Exec("INSERT INTO t(y) VALUES ('a')"); err != nil {
		t.Fatal(err)
	}
	want++
	check("an insert")

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, err := tx.Exec("INSERT INTO t(y) VALUES ('b')"); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	want += 3
	check("a transaction")

	var id int64
	if err := db.QueryRow("INSERT INTO t(y) VALUES ('c') RETURNING x").Scan(&id); err != nil {
		t.Fatal(err)
	}
	want++
	check("an insert with RETURNING")

	stmt, err := db.Prepare("INSERT INTO t(y) VALUES (?)")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Go(func() {
			for i := range 10 {
				if _, err := stmt.Exec(fmt.Sprint(g, i)); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	want += 160
	check("160 inserts of 16 goroutines")

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "INSERT INTO t(y) VALUES ('d'); INSERT INTO t(y) VALUES ('e')"); err != nil {
		t.Fatal(err)
	}
	want += 2
	check("two statements in one Exec")
}

// errorsOf is the sentinels and errors err satisfies, of those a call
// under SyncCommit may give.
func errorsOf(err error, also ...error) []string {
	var out []string
	for _, s := range append([]error{ErrOutcomeUnknown, ErrNotCommitted, ErrStopped, ErrBackupUnavailable, ErrTakenOver, context.DeadlineExceeded, context.Canceled}, also...) {
		if errors.Is(err, s) {
			out = append(out, s.Error())
		}
	}
	return out
}

// A store that does not take the commits: the call waits until its context
// ends and says the outcome is not known, with the commit on this disk.
// Once the oldest call waited too long, new writes are refused before they
// run, and satisfy ErrNotCommitted. Once the store is back, the calls
// waiting return nil and writes go again.
func TestSyncCommitErrors(t *testing.T) {
	was := backupWait
	backupWait = 200 * time.Millisecond
	t.Cleanup(func() { backupWait = was })
	cfg, cnt := countingStore(t, testConfig(t))
	name := filepath.Join(t.TempDir(), "db")
	r := openSync(t, name, cfg)
	db := r.db
	run(t, db, "CREATE TABLE t(x INTEGER PRIMARY KEY)")
	cnt.down.Store(1)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	_, err := db.ExecContext(ctx, "INSERT INTO t VALUES (1)")
	cancel()
	var ou *OutcomeUnknownError
	if !errors.As(err, &ou) || !ou.Committed || ou.Err != nil || !errors.Is(ou.Cause, context.DeadlineExceeded) {
		t.Fatalf("an insert as the store is down: %v", err)
	}
	if got := errorsOf(err); !slices.Equal(got, []string{ErrOutcomeUnknown.Error(), context.DeadlineExceeded.Error()}) {
		t.Fatalf("an insert as the store is down satisfies %q", got)
	}

	waited := make(chan error, 1)
	go func() {
		_, err := db.Exec("INSERT INTO t VALUES (2)")
		waited <- err
	}()
	// The call above waits longer than backupWait.
	time.Sleep(2 * backupWait)
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	_, err = db.ExecContext(ctx, "INSERT INTO t VALUES (3)")
	cancel()
	if got := errorsOf(err); !slices.Equal(got, []string{ErrNotCommitted.Error(), ErrBackupUnavailable.Error()}) {
		t.Fatalf("a write as the oldest call waited too long: %v, satisfies %q", err, got)
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM t WHERE x = 3").Scan(&n); err != nil || n != 0 {
		t.Fatalf("the write refused is in the database: %d %v", n, err)
	}

	cnt.down.Store(0)
	select {
	case err := <-waited:
		if err != nil {
			t.Fatalf("the call that waited as the store came back: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the call that waited did not return once the store came back")
	}
	run(t, db, "INSERT INTO t VALUES (4)")
	if got := countInReplica(t, cfg, "t"); got != 3 {
		t.Fatalf("the replica holds %d rows, want 1, 2 and 4", got)
	}
}

// A write that failed before it could commit satisfies ErrNotCommitted,
// with its own error under it: its SQL did not prepare, its context ended
// while it waited for the write lock, or its busy timeout passed. None of
// them is read as a write whose wait went through.
func TestSyncCommitNotRun(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "db")
	r := openSync(t, name, cfg)
	db := r.db
	run(t, db, "CREATE TABLE t(x)")
	notRun := func(what string, err error, is error) {
		t.Helper()
		if !errors.Is(err, ErrNotCommitted) || errors.Is(err, ErrOutcomeUnknown) || !errors.Is(err, is) {
			t.Fatalf("%s: %v satisfies %q, want ErrNotCommitted and %v", what, err, errorsOf(err), is)
		}
	}
	_, err := db.Exec("INSERT INTO nope VALUES (1)")
	var se *sqlite.Error
	if !errors.As(err, &se) {
		t.Fatalf("prepare: %v", err)
	}
	notRun("a write that does not prepare", err, se)

	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("INSERT INTO t VALUES (0)"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	_, err = db.ExecContext(ctx, "INSERT INTO t VALUES (1)")
	cancel()
	notRun("a write whose context ended while it waited", err, context.DeadlineExceeded)

	bdb, err := sql.Open("sqlite", "file:"+name+"?_pragma=busy_timeout(100)")
	if err != nil {
		t.Fatal(err)
	}
	defer bdb.Close()
	_, err = bdb.Exec("INSERT INTO t VALUES (2)")
	if !errors.As(err, &se) || se.Code() != sqlite.BUSY {
		t.Fatalf("busy: %v", err)
	}
	notRun("a write whose busy timeout passed", err, se)
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil || n != 0 {
		t.Fatalf("rows %d, %v", n, err)
	}
}

// A call whose wait ended before any staging covered it has no TXIDs: the
// last TXID counted may already be past the call's commits' place. A call
// covered by a staging has them, and Wait returns true once its commits
// count.
func TestSyncCommitNoStaging(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	name := filepath.Join(t.TempDir(), "db")
	r := openSync(t, name, cfg)
	db := r.db
	run(t, db, "CREATE TABLE t(x INTEGER PRIMARY KEY)")
	release := make(chan struct{})
	blocked := make(chan struct{}, 1)
	f := func(key string) {
		select {
		case blocked <- struct{}{}:
		default:
		}
		<-release
	}
	cnt.put.Store(&f)
	defer func() {
		cnt.put.Store(nil)
		select {
		case <-release:
		default:
			close(release)
		}
	}()

	// The first call waits until the second returned: its wait ends then.
	staged := make(chan error, 1)
	first, endFirst := context.WithCancel(context.Background())
	defer endFirst()
	go func() {
		_, err := db.ExecContext(first, "INSERT INTO t VALUES (1)")
		staged <- err
	}()
	<-blocked // the round of that call staged it, and its upload waits
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	_, err := db.ExecContext(ctx, "INSERT INTO t VALUES (2)")
	cancel()
	var early *OutcomeUnknownError
	if !errors.As(err, &early) || !early.Committed || early.TXID != 0 || early.Lo != 0 || early.Hi != 0 {
		t.Fatalf("a call no staging covered: %v (%+v)", err, early)
	}
	endFirst()
	err = <-staged
	var late *OutcomeUnknownError
	if !errors.As(err, &late) || !late.Committed || late.TXID == 0 || late.Hi != late.TXID || late.Lo >= late.Hi {
		t.Fatalf("a call a staging covered: %v (%+v)", err, late)
	}
	if got := r.Status().Latest.TXID; got >= late.TXID {
		t.Fatalf("the replica counted TXID %d, and the call's commits are up to %d", got, late.TXID)
	}
	cnt.put.Store(nil)
	close(release)
	for _, e := range []*OutcomeUnknownError{early, late} {
		ok, err := e.Wait(context.Background())
		if !ok || err != nil {
			t.Fatalf("Wait: %v %v", ok, err)
		}
	}
	if got := r.Status().Latest.TXID; got < late.TXID {
		t.Fatalf("Wait returned with TXID %d counted, before %d", got, late.TXID)
	}
	if got := countInReplica(t, cfg, "t"); got != 2 {
		t.Fatalf("the replica holds %d rows, want 2", got)
	}
}

// Many goroutines commit by every path (alone, with RETURNING, in a
// transaction, two statements in one Exec) on a slow store, with contexts
// that end at random. Each id whose call returned nil is in the replica,
// and each error satisfies ErrNotCommitted or ErrOutcomeUnknown, or is one
// database/sql gives itself before the call reaches the driver.
func TestSyncCommitStress(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	name := filepath.Join(t.TempDir(), "db")
	r := openSync(t, name, cfg)
	db := r.db
	run(t, db, "CREATE TABLE t(x INTEGER PRIMARY KEY)")
	slow := func(key string) { time.Sleep(time.Duration(rand.IntN(15)) * time.Millisecond) }
	cnt.put.Store(&slow)
	var mu sync.Mutex
	var ok []int
	unknown, notCommitted := 0, 0
	var wg sync.WaitGroup
	for g := range 24 {
		wg.Go(func() {
			for i := range 25 {
				id := g*1000 + i
				ctx, cancel := context.WithTimeout(context.Background(), time.Duration(5+rand.IntN(80))*time.Millisecond)
				var err error
				ids := []int{id}
				switch i % 4 {
				case 0:
					_, err = db.ExecContext(ctx, "INSERT INTO t VALUES (?)", id)
				case 1:
					var x int
					err = db.QueryRowContext(ctx, "INSERT INTO t VALUES (?) RETURNING x", id).Scan(&x)
				case 2:
					ids = []int{id, id + 500}
					var tx *sql.Tx
					if tx, err = db.BeginTx(ctx, nil); err != nil {
						break
					}
					if _, err = tx.Exec("INSERT INTO t VALUES (?)", id); err == nil {
						if _, err = tx.Exec("INSERT INTO t VALUES (?)", id+500); err == nil {
							err = tx.Commit()
						}
					}
					if err != nil {
						tx.Rollback()
					}
				case 3:
					ids = []int{id, id + 500}
					_, err = db.ExecContext(ctx, "INSERT INTO t VALUES (?); INSERT INTO t VALUES (?)", id, id+500)
				}
				cancel()
				mu.Lock()
				switch {
				case err == nil:
					ok = append(ok, ids...)
				case errors.Is(err, ErrOutcomeUnknown):
					unknown++
				case errors.Is(err, ErrNotCommitted):
					notCommitted++
				case err == context.DeadlineExceeded, errors.Is(err, sql.ErrTxDone):
					// database/sql's own, as the docs say.
				default:
					t.Errorf("path %d: %v satisfies neither", i%4, err)
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	cnt.put.Store(nil)
	t.Logf("%d ids returned nil, %d outcomes unknown, %d not committed", len(ok), unknown, notCommitted)
	out, _ := rebuild(t, cfg)
	rdb := openDB(t, out)
	for _, id := range ok {
		var n int
		if err := rdb.QueryRow("SELECT count(*) FROM t WHERE x = ?", id).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 1 {
			t.Errorf("id %d returned nil and is not in the replica", id)
		}
	}
}

// A *sql.DB of the file with an authorizer (the notesOnly rules of
// docs/guides/untrusted-sql.md) writes what its rules let it write while the
// program's db replicates the file with SyncCommit, and the write waits
// like any other.
func TestSyncCommitAuthorizer(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "db")
	r := openSync(t, name, cfg)
	run(t, r.db, "CREATE TABLE notes(x)")
	notesOnly := func(action sqlite.AuthAction, arg3, arg4, schema, trigger string) (sqlite.AuthResult, error) {
		switch action {
		case sqlite.ActionSelect, sqlite.ActionRead, sqlite.ActionFunction:
			return sqlite.AuthAllow, nil
		case sqlite.ActionInsert, sqlite.ActionUpdate, sqlite.ActionDelete:
			if schema == "main" && arg3 == "notes" {
				return sqlite.AuthAllow, nil
			}
		}
		if sqlite.NeededByDriver(action, arg3, arg4) {
			return sqlite.AuthAllow, nil
		}
		return sqlite.AuthDeny, nil
	}
	adb, err := sqlite.Open(name, sqlite.WithAuthorizer(notesOnly))
	if err != nil {
		t.Fatal(err)
	}
	defer adb.Close()
	if _, err := adb.Exec("INSERT INTO notes VALUES (1)"); err != nil {
		t.Fatalf("a write through the authorizer: %v", err)
	}
	if n := countInReplica(t, cfg, "notes"); n != 1 {
		t.Fatalf("the replica has %d notes", n)
	}
}

// INSERT OR FAIL that keeps the rows before its conflict: the error of the
// constraint comes back as it is once those rows are in the replica, and
// inside an OutcomeUnknownError with Committed when the wait ends first. A
// write that changed no row is not shown to have committed.
func TestSyncCommitOrFail(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	name := filepath.Join(t.TempDir(), "db")
	r := openSync(t, name, cfg)
	db := r.db
	run(t, db, "CREATE TABLE u(x UNIQUE)", "INSERT INTO u VALUES (3)")
	isConstraint := func(err error) bool {
		var se *sqlite.Error
		return errors.As(err, &se) && se.Code() == sqlite.CONSTRAINT
	}
	_, err := db.Exec("INSERT OR FAIL INTO u VALUES (1), (2), (3), (4)")
	if !isConstraint(err) || errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("INSERT OR FAIL: %v", err)
	}
	if got := countInReplica(t, cfg, "u"); got != 3 {
		t.Fatalf("the replica holds %d rows, want 3", got)
	}

	cnt.down.Store(1)
	defer cnt.down.Store(0)
	short := func(sql string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_, err := db.ExecContext(ctx, sql)
		return err
	}
	err = short("INSERT OR FAIL INTO u VALUES (5), (3)")
	var ou *OutcomeUnknownError
	if !errors.As(err, &ou) || !ou.Committed || !isConstraint(err) || !isConstraint(ou.Err) {
		t.Fatalf("INSERT OR FAIL as the store is down: %v", err)
	}
	for _, sql := range []string{"INSERT INTO u VALUES (3) ON CONFLICT DO NOTHING", "UPDATE u SET x = 9 WHERE x = 99"} {
		err := short(sql)
		if !errors.As(err, &ou) || ou.Committed || ou.Err != nil {
			t.Fatalf("%s as the store is down: %v", sql, err)
		}
	}
	err = short("INSERT INTO u VALUES (3)")
	if !errors.As(err, &ou) || ou.Committed || !isConstraint(err) {
		t.Fatalf("a constraint that failed as the store is down: %v", err)
	}
}

// SyncCommit needs synchronous=FULL: Start fails below it, and so does a
// write on a connection set below it later.
func TestSyncCommitSynchronous(t *testing.T) {
	cfg := testConfig(t)
	cfg.DSN = "_pragma=synchronous(NORMAL)"
	_, err := startReplica(context.Background(), filepath.Join(t.TempDir(), "db"), cfg.with(SyncCommit()))
	if err == nil || !strings.Contains(err.Error(), "synchronous=FULL") {
		t.Fatalf("Start with synchronous=NORMAL: %v", err)
	}
	r := openSync(t, filepath.Join(t.TempDir(), "db"), testConfig(t))
	conn, err := r.db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(context.Background(), "PRAGMA synchronous = NORMAL"); err != nil {
		t.Fatal(err)
	}
	_, err = conn.ExecContext(context.Background(), "CREATE TABLE t(x)")
	if !errors.Is(err, ErrNotCommitted) || !strings.Contains(err.Error(), "synchronous=FULL") {
		t.Fatalf("a write on a connection set to NORMAL: %v", err)
	}
}

// SyncCommit needs the one process that replicates the database: Start
// with it fails with ErrNotReplicator while another process holds the lock
// of the staging, and Start with or without it fails so in a process that
// would follow one that replicates with it. Neither waits.
func TestSyncCommitOneProcess(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, name)
	if err := db.Ping(); err != nil {
		t.Fatal(err)
	}
	real, err := filepath.EvalSymlinks(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(real+"-replica", 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(replhook.LockFile(real), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if ok, err := replhook.LockExclusive(f); !ok || err != nil {
		t.Fatal(ok, err)
	}
	ready, err := os.OpenFile(capture.ReadyFile(real), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer ready.Close()
	if ok, err := replhook.LockExclusive(ready); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if err := writeStateFile(real, stateFile{PID: os.Getppid(), ID: "x", Phase: phaseReady, URL: cfg.URL}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	manual := func(o *options) { o.manual = true }
	if _, err := start(ctx, db, cfg.store(), []Option{manual, SyncCommit()}); !errors.Is(err, ErrNotReplicator) {
		t.Fatalf("Start with SyncCommit while another process replicates: %v", err)
	}
	if err := writeStateFile(real, stateFile{PID: os.Getppid(), ID: "x", Phase: phaseReady, URL: cfg.URL, SyncCommit: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := start(ctx, db, cfg.store(), []Option{manual}); !errors.Is(err, ErrNotReplicator) {
		t.Fatalf("Start while another process replicates with SyncCommit: %v", err)
	}
}

// Another machine takes the replica over: the call that waits, and those
// after, get ErrOutcomeUnknown with the fork point, and the writes after
// are refused before they run.
func TestSyncCommitTakenOver(t *testing.T) {
	cfg := testConfig(t)
	r := openSync(t, filepath.Join(t.TempDir(), "a.db"), cfg)
	run(t, r.db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	newReplica(t, filepath.Join(t.TempDir(), "b.db"), cfg.with(RestoreIfEmpty()))
	_, err := r.db.Exec("INSERT INTO t VALUES (2)")
	var ou *OutcomeUnknownError
	if !errors.As(err, &ou) || !ou.Committed || ou.Fork == nil || !errors.Is(err, ErrTakenOver) || errors.Is(err, ErrNotCommitted) {
		t.Fatalf("a write as another machine took over: %v", err)
	}
	if ok, err := ou.Wait(context.Background()); ok || err != nil {
		t.Fatalf("Wait after a takeover: %v %v", ok, err)
	}
	_, err = r.db.Exec("INSERT INTO t VALUES (3)")
	if !errors.Is(err, ErrNotCommitted) || !errors.Is(err, ErrStopped) || errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("a write after the takeover: %v", err)
	}
}

// RestoreIfEmpty fills the empty database from the replica: a commit of
// this process after the file was attached and before the copy (a PRAGMA,
// or one of the DSN of a new connection) makes Start fail, nothing is
// copied over it, and the call that waited does not get nil.
func TestSyncCommitDuringFillBeforeCopy(t *testing.T) {
	for _, how := range []string{"exec", "dsn"} {
		t.Run(how, func(t *testing.T) {
			cfg := testConfig(t)
			history0(t, cfg)
			cfg = cfg.with(RestoreIfEmpty(), SyncCommit())
			name := filepath.Join(t.TempDir(), "app.db")
			db := openApp(t, name)
			if err := db.Ping(); err != nil {
				t.Fatal(err)
			}
			waited := make(chan error, 1)
			hook := func(o *options) {
				o.restoredHook = func() {
					go func() {
						if how == "exec" {
							_, err := db.Exec("PRAGMA user_version = 7")
							waited <- err
							return
						}
						other, err := sqlite.Open("file:" + name + "?_pragma=user_version(7)")
						if err != nil {
							waited <- err
							return
						}
						defer other.Close()
						waited <- other.Ping()
					}()
					// Reads do not wait.
					for range 500 {
						var v int
						if err := db.QueryRow("PRAGMA user_version").Scan(&v); err == nil && v == 7 {
							return
						}
						time.Sleep(10 * time.Millisecond)
					}
					t.Error("the PRAGMA did not commit")
				}
			}
			_, err := start(context.Background(), db, cfg.store(), append(cfg.options(), hook))
			if err == nil || !strings.Contains(err.Error(), "changed while") {
				t.Fatalf("Start: %v, want the error of a database written to as it was filled", err)
			}
			if f := fencedOf(t, err); f != HeadWritten {
				t.Fatalf("Fenced %v, want %v", f, HeadWritten)
			}
			if err := <-waited; !errors.Is(err, ErrOutcomeUnknown) {
				t.Fatalf("the call that committed as Start ran: %v", err)
			}
			var v int
			if err := db.QueryRow("PRAGMA user_version").Scan(&v); err != nil || v != 7 {
				t.Fatalf("user_version %d %v", v, err)
			}
		})
	}
}

// A connection still in use as db.Close ends replication refuses the
// writes after it: none returns nil while no replication takes it.
func TestSyncCommitAfterClose(t *testing.T) {
	ctx := context.Background()
	r := openSync(t, filepath.Join(t.TempDir(), "db"), testConfig(t))
	run(t, r.db, "CREATE TABLE t(x)")
	conn, err := r.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = conn.ExecContext(ctx, "INSERT INTO t VALUES (1)")
	if !errors.Is(err, ErrNotCommitted) || !errors.Is(err, ErrStopped) || errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("a write after db.Close: %v", err)
	}
}
