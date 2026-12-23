// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite"
	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/internal/replhook"
	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/headcas"
	"github.com/liustack/sqlite/replica/internal/lsr"
	"github.com/liustack/sqlite/replica/internal/s3mem"
)

// openApp opens name as the docs do, with sqlite.Open, until the test ends.
func openApp(t *testing.T, name string) *sql.DB {
	t.Helper()
	db, err := sqlite.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

// startOn starts replicating db with cfg.
func startOn(t *testing.T, db *sql.DB, cfg config, opts ...Option) *replicator {
	t.Helper()
	r, err := start(context.Background(), db, cfg.store(), append(cfg.options(), opts...))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// replicatorOf is the replicator Start started on db.
func replicatorOf(t *testing.T, db *sql.DB) *replicator {
	t.Helper()
	running.Lock()
	defer running.Unlock()
	n := running.dbs[db]
	if n == nil || n.holder() == nil {
		t.Fatal("not replicated")
	}
	return n.holder()
}

// setUp makes the database name with a table t, from outside the driver,
// as a program run before would have: a write of this process through the
// driver would make Start fail.
func setUp(t *testing.T, name string, queries ...string) {
	t.Helper()
	outside(t, name, append([]string{"CREATE TABLE t(x INTEGER)"}, queries...)...)
}

// outside runs queries on the database name in WAL mode from outside the
// driver, as a program run before or another process would.
func outside(t testing.TB, name string, queries ...string) {
	t.Helper()
	defer asOutsideProgram(t, name)()
	raw, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenCreate|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	for _, q := range append([]string{"PRAGMA journal_mode=WAL"}, queries...) {
		if err := raw.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
}

// logs is a logger that keeps what it is given.
type logs struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func (l *logs) logger() *slog.Logger { return slog.New(slog.NewTextHandler(l, nil)) }

// Start after sqlite.Open replicates what the program writes after it.
func TestStartAfterOpen(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, name)
	if err := Start(context.Background(), db, cfg.store(), cfg.options()...); err != nil {
		t.Fatal(err)
	}
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	p, err := syncDB(context.Background(), db)
	if err != nil {
		t.Fatal(err)
	}
	if txid := sameAs(t, cfg, name); p.TXID != uint64(txid) || p.Time.IsZero() {
		t.Fatalf("Sync gave %+v, the replica ends at %d", p, txid)
	}
}

// A database opened with sql.Open is replicated as one of sqlite.Open, and
// its Close ends replication: the next Start goes on without a full copy,
// and a new machine restores it.
func TestStartSQLOpen(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	db, err := sql.Open("sqlite", name)
	if err != nil {
		t.Fatal(err)
	}
	if err := sqlite.OptimizePool(db); err != nil {
		t.Fatal(err)
	}
	startOn(t, db, cfg)
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	if _, err := syncDB(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	sameAs(t, cfg, name)
	run(t, db, "INSERT INTO t VALUES (2)")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// The last commit is in the replica, and the file is no longer.
	sameAs(t, cfg, name)
	if f := reported(t, name); f != nil && f.Replica != nil {
		t.Fatalf("replicated after db.Close: %+v", f.Replica)
	}

	db, err = sql.Open("sqlite", name)
	if err != nil {
		t.Fatal(err)
	}
	r := startOn(t, db, cfg)
	run(t, db, "INSERT INTO t VALUES (3)")
	if _, err := syncDB(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	if n := r.c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies", n)
	}
	want := dump(t, name)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	other := filepath.Join(t.TempDir(), "app.db")
	db, err = sql.Open("sqlite", other)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	startOn(t, db, cfg, RestoreIfEmpty())
	if got := dump(t, other); got != want {
		t.Fatalf("the new machine has\n%s\nwant\n%s", got, want)
	}
}

// heldConns takes n connections of db at once.
func heldConns(t *testing.T, db *sql.DB, n int) []*sql.Conn {
	t.Helper()
	var cs []*sql.Conn
	for range n {
		c, err := db.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		cs = append(cs, c)
	}
	return cs
}

// Connections open before Start are set up for replication: no automatic
// checkpoints, the PRAGMAs that would checkpoint refused, and the WAL
// followed with no full copy.
func TestStartExistingConnections(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	db := openApp(t, name)
	cs := heldConns(t, db, 8)
	for _, c := range cs {
		if _, err := c.ExecContext(ctx, "PRAGMA wal_autocheckpoint=1"); err != nil {
			t.Fatal(err)
		}
	}
	r := startOn(t, db, cfg)
	for i, c := range cs {
		var n int
		if err := c.QueryRowContext(ctx, "PRAGMA wal_autocheckpoint").Scan(&n); err != nil || n != 0 {
			t.Errorf("connection %d: wal_autocheckpoint %d %v", i, n, err)
		}
		if _, err := c.ExecContext(ctx, "PRAGMA wal_checkpoint"); !errors.Is(err, csqlite.ErrGuarded) {
			t.Errorf("connection %d: PRAGMA wal_checkpoint: %v", i, err)
		}
		for j := range 20 {
			if _, err := c.ExecContext(ctx, "INSERT INTO t VALUES (?)", i*100+j); err != nil {
				t.Fatal(err)
			}
		}
	}
	syncNow(t, &testReplica{r, db})
	sameAs(t, cfg, name)
	if n := r.c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies", n)
	}
}

// waitLockWaits waits until the writes of the process to the file name
// waited n times for its write lock.
func waitLockWaits(t *testing.T, name string, n int64) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
		if f := reported(t, name); f != nil && f.Writes.LockWaits >= n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("fewer than %d waits for the write lock", n)
		}
	}
}

// Writes in flight as Start attaches the database, which wait for the write
// lock behind it, commit after it: the replica has every one that returned,
// with no full copy.
func TestStartNoCommitMissed(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	db := openApp(t, name)
	// The write lock is held, without a write, by a connection of another
	// key: it runs no batch of the writers' statements as it gives the lock
	// back, which goes to Start, first in line.
	other, err := sql.Open("sqlite", name+"?_pragma=busy_timeout(10000)")
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	holder, err := other.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := holder.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	waits := reported(t, name).Writes.LockWaits
	started := make(chan error, 1)
	go func() { _, err := start(ctx, db, cfg.store(), cfg.options()); started <- err }()
	waitLockWaits(t, name, waits+1)

	const writers = 64
	var acked [writers]atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for g := range writers {
		wg.Go(func() {
			for i := int64(1); ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := db.Exec("INSERT INTO t VALUES (?)", int64(g)<<32|i); err != nil {
					t.Error(err)
					return
				}
				acked[g].Store(i)
			}
		})
	}
	waitLockWaits(t, name, waits+1+writers)
	if _, err := holder.ExecContext(ctx, "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	holder.Close()
	if err := <-started; err != nil {
		t.Fatalf("Start: %v", err)
	}
	time.Sleep(300 * time.Millisecond)
	close(stop)
	wg.Wait()
	r := replicatorOf(t, db)
	syncNow(t, &testReplica{r, db})
	out, _ := rebuild(t, cfg)
	check, err := sql.Open("sqlite", out)
	if err != nil {
		t.Fatal(err)
	}
	defer check.Close()
	for g := range writers {
		var n int64
		if err := check.QueryRow("SELECT count(*) FROM t WHERE x >> 32 = ?", g).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != acked[g].Load() {
			t.Errorf("writer %d: %d rows in the replica, %d writes returned", g, n, acked[g].Load())
		}
	}
	if n := r.c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies", n)
	}
}

// A statement prepared before Start that would checkpoint is refused once
// it runs after.
func TestStartStmtPrepared(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, name)
	stmt, err := db.Prepare("PRAGMA wal_checkpoint")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	startOn(t, db, cfg)
	if _, err := stmt.Exec(); !errors.Is(err, csqlite.ErrGuarded) {
		t.Fatalf("PRAGMA wal_checkpoint prepared before Start: %v", err)
	}
}

// A connection with another database attached runs no checkpoint of the
// replicated file once Start ran, though SQLite runs its automatic
// checkpoints.
func TestStartAttachedConn(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	dir := t.TempDir()
	name := filepath.Join(dir, "app.db")
	setUp(t, name)
	db := openApp(t, name)
	c := heldConns(t, db, 1)[0]
	if _, err := c.ExecContext(ctx, "ATTACH ? AS other", filepath.Join(dir, "other.db")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ExecContext(ctx, "PRAGMA wal_autocheckpoint=1"); err != nil {
		t.Fatal(err)
	}
	r := startOn(t, db, cfg)
	for i := range 50 {
		if _, err := c.ExecContext(ctx, "INSERT INTO t VALUES (?)", i); err != nil {
			t.Fatal(err)
		}
	}
	syncNow(t, &testReplica{r, db})
	sameAs(t, cfg, name)
	if n := r.c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies: a checkpoint ran", n)
	}
}

// A connection outside the driver that checkpoints after Start, as another
// program would, cannot take frames that were not staged out of the WAL:
// the read the replicator keeps refuses its TRUNCATE, and its commit and the
// ones around it are replicated with no full copy.
func TestStartLateCheckpointRefused(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	db := openApp(t, name)
	r := startOn(t, db, cfg)
	run(t, db, "INSERT INTO t VALUES (1)")
	raw, err := csqlite.Open(r.name, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if err := raw.Exec("INSERT INTO t VALUES (3)"); err != nil {
		t.Fatal(err)
	}
	if n, _, err := raw.Checkpoint(csqlite.CheckpointTruncate); err == nil && n == 0 {
		t.Fatal("the checkpoint of another program started the WAL over")
	}
	run(t, db, "INSERT INTO t VALUES (2)")
	syncNow(t, &testReplica{r, db})
	sameAs(t, cfg, name)
	if n := r.c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies, want none", n)
	}
}

// A program that writes before Start fails at once, with what to do, and
// nothing is replicated.
func TestStartAfterWriteFails(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)")
	err := Start(context.Background(), db, cfg.store(), cfg.options()...)
	if err == nil || !strings.Contains(err.Error(), "right after sqlite.Open") {
		t.Fatalf("Start after a write: %v", err)
	}
	if f := reported(t, name); f == nil || f.Replica != nil {
		t.Fatalf("replicated: %+v", f)
	}
	if _, err := db.Exec("PRAGMA wal_checkpoint"); err != nil {
		t.Fatalf("PRAGMA wal_checkpoint after a Start that failed: %v", err)
	}
	if _, err := Status(db); err == nil {
		t.Fatal("Status of a database Start failed on")
	}
}

// A PRAGMA of the DSN that writes is not a write of the program.
func TestStartAfterDSNPragma(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	db, err := sqlite.Open(name + "?_pragma=user_version(3)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	startOn(t, db, cfg)
}

// writeOutside writes to the database name, and checkpoints it, through a
// connection outside the driver, as another process would.
func writeOutside(t *testing.T, name string, queries ...string) {
	t.Helper()
	defer asOutsideProgram(t, name)()
	raw, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	// A connection checkpoints a WAL once it has read the database.
	for _, q := range append([]string{"SELECT 1 FROM sqlite_schema"}, queries...) {
		if err := raw.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if n, _, err := raw.Checkpoint(csqlite.CheckpointTruncate); err != nil || n != 0 {
		t.Fatalf("checkpoint: %d frames left, %v", n, err)
	}
}

// Another process that wrote to the database and checkpointed before Start
// leaves a database the staged files do not reach: the database goes on
// after the replica, as a full copy, and nothing is lost. A write that is
// still in the WAL is staged as any other.
func TestStartOtherProcessWrote(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	r := newReplica(t, name, cfg)
	run(t, openDB(t, name), "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	// In the WAL only: the next Start stages it.
	raw, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.Exec("INSERT INTO t VALUES (2)"); err != nil {
		t.Fatal(err)
	}
	if err := raw.NoCheckpointOnClose(); err != nil {
		t.Fatal(err)
	}
	raw.Close()
	db := openApp(t, name)
	r1 := startOn(t, db, cfg)
	syncNow(t, &testReplica{r1, db})
	sameAs(t, cfg, name)
	if n := r1.c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies, want none", n)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Checkpointed into the database file.
	writeOutside(t, name, "INSERT INTO t VALUES (3)")
	db = openApp(t, name)
	r2 := startOn(t, db, cfg)
	syncNow(t, &testReplica{r2, db})
	sameAs(t, cfg, name)
	if n := r2.c.FullCopies(); n != 1 {
		t.Fatalf("%d full copies, want 1", n)
	}
}

// history0 writes a few rows to a replicated database on one machine and
// closes it, and returns what it holds and the TXID the replica ends at.
func history0(t *testing.T, cfg config) (string, uint64) {
	t.Helper()
	name := filepath.Join(t.TempDir(), "app.db")
	r := newReplica(t, name, cfg)
	db := openDB(t, name)
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES ('a'), ('b')", "CREATE INDEX tx ON t(x)", "INSERT INTO t VALUES ('c')")
	syncNow(t, r)
	db.Close()
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	return dump(t, name), r.countedEnd()
}

// On a new machine, Start restores the replica into the database
// sqlite.Open made, with no upload, and says so.
func TestStartRestoresEmpty(t *testing.T) {
	cfg := testConfig(t)
	want, end := history0(t, cfg)
	cfg = cfg.with(RestoreIfEmpty()) // a new machine, which takes the replica over
	name := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, name)
	var got events
	r := startOn(t, db, cfg, OnEvent(got.add))
	if got := dump(t, name); got != want {
		t.Fatalf("restored\n%s\nwant\n%s", got, want)
	}
	if n := r.c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies", n)
	}
	if ev := got.wait(t, EventRestored); ev.Point.TXID != uint64(end) {
		t.Fatalf("Restored %+v, want TXID %d", ev, end)
	}
	// The copy is the replica's end but for page 1 (SQLite gives it the
	// schema cookie and the change counter of the new database), which goes
	// up alone.
	syncNow(t, &testReplica{r, db})
	if s := r.Status(); s.Latest.TXID != uint64(end)+1 {
		t.Fatalf("the replica ends at %d after a restore of %d", s.Latest.TXID, end)
	}
	if n := onePage(t, cfg, end+1); n != 1 {
		t.Fatalf("TXID %d holds %d pages, want page 1 alone", end+1, n)
	}
	run(t, db, "INSERT INTO t VALUES ('d')")
	syncNow(t, &testReplica{r, db})
	sameAs(t, cfg, name)
	if n := r.c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies", n)
	}
}

// A new database whose WAL holds frames that the DSN wrote, one transaction
// for each connection the pool opened before Start, holds no data all the
// same: Start restores the replica into it.
func TestStartRestoreDSNFramesInWAL(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	want, end := history0(t, cfg)
	cfg = cfg.with(RestoreIfEmpty()) // a new machine, which takes the replica over
	name := filepath.Join(t.TempDir(), "app.db")
	db, err := sqlite.Open(name + "?_pragma=user_version(3)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// Each connection after the first writes user_version into the WAL.
	for _, c := range heldConns(t, db, 4) {
		c.Close()
	}
	raw, err := csqlite.Open(name, csqlite.OpenReadOnly|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.Exec("BEGIN; SELECT 1 FROM sqlite_schema"); err != nil {
		t.Fatal(err)
	}
	h, err := raw.WALHeader()
	raw.Exec("ROLLBACK")
	raw.Close()
	if err != nil || h.MaxFrame == 0 {
		t.Fatalf("no frame in the WAL before Start: %+v %v", h, err)
	}
	r, err := start(ctx, db, cfg.store(), cfg.options())
	if err != nil {
		t.Fatal(err)
	}
	if got := dump(t, name); got != want {
		t.Fatalf("restored\n%s\nwant\n%s", got, want)
	}
	if n := r.c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies", n)
	}
	syncNow(t, &testReplica{r, db})
	if r.countedEnd() != end+1 || onePage(t, cfg, end+1) != 1 {
		t.Fatalf("the replica ends at %d, want page 1 alone at %d", r.countedEnd(), end+1)
	}
	run(t, db, "INSERT INTO t VALUES ('d')")
	syncNow(t, &testReplica{r, db})
	sameAs(t, cfg, name)
}

// onePage is how many pages the level 0 file of txid in the replica holds.
func onePage(t *testing.T, cfg config, txid uint64) int {
	t.Helper()
	c, _, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	key := ""
	if txid == 1 {
		// The snapshot that starts the replica.
		for _, k := range keys(t, cfg) {
			if strings.Contains(k, "/9/0000000000000001-0000000000000001.") {
				key = k
			}
		}
	} else {
		key = logKey(t, cfg, txid)
	}
	body, err := c.Get(context.Background(), key, 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	dec, err := lsr.NewDecoder(body)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for {
		if _, err := dec.Next(); errors.Is(err, io.EOF) {
			return n
		} else if err != nil {
			t.Fatal(err)
		}
		n++
	}
}

// A new database whose DSN sets user_version holds nothing all the same:
// Start restores the replica into it, user_version with it.
func TestStartRestoreDSNUserVersion(t *testing.T) {
	cfg := testConfig(t)
	name0 := filepath.Join(t.TempDir(), "app.db")
	r0 := newReplica(t, name0, cfg)
	run(t, openDB(t, name0), "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)", "PRAGMA user_version=5")
	syncNow(t, r0)
	if err := r0.Close(); err != nil {
		t.Fatal(err)
	}
	cfg = cfg.with(RestoreIfEmpty()) // a new machine, which takes the replica over
	name := filepath.Join(t.TempDir(), "app.db")
	db, err := sqlite.Open(name + "?_pragma=user_version(3)&_pragma=application_id(7)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	r := startOn(t, db, cfg)
	var v, n int
	if err := db.QueryRow("SELECT user_version, (SELECT count(*) FROM t) FROM pragma_user_version").Scan(&v, &n); err != nil || v != 5 || n != 1 {
		t.Fatalf("user_version %d, %d rows, %v: want the replica's 5 and 1", v, n, err)
	}
	if c := r.c.FullCopies(); c != 0 {
		t.Fatalf("%d full copies", c)
	}
}

// The connections open as Start restores see the restored schema, and the
// database is page for page the replica's last state.
func TestStartRestoreCookie(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	want, end := history0(t, cfg)
	cfg = cfg.with(RestoreIfEmpty()) // a new machine, which takes the replica over
	name := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, name)
	cs := heldConns(t, db, 3)
	for _, c := range cs {
		var n int
		if err := c.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_schema").Scan(&n); err != nil || n != 0 {
			t.Fatalf("schema of the new database: %d %v", n, err)
		}
	}
	r := startOn(t, db, cfg)
	for i, c := range cs {
		var n int
		if err := c.QueryRowContext(ctx, "SELECT count(*) FROM t").Scan(&n); err != nil || n != 3 {
			t.Fatalf("connection %d open before: %d rows %v", i, n, err)
		}
	}
	if got := dump(t, name); got != want {
		t.Fatalf("restored\n%s\nwant\n%s", got, want)
	}
	// Staged from where the replica ends, at its checksum, with page 1
	// next: a write goes on with no full copy.
	if r.c.TXID() != end+1 || r.c.FullCopies() != 0 {
		t.Fatalf("staging at TXID %d with %d full copies, the replica ends at %d", r.c.TXID(), r.c.FullCopies(), end)
	}
	run(t, db, "INSERT INTO t VALUES ('d')")
	syncNow(t, &testReplica{r, db})
	sameAs(t, cfg, name)
}

// A replica of pages of 8192 bytes does not go into a new database of
// 4096, whose page size WAL mode fixed: Start fails and leaves it empty, as
// rebuilding the replica with other pages (VACUUM) would number the rows of
// a table with no INTEGER PRIMARY KEY and no index anew. Opened anew with the
// replica's page size, the database takes the replica as it is.
func TestStartRestorePageSize(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	big := cfg
	big.DSN = "_pragma=page_size(8192)"
	name0 := filepath.Join(t.TempDir(), "app.db")
	r0 := newReplica(t, name0, big)
	run(t, openDB(t, name0), "CREATE TABLE t(x)", "INSERT INTO t(rowid, x) VALUES (100, 'a'), (200, 'b')")
	syncNow(t, r0)
	end := r0.countedEnd()
	if err := r0.Close(); err != nil {
		t.Fatal(err)
	}
	rowids := func(db *sql.DB) string {
		t.Helper()
		var s string
		if err := db.QueryRow("SELECT group_concat(rowid || x, ',') FROM (SELECT rowid, x FROM t ORDER BY rowid)").Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}

	cfg = cfg.with(RestoreIfEmpty()) // a new machine, which takes the replica over
	name := filepath.Join(t.TempDir(), "app.db")
	db, err := sqlite.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := start(ctx, db, cfg.store(), cfg.options()); err == nil {
		t.Fatalf("Start restored pages of 8192 into pages of 4096, as rows %s", rowids(db))
	} else if !strings.Contains(err.Error(), "_pragma=page_size(8192)") {
		t.Fatalf("Start: %v, want the way to keep 8192", err)
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM sqlite_schema").Scan(&n); err != nil || n != 0 {
		t.Fatalf("the new database after Start failed: %d objects %v", n, err)
	}
	db.Close()
	if h := head(t, cfg); h.End.TXID != end || h.Epoch != 1 {
		t.Fatalf("the replica after Start failed: epoch %d, end %+v, want epoch 1 ending at %d", h.Epoch, h.End, end)
	}
	for _, f := range []string{name, name + "-wal", name + "-shm"} {
		if err := os.Remove(f); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	}

	db, err = sqlite.Open(name + "?_pragma=page_size(8192)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	r := startOn(t, db, cfg)
	if got := rowids(db); got != "100a,200b" {
		t.Fatalf("restored rows %s, want 100a,200b", got)
	}
	if n := r.c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies", n)
	}
	run(t, db, "INSERT INTO t VALUES ('c')")
	syncNow(t, &testReplica{r, db})
	sameAs(t, cfg, name)
}

// The exit of the page size error is safe to follow while another process
// still has the database open and writes to it after Start failed: the
// error says to stop every process first, to check that the database is
// still empty, and to move its files aside, never to delete them (item 47).
func TestPageSizeExitReopensRealDatabase(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	big := cfg
	big.DSN = "_pragma=page_size(8192)"
	name0 := filepath.Join(t.TempDir(), "app.db")
	r0 := newReplica(t, name0, big)
	run(t, openDB(t, name0), "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	syncNow(t, r0)
	if err := r0.Close(); err != nil {
		t.Fatal(err)
	}

	cfg = cfg.with(RestoreIfEmpty())
	name := filepath.Join(t.TempDir(), "app.db")
	db, err := sqlite.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = start(ctx, db, cfg.store(), cfg.options())
	if err == nil {
		t.Fatal("Start restored pages of 8192 into pages of 4096")
	}
	// Another process of the program, which did not wait for Start.
	other := openDB(t, name)
	run(t, other, "CREATE TABLE kept(x)", "INSERT INTO kept VALUES ('a write')")
	msg := err.Error()
	for _, want := range []string{"stop every process", "still empty", "move ", "aside", "_pragma=page_size(8192)"} {
		if !strings.Contains(msg, want) {
			t.Errorf("the error says no %q: %s", want, msg)
		}
	}
	if strings.Contains(msg, "delete") {
		t.Errorf("the error says to delete the database, which now holds a write: %s", msg)
	}
}

// A write to the new database while the replica is restored for it, by
// another process, makes Start fail and leaves the database as it is.
func TestStartRestoreWriteDuringDownload(t *testing.T) {
	cfg := testConfig(t)
	history0(t, cfg)
	cfg = cfg.with(RestoreIfEmpty()) // a new machine, which takes the replica over
	name := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, name)
	hook := func(o *options) {
		o.restoredHook = func() {
			raw, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
			if err != nil {
				t.Error(err)
				return
			}
			defer raw.Close()
			if err := raw.Exec("CREATE TABLE z(x)"); err != nil {
				t.Error(err)
			}
		}
	}
	_, err := start(context.Background(), db, cfg.store(), append(cfg.options(), hook))
	if err == nil || !strings.Contains(err.Error(), "changed while") {
		t.Fatalf("Start: %v, want the error of a database written to as it was filled", err)
	}
	var tables string
	if err := db.QueryRow("SELECT group_concat(name) FROM sqlite_schema").Scan(&tables); err != nil || tables != "z" {
		t.Fatalf("tables %q %v", tables, err)
	}
	if matches, _ := filepath.Glob(name + ".*.restoring*"); len(matches) > 0 {
		t.Fatalf("left: %v", matches)
	}
}

// A replica with pages of another size is refused before anything is
// restored: no copy into the database starts, so no write of another
// program can meet one, and the database is left as it is.
func TestStartRestorePageSizeNoCopy(t *testing.T) {
	cfg := testConfig(t)
	big := cfg
	big.DSN = "_pragma=page_size(8192)"
	name0 := filepath.Join(t.TempDir(), "app.db")
	r0 := newReplica(t, name0, big)
	run(t, openDB(t, name0), "CREATE TABLE t(x)", "INSERT INTO t VALUES ('a')")
	syncNow(t, r0)
	if err := r0.Close(); err != nil {
		t.Fatal(err)
	}
	cfg = cfg.with(RestoreIfEmpty()) // a new machine, which takes the replica over
	before := keys(t, cfg)
	name := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, name)
	copied := false
	hook := func(o *options) { o.restoredHook = func() { copied = true } }
	_, err := start(context.Background(), db, cfg.store(), append(cfg.options(), hook))
	if err == nil || !strings.Contains(err.Error(), "_pragma=page_size(8192)") || copied {
		t.Fatalf("Start: %v, copied %v: want the page size refused before a copy", err, copied)
	}
	if after := keys(t, cfg); !slices.Equal(after, before) {
		t.Fatalf("Start that failed wrote %v, before %v", after, before)
	}
}

// With both empty, the first Sync makes TXID 1.
func TestStartEmptyBoth(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, name)
	startOn(t, db, cfg)
	p, err := syncDB(context.Background(), db)
	if err != nil || p.TXID != 1 {
		t.Fatalf("Sync: %+v %v", p, err)
	}
}

// The write that makes the head of a new replica gets no answer and Start
// gives up: Start again in the same process sends it again, it lands, and
// Start goes on from it.
func TestStartAgainAfterLostCreate(t *testing.T) {
	cfg := testConfig(t)
	if cfg.mem == nil {
		t.Skip("drops requests of the store in memory")
	}
	name := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, name)
	cfg.mem.SetFault(func(r s3mem.Request) s3mem.Fault {
		if r.Op == "PUT" && strings.HasSuffix(r.Key, "/head") {
			return s3mem.Fault{Action: s3mem.Drop}
		}
		return s3mem.Fault{}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := Start(ctx, db, cfg.store(), cfg.options()...); err == nil {
		t.Fatal("Start with the write of its head dropped: no error")
	}
	cfg.mem.SetFault(nil)
	startOn(t, db, cfg)
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	if _, err := syncDB(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	sameAs(t, cfg, name)
}

// A store that cannot be reached fails Start, and nothing is replicated.
func TestStartStoreDown(t *testing.T) {
	cfg := testConfig(t)
	cfg.URL = "s3://bucket/app.db?endpoint=http://127.0.0.1:1&region=us-east-1"
	cfg.mem, cfg.api = nil, nil
	name := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, name)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := Start(ctx, db, cfg.store(), cfg.options()...); err == nil {
		t.Fatal("Start with the store down")
	}
	if f := reported(t, name); f == nil || f.Replica != nil {
		t.Fatalf("replicated: %+v", f)
	}
	// The staging folder Start made stays: the WAL stays too, for the next
	// Start.
	if _, err := db.Exec("PRAGMA wal_checkpoint"); !errors.Is(err, csqlite.ErrGuarded) {
		t.Fatalf("PRAGMA wal_checkpoint with the staging folder there: %v", err)
	}
}

// Start twice, another sql.DB of the file, a database in memory, one open
// read-only and one whose connections another package wraps are refused.
func TestStartRefuses(t *testing.T) {
	cfg := testConfig(t)
	ctx := context.Background()
	name := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, name)
	startOn(t, db, cfg)
	if err := Start(ctx, db, cfg.store(), cfg.options()...); err == nil || !strings.Contains(err.Error(), "replicated already") {
		t.Errorf("Start twice: %v", err)
	}
	if err := Start(ctx, openApp(t, name), cfg.store(), cfg.options()...); err == nil || !strings.Contains(err.Error(), "replicated already") {
		t.Errorf("Start on another sql.DB of the file: %v", err)
	}
	for dsn, want := range map[string]string{
		":memory:": "memory",
		"file:" + filepath.ToSlash(name) + "?mode=ro": "read-only",
	} {
		other, err := sql.Open("sqlite", dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer other.Close()
		if err := Start(ctx, other, cfg.store(), cfg.options()...); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v", dsn, err)
		}
	}
	// A rollback journal: the driver would not see the writes before Start,
	// and the replicator needs WAL.
	rollback, err := sqlite.Open(filepath.Join(t.TempDir(), "r.db") + "?_pragma=journal_mode(delete)")
	if err != nil {
		t.Fatal(err)
	}
	defer rollback.Close()
	if err := Start(ctx, rollback, cfg.store(), cfg.options()...); err == nil || !strings.Contains(err.Error(), "WAL") {
		t.Errorf("a database in rollback journal mode: %v", err)
	}
	var mode string
	if err := rollback.QueryRow("PRAGMA journal_mode").Scan(&mode); err != nil || mode != "delete" {
		t.Errorf("journal mode after Start: %q %v", mode, err)
	}
	c, err := sqlite.NewConnector(filepath.Join(t.TempDir(), "x.db"))
	if err != nil {
		t.Fatal(err)
	}
	wrapped := sql.OpenDB(wrapConnector{c})
	defer wrapped.Close()
	if err := Start(ctx, wrapped, cfg.store(), cfg.options()...); err == nil || !strings.Contains(err.Error(), "not a connection of this driver") {
		t.Errorf("a wrapped connector: %v", err)
	}
}

// wrapConnector wraps the connections of a connector, as a package that
// traces calls does.
type wrapConnector struct{ c driver.Connector }

func (w wrapConnector) Connect(ctx context.Context) (driver.Conn, error) {
	c, err := w.c.Connect(ctx)
	return wrapConn{c}, err
}

func (w wrapConnector) Driver() driver.Driver { return w.c.Driver() }

type wrapConn struct{ driver.Conn }

// db.Close uploads the last commit, and the next Start goes on with no
// full copy.
func TestCloseEndsReplication(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	db, err := sqlite.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	startOn(t, db, cfg)
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	sameAs(t, cfg, name)
	db = openApp(t, name)
	r := startOn(t, db, cfg)
	run(t, db, "INSERT INTO t VALUES (2)")
	syncNow(t, &testReplica{r, db})
	sameAs(t, cfg, name)
	if n := r.c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies", n)
	}
}

// With a store that does not answer, db.Close returns within its time, says
// how much is left, and the next Start uploads it.
func TestCloseBounded(t *testing.T) {
	was := closeTime
	closeTime = time.Second
	defer func() { closeTime = was }()
	cfg, cnt := countingStore(t, testConfig(t))
	name := filepath.Join(t.TempDir(), "app.db")
	db, err := sqlite.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	startOn(t, db, cfg)
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	if _, err := syncDB(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	hang := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(hang) }) }
	defer release()
	put := func(string) { <-hang }
	cnt.put.Store(&put)
	run(t, db, "INSERT INTO t VALUES (2)")
	began := time.Now()
	err = db.Close()
	took := time.Since(began)
	if err == nil || !strings.Contains(err.Error(), "bytes staged and not uploaded") {
		t.Fatalf("Close: %v", err)
	}
	if took > closeTime+time.Second {
		t.Fatalf("Close took %v", took)
	}
	release()
	cnt.put.Store(nil)
	db = openApp(t, name)
	r := startOn(t, db, cfg)
	syncNow(t, &testReplica{r, db})
	sameAs(t, cfg, name)
}

// db.Close while a connection holds a write transaction returns within its
// time, and what that transaction commits after is in the replica once the
// next Start ran.
func TestCloseBusyConn(t *testing.T) {
	ctx := context.Background()
	was := closeTime
	closeTime = 2 * time.Second
	defer func() { closeTime = was }()
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	db, err := sqlite.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	startOn(t, db, cfg)
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	c, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.ExecContext(ctx, "BEGIN IMMEDIATE; INSERT INTO t VALUES (2)"); err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	db.Close()
	if took := time.Since(began); took > closeTime+time.Second {
		t.Fatalf("Close took %v", took)
	}
	if _, err := c.ExecContext(ctx, "COMMIT"); err != nil {
		t.Fatal(err)
	}
	c.Close()
	// That commit came after replication ended: a Start of this process
	// fails, and the next process uploads it.
	db = openApp(t, name)
	if err := Start(ctx, db, cfg.store(), cfg.options()...); err == nil || !strings.Contains(err.Error(), "written before replica.Start") {
		t.Fatalf("Start in the process that wrote: %v", err)
	}
	db.Close()
	syncIn(t, name, cfg)
	sameAs(t, cfg, name)
	if got := dump(t, name); !strings.Contains(got, "t 31,32") {
		t.Fatalf("the database holds %q", got)
	}
}

// The environment of the process syncIn starts.
const (
	syncEnvDB  = "REPLICA_TEST_SYNC_DB"
	syncEnvURL = "REPLICA_TEST_SYNC_URL"
)

// syncIn starts a process that opens the database name, starts
// replicating it to cfg's store, syncs and closes it.
func syncIn(t *testing.T, name string, cfg config) {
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
	cmd.Env = append(os.Environ(), syncEnvDB+"="+name, syncEnvURL+"="+cfg.URL,
		"AWS_ACCESS_KEY_ID="+cr.AccessKeyID, "AWS_SECRET_ACCESS_KEY="+cr.SecretAccessKey, "AWS_SESSION_TOKEN=")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("the process that syncs: %v\n%s", err, out)
	}
}

// syncHelper is the process of syncIn.
func syncHelper(name, url string) int {
	ctx := context.Background()
	db, err := sqlite.Open(name)
	if err != nil {
		fmt.Println(err)
		return 1
	}
	defer db.Close()
	if err := Start(ctx, db, Store{URL: url, AllowHTTP: true}); err != nil {
		fmt.Println(err)
		return 1
	}
	if _, err := syncDB(ctx, db); err != nil {
		fmt.Println(err)
		return 1
	}
	if err := db.Close(); err != nil {
		fmt.Println(err)
		return 1
	}
	return 0
}

// Another sql.DB of the file closes, and replication goes on.
func TestOtherDBCloseKeeps(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, name)
	startOn(t, db, cfg)
	other, err := sql.Open("sqlite", name)
	if err != nil {
		t.Fatal(err)
	}
	run(t, other, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	if err := other.Close(); err != nil {
		t.Fatal(err)
	}
	run(t, db, "INSERT INTO t VALUES (2)")
	if _, err := syncDB(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	if s, err := Status(db); err != nil || s.Err != nil {
		t.Fatalf("Status: %+v %v", s, err)
	}
	sameAs(t, cfg, name)
}

// RestoreFile makes a copy with nothing beside it, never over a file, and
// a copy of an earlier state never takes the replica over.
func TestRestoreFileNoStaging(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	_, points := writeHistory(t, cfg)
	out := filepath.Join(t.TempDir(), "copy.db")
	p, err := RestoreFile(ctx, out, cfg.store(), AtTXID(points[1].txid))
	if err != nil || p.TXID != points[1].txid {
		t.Fatalf("RestoreFile: %+v %v", p, err)
	}
	if dump(t, out) != points[1].dump {
		t.Fatal("RestoreFile restored another state")
	}
	if _, err := os.Stat(out + "-replica"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a staging folder beside the copy: %v", err)
	}
	before, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := RestoreFile(ctx, out, cfg.store()); err == nil {
		t.Fatal("RestoreFile over a file")
	}
	if after, _ := os.ReadFile(out); !bytes.Equal(before, after) {
		t.Fatal("RestoreFile wrote over a file")
	}
	db := openApp(t, out)
	if err := Start(ctx, db, cfg.store(), cfg.options()...); !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("Start on a copy of an earlier state: %v, want ErrOtherWriter", err)
	}
	// RestoreIfEmpty changes nothing for a database that holds data.
	if err := Start(ctx, db, cfg.store(), append(cfg.options(), RestoreIfEmpty())...); !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("Start on a copy of an earlier state with RestoreIfEmpty: %v, want ErrOtherWriter", err)
	}
}

// Verify restores the latest state and leaves nothing, and fails on a
// replica that does not restore.
func TestVerify(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	_, points := writeHistory(t, cfg)
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	p, err := Verify(ctx, cfg.store())
	if err != nil || p.TXID != points[len(points)-1].txid {
		t.Fatalf("Verify: %+v %v", p, err)
	}
	if entries, _ := os.ReadDir(tmp); len(entries) != 0 {
		t.Fatalf("left in the temporary folder: %v", entries)
	}
	c, _, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(ctx, logKey(t, cfg, points[2].txid)); err != nil {
		t.Fatal(err)
	}
	if _, err := Verify(ctx, cfg.store()); err == nil {
		t.Fatal("Verify of a replica with a file missing")
	}
	if entries, _ := os.ReadDir(tmp); len(entries) != 0 {
		t.Fatalf("left in the temporary folder: %v", entries)
	}
}

// Sync and Status of a database not replicated say to call Start.
func TestSyncStatusNotStarted(t *testing.T) {
	db := openApp(t, filepath.Join(t.TempDir(), "app.db"))
	if _, err := syncDB(context.Background(), db); err == nil || !strings.Contains(err.Error(), "replica.Start") {
		t.Errorf("Sync: %v", err)
	}
	if _, err := Status(db); err == nil || !strings.Contains(err.Error(), "replica.Start") {
		t.Errorf("Status: %v", err)
	}
}

// Lag grows while the store is down and is 0 once it caught up, and Err is
// under ErrStagingFull while staging is stopped.
func TestStatusLag(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	cfg.StagingLimit = 1
	name := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, name)
	r := startOn(t, db, cfg)
	run(t, db, "CREATE TABLE t(x)")
	syncNow(t, &testReplica{r, db})
	if s, err := Status(db); err != nil || s.Lag != 0 || s.Err != nil {
		t.Fatalf("Status: %+v %v", s, err)
	}
	cnt.down.Store(1)
	run(t, db, "INSERT INTO t VALUES (1)")
	if err := r.Sync(context.Background()); err == nil {
		t.Fatal("Sync with the store down")
	}
	time.Sleep(20 * time.Millisecond)
	s, err := Status(db)
	if err != nil || s.Lag < 20*time.Millisecond || s.Pending == 0 || s.Err == nil {
		t.Fatalf("Status with the store down: %+v %v", s, err)
	}
	time.Sleep(20 * time.Millisecond)
	if s2, _ := Status(db); s2.Lag <= s.Lag {
		t.Fatalf("Lag %v, then %v", s.Lag, s2.Lag)
	}
	run(t, db, "INSERT INTO t VALUES (2)")
	if err := r.c.Sync(context.Background()); !errors.Is(err, capture.ErrStagingFull) {
		t.Fatalf("staging past the limit: %v", err)
	}
	if s, _ := Status(db); !errors.Is(s.Err, ErrStagingFull) {
		t.Fatalf("Err %v, want ErrStagingFull", s.Err)
	}
	// sqlite.Stats says the same.
	if f := reported(t, name); f == nil || f.Replica == nil || f.Replica.LagTime <= 0 || f.Replica.PendingBytes == 0 ||
		!strings.Contains(f.Replica.Error, "StagingLimit") {
		t.Fatalf("sqlite.Stats with the store down: %+v", f)
	}
	cnt.down.Store(0)
	syncNow(t, &testReplica{r, db})
	if s, err := Status(db); err != nil || s.Lag != 0 || s.Pending != 0 || s.Err != nil {
		t.Fatalf("Status once caught up: %+v %v", s, err)
	}
	sameAs(t, cfg, name)
}

// An empty URL is an error that says how to run without replication, and
// plain http needs AllowHTTP only for a host other than this machine.
func TestStoreURL(t *testing.T) {
	if _, _, err := (Store{}).open(); err == nil || !strings.Contains(err.Error(), "leave out replica.Start") {
		t.Errorf("an empty URL: %v", err)
	}
	for _, host := range []string{"localhost:9000", "127.0.0.1:9000", "[::1]:9000"} {
		if _, _, err := (Store{URL: "s3://bucket/p?endpoint=http://" + host}).open(); err != nil {
			t.Errorf("%s: %v", host, err)
		}
	}
	if _, _, err := (Store{URL: "s3://bucket/p?endpoint=http://minio:9000"}).open(); err == nil || !strings.Contains(err.Error(), "AllowHTTP") {
		t.Errorf("http on another host: %v", err)
	}
	if _, _, err := (Store{URL: "s3://bucket/p?endpoint=http://minio:9000", AllowHTTP: true}).open(); err != nil {
		t.Errorf("http on another host with AllowHTTP: %v", err)
	}
}

// What a restore killed on the way leaves beside the database goes at the
// next Start: the files of its own names only.
func TestStartDropsRestoreLeftovers(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	ours := []string{name + ".0123456789abcdef.restoring", name + ".0123456789abcdef.files"}
	others := []string{name + ".notours.restoring", name + ".0123456789abcdef.restored", name + ".0123456789abcdef.restoring.ltx",
		filepath.Join(filepath.Dir(name), "other.db.0123456789abcdef.restoring")}
	for _, f := range append(ours, others...) {
		if err := os.WriteFile(f, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	// The folder of the files of a restore, with one in it.
	files := name + ".0123456789abcdef.files"
	if err := os.Remove(files); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(files, "x"), 0o755); err != nil {
		t.Fatal(err)
	}
	db := openApp(t, name)
	startOn(t, db, cfg)
	for _, f := range ours {
		if _, err := os.Stat(f); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s is still there: %v", f, err)
		}
	}
	for _, f := range others {
		if _, err := os.Stat(f); err != nil {
			t.Errorf("%s: %v", f, err)
		}
	}
}

// RemoveLocal of a database whose writes are all in the replica removes it,
// and Start restores the latest state. A write the replica does not hold
// keeps the database: RemoveLocal uploads nothing, moves it aside and says
// which TXIDs the replica lacks.
func TestRemoveLocalConfirmed(t *testing.T) {
	ctx := context.Background()
	cfg, cnt := countingStore(t, testConfig(t))
	name := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, name)
	startOn(t, db, cfg)
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	if _, err := syncDB(ctx, db); err != nil {
		t.Fatal(err)
	}
	want := dump(t, name)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	rm, err := RemoveLocal(ctx, name, cfg.store())
	if err != nil || rm.MovedTo != "" {
		t.Fatalf("RemoveLocal: %+v %v", rm, err)
	}
	if left := localFiles(name); len(left) != 0 {
		t.Fatalf("left: %v", left)
	}
	db = openApp(t, name)
	startOn(t, db, cfg, RestoreIfEmpty())
	if got := dump(t, name); got != want {
		t.Fatalf("restored\n%s\nwant\n%s", got, want)
	}
	synced, err := syncDB(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	// The last write is staged and not uploaded: the store is down as the
	// database closes.
	end := synced.TXID
	run(t, db, "INSERT INTO t VALUES (2)")
	want2 := dump(t, name)
	was := closeTime
	closeTime = time.Second
	defer func() { closeTime = was }()
	cnt.down.Store(1)
	var ce *CloseError
	if err := db.Close(); !errors.As(err, &ce) {
		t.Fatalf("Close with the store down: %v", err)
	}
	cnt.down.Store(0)
	rm, err = RemoveLocal(ctx, name, cfg.store())
	if err != nil || rm.MovedTo == "" || rm.UnsentFrom != end+1 || rm.UnsentTo != end+1 {
		t.Fatalf("RemoveLocal of a write the replica lacks: %+v %v, want TXID %d unsent", rm, err, end+1)
	}
	if got := dump(t, filepath.Join(rm.MovedTo, "app.db")); got != want2 {
		t.Fatalf("moved aside\n%s\nwant\n%s", got, want2)
	}
	if _, got := rebuild(t, cfg); got != end {
		t.Fatalf("the replica ends at %d after RemoveLocal, before at %d", got, end)
	}
}

// RemoveLocal moves the files aside, as they are, when the store cannot be
// reached or the replica does not hold the database.
func TestRemoveLocalMovesAside(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name, "INSERT INTO t VALUES (7)")
	want := dump(t, name)
	down := Store{URL: "s3://bucket/app.db?endpoint=http://127.0.0.1:1&region=us-east-1"}
	tctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	movedTo, err := removeLocal(tctx, name, down)
	if err != nil || movedTo == "" {
		t.Fatalf("RemoveLocal with the store down: %q %v", movedTo, err)
	}
	if got := dump(t, filepath.Join(movedTo, "app.db")); got != want {
		t.Fatalf("moved aside\n%s\nwant\n%s", got, want)
	}
	// The replica holds another database.
	history0(t, cfg)
	setUp(t, name, "INSERT INTO t VALUES (8)")
	movedTo, err = removeLocal(ctx, name, cfg.store())
	if err != nil || movedTo == "" {
		t.Fatalf("RemoveLocal of a database the replica does not hold: %q %v", movedTo, err)
	}
	if _, err := os.Stat(name); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("%s is still there: %v", name, err)
	}
}

// RemoveLocal refuses a database that a process has open, or replicates,
// and touches nothing.
func TestRemoveLocalRefusesOpen(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	raw, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.Exec("SELECT 1 FROM sqlite_schema"); err != nil {
		t.Fatal(err)
	}
	if _, err := RemoveLocal(ctx, name, cfg.store()); err == nil {
		t.Fatal("RemoveLocal of a database open in another process")
	}
	raw.Close()
	db := openApp(t, name)
	startOn(t, db, cfg)
	if _, err := RemoveLocal(ctx, name, cfg.store()); err == nil {
		t.Fatal("RemoveLocal of a database replicated")
	}
	if _, err := os.Stat(name); err != nil {
		t.Fatal(err)
	}
}

// A database that holds what another writer put there, on the disk that
// wrote the replica, with no staged file: nothing proves it goes on from
// the end, and it follows the replica as a full copy.
func TestStartOtherDataFullCopy(t *testing.T) {
	cfg := testConfig(t)
	history0(t, cfg)
	h := head(t, cfg)
	ctx := context.Background()
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name, "INSERT INTO t VALUES (42)")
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
	// The disk that wrote the replica: its state file names the head.
	c, path, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	raw, _, err := c.GetObject(ctx, path+"/head", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	st := headcas.State{Lineage: h.Writer.Lineage, URL: cfg.URL, Replica: h.Replica, Epoch: h.Epoch, End: h.End.TXID,
		Base: &headcas.Base{Version: h.Version, SHA256: sha256.Sum256(raw), Owned: true}}
	if err := headcas.SaveState(headState(real), st); err != nil {
		t.Fatal(err)
	}
	r, err := start(ctx, db, cfg.store(), cfg.options())
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if n := r.c.FullCopies(); n != 1 {
		t.Fatalf("%d full copies, want 1", n)
	}
	var x int
	if err := db.QueryRow("SELECT x FROM t").Scan(&x); err != nil || x != 42 {
		t.Fatalf("the database: %d %v", x, err)
	}
	syncNow(t, &testReplica{r, db})
	if txid := sameAs(t, cfg, name); txid != h.End.TXID+1 {
		t.Fatalf("the replica ends at TXID %d, want the full copy at %d", txid, h.End.TXID+1)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

// A database file with another name (a hard link) is refused: SQLite keeps
// a WAL and a lock of the staging for each name, so a process that opens
// it by the other name would replicate it too.
func TestStartRefusesHardLink(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	if err := os.Link(name, name+"-alias"); err != nil {
		t.Skip(err)
	}
	db := openApp(t, name)
	err := Start(context.Background(), db, cfg.store(), cfg.options()...)
	if err == nil || !strings.Contains(err.Error(), "2 names") {
		t.Fatalf("Start of a file with two names: %v", err)
	}
}

// A database whose tables were all dropped, and then vacuumed down to one
// page, holds nothing, but it is not new: its schema changed. Dropped by
// another program while the database was not replicated, Start never
// restores the replica over the drop: it goes on from it with a full copy.
func TestStartAfterDropAll(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	replicated(t, name, cfg, "INSERT INTO t VALUES (42)")
	// Committed after the last step of the replicator, as when it was
	// killed right after the drop.
	outside(t, name, "DROP TABLE t", "VACUUM")
	db := openApp(t, name)
	r := startOn(t, db, cfg)
	var n int
	if err := db.QueryRow("SELECT count(*) FROM sqlite_schema").Scan(&n); err != nil || n != 0 {
		t.Fatalf("%d objects in the schema after Start (%v): the replica was restored over the drop", n, err)
	}
	if s := r.Status(); s.Restores != 0 || s.FullCopies != 1 {
		t.Fatalf("Start after the drop: %d restores, %d full copies, want none and one", s.Restores, s.FullCopies)
	}
}

// A new database, as sqlite.Open makes it with the PRAGMAs a DSN may set as
// each connection opens, has a schema cookie of 0: Start takes it for
// empty and restores the replica into it.
func TestNewDatabaseCookie(t *testing.T) {
	for _, dsn := range []string{"", "?_pragma=user_version(3)&_pragma=application_id(7)", "?_pragma=page_size(8192)&_pragma=auto_vacuum(incremental)", "?_pragma=journal_mode(wal)&_pragma=synchronous(full)"} {
		name := filepath.Join(t.TempDir(), "app.db")
		db, err := sqlite.Open(name + dsn)
		if err != nil {
			t.Fatal(err)
		}
		var v int
		if err := db.QueryRow("PRAGMA schema_version").Scan(&v); err != nil || v != 0 {
			t.Fatalf("%q: schema_version %d %v", dsn, v, err)
		}
		run(t, db, "CREATE TABLE x(y)", "DROP TABLE x", "VACUUM")
		if err := db.QueryRow("PRAGMA schema_version").Scan(&v); err != nil || v == 0 {
			t.Fatalf("%q: schema_version %d after a drop and a vacuum, %v", dsn, v, err)
		}
		db.Close()
	}
}

// schemaOptions are a collation and a function that the indexes of
// schemaQueries need, and the tokenizer of its search table.
var schemaOptions = []sqlite.Option{
	sqlite.WithTokenizer("words", func([]string) (sqlite.Tokenizer, error) { return words{}, nil }),
	sqlite.WithCollation("rev", func(a, b string) int { return strings.Compare(b, a) }),
	sqlite.WithFunction("up", 1, func(args []driver.Value) (driver.Value, error) {
		return strings.ToUpper(fmt.Sprint(args[0])), nil
	}, sqlite.Deterministic),
}

// words cuts a text at its spaces.
type words struct{}

func (words) Tokenize(text string, why sqlite.TokenizeFlag, add func(token string, start, end int, colocated bool) error) error {
	for i := 0; i < len(text); {
		if text[i] == ' ' {
			i++
			continue
		}
		j := i
		for j < len(text) && text[j] != ' ' {
			j++
		}
		if err := add("", i, j, false); err != nil {
			return err
		}
		i = j
	}
	return nil
}

var schemaQueries = []string{
	"CREATE VIRTUAL TABLE ft USING fts5(b, tokenize='words')",
	"INSERT INTO ft VALUES ('one two'), ('two three')",
	"CREATE TABLE t(x)",
	"CREATE INDEX t_rev ON t(x COLLATE rev)",
	"CREATE INDEX t_up ON t(up(x))",
	"INSERT INTO t VALUES ('a'), ('b'), ('c')",
}

// checkSchema checks that the database name, opened with schemaOptions,
// passes integrity_check and holds what schemaQueries wrote.
func checkSchema(t *testing.T, db *sql.DB) {
	t.Helper()
	var ok, xs string
	if err := db.QueryRow("PRAGMA integrity_check").Scan(&ok); err != nil || ok != "ok" {
		t.Fatalf("integrity_check %q %v", ok, err)
	}
	if err := db.QueryRow("SELECT group_concat(x, '') FROM (SELECT x FROM t ORDER BY x COLLATE rev)").Scan(&xs); err != nil || xs != "cba" {
		t.Fatalf("rows %q %v", xs, err)
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM ft('two')").Scan(&n); err != nil || n != 2 {
		t.Fatalf("%d rows of the search table, %v", n, err)
	}
}

// A schema whose indexes need a collation and a function of the program
// restores: Start checks it with those of the database it was given,
// RestoreFile and Verify with those of DriverOptions.
func TestRestoreSchemaOfProgram(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	name0 := filepath.Join(t.TempDir(), "app.db")
	db0, err := sqlite.Open(name0, schemaOptions...)
	if err != nil {
		t.Fatal(err)
	}
	r0 := startOn(t, db0, cfg)
	run(t, db0, schemaQueries...)
	syncNow(t, &testReplica{r0, db0})
	end := r0.countedEnd()
	db0.Close()

	t.Setenv("TMPDIR", t.TempDir())
	if p, err := Verify(ctx, cfg.store(), DriverOptions(schemaOptions...)); err != nil || p.TXID != uint64(end) {
		t.Fatalf("Verify: %+v %v", p, err)
	}
	out := filepath.Join(t.TempDir(), "copy.db")
	if p, err := RestoreFile(ctx, out, cfg.store(), DriverOptions(schemaOptions...)); err != nil || p.TXID != uint64(end) {
		t.Fatalf("RestoreFile: %+v %v", p, err)
	}
	copied, err := sqlite.Open(out, schemaOptions...)
	if err != nil {
		t.Fatal(err)
	}
	checkSchema(t, copied)
	copied.Close()

	// Without them, the check cannot run, and the error says what to give.
	none := filepath.Join(t.TempDir(), "none.db")
	if _, err := RestoreFile(ctx, none, cfg.store()); err == nil || !strings.Contains(err.Error(), "DriverOptions") {
		t.Fatalf("RestoreFile without the collation: %v", err)
	}
	if entries, _ := os.ReadDir(filepath.Dir(none)); len(entries) != 0 {
		t.Fatalf("left beside the database: %v", entries)
	}
	if rm, err := RemoveLocal(ctx, name0, cfg.store(), DriverOptions(schemaOptions...)); err != nil || rm.MovedTo != "" {
		t.Fatalf("RemoveLocal: %+v, %v", rm, err)
	}

	cfg = cfg.with(RestoreIfEmpty()) // a new machine, which takes the replica over
	name := filepath.Join(t.TempDir(), "app.db")
	db, err := sqlite.Open(name, schemaOptions...)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	r := startOn(t, db, cfg)
	checkSchema(t, db)
	run(t, db, "INSERT INTO t VALUES ('d')")
	syncNow(t, &testReplica{r, db})
	if _, err := Verify(ctx, cfg.store(), DriverOptions(schemaOptions...)); err != nil {
		t.Fatalf("Verify after the restore: %v", err)
	}
}

// The replica of a database never written to restores: RestoreFile, Verify
// and Start on a new machine. It holds page 1, which WAL mode wrote: a
// restore never makes a file of no page.
func TestRestoreNeverWritten(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	name0 := filepath.Join(t.TempDir(), "app.db")
	db0 := openApp(t, name0)
	startOn(t, db0, cfg)
	p0, err := syncDB(ctx, db0)
	if err != nil || p0.TXID != 1 {
		t.Fatalf("Sync: %+v %v", p0, err)
	}
	if n := onePage(t, cfg, 1); n != 1 {
		t.Fatalf("the replica of a database never written to holds %d pages, want 1", n)
	}
	db0.Close()

	t.Setenv("TMPDIR", t.TempDir())
	if p, err := Verify(ctx, cfg.store()); err != nil || p.TXID != 1 {
		t.Fatalf("Verify: %+v %v", p, err)
	}
	out := filepath.Join(t.TempDir(), "copy.db")
	if p, err := RestoreFile(ctx, out, cfg.store()); err != nil || p.TXID != 1 {
		t.Fatalf("RestoreFile: %+v %v", p, err)
	}
	copied := openApp(t, out)
	var n int
	if err := copied.QueryRow("SELECT count(*) FROM sqlite_schema").Scan(&n); err != nil || n != 0 {
		t.Fatalf("the copy: %d objects %v", n, err)
	}

	name := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, name)
	r := startOn(t, db, cfg, RestoreIfEmpty())
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	syncNow(t, &testReplica{r, db})
	sameAs(t, cfg, name)
}

// A restore into an empty database at Start that finds an object of the
// version it restores gone has been taken over (the other writer deleted
// it): Start fails with ErrTakenOver, and writes to the database stop in
// this process, as when a takeover is found while replicating.
func TestStartFillTakenOver(t *testing.T) {
	cfg := testConfig(t)
	if cfg.mem == nil {
		t.Skip("fails requests of the store in memory")
	}
	ctx := context.Background()
	a := newReplica(t, filepath.Join(t.TempDir(), "a.db"), cfg)
	run(t, a.db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	syncNow(t, a)
	writeHeadNow(t, a)
	cfg.mem.SetFault(func(r s3mem.Request) s3mem.Fault {
		if r.Op == "GET" && strings.Contains(r.Key, "/log/") {
			return s3mem.Fault{Action: s3mem.Fail, Status: 404, Code: "NoSuchKey"}
		}
		return s3mem.Fault{}
	})
	name := filepath.Join(t.TempDir(), "b.db")
	db := openApp(t, name)
	_, err := start(ctx, db, cfg.store(), append(cfg.options(), RestoreIfEmpty()))
	if !errors.Is(err, ErrTakenOver) {
		t.Fatalf("Start: %v, want ErrTakenOver", err)
	}
	cfg.mem.SetFault(nil)
	if _, err := db.Exec("CREATE TABLE local(x)"); !errors.Is(err, ErrStopped) || !errors.Is(err, ErrTakenOver) {
		t.Fatalf("a write after Start found the takeover: %v, want ErrStopped", err)
	}
	if lk, err := capture.TryLockStaging(name); err == nil {
		lk.Unlock()
		t.Fatal("the lock of the staging folder went with the Start that found the takeover")
	}
}

// A staged file whose name an earlier process left unsynced (killed before
// the sync of the staging folder) is decided on by the fill of an empty
// database only once the folder is synced: before, a power loss could take
// a name the start already acted on. The fill uploads none of it: the
// staged file after the end goes aside.
func TestFillAfterKilledBeforeDirSync(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	name := filepath.Join(t.TempDir(), "app.db")
	r := newReplica(t, name, cfg)
	dir := capture.StageDir(realPath(t, name))
	run(t, r.db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	cnt.down.Store(1)
	run(t, r.db, "INSERT INTO t VALUES (2)")
	if err := r.Sync(context.Background()); err == nil {
		t.Fatal("Sync with the store down")
	}
	staged := r.c.Durable()
	if staged <= r.Status().Uploaded {
		t.Fatalf("staged %d, uploaded %d", staged, r.Status().Uploaded)
	}
	r.Close()
	for _, s := range []string{"", "-wal", "-shm"} {
		if err := os.Remove(name + s); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	}

	var mu sync.Mutex
	var seen []string
	file := filepath.Join(dir, capture.FileName(staged, staged))
	capture.SetTrace(func(c capture.Change) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case c.Kind == capture.ChangeDirSync && c.Path == dir:
			seen = append(seen, "sync")
		case c.Kind == capture.ChangeRename && c.Path == file:
			seen = append(seen, "aside")
		}
	})
	t.Cleanup(func() { capture.SetTrace(nil) })
	// A PUT of the staged file goes to a log key: its bytes say which.
	body, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var logs []string
	put := func(key string) {
		if strings.Contains(key, "/log/") {
			mu.Lock()
			logs = append(logs, key)
			mu.Unlock()
		}
	}
	cnt.put.Store(&put)
	t.Cleanup(func() { cnt.put.Store(nil) })
	cnt.down.Store(0)
	s := newReplica(t, name, cfg.with(RestoreIfEmpty()))
	if got := s.Status().Latest.TXID; got >= staged {
		t.Fatalf("the replica ends at %d, the staged file was %d: the fill uploaded it", got, staged)
	}
	c, _, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, k := range logs {
		got, _, err := c.GetObject(context.Background(), k, 64<<20)
		if err != nil {
			t.Fatalf("the log object at %s: %v", k, err)
		}
		if bytes.Equal(got, body) {
			seen = append(seen, "put")
		}
	}
	i := slices.Index(seen, "aside")
	if i < 0 || slices.Contains(seen, "put") {
		t.Fatalf("TXID %d was not moved aside, or was uploaded: %v", staged, seen)
	}
	if !slices.Contains(seen[:i], "sync") {
		t.Fatalf("TXID %d was moved aside before the staging folder was synced: %v", staged, seen)
	}
}

// asOutsideProgram makes the connections of this process, until restore,
// checkpoint the database name as a program outside the driver does while
// no process replicates it, which does not look at the staging folder: its
// lock file goes aside meanwhile, when no process holds it. While one does,
// nothing changes.
func asOutsideProgram(t testing.TB, name string) (restore func()) {
	t.Helper()
	lock := replhook.LockFile(name)
	if _, err := os.Stat(lock); err != nil || replhook.Held(name) {
		return func() {}
	}
	if err := os.Rename(lock, lock+".outside"); err != nil {
		t.Fatal(err)
	}
	return func() {
		if err := os.Rename(lock+".outside", lock); err != nil {
			t.Fatal(err)
		}
	}
}
