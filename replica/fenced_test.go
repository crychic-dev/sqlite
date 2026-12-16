// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/liustack/sqlite"

	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/headcas"
	"github.com/liustack/sqlite/replica/internal/history"
)

// fencedOf is the Fenced of the error err of Start, failing the test when
// err is not a *StartError.
func fencedOf(t *testing.T, err error) Fenced {
	t.Helper()
	var se *StartError
	if !errors.As(err, &se) {
		t.Fatalf("Start: %v (%T), want a *StartError", err, err)
	}
	return se.Fenced
}

// A machine refused with ErrOtherWriter changed no head, unless a write of
// the head an earlier start of it sent may still land: then it says it may
// have, and that the machine before may have stopped.
func TestFencedPreviousAttemptStillPending(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "x.db")
	a := newReplica(t, name, cfg)
	dbA := openDB(t, name)
	run(t, dbA, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	syncNow(t, a)

	other := filepath.Join(t.TempDir(), "x.db")
	_, err := New(context.Background(), other, cfg)
	var ow *OtherWriterError
	if !errors.As(err, &ow) || !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("Start of another machine: %v, want ErrOtherWriter", err)
	}
	if f := fencedOf(t, err); f != HeadNotWritten {
		t.Fatalf("Fenced %v, want %v", f, HeadNotWritten)
	}

	// An earlier takeover of the other machine sent its write of the head,
	// over the head as it is, and saw no answer: the state file holds it.
	// The head it went over is not its own: a start that reads it again
	// with no token is refused.
	c, path, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	raw, _, err := c.GetObject(context.Background(), path+"/head", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	h, err := history.DecodeHead(raw)
	if err != nil {
		t.Fatal(err)
	}
	base := headcas.Base{Version: h.Version, SHA256: sha256.Sum256(raw)}
	h.Version, h.Epoch, h.Prev = h.Version+1, h.Epoch+1, base.SHA256
	h.Runs = append(h.Runs, history.Run{Epoch: h.Epoch})
	attempt, err := history.EncodeHead(h)
	if err != nil {
		t.Fatal(err)
	}
	st, ok, err := headcas.LoadState(headState(other))
	if err != nil || !ok {
		t.Fatalf("state file: %v %v", ok, err)
	}
	st.URL, st.Replica, st.Base, st.Attempts = cfg.store().URL, h.Replica, &base, [][]byte{attempt}
	if err := headcas.SaveState(headState(other), st); err != nil {
		t.Fatal(err)
	}
	// A third machine took the replica over: the write of the other one
	// may have landed before it, and been written over.
	newReplica(t, filepath.Join(t.TempDir(), "x.db"), cfg.with(RestoreIfEmpty()))
	_, err = New(context.Background(), other, cfg)
	if !errors.As(err, &ow) || !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("Start of another machine with a write pending: %v, want ErrOtherWriter", err)
	}
	if f := fencedOf(t, err); f != HeadMaybeWritten {
		t.Fatalf("Fenced %v, want %v", f, HeadMaybeWritten)
	}
}

// The error of a Start says what it did to the head in words: nothing
// more when it changed nothing, and that it may have, and the machine
// before may have stopped, when that is not known.
func TestStartUnknownOutcomeText(t *testing.T) {
	under := errors.New("replica: the store")
	for _, c := range []struct {
		f    Fenced
		want string
	}{
		{HeadNotWritten, "replica: the store"},
		{HeadWritten, "replica: the store (this machine wrote the head of the replica: a machine that wrote it before stops its writes)"},
		{HeadMaybeWritten, "replica: the store (this machine may already have changed the head of the replica, and the machine that wrote it before may have stopped its writes)"},
	} {
		err := &StartError{Fenced: c.f, Err: under}
		if got := err.Error(); got != c.want {
			t.Errorf("%v: %q, want %q", c.f, got, c.want)
		}
		if !errors.Is(err, under) {
			t.Errorf("%v: errors.Is does not find the error under it", c.f)
		}
	}

	// A start refused while a write of an earlier one is pending says so.
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "x.db")
	a := newReplica(t, name, cfg)
	syncNow(t, a)
	other := filepath.Join(t.TempDir(), "x.db")
	if _, err := New(context.Background(), other, cfg); err == nil || strings.Contains(err.Error(), "may") {
		t.Fatalf("Start of another machine: %v, want ErrOtherWriter with nothing written", err)
	}
	st, _, err := headcas.LoadState(headState(other))
	if err != nil {
		t.Fatal(err)
	}
	st.URL, st.Attempts = cfg.store().URL, [][]byte{[]byte("a write of the head")}
	if err := headcas.SaveState(headState(other), st); err != nil {
		t.Fatal(err)
	}
	_, err = New(context.Background(), other, cfg)
	if err == nil || !strings.Contains(err.Error(), "may already have changed the head") {
		t.Fatalf("Start of another machine with a write pending: %v", err)
	}
}

// Every error of Start says Fenced, also one before it reads anything.
func TestStartErrorBeforeHead(t *testing.T) {
	db := openDB(t, filepath.Join(t.TempDir(), "x.db"))
	_, err := start(context.Background(), db, Store{}, nil)
	if f := fencedOf(t, err); f != HeadNotWritten {
		t.Fatalf("Fenced %v, want %v", f, HeadNotWritten)
	}
}

// diskFiles is each file under dir, by its path in dir, with the SHA-256
// of what it holds.
func diskFiles(t *testing.T, dir string) map[string][32]byte {
	t.Helper()
	files := map[string][32]byte{}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		files[rel] = sha256.Sum256(b)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

// A Start that stops leaves the disk as it found it but for the files that
// coordinate the processes and say what the disk knows of the replica (the
// lock, the start and the state of the staging, head.json), and the store
// with no object it did not have (design 6.10). The database, its WAL and
// the staged files are as they were.
func TestFailedStartLeavesOnlyLock(t *testing.T) {
	ctx := context.Background()
	coordination := func(rel string) bool {
		dir, file := filepath.Split(rel)
		if strings.HasSuffix(rel, "-shm") && dir == "" {
			return true // SQLite's index of the WAL, rebuilt by any reader
		}
		return filepath.Base(filepath.Clean(dir)) == "app.db-replica" &&
			slices.Contains([]string{"lock", "start", "state", "state.tmp", "ready", "head.json", "head.json.tmp"}, file)
	}
	check := func(t *testing.T, cfg config, name string, start func() error, want func(error) bool) {
		t.Helper()
		dir := filepath.Dir(name)
		before, store := diskFiles(t, dir), keys(t, cfg)
		err := start()
		if !want(err) {
			t.Fatalf("Start: %v", err)
		}
		after := diskFiles(t, dir)
		for rel, sum := range after {
			if was, ok := before[rel]; (!ok || was != sum) && !coordination(rel) {
				st, _ := os.Stat(filepath.Join(dir, rel))
				t.Errorf("the failed Start wrote %s (%d bytes now, there before %v)", rel, st.Size(), ok)
			}
		}
		for rel := range before {
			if _, ok := after[rel]; !ok && !coordination(rel) {
				t.Errorf("the failed Start removed %s", rel)
			}
		}
		if now := keys(t, cfg); !slices.Equal(now, store) {
			t.Errorf("the failed Start changed the store: %v, before %v", now, store)
		}
	}
	// The replica of machine a, which machine b, with a database of its
	// own, is refused.
	replicaOfA := func(t *testing.T, cfg config) string {
		t.Helper()
		name := filepath.Join(t.TempDir(), "app.db")
		a := newReplica(t, name, cfg)
		run(t, a.db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
		syncNow(t, a)
		if err := a.Close(); err != nil {
			t.Fatal(err)
		}
		return name
	}
	diskOfB := func(t *testing.T) (string, *sql.DB) {
		t.Helper()
		name := filepath.Join(t.TempDir(), "app.db")
		setUp(t, name, "INSERT INTO t VALUES (2)")
		db := openDB(t, name)
		run(t, db, "SELECT count(*) FROM t")
		return name, db
	}

	t.Run("other writer", func(t *testing.T) {
		cfg := testConfig(t)
		replicaOfA(t, cfg)
		name, db := diskOfB(t)
		check(t, cfg, name, func() error {
			_, err := start(ctx, db, cfg.store(), cfg.options())
			return err
		}, func(err error) bool { return errors.Is(err, ErrOtherWriter) })
	})
	t.Run("other writer, RestoreIfEmpty", func(t *testing.T) {
		cfg := testConfig(t)
		replicaOfA(t, cfg)
		name, db := diskOfB(t)
		cfg = cfg.with(RestoreIfEmpty())
		check(t, cfg, name, func() error {
			_, err := start(ctx, db, cfg.store(), cfg.options())
			return err
		}, func(err error) bool { return errors.Is(err, ErrOtherWriter) })
	})
	// The disk of a, whose database was lost: an empty one over the replica
	// a wrote.
	t.Run("needs restore", func(t *testing.T) {
		cfg := testConfig(t)
		name := replicaOfA(t, cfg)
		for _, f := range []string{name, name + "-wal", name + "-shm"} {
			if err := os.Remove(f); err != nil && !errors.Is(err, fs.ErrNotExist) {
				t.Fatal(err)
			}
		}
		db := openDB(t, name)
		// The program read it: SQLite made it, and its WAL.
		run(t, db, "PRAGMA journal_mode=WAL", "SELECT count(*) FROM sqlite_schema")
		check(t, cfg, name, func() error {
			_, err := start(ctx, db, cfg.store(), cfg.options())
			return err
		}, func(err error) bool { return errors.Is(err, ErrNeedsRestore) })
	})
	// b wrote a replica of its own at another path before: its staging
	// folder holds files of it.
	stagedOfB := func(t *testing.T, cfg config) (string, *sql.DB) {
		t.Helper()
		name := filepath.Join(t.TempDir(), "app.db")
		setUp(t, name)
		b := newReplica(t, name, moved(t, cfg, "b"))
		run(t, b.db, "INSERT INTO t VALUES (2)")
		syncNow(t, b)
		run(t, b.db, "INSERT INTO t VALUES (3)")
		if err := b.c.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
		db := openDB(t, name)
		run(t, db, "SELECT count(*) FROM t")
		return name, db
	}
	t.Run("other writer, staged before", func(t *testing.T) {
		cfg := testConfig(t)
		replicaOfA(t, cfg)
		name, db := stagedOfB(t, cfg)
		check(t, cfg, name, func() error {
			_, err := start(ctx, db, cfg.store(), cfg.options())
			return err
		}, func(err error) bool { return errors.Is(err, ErrOtherWriter) })
	})
	t.Run("other writer, staged before, RestoreIfEmpty", func(t *testing.T) {
		cfg := testConfig(t)
		replicaOfA(t, cfg)
		name, db := stagedOfB(t, cfg)
		cfg = cfg.with(RestoreIfEmpty())
		check(t, cfg, name, func() error {
			_, err := start(ctx, db, cfg.store(), cfg.options())
			return err
		}, func(err error) bool { return errors.Is(err, ErrOtherWriter) })
	})
	t.Run("page size", func(t *testing.T) {
		cfg := testConfig(t)
		big := cfg
		big.DSN = "_pragma=page_size(8192)"
		replicaOfA(t, big)
		name := filepath.Join(t.TempDir(), "app.db")
		db, err := sqlite.Open(name)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		// The program read it: SQLite made its WAL, empty.
		var n int
		if err := db.QueryRow("SELECT count(*) FROM sqlite_schema").Scan(&n); err != nil {
			t.Fatal(err)
		}
		cfg = cfg.with(RestoreIfEmpty())
		check(t, cfg, name, func() error {
			_, err := start(ctx, db, cfg.store(), cfg.options())
			return err
		}, func(err error) bool { return err != nil && strings.Contains(err.Error(), "page_size(8192)") })
	})
}

// A Start that took the replica over, whose write of the head landed, and
// that failed after it, fenced the machine before. A Start again reads
// that head as its own, and says so when it fails before it writes one of
// its own (design 6.6, table five, row 1b).
func TestFencedRetryAfterTakeover(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	a := newReplica(t, filepath.Join(t.TempDir(), "x.db"), cfg)
	run(t, a.db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	syncNow(t, a)

	cfgB, cnt := countingStore(t, cfg)
	cfgB = cfgB.with(RestoreIfEmpty())
	name := filepath.Join(t.TempDir(), "x.db")
	// The store goes down once the head one is sent: the start sends its
	// fence as often as any request of a start, and fails.
	down := func(key string) {
		if strings.HasSuffix(key, "/head") {
			cnt.down.Store(1)
		}
	}
	cnt.put.Store(&down)
	_, err := New(ctx, name, cfgB)
	if err == nil {
		t.Fatal("Start of b with the store down after the head: no error")
	}
	if f := fencedOf(t, err); f != HeadWritten {
		t.Fatalf("Start of b: Fenced %v, want %v (%v)", f, HeadWritten, err)
	}
	cnt.put.Store(nil)
	cnt.down.Store(0)

	// Again: the head read is b's, and the store goes down before b writes
	// one.
	cnt.get.Store(&down)
	_, err = New(ctx, name, cfgB)
	if err == nil {
		t.Fatal("Start of b again with the store down after the head: no error")
	}
	if f := fencedOf(t, err); f != HeadWritten {
		t.Fatalf("Start of b again: Fenced %v, want %v (%v)", f, HeadWritten, err)
	}
	cnt.get.Store(nil)
	cnt.down.Store(0)
	// It is so: a stops at its next write.
	run(t, a.db, "INSERT INTO t VALUES (2)")
	if err := a.Sync(ctx); !errors.Is(err, ErrTakenOver) {
		t.Fatalf("Sync of a after b took over: %v, want ErrTakenOver", err)
	}
}

// A Start that waited for another process of the machine to let the lock
// of the staging go, and then took the replica over and failed after its
// write of the head landed, says it wrote the head.
func TestFencedAfterFollow(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	a := newReplica(t, filepath.Join(t.TempDir(), "x.db"), cfg)
	run(t, a.db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	syncNow(t, a)

	cfgB, cnt := countingStore(t, cfg)
	cfgB = cfgB.with(RestoreIfEmpty())
	name := filepath.Join(t.TempDir(), "x.db")
	// Another process holds the lock of the staging as b starts.
	lk, err := capture.TryLockStaging(name)
	if err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(300*time.Millisecond, lk.Unlock)
	down := func(key string) {
		if strings.HasSuffix(key, "/head") {
			cnt.down.Store(1)
		}
	}
	cnt.put.Store(&down)
	_, err = New(ctx, name, cfgB)
	cnt.put.Store(nil)
	cnt.down.Store(0)
	if err == nil {
		t.Fatal("Start of b with the store down after the head: no error")
	}
	if f := fencedOf(t, err); f != HeadWritten {
		t.Fatalf("Start of b: Fenced %v, want %v (%v)", f, HeadWritten, err)
	}
	run(t, a.db, "INSERT INTO t VALUES (2)")
	if err := a.Sync(ctx); !errors.Is(err, ErrTakenOver) {
		t.Fatalf("Sync of a after b took over: %v, want ErrTakenOver", err)
	}
}
