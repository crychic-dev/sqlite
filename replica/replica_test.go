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
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
	"github.com/liustack/sqlite/replica/internal/s3"
)

func TestReplicate(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	db := openDB(t, name)
	run(t, db, "CREATE TABLE t(x)")
	for i := range 20 {
		run(t, db, fmt.Sprintf("INSERT INTO t VALUES (randomblob(%d))", 100+i*50))
	}
	syncNow(t, r)
	txid := sameAs(t, cfg, name)
	if s := r.Status(); s.Uploaded != txid || s.Staged != s.Uploaded || s.Err != nil || s.Epoch != 1 || s.Replica == "" {
		t.Fatalf("status %+v, the replica ends at %d", s, txid)
	}
	// The head takes in the objects counted.
	writeHeadNow(t, r)
	if v := r.Status().Version; v < 2 {
		t.Fatalf("the head is at version %d after a write", v)
	}
	if h := head(t, cfg); h.End.TXID != txid || h.Epoch != 1 {
		t.Fatalf("the head ends at TXID %d in epoch %d, want %d in 1", h.End.TXID, h.Epoch, txid)
	}
	// What was uploaded is no longer staged, but the last file.
	entries, err := os.ReadDir(r.c.Dir())
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != capture.FileName(txid, txid) {
		t.Fatalf("staged: %v", entries)
	}
	// A file uploaded again, as after a PUT that got no answer, is ours.
	f, err := capture.ReadStaged(name, txid)
	if err != nil {
		t.Fatal(err)
	}
	r.busy <- struct{}{}
	_, err = r.putFile(context.Background(), logKey(t, cfg, txid), f)
	<-r.busy
	if err != nil {
		t.Fatalf("a second upload of TXID %d: %v", txid, err)
	}
}

// One process replicates two databases, each to a replica of its own, and
// a connection of one cannot attach (ATTACH) the other.
func TestTwoDatabases(t *testing.T) {
	dir := t.TempDir()
	names := []string{filepath.Join(dir, "a.db"), filepath.Join(dir, "b.db")}
	cfgs := []config{testConfig(t), moved(t, testConfig(t), "b")}
	var rs []*testReplica
	var dbs []*sql.DB
	for i, name := range names {
		rs = append(rs, newReplica(t, name, cfgs[i]))
		dbs = append(dbs, openDB(t, name))
		run(t, dbs[i], fmt.Sprintf("CREATE TABLE t%d(x)", i))
	}
	for i := range 20 {
		run(t, dbs[i%2], fmt.Sprintf("INSERT INTO t%d VALUES (randomblob(%d))", i%2, 100+i*50))
	}
	if _, err := dbs[0].Exec("ATTACH ? AS b", names[1]); err == nil {
		t.Fatal("a connection of a.db attached b.db")
	}
	for i, name := range names {
		syncNow(t, rs[i])
		sameAs(t, cfgs[i], name)
	}
}

// Close uploads what is left, and a restart goes on from it in a new
// epoch, with no full copy.
func TestResume(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	db := openDB(t, name)
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	db.Close()
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	end := sameAs(t, cfg, name)

	r = newReplica(t, name, cfg)
	db = openDB(t, name)
	run(t, db, "INSERT INTO t VALUES (2)")
	syncNow(t, r)
	sameAs(t, cfg, name)
	if n := r.c.FullCopies(); n != 0 {
		t.Fatalf("%d full copies", n)
	}
	h := head(t, cfg)
	if h.Epoch != 2 {
		t.Fatalf("epoch %d after a restart, want 2", h.Epoch)
	}
	// The restart is marked where it began, and the state there restores.
	if !slices.ContainsFunc(h.Marks, func(m history.Mark) bool { return m.TXID == end && m.Start.To == 2 }) {
		t.Fatalf("no start mark at TXID %d: %+v", end, h.Marks)
	}
	if _, txid := restoreTo(t, cfg, restoreAt{TXID: end}); txid != end {
		t.Fatalf("restored TXID %d, want %d", txid, end)
	}
}

// A log that does not follow the head stops Start: the replica is broken,
// and Start writes nothing.
func TestStartBrokenLog(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	c, path, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	h := head(t, cfg)
	l := history.Layout{Path: path, Replica: h.Replica}
	b := []byte("not a log object")
	sum := sha256.Sum256(b)
	opt := s3.PutOptions{Metadata: map[string]string{metaSHA256: hex.EncodeToString(sum[:])}}
	if _, err := c.PutObject(context.Background(), l.Log(h.End.Seq+1), bytes.NewReader(b), int64(len(b)), opt); err != nil {
		t.Fatal(err)
	}
	before := keys(t, cfg)
	_, err = New(context.Background(), name, cfg)
	if err == nil || !strings.Contains(err.Error(), "broken") || !strings.Contains(err.Error(), cfg.URL) {
		t.Fatalf("Start: %v", err)
	}
	if after := keys(t, cfg); !slices.Equal(after, before) {
		t.Fatalf("Start wrote: %v, then %v", before, after)
	}
}

// A machine made from an image of the disk, after the original wrote to
// the replica again, is refused with ErrOtherWriter and writes nothing.
// Restore on it without TakeOver is refused the same way: the replica holds
// uploads its disk does not have.
func TestDiskImage(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	db := openDB(t, name)
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES ('both')")
	db.Close()
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	image := copyDB(t, name)

	a := newReplica(t, name, cfg)
	dbA := openDB(t, name)
	run(t, dbA, "INSERT INTO t VALUES ('a')")
	syncNow(t, a)
	before := keys(t, cfg)

	_, err := New(context.Background(), image, cfg)
	var ow *OtherWriterError
	if !errors.As(err, &ow) || ow.End.TXID != a.Status().Uploaded || ow.Fork == nil {
		t.Fatalf("Start of the image: %v, want ErrOtherWriter with a fork", err)
	}
	if got := keys(t, cfg); !slices.Equal(got, before) {
		t.Fatalf("the image wrote to the store: %v, before %v", got, before)
	}
	for _, s := range []string{"", "-wal", "-shm"} {
		if err := os.Rename(image+s, image+".aside"+s); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	}
	if _, err := Restore(context.Background(), image, cfg.store()); !errors.As(err, &ow) {
		t.Fatalf("Restore on the image: %v, want ErrOtherWriter", err)
	}
	if got := keys(t, cfg); !slices.Equal(got, before) {
		t.Fatalf("Restore on the image wrote to the store: %v, before %v", got, before)
	}
	if _, err := os.Lstat(image); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Restore on the image put a database in place: %v", err)
	}
	// The original goes on.
	run(t, dbA, "INSERT INTO t VALUES ('a2')")
	syncNow(t, a)
	sameAs(t, cfg, name)
}

// A machine made from an image of an idle disk is taken for the original:
// it takes the replica over, and the original stops at its next write to
// the replica, with the fork point. Its writes to the database fail from
// then on, its reads go on.
func TestDiskImageIdle(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "x.db")
	var events []Event
	var mu sync.Mutex
	a := newReplica(t, name, cfg.with(OnEvent(func(e Event) {
		mu.Lock()
		events = append(events, e)
		mu.Unlock()
	})))
	dbA := openDB(t, name)
	run(t, dbA, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	syncNow(t, a)
	fork := a.Status().Uploaded
	// The image, of the database closed and its staging folder.
	a.c.Sync(context.Background())
	image := filepath.Join(t.TempDir(), "image.db")
	copyDir(t, image+"-replica", name+"-replica")
	if err := os.WriteFile(image, readDB(t, dbA, name), 0o644); err != nil {
		t.Fatal(err)
	}
	b := newReplica(t, image, cfg)
	dbB := openDB(t, image)
	run(t, dbB, "INSERT INTO t VALUES (2)")
	syncNow(t, b)

	run(t, dbA, "INSERT INTO t VALUES (3)")
	err := a.Sync(context.Background())
	var to *TakenOverError
	if !errors.Is(err, ErrStopped) || !errors.As(err, &to) || to.Fork.TXID != fork || to.Fork.LowerBound {
		t.Fatalf("Sync of the original: %v, want ErrStopped and ErrTakenOver at TXID %d", err, fork)
	}
	if _, err := dbA.Exec("INSERT INTO t VALUES (4)"); !errors.Is(err, ErrStopped) || !errors.Is(err, ErrTakenOver) {
		t.Fatalf("a write after the takeover: %v, want ErrStopped", err)
	}
	var n int
	if err := dbA.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil || n != 2 {
		t.Fatalf("a read after the takeover: %d rows, %v", n, err)
	}
	if s := a.Status(); s.Phase != PhaseStopped || s.Fork == nil || s.Fork.TXID != fork {
		t.Fatalf("status %+v", s)
	}
	sameAs(t, cfg, image)
	if err := a.Close(); !errors.Is(err, ErrTakenOver) {
		t.Fatalf("Close: %v, want ErrTakenOver", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.ContainsFunc(events, func(e Event) bool { return e.Kind == EventTakenOver && errors.Is(e.Err, ErrTakenOver) }) {
		t.Fatalf("events %v, want EventTakenOver", events)
	}
}

// A machine made from an image of the disk taken as the original was
// writing a version of the head, which then landed, is taken for the
// original as well: the head is byte for byte the write its state file
// recorded. It takes the replica over with no person, and the original
// stops at its next write, as for an image of an idle disk (item 37: the
// exception the docs state, nothing tells the two disks apart).
func TestDiskImageAttemptLandsAfter(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	name := filepath.Join(t.TempDir(), "x.db")
	a := newReplica(t, name, cfg)
	dbA := openDB(t, name)
	run(t, dbA, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	syncNow(t, a)

	image := filepath.Join(t.TempDir(), "image.db")
	var once sync.Once
	took := false
	cnt.put.Store(new(func(key string) {
		if key == "head" || strings.HasSuffix(key, "/head") {
			once.Do(func() {
				// The head write is recorded in the state file and on its
				// way: the image is taken now.
				copyDir(t, image+"-replica", name+"-replica")
				if err := os.WriteFile(image, readDB(t, dbA, name), 0o644); err != nil {
					t.Error(err)
				}
				took = true
			})
		}
	}))
	run(t, dbA, "INSERT INTO t VALUES (2)")
	syncNow(t, a)
	writeHeadNow(t, a)
	cnt.put.Store(nil)
	if !took {
		t.Fatal("no write of the head after the image was armed")
	}
	fork := a.Status().Uploaded

	b := newReplica(t, image, cfg)
	if s := b.Status(); s.Epoch <= a.Status().Epoch {
		t.Fatalf("the image did not take the replica over: epoch %d, the original %d", s.Epoch, a.Status().Epoch)
	}
	run(t, dbA, "INSERT INTO t VALUES (3)")
	var to *TakenOverError
	if err := a.Sync(context.Background()); !errors.As(err, &to) || to.Fork.TXID != fork {
		t.Fatalf("Sync of the original: %v, want ErrTakenOver at TXID %d", err, fork)
	}
	sameAs(t, cfg, image)
}

// readDB is the database name, which db has open, as one file: its WAL
// checkpointed into it.
func readDB(t *testing.T, db *sql.DB, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	// The frames of the WAL, as a copy of the disk has them.
	if w, err := os.ReadFile(name + "-wal"); err == nil && len(w) > 0 {
		dir := t.TempDir()
		tmp := filepath.Join(dir, "x.db")
		if err := os.WriteFile(tmp, b, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(tmp+"-wal", w, 0o644); err != nil {
			t.Fatal(err)
		}
		c, err := sql.Open("sqlite", tmp)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Exec("PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
			t.Fatal(err)
		}
		c.Close()
		if b, err = os.ReadFile(tmp); err != nil {
			t.Fatal(err)
		}
	}
	return b
}

// Another machine with an empty database is refused, and writes nothing.
// Restore with TakeOver takes the replica over as it is when it runs, after
// the head moved on, and puts the latest state in place. Start goes on
// from it, and the machine it took over stops.
func TestTakeOver(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "x.db")
	a := newReplica(t, name, cfg)
	dbA := openDB(t, name)
	run(t, dbA, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	syncNow(t, a)

	other := filepath.Join(t.TempDir(), "x.db")
	before := keys(t, cfg)
	_, err := New(context.Background(), other, cfg)
	var ow *OtherWriterError
	if !errors.As(err, &ow) || ow.Fork != nil {
		t.Fatalf("Start of another machine: %v, want ErrOtherWriter with no fork", err)
	}
	if got := keys(t, cfg); !slices.Equal(got, before) {
		t.Fatalf("the other machine wrote to the store: %v", got)
	}
	// The head moves on: Restore with TakeOver takes the one it reads.
	run(t, dbA, "INSERT INTO t VALUES (2)")
	syncNow(t, a)
	// The state file this disk keeps learns the end with a write of the
	// head: the fork a restart reads from it.
	writeHeadNow(t, a)
	for _, s := range []string{"", "-wal", "-shm"} {
		if err := os.Remove(other + s); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	}
	if _, err := Restore(context.Background(), other, cfg.store()); !errors.As(err, &ow) {
		t.Fatalf("Restore without TakeOver: %v, want ErrOtherWriter", err)
	}
	p, err := Restore(context.Background(), other, cfg.store(), TakeOver())
	if err != nil || p.TXID != a.Status().Uploaded {
		t.Fatalf("Restore with TakeOver: %+v %v, want TXID %d", p, err, a.Status().Uploaded)
	}
	b := newReplica(t, other, cfg)
	if s := b.Status(); s.Restores != 0 || s.FullCopies != 0 {
		t.Fatalf("status %+v, want neither a restore nor a full copy: Start goes on from what Restore put in place", s)
	}
	dbB := openDB(t, other)
	var n int
	if err := dbB.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil || n != 2 {
		t.Fatalf("restored %d rows, %v", n, err)
	}
	run(t, dbB, "INSERT INTO t VALUES (3)")
	syncNow(t, b)
	run(t, dbA, "INSERT INTO t VALUES (4)")
	if err := a.Sync(context.Background()); !errors.Is(err, ErrTakenOver) {
		t.Fatalf("Sync of the machine taken over: %v", err)
	}
	if _, err := dbA.Exec("INSERT INTO t VALUES (5)"); !errors.Is(err, ErrStopped) || !errors.Is(err, ErrTakenOver) {
		t.Fatalf("a write to the machine taken over: %v, want ErrStopped", err)
	}
	var rows int
	if err := dbA.QueryRow("SELECT count(*) FROM t").Scan(&rows); err != nil || rows != 3 {
		t.Fatalf("a read of the machine taken over: %d rows, %v", rows, err)
	}
	sameAs(t, cfg, other)
	fork := a.Status().Uploaded
	if err := a.Close(); !errors.Is(err, ErrTakenOver) {
		t.Fatalf("Close of the machine taken over: %v", err)
	}
	// Restarted, the machine taken over is refused, with its fork point.
	// Its writes stay stopped in this process: the restart is of a copy of
	// its files, as a new process finds them.
	again := filepath.Join(t.TempDir(), "again")
	copyDir(t, again, filepath.Dir(name))
	_, err = New(context.Background(), filepath.Join(again, "x.db"), cfg)
	if !errors.As(err, &ow) || ow.Fork == nil || ow.Fork.TXID != fork {
		t.Fatalf("restart of the machine taken over: %v, want ErrOtherWriter with the fork", err)
	}
}

// RestoreIfEmpty takes the replica over into an empty database, and
// changes nothing for one that holds data.
func TestRestoreIfEmptyTakesOver(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "x.db")
	a := newReplica(t, name, cfg)
	dbA := openDB(t, name)
	run(t, dbA, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	syncNow(t, a)
	a.Close()

	full := filepath.Join(t.TempDir(), "x.db")
	setUp(t, full, "INSERT INTO t VALUES ('mine')")
	if _, err := New(context.Background(), full, cfg.with(RestoreIfEmpty())); !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("RestoreIfEmpty with data: %v, want ErrOtherWriter", err)
	}
	other := filepath.Join(t.TempDir(), "x.db")
	b := newReplica(t, other, cfg.with(RestoreIfEmpty()))
	syncNow(t, b)
	sameAs(t, cfg, other)
	if _, err := New(context.Background(), name, cfg); !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("the machine taken over: %v, want ErrOtherWriter", err)
	}
}

// A database replaced while replication was off is the truth: it follows
// the replica as a full copy after its end, with EventFullCopy saying why,
// and the states of the replica before stay.
func TestDiverged(t *testing.T) {
	cfg := testConfig(t)
	dir := t.TempDir()
	name := filepath.Join(dir, "a.db")
	r := newReplica(t, name, cfg)
	db := openDB(t, name)
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES ('a')")
	syncNow(t, r)
	end := r.Status().Uploaded
	want := dump(t, name)
	db.Close()
	r.Close()

	other := filepath.Join(dir, "b.db")
	setUp(t, other, "INSERT INTO t VALUES ('b')")
	for _, f := range []string{"", "-wal", "-shm"} {
		os.Remove(name + f)
	}
	if err := os.Rename(other, name); err != nil {
		t.Fatal(err)
	}
	var got events
	r = newReplica(t, name, cfg.with(OnEvent(got.add)))
	if full := got.wait(t, EventFullCopy); full.Err == nil || full.Point.TXID != end+1 {
		t.Fatalf("the event of the full copy: %+v, want one at TXID %d with why", full, end+1)
	}
	syncNow(t, r)
	if txid := sameAs(t, cfg, name); txid != end+1 {
		t.Fatalf("the replica ends at TXID %d, want %d", txid, end+1)
	}
	if out, _ := restoreTo(t, cfg, restoreAt{TXID: end}); dump(t, out) != want {
		t.Fatal("the end before the full copy does not restore")
	}
	// The TXIDs go on with no gap.
	run(t, openDB(t, name), "INSERT INTO t VALUES ('c')")
	syncNow(t, r)
	sameAs(t, cfg, name)
}

// A machine that wrote a replica and starts with an empty path makes a
// new replica of its database, and says so with EventNewReplica.
func TestNewReplica(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	db := openDB(t, name)
	for i := range 3 {
		run(t, db, fmt.Sprintf("CREATE TABLE t%d(x)", i))
		syncNow(t, r)
	}
	end := r.Status().Uploaded
	old := r.Status().Replica
	db.Close()
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	to := moved(t, cfg, "new")
	events := make(chan Event, 16)
	r = newReplica(t, name, to.with(OnEvent(func(e Event) { events <- e })))
	syncNow(t, r)
	if txid := sameAs(t, to, name); txid != 1 {
		t.Fatalf("the new replica ends at TXID %d, want 1", txid)
	}
	r.Close()
	for e := range events {
		if e.Kind != EventNewReplica {
			continue
		}
		if e.OldURL != cfg.URL || e.OldReplica != old || e.OldEnd == 0 || e.OldEnd > end || e.Replica == "" || e.Replica == old {
			t.Fatalf("event %+v", e)
		}
		return
	}
}

// Without Sync, commits reach the replica in the background.
func TestBackground(t *testing.T) {
	cfg := testConfig(t)
	cfg.SyncInterval = 10 * time.Millisecond
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	db := openDB(t, name)
	run(t, db, "CREATE TABLE t(x)")
	for i := range 10 {
		run(t, db, fmt.Sprintf("INSERT INTO t VALUES (%d)", i))
		time.Sleep(5 * time.Millisecond)
	}
	want := dump(t, name)
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if s := r.Status(); s.Uploaded == s.Staged {
			if out, _ := rebuild(t, cfg); dump(t, out) == want {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the replica did not catch up: status %+v", r.Status())
		}
	}
}

// sameFile checks that the files a and b hold the same bytes. It is called
// before either is opened.
func sameFile(t *testing.T, a, b string) {
	t.Helper()
	ab, err := os.ReadFile(a)
	if err != nil {
		t.Fatal(err)
	}
	bb, err := os.ReadFile(b)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(ab, bb) {
		t.Fatalf("%s (%d bytes) and %s (%d bytes) differ", a, len(ab), b, len(bb))
	}
}

// A store that refuses every write once started: the error of the uploads
// is in the status, and Close does not wait on it.
func TestStatusErr(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	name := filepath.Join(t.TempDir(), "x.db")
	r, err := New(context.Background(), name, cfg)
	if err != nil {
		t.Fatal(err)
	}
	cnt.down.Store(1)
	db := openDB(t, name)
	run(t, db, "CREATE TABLE t(x)")
	if err := r.Sync(context.Background()); err == nil {
		t.Fatal("Sync to a store that refuses writes: no error")
	}
	s := r.Status()
	if s.Err == nil || s.Uploaded != 1 || s.Staged != 2 || s.Phase != PhaseReplicating {
		t.Fatalf("status %+v", s)
	}
	start := time.Now()
	if err := r.Close(); err == nil {
		t.Fatal("Close with nothing uploaded: no error")
	}
	if d := time.Since(start); d > closeTime+5*time.Second {
		t.Fatalf("Close took %v", d)
	}
}

// No secret and no session token in what a program sees: the errors of
// Start, RestoreFile and Verify, and the Config printed, against a store
// that puts the request's headers in its errors.
func TestNoSecrets(t *testing.T) {
	const secret, token = "secret-0123456789", "token-0123456789"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		io.Copy(io.Discard, req.Body)
		w.WriteHeader(http.StatusForbidden)
		fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>InvalidToken</Code><Message>%s %s</Message></Error>`,
			req.Header.Get("X-Amz-Security-Token"), req.Header.Get("Authorization"))
	}))
	defer srv.Close()
	var seen lockedBuilder
	cfg := config{
		URL:          "s3://bucket/app.db?endpoint=" + url.QueryEscape(srv.URL),
		Credentials:  StaticCredentials(Credentials{AccessKeyID: "key", SecretAccessKey: secret, SessionToken: token}),
		AllowHTTP:    true,
		SyncInterval: 10 * time.Millisecond,
		OnError:      func(err error) { fmt.Fprintln(&seen, err) },
	}
	fmt.Fprintf(&seen, "%v %+v %#v\n", cfg, cfg, cfg)
	name := filepath.Join(t.TempDir(), "x.db")
	if _, err := New(context.Background(), name, cfg); err == nil {
		t.Fatal("New against a store that refuses all: no error")
	} else {
		fmt.Fprintln(&seen, err)
	}
	_, err := restoreOut(context.Background(), filepath.Join(t.TempDir(), "out.db"), cfg, restoreAt{})
	fmt.Fprintln(&seen, err)
	_, err = Verify(context.Background(), cfg.store())
	fmt.Fprintln(&seen, err)
	out := seen.String()
	if !strings.Contains(out, "InvalidToken") {
		t.Fatalf("no error of the store seen:\n%s", out)
	}
	for _, s := range []string{secret, token} {
		if strings.Contains(out, s) {
			t.Fatalf("%q is in what the program sees:\n%s", s, out)
		}
	}
}

// Close uploads what it staged before another process can stage the
// database: the staging folder stays locked until then.
func TestCloseHoldsStaging(t *testing.T) {
	base := testConfig(t)
	cfg, cnt := countingStore(t, base)
	cfg.manual = true // the PUTs watched are the ones of Close
	var put func(string)
	// Close uploads what is staged before it closes the capturer: that
	// upload fails, and the PUTs watched come after the capturer closed,
	// when another Start of the file in this process takes the lock.
	cfg = cfg.with(func(o *options) {
		o.closeHook = func() {
			cnt.down.Store(0)
			cnt.put.Store(&put)
		}
	})
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	if err := r.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	db := openDB(t, name)
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	db.Close()

	var newErr error
	tried := false
	put = func(string) {
		if tried {
			return
		}
		tried = true
		var s *testReplica
		// It waits for the lock, which Close holds while it uploads.
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		if s, newErr = New(ctx, name, base); newErr == nil {
			s.Close()
		}
	}
	cnt.down.Store(1)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	cnt.put.Store(nil)
	if !tried {
		t.Fatal("Close uploaded nothing")
	}
	if !errors.Is(newErr, context.DeadlineExceeded) {
		t.Fatalf("New while Close uploads: %v, want the staging folder locked", newErr)
	}
	r = newReplica(t, name, cfg)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	sameAs(t, cfg, name)
}

// Close ends a Sync whose upload hangs before it lets another process stage
// the database: once Close returns, nothing of the replicator uploads.
func TestCloseEndsSync(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	cfg.manual = true // the PUT held is the one of the Sync
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	db := openDB(t, name)
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")

	held := make(chan struct{})
	free := make(chan struct{})
	defer close(free)
	var once sync.Once
	put := func(string) {
		once.Do(func() {
			close(held)
			<-free
		})
	}
	cnt.put.Store(&put)
	synced := make(chan error, 1)
	go func() { synced <- r.Sync(context.Background()) }()
	<-held

	closed := make(chan error, 1)
	go func() { closed <- r.Close() }()
	select {
	case <-closed:
	case <-time.After(closeTime + 5*time.Second):
		t.Fatal("Close did not return")
	}
	select {
	case err := <-synced:
		if err == nil {
			t.Fatal("the Sync Close ended did not fail")
		}
	default:
		t.Fatal("Close returned while a Sync still uploads")
	}
	if err := r.Sync(context.Background()); err == nil {
		t.Fatal("Sync after Close")
	}
}

// The head lost while the machine writes: it stops with ErrHeadMissing,
// and a Start finds the head missing and writes nothing.
func TestHeadDeleted(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	db := openDB(t, name)
	run(t, db, "CREATE TABLE t(x)")
	syncNow(t, r)
	c, path, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(context.Background(), path+"/head"); err != nil {
		t.Fatal(err)
	}
	run(t, db, "INSERT INTO t VALUES (1)")
	if err := r.Sync(context.Background()); !errors.Is(err, ErrHeadMissing) || !errors.Is(err, ErrStopped) {
		t.Fatalf("Sync with the head gone: %v, want ErrHeadMissing", err)
	}
	if _, err := db.Exec("INSERT INTO t VALUES (2)"); !errors.Is(err, ErrStopped) {
		t.Fatalf("a write once stopped: %v", err)
	}
	before := keys(t, cfg)
	other := filepath.Join(t.TempDir(), "x.db")
	if _, err := New(context.Background(), other, cfg); !errors.Is(err, ErrHeadMissing) {
		t.Fatalf("Start with the head gone: %v, want ErrHeadMissing", err)
	}
	if got := keys(t, cfg); !slices.Equal(got, before) {
		t.Fatalf("Start wrote %v", got)
	}
}

// A staged file damaged on the local disk before its upload is never
// uploaded: one byte of its pages changed (its header and trailer as they
// were), the file cut shorter than a header and a trailer, or a byte of its
// header changed. The database as it is goes up as a full copy in its
// place, told as one (Status, EventFullCopy), Sync returns nil, and the
// replica restores to the database. The damage hits the first file of a
// round, or one after a good one.
func TestDamagedStagedFile(t *testing.T) {
	damages := []struct {
		name   string
		damage func([]byte) []byte
	}{
		{"pages", func(b []byte) []byte { b[len(b)/2] ^= 0x10; return b }},
		{"cut", func(b []byte) []byte { return b[:lsr.HeaderSize+lsr.TrailerSize-1] }},
		{"header", func(b []byte) []byte { b[20] ^= 1; return b }},
	}
	for _, d := range damages {
		for _, before := range []int{0, 1} {
			t.Run(fmt.Sprintf("%s, %d good before", d.name, before), func(t *testing.T) {
				cfg := testConfig(t)
				cfg.manual = true // only Sync and Close upload
				name := filepath.Join(t.TempDir(), "x.db")
				r := newReplica(t, name, cfg)
				db := openDB(t, name)
				run(t, db, "CREATE TABLE t(x)")
				syncNow(t, r)
				ctx := context.Background()
				for range before {
					run(t, db, "INSERT INTO t VALUES (randomblob(4096))")
					if err := r.c.Sync(ctx); err != nil {
						t.Fatal(err)
					}
				}
				run(t, db, "INSERT INTO t VALUES (randomblob(4096))")
				if err := r.c.Sync(ctx); err != nil {
					t.Fatal(err)
				}
				f, err := capture.ReadStaged(name, r.c.Durable())
				if err != nil {
					t.Fatal(err)
				}
				b, err := os.ReadFile(f.Name)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(f.Name, d.damage(b), 0o644); err != nil {
					t.Fatal(err)
				}
				run(t, db, "INSERT INTO t VALUES (randomblob(4096))")
				if err := r.Sync(ctx); err != nil {
					t.Fatalf("Sync: %v", err)
				}
				if s := r.Status(); s.FullCopies != 1 || s.Err != nil {
					t.Fatalf("%d full copies, error %v: want one full copy", s.FullCopies, s.Err)
				}
				sameAs(t, cfg, name)
			})
		}
	}
}

// A full copy in place of a damaged staged file that cannot be written
// leaves staging where it was: the next upload finds the damaged file
// again, and the commits after it reach the replica, the one in the
// damaged file too.
func TestDamagedStagedFileCopyFails(t *testing.T) {
	cfg := testConfig(t)
	cfg.manual = true // only Sync and Close upload
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	db := openDB(t, name)
	run(t, db, "CREATE TABLE a(x)", "CREATE TABLE b(x)")
	syncNow(t, r)
	ctx := context.Background()
	run(t, db, "INSERT INTO a VALUES (1)")
	if err := r.c.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	f, err := capture.ReadStaged(name, r.c.Durable())
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(f.Name)
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)-1] ^= 1
	if err := os.WriteFile(f.Name, b, 0o644); err != nil {
		t.Fatal(err)
	}
	// The full copy is written under this name first.
	if err := os.Mkdir(f.Name+".tmp", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := r.Sync(ctx); err == nil {
		t.Fatal("Sync with the full copy failing returned nil")
	}
	if err := os.Remove(f.Name + ".tmp"); err != nil {
		t.Fatal(err)
	}
	run(t, db, "INSERT INTO b VALUES (2)")
	if err := r.Sync(ctx); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	sameAs(t, cfg, name)
}

// A replicator that was taken over keeps the lock of its staging folder
// until the process ends (design 6.6), also once its database is closed
// and nothing of it is left for the collector to keep.
func TestTakenOverKeepsLock(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "a.db")
	takenOverAndClosed(t, cfg, name)
	for range 3 {
		runtime.GC()
		time.Sleep(10 * time.Millisecond)
	}
	lk, err := capture.TryLockStaging(name)
	if err == nil {
		lk.Unlock()
		t.Fatal("the lock of the staging folder went with the replicator taken over")
	}
	if !errors.Is(err, capture.ErrStagedElsewhere) {
		t.Fatal(err)
	}
}

// takenOverAndClosed replicates the database name, has an empty database
// take the replica over, and closes the first, keeping nothing of it.
func takenOverAndClosed(t *testing.T, cfg config, name string) {
	ctx := context.Background()
	a, err := startReplica(ctx, name, cfg)
	if err != nil {
		t.Fatal(err)
	}
	run(t, a.db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	if err := a.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	b, err := startReplica(ctx, filepath.Join(t.TempDir(), "b.db"), cfg.with(RestoreIfEmpty()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	run(t, a.db, "INSERT INTO t VALUES (2)")
	if err := a.Sync(ctx); !errors.Is(err, ErrTakenOver) {
		t.Fatalf("Sync after the takeover: %v, want ErrTakenOver", err)
	}
	if err := a.Close(); !errors.Is(err, ErrTakenOver) {
		t.Fatalf("Close: %v, want ErrTakenOver", err)
	}
}
