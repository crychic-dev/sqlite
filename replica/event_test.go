// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/csqlite"
)

// events collects the events of OnEvent.
type events struct {
	mu  sync.Mutex
	all []Event
}

func (e *events) add(ev Event) {
	e.mu.Lock()
	e.all = append(e.all, ev)
	e.mu.Unlock()
}

// kinds are the kinds of the events so far, in order.
func (e *events) kinds() []EventKind {
	e.mu.Lock()
	defer e.mu.Unlock()
	var k []EventKind
	for _, ev := range e.all {
		k = append(k, ev.Kind)
	}
	return k
}

// String is the events so far, in order, a line each with its error.
func (e *events) String() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	var b strings.Builder
	for _, ev := range e.all {
		b.WriteString("\n\t" + ev.Kind.String())
		if ev.Err != nil {
			b.WriteString(": " + ev.Err.Error())
		}
	}
	return b.String()
}

// wait waits up to 10s for an event of kind k, and returns it.
func (e *events) wait(t *testing.T, k EventKind) Event {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		e.mu.Lock()
		for _, ev := range e.all {
			if ev.Kind == k {
				e.mu.Unlock()
				return ev
			}
		}
		e.mu.Unlock()
		if time.Now().After(deadline) {
			t.Fatalf("no event %s, got %v", k, e.kinds())
		}
	}
}

// countHandler is a slog.Handler that counts the records it gets.
type countHandler struct{ n *atomic.Int64 }

func (h countHandler) Enabled(context.Context, slog.Level) bool  { return true }
func (h countHandler) Handle(context.Context, slog.Record) error { h.n.Add(1); return nil }
func (h countHandler) WithAttrs([]slog.Attr) slog.Handler        { return h }
func (h countHandler) WithGroup(string) slog.Handler             { return h }

// The library prints nothing: with the store down, a full copy, staging
// stopped at its limit and a database apart from its replica, stderr and
// slog.Default get nothing. What happened comes to OnEvent, each kind as
// it happens, and to Status.
func TestNoOutput(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr := os.Stderr
	os.Stderr = w
	var printed bytes.Buffer
	read := make(chan struct{})
	go func() {
		io.Copy(&printed, r)
		close(read)
	}()
	var logged atomic.Int64
	was := slog.Default()
	slog.SetDefault(slog.New(countHandler{&logged}))
	defer func() {
		slog.SetDefault(was)
		os.Stderr = stderr
	}()

	cfg, cnt := countingStore(t, testConfig(t))
	cfg.OnError = nil
	cfg.SyncInterval = 10 * time.Millisecond
	cfg.StagingLimit = 64 << 10
	var got events
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	db := openApp(t, name)
	rep := startOn(t, db, cfg, OnEvent(got.add))
	run(t, db, "INSERT INTO t VALUES (1)")
	if _, err := syncDB(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	// Down: the uploads fail and staging stops at its limit.
	cnt.down.Store(1)
	run(t, db, "INSERT INTO t VALUES (2)")
	got.wait(t, EventUploadFailed)
	for range 4 {
		run(t, db, "INSERT INTO t VALUES (randomblob(40000))")
		time.Sleep(30 * time.Millisecond)
	}
	got.wait(t, EventStagingFull)
	if s, _ := Status(db); !errors.Is(s.Err, ErrStagingFull) {
		t.Fatalf("Status while staging is stopped: %v", s.Err)
	}
	cnt.down.Store(0)
	got.wait(t, EventUploadsResumed)
	full := got.wait(t, EventFullCopy)
	if _, err := syncDB(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	if full.Err == nil || full.Path != rep.name || full.Point.TXID == 0 {
		t.Fatalf("the event of the full copy: %+v", full)
	}
	// Another program writes and checkpoints: its checkpoint cannot start
	// the WAL over, and its write is staged as any other, with no full copy.
	before := len(got.kinds())
	checkpointOutside(t, rep.name, "INSERT INTO t VALUES (99)")
	run(t, db, "INSERT INTO t VALUES (4)")
	if _, err := syncDB(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(got.kinds()[before:], EventFullCopy) {
		t.Fatalf("a full copy after another program checkpointed: %v", got.kinds())
	}
	s, err := Status(db)
	if err != nil || s.FullCopies < 1 || s.LastFullCopy.IsZero() || s.Phase != PhaseReplicating {
		t.Fatalf("Status: %+v %v", s, err)
	}
	// One UploadFailed: the first failure while the store was down, the
	// others not within a minute, and none once it was up.
	if n := slices.Index(got.kinds(), EventUploadFailed); slices.Index(got.kinds()[n+1:], EventUploadFailed) >= 0 {
		t.Fatalf("UploadFailed again:%s", &got)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// Apart: a copy of the database written to, on a new folder, against
	// the replica that went on.
	other := filepath.Join(t.TempDir(), "app.db")
	setUp(t, other)
	odb := openApp(t, other)
	// Started there: a disk that is not the writer's gets ErrOtherWriter,
	// with or without RestoreIfEmpty, which changes nothing for a database
	// that holds data.
	if err := Start(context.Background(), odb, cfg.store(), append(cfg.options(), RestoreIfEmpty())...); !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("Start of a database apart from the replica: %v", err)
	}

	os.Stderr = stderr
	w.Close()
	<-read
	if printed.Len() > 0 || logged.Load() > 0 {
		t.Fatalf("printed %q, logged %d records", printed.String(), logged.Load())
	}
}

// An event logs as a group of its kind, path, TXID and error.
func TestEventLogValuer(t *testing.T) {
	var b bytes.Buffer
	l := slog.New(slog.NewTextHandler(&b, nil))
	l.Info("replica", "event", Event{Kind: EventFullCopy, Path: "app.db", Point: Point{TXID: 7}, Err: errors.New("the WAL was lost")})
	l.Info("replica", "event", Event{Kind: EventRestored, Path: "app.db", Point: Point{TXID: 3}})
	out := b.String()
	for _, want := range []string{"event.kind=full-copy", "event.path=app.db", "event.txid=7", `event.err="the WAL was lost"`, "event.kind=restored", "event.txid=3"} {
		if !strings.Contains(out, want) {
			t.Errorf("no %s in %q", want, out)
		}
	}
	if strings.Count(out, "event.err") != 1 {
		t.Errorf("err of an event that has none: %q", out)
	}
}

// Start restores into a new database: Restored, with the TXID, and Status
// counts it.
func TestEventRestored(t *testing.T) {
	cfg := testConfig(t)
	_, txid := history0(t, cfg)
	var got events
	name := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, name)
	startOn(t, db, cfg, OnEvent(got.add), RestoreIfEmpty())
	ev := got.wait(t, EventRestored)
	if ev.Point.TXID != uint64(txid) || ev.Path == "" {
		t.Fatalf("Restored: %+v, want TXID %d", ev, txid)
	}
	s, err := Status(db)
	if err != nil || s.Restores != 1 || s.LastRestore.IsZero() || s.Phase != PhaseReplicating {
		t.Fatalf("Status after a restore: %+v %v", s, err)
	}
}

// checkpointOutside writes q to the database name and checkpoints it with
// TRUNCATE, through a connection outside the driver, as another program
// would. The read the replicator keeps refuses it: it fails when the WAL
// starts over.
func checkpointOutside(t *testing.T, name, q string) {
	t.Helper()
	raw, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if err := raw.BusyTimeout(5000); err != nil {
		t.Fatal(err)
	}
	if err := raw.Exec(q); err != nil {
		t.Fatal(err)
	}
	// The write waits for the driver, the checkpoint for no reader.
	if err := raw.BusyTimeout(0); err != nil {
		t.Fatal(err)
	}
	if n, _, err := raw.Checkpoint(csqlite.CheckpointTruncate); err == nil && n == 0 {
		t.Fatal("the checkpoint of another program started the WAL over")
	}
}

// OnEvent runs with no lock of the replica held: a callback that calls
// Sync on EventUploadsResumed gets its answer, and db.Close ends.
func TestEventCallbackSyncs(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	cfg.OnError = nil
	cfg.SyncInterval = 10 * time.Millisecond
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	db := openApp(t, name)
	synced := make(chan error, 1)
	failed := make(chan struct{}, 1)
	startOn(t, db, cfg, OnEvent(func(e Event) {
		if e.Kind == EventUploadFailed {
			select {
			case failed <- struct{}{}:
			default:
			}
		}
		if e.Kind != EventUploadsResumed {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := syncDB(ctx, db)
		synced <- err
	}))
	cnt.down.Store(1)
	run(t, db, "INSERT INTO t VALUES (1)")
	select {
	case <-failed:
	case <-time.After(20 * time.Second):
		t.Fatal("no EventUploadFailed")
	}
	cnt.down.Store(0)
	select {
	case err := <-synced:
		if err != nil {
			t.Fatalf("Sync in the callback: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("no EventUploadsResumed")
	}
	closed := make(chan error, 1)
	go func() { closed <- db.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("db.Close hangs")
	}
}

// OnEvent runs with no lock of the replica held, also for an event of the
// state file, which an upload writes as it ends: a handler that calls Sync
// gets in once the upload that met the event is done, and does not wait
// for it until its context ends.
func TestEventWithNoLockHeld(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	db := openApp(t, name)
	inner := make(chan error, 1)
	handler := func(e Event) {
		if e.Kind != EventUploadFailed {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := syncDB(ctx, db)
		select {
		case inner <- err:
		default:
		}
	}
	r := startOn(t, db, cfg, OnEvent(handler))
	// The state file cannot be written.
	blockStateFile(t, r)
	run(t, db, "INSERT INTO t VALUES (1)")
	if _, err := syncDB(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-inner:
		if errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Sync in OnEvent waited for the upload that sent the event: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no EventUploadFailed for the state file")
	}
}

// A db.Close that comes as Start begins, before Start tells it to end what
// Start begins, fails Start and leaves no goroutine of OnEvent behind.
func TestStartClosedLeavesNoNotifier(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "x.db")
	db := openApp(t, name)
	before := notifiers()
	opts := append(cfg.options(), OnEvent(func(Event) {}), func(o *options) {
		o.boundHook = func() { db.Close() }
	})
	if _, err := start(context.Background(), db, cfg.store(), opts); !errors.Is(err, errDBClosed) {
		t.Fatalf("Start: %v, want errDBClosed", err)
	}
	if after := notifiers(); after != before {
		t.Fatalf("%d goroutines of OnEvent before Start, %d after", before, after)
	}
}

// notifiers is how many goroutines of OnEvent run (notifier.run).
func notifiers() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return strings.Count(string(buf[:n]), "replica.(*notifier).run(")
		}
		buf = make([]byte, 2*len(buf))
	}
}

// blockStateFile makes a folder where r writes its state file before it
// renames it into place, so that every write of the state file fails, and
// gives its path. The first upload of the run loop, which the staging of
// Start wakes, writes the state file too: the folder is made while no
// upload runs, not in the middle of that write.
func blockStateFile(t *testing.T, r *replicator) string {
	t.Helper()
	tmp := statePath(r.name) + ".tmp"
	r.busy <- struct{}{}
	err := os.Mkdir(tmp, 0o755)
	<-r.busy
	if err != nil {
		t.Fatal(err)
	}
	return tmp
}

// While OnEvent is busy, an event that tells what was lost or where files
// went never takes the place of one of its kind that waits: each is told
// (design 6.7, item 10). Other kinds keep only the latest.
func TestEventFullCopyMerged(t *testing.T) {
	release := make(chan struct{})
	var mu sync.Mutex
	var got []Event
	n := newNotifier(func(e Event) {
		<-release
		mu.Lock()
		got = append(got, e)
		mu.Unlock()
	}, "x.db")
	n.add(Event{Kind: EventUploadsResumed}) // OnEvent is busy with it
	time.Sleep(10 * time.Millisecond)
	first, second := errors.New("first cut"), errors.New("second cut")
	n.add(Event{Kind: EventFullCopy, Err: first})
	n.add(Event{Kind: EventMovedAside, Dir: "a"})
	n.add(Event{Kind: EventUploadFailed, Err: first})
	n.add(Event{Kind: EventFullCopy, Err: second})
	n.add(Event{Kind: EventMovedAside, Dir: "b"})
	n.add(Event{Kind: EventUploadFailed, Err: second})
	close(release)
	n.end()
	var full, moved, failed []string
	for _, e := range got {
		switch e.Kind {
		case EventFullCopy:
			full = append(full, e.Err.Error())
		case EventMovedAside:
			moved = append(moved, e.Dir)
		case EventUploadFailed:
			failed = append(failed, e.Err.Error())
		}
	}
	if !slices.Equal(full, []string{"first cut", "second cut"}) || !slices.Equal(moved, []string{"a", "b"}) || !slices.Equal(failed, []string{"second cut"}) {
		t.Fatalf("full copies %v, moves %v, failures %v", full, moved, failed)
	}
}
