// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package headcas

import (
	"bytes"
	"context"
	"errors"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/s3"
	"github.com/liustack/sqlite/replica/internal/s3mem"
)

// The path is empty and the disk new: a new replica, version 1 of epoch
// 1, and the state file says so.
func TestStartNewReplica(t *testing.T) {
	e := newEnv(t)
	s, err := e.start("a", local(1), Options{})
	if err != nil {
		t.Fatal(err)
	}
	h := e.head()
	if s.Mode != Created || s.NewReplica != nil || h.Version != 1 || h.Epoch != 1 || s.Committer.Epoch() != 1 {
		t.Fatalf("mode %v, event %+v, head version %d epoch %d", s.Mode, s.NewReplica, h.Version, h.Epoch)
	}
	st, _, err := LoadState(e.stateFile("a"))
	if err != nil || st.Replica != h.Replica || st.URL != testURL || st.Creating != nil || st.Base == nil || st.Base.Version != 1 || len(st.Attempts) != 0 {
		t.Fatalf("state %+v %v", st, err)
	}
	if h.Writer.Lineage != st.Lineage {
		t.Errorf("head of lineage %v, the disk is %v", h.Writer.Lineage, st.Lineage)
	}
	// The probe left nothing.
	if k := e.keysUnder(testPath + "/probe/"); len(k) != 0 {
		t.Errorf("probe objects left: %v", k)
	}
	e.check()
}

// A disk that wrote another replica at another URL makes a new one at an
// empty path, and says so.
func TestStartNewReplicaAfterAnotherURL(t *testing.T) {
	e := newEnv(t)
	old := State{Lineage: newID(), URL: "s3://bkt/old", Replica: history.ID{5}, Epoch: 3, End: 70, Base: &Base{Version: 9}}
	if err := SaveState(e.stateFile("a"), old); err != nil {
		t.Fatal(err)
	}
	s, err := e.start("a", local(1), Options{})
	if err != nil {
		t.Fatal(err)
	}
	ev := s.NewReplica
	if s.Mode != Created || ev == nil || ev.OldURL != "s3://bkt/old" || ev.OldReplica != old.Replica || ev.OldEnd != 70 || ev.Replica != e.head().Replica {
		t.Fatalf("mode %v, event %+v", s.Mode, ev)
	}
	e.check()
}

// The head is gone and the path holds objects: ErrHeadMissing, with the
// replicas seen, and nothing written.
func TestStartHeadMissingObjects(t *testing.T) {
	e := newEnv(t)
	r := history.ID{0xab}
	e.put(testPath+"/"+r.String()+"/e/0000000000000001/9/x.lsr", []byte("x"))
	before := e.store.Keys()
	_, err := e.start("a", local(1), Options{})
	var hm *HeadMissingError
	if !errors.Is(err, ErrHeadMissing) || !errors.As(err, &hm) || !slices.Equal(hm.Replicas, []string{r.String()}) || hm.Newest.IsZero() {
		t.Fatalf("Start: %v (%+v)", err, hm)
	}
	if !slices.Equal(e.store.Keys(), before) {
		t.Errorf("keys %v after, %v before", e.store.Keys(), before)
	}
}

// Objects of probes alone do not keep a path from being empty.
func TestStartProbesOnlyIsEmpty(t *testing.T) {
	e := newEnv(t)
	e.put(testPath+"/probe/"+newID().String()+"."+newID().String()+"/put", []byte("x"))
	if s, err := e.start("a", local(1), Options{}); err != nil || s.Mode != Created {
		t.Fatalf("Start: %v", err)
	}
}

// The head is gone and the state file says this disk wrote a replica at
// this URL: ErrHeadMissing, even with the path empty.
func TestStartHeadMissingState(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	_ = c
	for _, k := range e.store.Keys() {
		e.store.Delete(context.Background(), k)
	}
	if _, err := e.start("a", local(1), Options{}); !errors.Is(err, ErrHeadMissing) {
		t.Fatalf("Start: %v", err)
	}
	if len(e.store.Keys()) != 0 {
		t.Errorf("keys written: %v", e.store.Keys())
	}
}

// crashBeforeCreate runs a first start that records the request that
// makes the head and dies before sending it.
func crashBeforeCreate(t *testing.T, e *env) {
	t.Helper()
	cfg := e.config("a")
	cfg.beforeSend = func([]byte) error { return errCrash }
	if _, err := e.startWith(cfg, local(1), Options{}); !errors.Is(err, errCrash) {
		t.Fatalf("Start: %v", err)
	}
	if _, _, ok := e.store.Object(testPath + "/head"); ok {
		t.Fatal("the head was written")
	}
}

var errCrash = errors.New("crash")

// A first start that died after recording the request that makes the
// head, before sending it: the next sends the same bytes, and then starts
// a new epoch.
func TestStartResendsCreate(t *testing.T) {
	e := newEnv(t)
	crashBeforeCreate(t, e)
	st, _, _ := LoadState(e.stateFile("a"))
	s, err := e.start("a", local(1), Options{})
	if err != nil {
		t.Fatal(err)
	}
	v := e.store.Versions(testPath + "/head")
	if len(v) != 3 || !bytes.Equal(v[0].Body, st.Attempts[0]) || !v[0].IfNoneMatch || s.Mode != Resume || e.head().Epoch != 2 {
		t.Fatalf("%d versions, mode %v, epoch %d", len(v), s.Mode, e.head().Epoch)
	}
	e.check()
}

// The same, with the path emptied meanwhile: ErrHeadMissing, and the head
// that would name deleted objects is not sent.
func TestStartResendCreateEmptied(t *testing.T) {
	for _, gone := range []string{"/m/", "/9/"} {
		e := newEnv(t)
		crashBeforeCreate(t, e)
		for _, k := range e.store.Keys() {
			if strings.Contains(k, gone) {
				e.store.Delete(context.Background(), k)
			}
		}
		if _, err := e.start("a", local(1), Options{}); !errors.Is(err, ErrHeadMissing) {
			t.Fatalf("%s deleted: Start: %v", gone, err)
		}
		if _, _, ok := e.store.Object(testPath + "/head"); ok {
			t.Fatalf("%s deleted: the head was written", gone)
		}
	}
}

// The request that makes the head was recorded for another URL: it is
// left alone, and the empty path gets a replica of its own.
func TestStartCreateOfAnotherURL(t *testing.T) {
	e := newEnv(t)
	crashBeforeCreate(t, e)
	st, _, _ := LoadState(e.stateFile("a"))
	cfg := e.config("a")
	cfg.Path, cfg.URL = "bkt/db2", "s3://bkt/db2"
	s, err := Start(context.Background(), cfg, local(1), Options{}, e.create)
	if err != nil || s.Mode != Created {
		t.Fatalf("Start: %v", err)
	}
	if _, _, ok := e.store.Object(testPath + "/head"); ok {
		t.Error("the request of the other URL was sent")
	}
	if s.Committer.Layout().Replica == st.Creating.Replica {
		t.Error("the new replica took the ID of the other one")
	}
}

// The state file says a replica was being made at this URL and no
// request was recorded: a new replica ID, and the objects of the first
// stay.
func TestStartCreatingNoAttempt(t *testing.T) {
	e := newEnv(t)
	cfg := e.config("a")
	cfg.beforeCreate = func() error { return errCrash }
	if _, err := e.startWith(cfg, local(1), Options{}); !errors.Is(err, errCrash) {
		t.Fatalf("Start: %v", err)
	}
	st, _, _ := LoadState(e.stateFile("a"))
	if st.Creating == nil || len(st.Attempts) != 0 {
		t.Fatalf("state %+v", st)
	}
	// The objects a first start uploaded before it died.
	l := history.Layout{Path: testPath, Replica: st.Creating.Replica}
	if _, err := e.create(context.Background(), l); err != nil {
		t.Fatal(err)
	}
	half := e.keysUnder(l.Epochs())
	s, err := e.start("a", local(1), Options{})
	if err != nil || s.Mode != Created || s.Committer.Layout().Replica == st.Creating.Replica {
		t.Fatalf("Start: %v", err)
	}
	if !slices.Equal(e.keysUnder(l.Epochs()), half) {
		t.Error("the objects of the first replica changed")
	}
	e.check()
}

// The head this disk confirmed last: a restart, in a new epoch with a
// start mark.
func TestStartRestart(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.mustWrite(c, 5)
	e.mustWrite(c, 6) // the state file records the version of 5 as the base
	// A restart, the version of 6 confirmed by its 200 only.
	s, err := e.start("a", local(6), Options{})
	if err != nil {
		t.Fatal(err)
	}
	h := e.head()
	if s.Mode != Resume || h.Epoch != 2 || h.End.TXID != 6 || s.TookOver {
		t.Fatalf("mode %v, epoch %d, end %d", s.Mode, h.Epoch, h.End.TXID)
	}
	if k := h.Marks[len(h.Marks)-1]; k.TXID != 6 || k.Start != (history.Span{From: 1, To: 2}) {
		t.Errorf("marks %+v", h.Marks)
	}
	// A restart with nothing written moves the same mark on.
	if _, err := e.start("a", local(6), Options{}); err != nil {
		t.Fatal(err)
	}
	h = e.head()
	if k := h.Marks[len(h.Marks)-1]; len(h.Marks) != 2 || k.Start != (history.Span{From: 1, To: 3}) {
		t.Errorf("marks %+v", h.Marks)
	}
	e.check()
}

// A disk with an empty database restarts: fill.
func TestStartRestartEmpty(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.mustWrite(c, 3)
	if s, err := e.start("a", local(0), Options{}); err != nil || s.Mode != Fill {
		t.Fatalf("Start: %v", err)
	}
	e.check()
}

// The head another disk wrote: ErrOtherWriter with who wrote, and nothing
// written, not even a probe.
func TestStartOtherWriter(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.mustWrite(c, 4)
	before := e.store.Keys()
	_, err := e.start("b", local(4), Options{})
	var ow *OtherWriterError
	if !errors.Is(err, ErrOtherWriter) || !errors.As(err, &ow) {
		t.Fatalf("Start: %v", err)
	}
	h := e.head()
	if ow.Host != "a" || ow.Version != h.Version || ow.End.TXID != 4 || ow.Fork != nil {
		t.Errorf("%+v", ow)
	}
	if !slices.Equal(e.store.Keys(), before) {
		t.Errorf("keys %v, before %v", e.store.Keys(), before)
	}
	// A restore with TakeOver: taken over, a new epoch with a start mark
	// at 4.
	s, err := e.start("b", local(4), Options{Restore: true, TakeOver: true})
	if err != nil || !s.TookOver || s.Mode != Resume || e.head().Epoch != h.Epoch+1 {
		t.Fatalf("Start with TakeOver: %v", err)
	}
	// a finds out at its next write, with the fork at 4.
	_, err = e.write(c, 5)
	var to *TakenOverError
	if !errors.Is(err, ErrTakenOver) || !errors.As(err, &to) || to.Fork.TXID != 4 || to.Fork.LowerBound || to.Host != "b" || to.Epoch != h.Epoch+1 {
		t.Fatalf("Write after the take over: %v %+v", err, to)
	}
	// a restarts: ErrOtherWriter, with the fork, since it wrote this
	// replica.
	_, err = e.start("a", local(5), Options{})
	if !errors.As(err, &ow) || ow.Fork == nil || ow.Fork.TXID != 4 || ow.Fork.LowerBound {
		t.Fatalf("Start of a: %v %+v", err, ow)
	}
	e.check()
}

// TakeOver binds no version of the head: refused at one version, a
// restore with TakeOver takes over the head as it is when it runs, after
// the writer before wrote more (design 6.4: the leave is not bound to a
// version).
func TestStartTakeOverBindsNoVersion(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	if _, err := e.start("b", local(1), Options{}); !errors.Is(err, ErrOtherWriter) {
		t.Fatal(err)
	}
	e.mustWrite(c, 2)
	s, err := e.start("b", local(2), Options{Restore: true, TakeOver: true})
	if err != nil || !s.TookOver {
		t.Fatalf("Start with TakeOver after the head moved on: %v", err)
	}
	if h := e.head(); h.End.TXID != 2 || h.Writer.Host != "b" {
		t.Fatalf("head ends at %d, written by %s", h.End.TXID, h.Writer.Host)
	}
	if _, err := e.write(c, 3); !errors.Is(err, ErrTakenOver) {
		t.Fatalf("Write of a: %v", err)
	}
	e.check()
}

// RestoreIfEmpty takes over with an empty database, and only then.
func TestStartRestoreIfEmpty(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.mustWrite(c, 3)
	if _, err := e.start("b", local(3), Options{RestoreIfEmpty: true}); !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("RestoreIfEmpty with a database: %v", err)
	}
	if _, err := e.start("b", local(0), Options{}); !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("an empty database without RestoreIfEmpty: %v", err)
	}
	s, err := e.start("b", local(0), Options{RestoreIfEmpty: true})
	if err != nil || !s.TookOver || s.Mode != Fill {
		t.Fatalf("RestoreIfEmpty with an empty database: %v", err)
	}
	if _, err := e.write(c, 4); !errors.Is(err, ErrTakenOver) {
		t.Fatalf("Write of a: %v", err)
	}
	e.check()
}

// The database does not reach the end of the replica: Start goes on, with
// the database as a full copy after the end (table three).
func TestStartDiverged(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.mustWrite(c, 5)
	s, err := e.start("a", diverged(3, 7), Options{})
	if err != nil || s.Mode != FullCopy {
		t.Fatalf("Start: %v %+v", err, s)
	}
	e.check()
}

// A restore (design 5.6): without TakeOver it reads the head and writes
// nothing, refused over the head of another writer, and goes on over the
// head of this disk with no Committer. With TakeOver it takes over a head
// of another writer and of this disk alike. With no head it fails with
// ErrNoHead and makes none.
func TestStartRestore(t *testing.T) {
	e := newEnv(t)
	if _, err := e.start("b", local(0), Options{Restore: true, TakeOver: true}); !errors.Is(err, ErrNoHead) {
		t.Fatalf("a restore with no head: %v, want ErrNoHead", err)
	}
	if keys := e.store.Keys(); len(keys) != 0 {
		t.Fatalf("a restore with no head wrote %v", keys)
	}
	c := e.mustStart("a", local(1), Options{})
	e.mustWrite(c, 5)
	before := e.store.Keys()
	if _, err := e.start("b", local(0), Options{Restore: true}); !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("a restore without TakeOver: %v, want ErrOtherWriter", err)
	}
	s, err := e.start("a", local(0), Options{Restore: true})
	if err != nil || s.Committer != nil || s.TookOver {
		t.Fatalf("a restore over the head of this disk: %v %+v", err, s)
	}
	if !slices.Equal(e.store.Keys(), before) {
		t.Fatalf("keys %v, before %v", e.store.Keys(), before)
	}
	h := e.head()
	s, err = e.start("b", local(0), Options{Restore: true, TakeOver: true})
	if err != nil || !s.TookOver || e.head().Epoch != h.Epoch+1 || e.head().Writer.Host != "b" {
		t.Fatalf("a restore with TakeOver: %v", err)
	}
	if _, err := e.write(c, 6); !errors.Is(err, ErrTakenOver) {
		t.Fatalf("Write of a: %v", err)
	}
	e.check()
}

// A head that does not decode is an error of its own, not another writer.
func TestStartCorruptHead(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	e.put(testPath+"/head", []byte(`{"format":1}`))
	_, err := e.start("a", local(1), Options{})
	if err == nil || errors.Is(err, ErrOtherWriter) || !errors.Is(err, history.ErrCorrupt) {
		t.Fatalf("Start: %v", err)
	}
}

// The head deleted between the read and the new epoch: ErrHeadMissing.
func TestStartHeadDeletedBeforeEpoch(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	cfg := e.config("a")
	cfg.beforeSend = func([]byte) error {
		return e.store.Delete(context.Background(), testPath+"/head")
	}
	if _, err := e.startWith(cfg, local(1), Options{}); !errors.Is(err, ErrHeadMissing) {
		t.Fatalf("Start: %v", err)
	}
}

// The write of a process before, held by the network, lands while this
// one writes its new epoch: this one reads it as its own disk's, starts
// over from the head, and writes the epoch over it.
func TestStartPreviousAttemptLands(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault { return s3mem.Fault{Action: s3mem.Late} }))
	if _, err := e.write(c, 4); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("Write: %v", err)
	}
	e.store.SetFault(nil)
	held := e.store.Held()
	if len(held) != 1 {
		t.Fatalf("%d held", len(held))
	}
	cfg := e.config("a")
	cfg.beforeSend = once(held[0].Release)
	s, err := e.startWith(cfg, local(4), Options{})
	if err != nil || s.Mode != Resume {
		t.Fatalf("Start: %v", err)
	}
	h := e.head()
	if h.End.TXID != 4 || h.Epoch != 2 {
		t.Fatalf("head end %d epoch %d", h.End.TXID, h.Epoch)
	}
	e.check()
}

// The new epoch answered 429: sent again after Hmin.
func TestStartEpoch429(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	n := 0
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault {
		n++
		if n <= 2 {
			return s3mem.Fault{Action: s3mem.Fail, Status: 429, Code: "SlowDown"}
		}
		return s3mem.Fault{}
	}))
	e.sleeps = nil
	if _, err := e.start("a", local(1), Options{}); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(e.sleeps, time.Second) || !slices.Contains(e.sleeps, 2*time.Second) {
		t.Errorf("sleeps %v", e.sleeps)
	}
	e.check()
}

// The new epoch landed and its answer was lost: confirmed by its bytes.
func TestStartEpochLostAnswer(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault { return s3mem.Fault{Action: s3mem.Lose} }))
	if _, err := e.start("a", local(1), Options{}); err != nil {
		t.Fatal(err)
	}
	if e.head().Epoch != 2 || len(e.store.Versions(testPath+"/head")) != 3 {
		t.Fatal("not one new epoch: a head one and a head two")
	}
	e.check()
}

// 412 to a write over the ETag the head still has, twice: the store does
// not keep conditional writes.
func TestStartEpoch412Twice(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault {
		return s3mem.Fault{Action: s3mem.Fail, Status: 412, Code: "PreconditionFailed"}
	}))
	if _, err := e.start("a", local(1), Options{}); !errors.Is(err, ErrNoConditionalWrites) {
		t.Fatalf("Start: %v", err)
	}
}

// Two machines start a new replica at once: the one whose head lands
// first makes it, the other gets ErrOtherWriter.
func TestStartTwoFirst(t *testing.T) {
	e := newEnv(t)
	var b *Started
	var berr error
	cfg := e.config("a")
	// b starts as a makes its replica, before a sends its head.
	cfg.beforeCreate = func() error {
		b, berr = e.start("b", local(1), Options{})
		return nil
	}
	_, err := e.startWith(cfg, local(1), Options{})
	if berr != nil || b.Mode != Created {
		t.Fatalf("b: %v", berr)
	}
	if !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("a: %v", err)
	}
	e.check()
	// The head of b deleted: what is left at the path is only what a new
	// replica puts before its head, of b and of a, and a LIST cannot tell
	// it from replicas never made. a does not send its write again: it
	// makes a replica with an ID of its own, and leaves those objects.
	ids := []history.ID{e.head().Replica}
	for _, k := range e.store.Keys() {
		if r, _, ok := strings.Cut(strings.TrimPrefix(k, testPath+"/"), "/"); ok && r != "probe" && r != ids[0].String() {
			var id history.ID
			if err := id.UnmarshalText([]byte(r)); err == nil && !slices.Contains(ids, id) {
				ids = append(ids, id)
			}
		}
	}
	e.store.Delete(context.Background(), testPath+"/head")
	s, err := e.start("a", local(1), Options{})
	if err != nil || s.Mode != Created {
		t.Fatalf("a after the head was deleted: %v", err)
	}
	if id := e.head().Replica; slices.Contains(ids, id) {
		t.Errorf("a made the replica %s again, of %v", id, ids)
	}
}

// The answer to the request that makes the head was lost, the head
// landed: confirmed by its bytes.
func TestStartCreateLostAnswer(t *testing.T) {
	e := newEnv(t)
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault { return s3mem.Fault{Action: s3mem.Lose} }))
	s, err := e.start("a", local(1), Options{})
	if err != nil || s.Mode != Created {
		t.Fatalf("Start: %v", err)
	}
	e.check()
}

// The request that makes the head gets no answer and the start gives up.
// The next start of the same process sends the same bytes, which land: it
// is a restart, as of another process, since the objects of the first
// start were counted by a Capturer that is gone. A new epoch.
func TestStartResendCreateSameProcess(t *testing.T) {
	e := newEnv(t)
	cfg := e.config("a")
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault { return s3mem.Fault{Action: s3mem.Drop} }))
	ctx, cancel := context.WithCancel(context.Background())
	cfg0 := cfg
	cfg0.Sleep = func(ctx context.Context, d time.Duration) error {
		if d == probeGap {
			return e.sleep(ctx, d)
		}
		cancel() // the caller gives up while it waits to send again
		return context.Canceled
	}
	if _, err := Start(ctx, cfg0, local(1), Options{}, e.create); err == nil {
		t.Fatal("Start with its head dropped: no error")
	}
	e.store.SetFault(nil)
	s, err := e.startWith(cfg, local(1), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if s.Mode != Resume || e.head().Epoch != 2 {
		t.Fatalf("mode %v, epoch %d: want a restart in a new epoch", s.Mode, e.head().Epoch)
	}
	e.check()
}

// The request that makes the head is held, the process dies, the next
// sends the same bytes. Whichever lands first makes the head, the other
// gets 412, and both are the same version.
func TestStartCreateLate(t *testing.T) {
	for _, first := range []string{"held", "resent"} {
		e := newEnv(t)
		e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault { return s3mem.Fault{Action: s3mem.Late} }))
		ctx, cancel := context.WithCancel(context.Background())
		cfg := e.config("a")
		cfg.Sleep = func(ctx context.Context, d time.Duration) error {
			if d == probeGap {
				return e.sleep(ctx, d)
			}
			cancel() // the process dies while it waits to send again
			return context.Canceled
		}
		if _, err := Start(ctx, cfg, local(1), Options{}, e.create); err == nil {
			t.Fatal("Start with its head held: no error")
		}
		e.store.SetFault(nil)
		held := e.store.Held()
		if first == "held" {
			for _, h := range held {
				h.Release()
			}
		}
		s, err := e.start("a", local(1), Options{})
		if err != nil {
			t.Fatalf("%s first: Start: %v", first, err)
		}
		if first == "resent" {
			for _, h := range held {
				if err := h.Release(); !errors.Is(err, s3.ErrPreconditionFailed) {
					t.Errorf("the held request landed with %v", err)
				}
			}
		}
		if s.Mode != Resume || e.head().Epoch != 2 {
			t.Errorf("%s first: mode %v epoch %d", first, s.Mode, e.head().Epoch)
		}
		e.check()
	}
}

// Every way a start is refused writes nothing to the bucket, and leaves
// the state file as it was.
func TestStartRefusedWritesNothing(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.mustWrite(c, 5)
	st, _ := os.ReadFile(e.stateFile("a"))
	before := e.store.Keys()
	if _, err := e.start("b", local(5), Options{}); err == nil {
		t.Fatal("other writer: no error")
	}
	if !slices.Equal(e.store.Keys(), before) {
		t.Errorf("keys %v, before %v", e.store.Keys(), before)
	}
	if now, _ := os.ReadFile(e.stateFile("a")); !bytes.Equal(now, st) {
		t.Errorf("state file changed")
	}
}

// Local.Decide sees the head, and its error stops Start before anything
// is written, not even a probe.
func TestStartCheckRefuses(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.mustWrite(c, 3)
	before := e.store.Keys()
	refuse := errors.New("refused")
	l := local(0)
	var seen uint64
	l.Decide = func(_ context.Context, m history.Meta, _ bool) (Mode, error) {
		seen = m.Head.End.TXID
		return 0, refuse
	}
	if _, err := e.start("a", l, Options{}); !errors.Is(err, refuse) || seen != 3 {
		t.Fatalf("Start: %v, the check saw TXID %d", err, seen)
	}
	if !slices.Equal(e.store.Keys(), before) {
		t.Errorf("keys %v, before %v", e.store.Keys(), before)
	}
}

// afterList is a store that runs then once, after the first LIST of the
// path a start makes when it finds no head: what then does is not seen by
// that LIST.
type afterList struct {
	*s3mem.Store
	then func()
}

func (s *afterList) List(ctx context.Context, prefix, startAfter string) iter.Seq2[s3.Object, error] {
	return func(yield func(s3.Object, error) bool) {
		for o, err := range s.Store.List(ctx, prefix, startAfter) {
			if !yield(o, err) {
				break
			}
		}
		if s.then != nil && prefix == testPath+"/" {
			then := s.then
			s.then = nil
			then()
		}
	}
}

// The write that makes the head is sent again only after the probe: a
// store that stopped keeping If-None-Match since the first start fails it
// before the write goes out, and the head another writer made meanwhile
// stays as it was.
func TestStartResendCreateProbesFirst(t *testing.T) {
	e := newEnv(t)
	crashBeforeCreate(t, e)
	other := []byte("the head of another writer")
	cfg := e.config("a")
	cfg.Store = &afterList{Store: e.store, then: func() {
		e.put(testPath+"/head", other)
		e.store.SetModes(s3mem.Modes{IgnoreIfNoneMatch: true})
	}}
	if _, err := Start(context.Background(), cfg, local(1), Options{}, e.create); !errors.Is(err, ErrNoConditionalWrites) {
		t.Fatalf("Start: %v", err)
	}
	if v := e.store.Versions(testPath + "/head"); len(v) != 1 || !bytes.Equal(v[0].Body, other) {
		t.Fatalf("the head was written %d times", len(v))
	}
}

// A write that makes the head is recorded at one URL, and the disk moves
// to another before sending it, where a start dies before it uploads the
// snapshot. The attempts of the first URL went with it: the next start at
// the new URL makes its replica, and the head at the first URL is never
// sent.
func TestStartCreateMovedURL(t *testing.T) {
	e := newEnv(t)
	crashBeforeCreate(t, e)
	cfg := e.config("a")
	cfg.Path, cfg.URL = "bkt/db2", "s3://bkt/db2"
	cfg.beforeCreate = func() error { return errCrash }
	if _, err := Start(context.Background(), cfg, local(1), Options{}, e.create); !errors.Is(err, errCrash) {
		t.Fatalf("Start: %v", err)
	}
	if st, _, _ := LoadState(cfg.StateFile); st.Base != nil || len(st.Attempts) != 0 {
		t.Fatalf("the state file at the new URL keeps %d attempts of the old one", len(st.Attempts))
	}
	cfg.beforeCreate = nil
	s, err := Start(context.Background(), cfg, local(1), Options{}, e.create)
	if err != nil || s.Mode != Created {
		t.Fatalf("Start: %v", err)
	}
	if _, _, ok := e.store.Object(testPath + "/head"); ok {
		t.Error("the head of the old URL was sent")
	}
}

// A write of the head of unknown outcome stays in the state file when the
// disk starts a new replica at another URL: it may still land there, and
// only a head of its URL settles it (design 4.5, item 42).
func TestNewReplicaKeepsAttempts(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
		switch {
		case r.Op == "PUT" && r.Key == testPath+"/head":
			return s3mem.Fault{Action: s3mem.Fail, Status: 500}
		case r.Op == "GET" && r.Key == testPath+"/head":
			return s3mem.Fault{Action: s3mem.Drop}
		}
		return s3mem.Fault{}
	})
	if _, err := e.write(c, 2); err == nil {
		t.Fatal("Write: no error")
	}
	e.store.SetFault(nil)
	sent, _, err := LoadState(e.stateFile("a"))
	if err != nil || len(sent.Attempts) != 1 {
		t.Fatalf("the state file: %+v %v", sent, err)
	}
	cfg := e.config("a")
	cfg.Path, cfg.URL = "bkt/other", "s3://bkt/other"
	if _, err := e.startWith(cfg, local(2), Options{}); err != nil {
		t.Fatal(err)
	}
	s, _, err := LoadState(e.stateFile("a"))
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Others) != 1 || s.Others[0].URL != testURL || !bytes.Equal(s.Others[0].Raw, sent.Attempts[0]) {
		t.Fatalf("the writes of unknown outcome at %s: %+v", testURL, s.Others)
	}
}

// A takeover whose write of the head was refused leaves the head of the
// other writer as the base of the state file, not as a head of this disk:
// a start after it, without TakeOver, is refused, and says it wrote nothing
// (design 4.5, BaseOwned).
func TestStartRefusedTakeoverBaseNotOwn(t *testing.T) {
	e := newEnv(t)
	a := e.mustStart("a", local(1), Options{})
	e.mustWrite(a, 3)
	var refused atomic.Bool
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault {
		refused.Store(true)
		return s3mem.Fault{Action: s3mem.Fail, Status: 403, Code: "AccessDenied"}
	}))
	cfg := e.config("b")
	stop := errors.New("given up")
	cfg.Sleep = func(ctx context.Context, d time.Duration) error {
		if refused.Load() {
			return stop
		}
		return e.sleep(ctx, d)
	}
	if _, err := e.startWith(cfg, diverged(1, 9), Options{TakeOver: true}); !errors.Is(err, stop) {
		t.Fatalf("takeover refused: %v", err)
	}
	e.store.SetFault(nil)
	st, ok, err := LoadState(e.stateFile("b"))
	if err != nil || !ok || st.Base == nil {
		t.Fatalf("state of b: %+v %v %v", st, ok, err)
	}
	var out Outcome
	_, err = e.start("b", diverged(1, 9), Options{Outcome: &out})
	if !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("Start of b without TakeOver: %v, want ErrOtherWriter", err)
	}
	if f, err := Fenced(e.stateFile("b"), out); err != nil || f != history.FencedNot {
		t.Errorf("Fenced %v %v, want %v", f, err, history.FencedNot)
	}
	e.mustWrite(a, 4)
	e.check()
}

// One record per send (design 6.6): a write of the head that gets no 200
// and finds the head still its base is sent again with the same bytes,
// and the state file holds one record for each send. A send refused with
// a 4xx takes off only its own record, so a first send that lands late is
// still known by its bytes. Merging the sends of the same bytes into one
// record, which the 4xx then takes off, makes a writer take its own late
// write for another writer's.
func TestStartResendsSameBytes(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	n := 0
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault {
		switch n++; n {
		case 1:
			return s3mem.Fault{Action: s3mem.Late}
		case 2:
			return s3mem.Fault{Action: s3mem.Fail, Status: 429, Code: "SlowDown"}
		}
		return s3mem.Fault{}
	}))
	cfg := e.config("a")
	var sends [][]byte
	cfg.beforeSend = func(raw []byte) error {
		if !isHeadOne(raw) {
			return nil
		}
		sends = append(sends, raw)
		if len(sends) != 3 {
			return nil
		}
		st, _, err := LoadState(cfg.StateFile)
		if err != nil {
			return err
		}
		if len(st.Attempts) != 2 || !bytes.Equal(st.Attempts[0], sends[0]) || !bytes.Equal(st.Attempts[1], sends[0]) {
			t.Errorf("the state file at the third send holds %d records, want the first send's bytes twice", len(st.Attempts))
		}
		// The first send lands now.
		return e.store.Held()[0].Release()
	}
	if _, err := e.startWith(cfg, local(1), Options{}); err != nil {
		t.Fatal(err)
	}
	for i, raw := range sends {
		if !bytes.Equal(raw, sends[0]) {
			t.Errorf("send %d: other bytes than the first", i+1)
		}
	}
	if len(sends) != 3 || e.head().Epoch != 2 || len(e.store.Versions(testPath+"/head")) != 3 {
		t.Fatalf("%d sends, epoch %d, %d versions", len(sends), e.head().Epoch, len(e.store.Versions(testPath+"/head")))
	}
	e.check()
}

// A power loss at any point of the start that makes a new replica leaves
// a state file the next start of the disk takes the head as its own with:
// each version of the state file the first start saved, put back as the
// state file after it, is a restart, never ErrOtherWriter.
func TestStartAfterEachCreateState(t *testing.T) {
	for i := 0; ; i++ {
		e := newEnv(t)
		var states [][]byte
		SetTrace(func(c FileChange) {
			if c.Kind == FileWritten && filepath.Base(filepath.Dir(c.Path)) == "a" {
				states = append(states, c.Data)
			}
		})
		e.mustStart("a", local(1), Options{})
		SetTrace(nil)
		if i >= len(states) {
			if i == 0 {
				t.Fatal("no state file saved")
			}
			return
		}
		h := e.head()
		if err := os.WriteFile(e.stateFile("a"), states[i], 0o600); err != nil {
			t.Fatal(err)
		}
		st, _, err := LoadState(e.stateFile("a"))
		if err != nil {
			t.Fatal(err)
		}
		if st.Base == nil {
			// Saved before the head was written: the start sends the
			// write that makes it again, or makes another replica.
			continue
		}
		if _, err := e.start("a", local(1), Options{}); err != nil {
			t.Fatalf("restart after state %d of %d of the start that made replica %v (%+v): %v", i+1, len(states), h.Replica, st, err)
		}
		e.check()
	}
}
