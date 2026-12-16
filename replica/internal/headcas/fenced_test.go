// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package headcas

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/s3mem"
)

// fenced is table five for the start of the machine name that did o.
func (e *env) fenced(name string, o Outcome) history.Fenced {
	e.t.Helper()
	f, err := Fenced(e.stateFile(name), o)
	if err != nil {
		e.t.Fatal(err)
	}
	return f
}

// refused checks that the machine name gets ErrOtherWriter, as it does
// before a restore takes the replica over (TakeOver).
func (e *env) refused(name string, l Local) bool {
	e.t.Helper()
	_, err := e.start(name, l, Options{})
	var ow *OtherWriterError
	if !errors.As(err, &ow) {
		e.t.Fatalf("Start %s: %v, want ErrOtherWriter", name, err)
	}
	return true
}

// giveUp is cfg with a Sleep that gives the start up the first time it
// waits to send again: as a process killed there.
func (e *env) giveUp(cfg Config) (Config, context.Context) {
	ctx, cancel := context.WithCancel(context.Background())
	e.t.Cleanup(cancel)
	cfg.Sleep = func(ctx context.Context, d time.Duration) error {
		if d == probeGap {
			return e.sleep(ctx, d)
		}
		cancel()
		return context.Canceled
	}
	return cfg, ctx
}

// A start that is refused, and never sent a write of the head, and whose
// disk has none of unknown outcome, did not change the head.
func TestFencedRefusedNotWritten(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	var out Outcome
	if _, err := e.start("b", local(1), Options{Outcome: &out}); !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("Start b: %v", err)
	}
	if f := e.fenced("b", out); f != history.FencedNot {
		t.Fatalf("Fenced %v, want not written", f)
	}
}

// The write that makes the head landed and its answer was lost, and
// another machine took the replica over and wrote a version before this
// start read the head: this disk wrote a head, whatever came after.
func TestCreateLostReplyThenOtherWriterAdvances(t *testing.T) {
	e := newEnv(t)
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault { return s3mem.Fault{Action: s3mem.Late} }))
	cfg := e.config("b")
	n := 0
	cfg.beforeSend = func([]byte) error {
		if n++; n != 2 {
			return nil
		}
		e.store.SetFault(nil)
		held := e.store.Held()
		if len(held) != 1 {
			t.Fatalf("%d held", len(held))
		}
		if err := held[0].Release(); err != nil {
			t.Fatal(err)
		}
		e.mustStart("a", local(1), Options{TakeOver: e.refused("a", local(1))})
		return nil
	}
	var out Outcome
	_, err := Start(context.Background(), cfg, local(1), Options{Outcome: &out}, e.create)
	if !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("Start b: %v, want ErrOtherWriter", err)
	}
	if f := e.fenced("b", out); f != history.FencedWrote {
		t.Fatalf("Fenced %v, want written", f)
	}
}

// A takeover whose write had no answer, and the start gave up: it may have
// landed. It lands, and the next start of the disk, which reads it as the
// head, fails before it writes: the disk wrote the head.
func TestStartFencedAfterOwnedBase(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	token := e.refused("b", local(1))
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault { return s3mem.Fault{Action: s3mem.Late} }))
	cfg, ctx := e.giveUp(e.config("b"))
	var out Outcome
	if _, err := Start(ctx, cfg, local(1), Options{TakeOver: token, Outcome: &out}, e.create); err == nil {
		t.Fatal("Start b with its write held: no error")
	}
	if f := e.fenced("b", out); f != history.FencedMaybe {
		t.Fatalf("Fenced after the write held %v, want maybe written", f)
	}
	e.store.SetFault(nil)
	held := e.store.Held()
	if len(held) != 1 {
		t.Fatalf("%d held", len(held))
	}
	if err := held[0].Release(); err != nil {
		t.Fatal(err)
	}
	failed := errors.New("the local database")
	l := Local{Decide: func(context.Context, history.Meta, bool) (Mode, error) { return 0, failed }}
	out = Outcome{}
	if _, err := e.start("b", l, Options{Outcome: &out}); !errors.Is(err, failed) {
		t.Fatalf("Start b again: %v", err)
	}
	if f := e.fenced("b", out); f != history.FencedWrote {
		t.Fatalf("Fenced %v, want written", f)
	}
}

// The takeover of a disk landed, unanswered. The next start reads it as
// the head, and its own write is refused (a 4xx, which never lands) until
// it gives up: that write is settled, and the disk still wrote the head.
func TestFencedAfterEarlierTakeoverDropped(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	token := e.refused("b", local(1))
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault { return s3mem.Fault{Action: s3mem.Late} }))
	cfg, ctx := e.giveUp(e.config("b"))
	if _, err := Start(ctx, cfg, local(1), Options{TakeOver: token}, e.create); err == nil {
		t.Fatal("Start b with its write held: no error")
	}
	e.store.SetFault(nil)
	if err := e.store.Held()[0].Release(); err != nil {
		t.Fatal(err)
	}
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault {
		return s3mem.Fault{Action: s3mem.Fail, Status: 403, Code: "AccessDenied"}
	}))
	cfg, ctx = e.giveUp(e.config("b"))
	var out Outcome
	if _, err := Start(ctx, cfg, local(1), Options{Outcome: &out}, e.create); err == nil {
		t.Fatal("Start b with its write refused: no error")
	}
	if out.Sent {
		t.Error("a write refused with 403 is taken as on its way")
	}
	if f := e.fenced("b", out); f != history.FencedWrote {
		t.Fatalf("Fenced %v, want written", f)
	}
}

// A takeover whose write is refused each time because the writer it takes
// over wrote meanwhile (412), until it gives up, changed nothing: its
// error says so.
func TestFencedTakeoverRefusedNotWritten(t *testing.T) {
	e := newEnv(t)
	a := e.mustStart("a", local(1), Options{})
	token := e.refused("b", local(1))
	cfg := e.config("b")
	end := uint64(1)
	cfg.beforeSend = func([]byte) error { end++; _, err := e.write(a, end); return err }
	var out Outcome
	if _, err := e.startWith(cfg, local(1), Options{TakeOver: token, Outcome: &out}); !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("Start b: %v, want ErrOtherWriter", err)
	}
	if f := e.fenced("b", out); f != history.FencedNot {
		t.Fatalf("Fenced %v, want not written", f)
	}
}

// A takeover whose writes got no answer and did nothing, while the writer
// it takes over wrote a version of the same epoch before each: the head
// read after each proves it can never land (design 6.6, the fourth way).
func TestFencedTakeoverOverwrittenBaseNotWritten(t *testing.T) {
	e := newEnv(t)
	a := e.mustStart("a", local(1), Options{})
	token := e.refused("b", local(1))
	e.store.SetFault(headWrites(func(r s3mem.Request) s3mem.Fault {
		if r.IfMatch != "" && e.isTakeover(r.Body) {
			return s3mem.Fault{Action: s3mem.Drop}
		}
		return s3mem.Fault{}
	}))
	cfg, ctx := e.giveUp(e.config("b"))
	end := uint64(1)
	cfg.beforeSend = func([]byte) error { end++; _, err := e.write(a, end); return err }
	var out Outcome
	if _, err := Start(ctx, cfg, local(1), Options{TakeOver: token, Outcome: &out}, e.create); !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("Start b: %v, want ErrOtherWriter", err)
	}
	if f := e.fenced("b", out); f != history.FencedNot {
		t.Fatalf("Fenced %v, want not written", f)
	}
}

// isTakeover says the write b is one of the machine b.
func (e *env) isTakeover(b []byte) bool {
	h, err := history.DecodeHead(b)
	return err == nil && h.Writer.Host == "b"
}

// A start whose write of the new epoch landed and that died before any
// other write, once with its answer, once without: the next start marks
// where it began over that epoch, and the marks stay valid (item 18).
func TestStartMarkAfterCrashBetweenWrites(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	e.mustStart("a", local(1), Options{})
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault { return s3mem.Fault{Action: s3mem.Late} }))
	cfg, ctx := e.giveUp(e.config("a"))
	if _, err := Start(ctx, cfg, local(1), Options{}, e.create); err == nil {
		t.Fatal("Start with its write held: no error")
	}
	e.store.SetFault(nil)
	if err := e.store.Held()[0].Release(); err != nil {
		t.Fatal(err)
	}
	e.mustStart("a", local(1), Options{})
	h := e.head()
	if h.Epoch != 4 {
		t.Fatalf("epoch %d, want 4", h.Epoch)
	}
	// One mark at TXID 1 spans the epochs that began there.
	if !slices.ContainsFunc(h.Marks, func(m history.Mark) bool { return m.TXID == 1 && m.Start == history.Span{From: 1, To: 4} }) {
		t.Errorf("no start mark of epochs 1 to 4 at TXID 1: %+v", h.Marks)
	}
	e.check()
}

// A disk began a replica at an empty path and died before it wrote its
// head. Another made a replica there, wrote to it, and its head was then
// deleted. The disk starts again: it lists the path first, finds that
// replica, and makes no head over it (item 22).
func TestNoHeadListsBeforeCreate(t *testing.T) {
	e := newEnv(t)
	cfg := e.config("a")
	killed := errors.New("killed")
	cfg.beforeCreate = func() error { return killed }
	if _, err := Start(context.Background(), cfg, local(1), Options{}, e.create); !errors.Is(err, killed) {
		t.Fatalf("Start a: %v", err)
	}
	b := e.mustStart("b", local(1), Options{})
	e.put(b.Layout().Log(e.head().End.Seq+1), []byte("the data object of TXID 2"))
	e.mustWrite(b, 2)
	if err := e.store.Delete(context.Background(), testPath+"/head"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.start("a", local(1), Options{}); !errors.Is(err, ErrHeadMissing) {
		t.Fatalf("Start a again: %v, want ErrHeadMissing", err)
	}
	if _, _, ok := e.store.Object(testPath + "/head"); ok {
		t.Fatal("a made a head over the replica of b")
	}
}
