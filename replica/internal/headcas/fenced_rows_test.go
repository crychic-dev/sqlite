// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package headcas

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/s3mem"
)

// failing is a local database whose decision fails: a start over it stops
// at S4, before it writes.
func failing(err error) Local {
	return Local{Decide: func(context.Context, history.Meta, bool) (Mode, error) { return 0, err }}
}

// A start that wrote its head one and failed: the next start reads that
// head, its own with its last run open, and fails before it writes. The
// disk wrote the head (table five, row 1).
func TestStartFencedAfterOwnHead1(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	failFence(e)
	var out Outcome
	if _, err := e.start("a", local(1), Options{Outcome: &out}); err == nil {
		t.Fatal("Start with its fence refused: no error")
	}
	if f := e.fenced("a", out); f != history.FencedWrote {
		t.Fatalf("Fenced after the head one %v, want written", f)
	}
	e.store.SetFault(nil)
	if h := e.head(); !h.Runs[len(h.Runs)-1].Open() {
		t.Fatalf("runs %+v, want the head one", h.Runs)
	}
	failed := errors.New("the local database")
	out = Outcome{}
	if _, err := e.start("a", failing(failed), Options{Outcome: &out}); !errors.Is(err, failed) {
		t.Fatalf("Start again: %v", err)
	}
	if f := e.fenced("a", out); f != history.FencedWrote {
		t.Fatalf("Fenced over its head one %v, want written", f)
	}
}

// A restart over its own head whose last run is closed, that fails before
// it writes, changed nothing: the writer of that head is this disk, and
// it is not fenced by this start (table five, row 2).
func TestStartFencedOwnClosedHeadNotWritten(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	if h := e.head(); h.Runs[len(h.Runs)-1].Open() {
		t.Fatalf("runs %+v, want a closed head", h.Runs)
	}
	failed := errors.New("the local database")
	var out Outcome
	if _, err := e.start("a", failing(failed), Options{Outcome: &out}); !errors.Is(err, failed) {
		t.Fatalf("Start again: %v", err)
	}
	if f := e.fenced("a", out); f != history.FencedNot {
		t.Fatalf("Fenced %v, want not written", f)
	}
}

// A write of the head this disk sent to another URL, whose outcome it does
// not know, may still land there: a start here that is refused says the
// disk may have written (table five, row 3).
func TestStartFencedOtherURL(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	st := State{Lineage: newID(), URL: "s3://another/bucket", Replica: newID(),
		Base: &Base{Version: 4, Owned: true}, Attempts: [][]byte{[]byte("a write of the head")}}
	if err := SaveState(e.stateFile("b"), st); err != nil {
		t.Fatal(err)
	}
	var out Outcome
	if _, err := e.start("b", local(1), Options{Outcome: &out}); !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("Start b: %v, want ErrOtherWriter", err)
	}
	if f := e.fenced("b", out); f != history.FencedMaybe {
		t.Fatalf("Fenced %v, want maybe written", f)
	}
}

// The same for a write that makes the head of a replica at another URL.
func TestStartFencedCreateOtherURL(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	st := State{Lineage: newID(), Creating: &Creating{URL: "s3://another/bucket", Replica: newID()},
		Attempts: [][]byte{[]byte("a write that makes the head")}}
	if err := SaveState(e.stateFile("b"), st); err != nil {
		t.Fatal(err)
	}
	var out Outcome
	if _, err := e.start("b", local(1), Options{Outcome: &out}); !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("Start b: %v, want ErrOtherWriter", err)
	}
	if f := e.fenced("b", out); f != history.FencedMaybe {
		t.Fatalf("Fenced %v, want maybe written", f)
	}
}

// A takeover that recorded the head of the writer before as its base, and
// its head one, and died before it sent it: the base is not this disk's,
// and the next start with no token is refused. The head one recorded may
// have been sent: the disk may have written (table five, row 3).
func TestStartRecordedBaseNotOwn(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	token := e.refused("b", local(1))
	cfg := e.config("b")
	killed := errors.New("killed before the send")
	cfg.beforeSend = func([]byte) error { return killed }
	if _, err := e.startWith(cfg, local(1), Options{TakeOver: token}); !errors.Is(err, killed) {
		t.Fatalf("Start b: %v", err)
	}
	st, _, err := LoadState(e.stateFile("b"))
	if err != nil {
		t.Fatal(err)
	}
	if st.Base == nil || st.Base.Owned || len(st.Attempts) != 1 {
		t.Fatalf("state file: base %+v, %d attempts", st.Base, len(st.Attempts))
	}
	var out Outcome
	if _, err := e.start("b", local(1), Options{Outcome: &out}); !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("Start b again: %v, want ErrOtherWriter", err)
	}
	if f := e.fenced("b", out); f != history.FencedMaybe {
		t.Fatalf("Fenced %v, want maybe written", f)
	}
}

// A write that makes the head, recorded and not known to be sent, counts
// as sent: a start that fails before it is known says the disk may have
// written, and so does the next that fails before it sends it again.
func TestStartRecordedCreateCountsAsSent(t *testing.T) {
	e := newEnv(t)
	cfg := e.config("a")
	killed := errors.New("killed before the send")
	cfg.beforeSend = func([]byte) error { return killed }
	var out Outcome
	if _, err := e.startWith(cfg, local(1), Options{Outcome: &out}); !errors.Is(err, killed) {
		t.Fatalf("Start a: %v", err)
	}
	if f := e.fenced("a", out); f != history.FencedMaybe {
		t.Fatalf("Fenced %v, want maybe written", f)
	}
	e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
		return s3mem.Fault{Action: s3mem.Fail, Status: 403, Code: "AccessDenied"}
	})
	out = Outcome{}
	if _, err := e.start("a", local(1), Options{Outcome: &out}); err == nil {
		t.Fatal("Start a with the store refusing: no error")
	}
	if f := e.fenced("a", out); f != history.FencedMaybe {
		t.Fatalf("Fenced again %v, want maybe written", f)
	}
}

// A maintenance write this disk confirmed is settled (its attempt is
// dropped as it is confirmed): after a takeover, a start that is refused
// says the disk did not write. One whose outcome is not known may still
// land: the disk may have written (table five, design 6.6).
func TestStartFencedIgnoresMaintAttempt(t *testing.T) {
	for _, settled := range []bool{true, false} {
		e := newEnv(t)
		c := e.mustStart("a", local(1), Options{})
		e.mustWrite(c, 2)
		want := history.FencedNot
		if !settled {
			e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault { return s3mem.Fault{Action: s3mem.Late} }))
			if _, err := e.write(c, 3); !errors.Is(err, ErrNotConfirmed) {
				t.Fatalf("Write: %v", err)
			}
			e.store.SetFault(nil)
			want = history.FencedMaybe
		}
		st, _, err := LoadState(e.stateFile("a"))
		if err != nil {
			t.Fatal(err)
		}
		if got := len(st.Attempts) == 0; got != settled {
			t.Fatalf("settled %v: %d attempts in the state file", settled, len(st.Attempts))
		}
		e.mustStart("b", local(1), Options{TakeOver: e.refused("b", local(1))})
		var out Outcome
		if _, err := e.start("a", local(1), Options{Outcome: &out}); !errors.Is(err, ErrOtherWriter) {
			t.Fatalf("settled %v: Start a: %v, want ErrOtherWriter", settled, err)
		}
		if f := e.fenced("a", out); f != want {
			t.Fatalf("settled %v: Fenced %v, want %v", settled, f, want)
		}
	}
}

// The head one of a takeover by b got no answer and landed late, and c
// took the replica over on top of it before b's next send: b stops with
// ErrOtherWriter, and its head one may have stopped the writer before, so
// Fenced says so. The head of c is of a later epoch, which proves nothing
// about b's head one.
func TestTakeoverLandedThenOverwritten(t *testing.T) {
	e := newEnv(t)
	a := e.mustStart("a", local(1), Options{})
	e.mustWrite(a, 2)
	cfg := e.config("b")
	sent := headOnes(&cfg, map[int]func(){2: func() {
		e.store.SetFault(nil)
		held := e.store.Held()
		if len(held) != 1 {
			t.Fatalf("%d writes held, want the head one of b", len(held))
		}
		if err := held[0].Release(); err != nil {
			t.Fatalf("the head one of b: %v", err)
		}
		e.mustStart("c", local(2), Options{TakeOver: true})
	}})
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault { return s3mem.Fault{Action: s3mem.Late} }))
	out := new(Outcome)
	_, err := e.startWith(cfg, local(2), Options{TakeOver: true, Outcome: out})
	if *sent != 2 {
		t.Fatalf("%d head ones of b, want the one held and one more", *sent)
	}
	if !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("Start of b: %v, want ErrOtherWriter", err)
	}
	if f := e.fenced("b", *out); f != history.FencedMaybe {
		t.Fatalf("Fenced %v, want %v", f, history.FencedMaybe)
	}
	e.check()
}

// A machine made from an image of a disk has the state file of the
// original, which holds a maintenance write of the head that got no answer
// and landed once the image was taken. The original writes on in the same
// epoch, and the takeover by the image finds the head moved on before each
// of its head ones: it stops with ErrOtherWriter. A later version of the
// same epoch does not prove that the maintenance write never landed: it
// did, and Fenced says the image may have written.
func TestFencedImageMaintenanceLanded(t *testing.T) {
	e := newEnv(t)
	a := e.mustStart("a", local(1), Options{})
	e.mustWrite(a, 2)
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault { return s3mem.Fault{Action: s3mem.Late} }))
	if _, err := e.write(a, 2); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("the maintenance write: %v, want ErrNotConfirmed", err)
	}
	e.store.SetFault(nil)
	raw, err := os.ReadFile(e.stateFile("a"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(e.stateFile("b"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	held := e.store.Held()
	if len(held) != 1 {
		t.Fatalf("%d writes held, want the maintenance write", len(held))
	}
	if err := held[0].Release(); err != nil {
		t.Fatal(err)
	}
	// The original learns that its write landed, and writes two versions.
	if _, err := e.write(a, 3); err != nil {
		t.Fatal(err)
	}
	end := uint64(2)
	for range 2 {
		end++
		e.mustWrite(a, end)
	}
	cfg := e.config("b")
	moves := map[int]func(){}
	for i := 1; i <= 4; i++ {
		moves[i] = func() { end++; e.mustWrite(a, end) }
	}
	sent := headOnes(&cfg, moves)
	out := new(Outcome)
	_, err = e.startWith(cfg, local(0), Options{TakeOver: true, Restore: true, Outcome: out})
	if !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("Start of the image: %v after %d head ones, want ErrOtherWriter", err, *sent)
	}
	if f := e.fencedNow("b", out); f != history.FencedMaybe {
		t.Fatalf("Fenced %v, want %v", f, history.FencedMaybe)
	}
	e.check()
}
