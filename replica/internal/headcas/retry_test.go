// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package headcas

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/s3mem"
)

// headOnes counts the head ones the start of cfg sends, and runs before
// each the function of its turn, from 1, when there is one.
func headOnes(cfg *Config, before map[int]func()) *int {
	n := new(int)
	cfg.beforeSend = func(raw []byte) error {
		if !isHeadOne(raw) {
			return nil
		}
		*n++
		if f := before[*n]; f != nil {
			f()
		}
		return nil
	}
	return n
}

// fencedNow is table five for the start of the machine name that did out.
func (e *env) fencedNow(name string, out *Outcome) history.Fenced {
	e.t.Helper()
	f, err := Fenced(e.stateFile(name), *out)
	if err != nil {
		e.t.Fatal(err)
	}
	return f
}

// A takeover whose head one finds that the writer before wrote a version
// of its epoch since the read starts over from the head (S2), with the
// leave of TakeOver, which binds no version, and takes over: the writer before only moved
// on, no one else took over.
func TestStartTakeoverRetriesWhenOwnerMoves(t *testing.T) {
	e := newEnv(t)
	a := e.mustStart("a", local(1), Options{})
	e.mustWrite(a, 2)
	epoch := e.head().Epoch
	cfg := e.config("b")
	sent := headOnes(&cfg, map[int]func(){1: func() { e.mustWrite(a, 3) }})
	s, err := e.startWith(cfg, local(3), Options{TakeOver: true})
	if err != nil {
		t.Fatal(err)
	}
	if h := e.head(); !s.TookOver || *sent != 2 || h.Epoch != epoch+1 || h.End.TXID != 3 {
		t.Fatalf("took over %v, %d head ones, epoch %d, end %+v", s.TookOver, *sent, h.Epoch, h.End)
	}
	if _, err := e.write(a, 4); !errors.Is(err, ErrTakenOver) {
		t.Fatalf("Write of a after the takeover: %v, want ErrTakenOver", err)
	}
	e.check()
}

// The writer before moves on before each head one: the takeover starts
// over at most 3 times, then stops with ErrOtherWriter. Every send was
// refused (412): it wrote nothing (table five).
func TestStartUnfinishedFailsFenced(t *testing.T) {
	e := newEnv(t)
	a := e.mustStart("a", local(1), Options{})
	e.mustWrite(a, 2)
	cfg := e.config("b")
	end := uint64(2)
	moves := map[int]func(){}
	for i := 1; i <= 5; i++ {
		moves[i] = func() { end++; e.mustWrite(a, end) }
	}
	sent := headOnes(&cfg, moves)
	out := new(Outcome)
	_, err := e.startWith(cfg, local(9), Options{TakeOver: true, Outcome: out})
	if !errors.Is(err, ErrOtherWriter) || *sent != 4 {
		t.Fatalf("Start: %v after %d head ones, want ErrOtherWriter after 4", err, *sent)
	}
	if f := e.fencedNow("b", out); f != history.FencedNot {
		t.Fatalf("Fenced %v, want %v", f, history.FencedNot)
	}
	e.mustWrite(a, end+1)
	e.check()
}

// Two takeovers at once: the one whose head one is refused finds the
// other's epoch, and stops with no second try. Its send was refused: it
// wrote nothing.
func TestStartTwoTakeovers(t *testing.T) {
	for _, other := range []string{"head one", "head two"} {
		e := newEnv(t)
		a := e.mustStart("a", local(1), Options{})
		e.mustWrite(a, 2)
		cfg := e.config("c")
		sent := headOnes(&cfg, map[int]func(){1: func() {
			b := e.config("b")
			if other == "head one" {
				headTwoFails(&b)
			}
			e.startWith(b, local(0), Options{RestoreIfEmpty: true})
		}})
		out := new(Outcome)
		_, err := e.startWith(cfg, local(0), Options{RestoreIfEmpty: true, Outcome: out})
		if !errors.Is(err, ErrOtherWriter) || *sent != 1 {
			t.Fatalf("%s: Start of c: %v after %d head ones, want ErrOtherWriter after 1", other, err, *sent)
		}
		if f := e.fencedNow("c", out); f != history.FencedNot {
			t.Fatalf("%s: Fenced %v, want %v", other, f, history.FencedNot)
		}
		e.check()
	}
}

// A head one answered 409, the head still the one it went over: the store
// refused it, and the same bytes go again, a send of their own, which
// lands.
func TestStart409(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	n := 0
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault {
		if n++; n == 1 {
			return s3mem.Fault{Action: s3mem.Fail, Status: 409, Code: "ConditionalRequestConflict"}
		}
		return s3mem.Fault{}
	}))
	if _, err := e.start("a", local(1), Options{}); err != nil {
		t.Fatal(err)
	}
	if st, _, _ := LoadState(e.stateFile("a")); len(st.Attempts) != 0 || len(st.Others) != 0 {
		t.Fatalf("attempts left: %d, others %d", len(st.Attempts), len(st.Others))
	}
	e.check()
}

// The store refuses every head one of a takeover with an answer that does
// not settle it: the start sends it as often as any request of a start,
// and fails, saying it may have written the head.
func TestStartHeadOneStoreDownBounded(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	puts := 0
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault {
		if puts++; puts > 100 {
			return s3mem.Fault{Action: s3mem.Fail, Status: 403, Code: "AccessDenied"}
		}
		return s3mem.Fault{Action: s3mem.Fail, Status: 503, Code: "SlowDown"}
	}))
	out := new(Outcome)
	if _, err := e.start("b", local(1), Options{TakeOver: true, Outcome: out}); err == nil {
		t.Fatal("Start with the store down: no error")
	}
	if puts > startTries {
		t.Fatalf("the head one sent %d times, want at most %d", puts, startTries)
	}
	if f := e.fencedNow("b", out); f != history.FencedMaybe {
		t.Fatalf("Fenced %v, want %v", f, history.FencedMaybe)
	}
}

// A takeover starts over because the writer before moved on, and the head
// it reads again is of another replica, made at the path since: the start
// is pinned to the replica of the first read, and does not go past
// the pin. It stops with ErrOtherWriter and writes nothing over it.
func TestStartTakeoverRetryOtherReplica(t *testing.T) {
	e := newEnv(t)
	a := e.mustStart("a", local(1), Options{})
	e.mustWrite(a, 2)
	cfg := e.config("b")
	moved := false
	headOnes(&cfg, map[int]func(){1: func() {
		e.mustWrite(a, 3)
		moved = true
	}})
	reads := 0
	var other history.ID
	e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
		if !moved || r.Op != "GET" || r.Key != testPath+"/head" {
			return s3mem.Fault{}
		}
		if reads++; reads != 2 {
			return s3mem.Fault{}
		}
		// The read of S2 again, after the one that found a's version: a
		// new replica is at the path first.
		return s3mem.Fault{Before: func() {
			other = newID()
			m, err := e.create(context.Background(), history.Layout{Path: testPath, Replica: other})
			if err != nil {
				t.Error(err)
				return
			}
			h := &m.Head
			h.Format, h.Replica, h.Version, h.Epoch = history.Format, other, 1, 1
			h.Writer = history.Writer{Lineage: newID(), Process: newID(), Attempt: newID(), Host: "c", PID: 1}
			raw, err := history.EncodeHead(*h)
			if err != nil {
				t.Error(err)
				return
			}
			e.put(testPath+"/head", raw)
		}}
	})
	if _, err := e.startWith(cfg, local(3), Options{TakeOver: true}); !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("Start b: %v, want ErrOtherWriter", err)
	}
	if h := e.head(); h.Replica != other || h.Version != 1 {
		t.Fatalf("head of replica %v, version %d: b wrote over the other replica", h.Replica, h.Version)
	}
}

// On a store that takes one write of a key a second, the head one of each
// try of a takeover comes less than a second after the writer before
// wrote the head: 429. The first try finds the next version of the writer
// before at once. Each try after finds the head still the one it read:
// the store refused it, and it goes again a second later, to find the
// next version of the writer before. The sends are counted for each try: three
// versions written meanwhile, and the takeover goes on. A fourth, and it
// stops with ErrOtherWriter, having written nothing.
func TestTakeoverRetry429PerAttempt(t *testing.T) {
	for _, writes := range []int{3, 4} {
		e := newEnv(t)
		a := e.mustStart("a", local(1), Options{})
		e.mustWrite(a, 2)
		e.store.SetModes(s3mem.Modes{RatePerKey: time.Second})
		end := uint64(2)
		moves := map[int]func(){}
		for i := 1; i <= writes; i++ {
			// The first send, and the second of each try after.
			moves[2*i-1] = func() { end++; e.mustWrite(a, end) }
		}
		cfg := e.config("b")
		sent := headOnes(&cfg, moves)
		out := new(Outcome)
		s, err := e.startWith(cfg, local(9), Options{TakeOver: true, Outcome: out})
		if writes == 3 {
			if err != nil {
				t.Fatalf("%d versions meanwhile: Start: %v after %d head ones", writes, err, *sent)
			}
			if h := e.head(); !s.TookOver || *sent != 7 || h.End.TXID != end {
				t.Fatalf("%d versions meanwhile: took over %v, %d head ones, end %d, want 7 and %d", writes, s.TookOver, *sent, h.End.TXID, end)
			}
			if _, err := e.write(a, end+1); !errors.Is(err, ErrTakenOver) {
				t.Fatalf("Write of a after the takeover: %v, want ErrTakenOver", err)
			}
		} else {
			if !errors.Is(err, ErrOtherWriter) || *sent != 7 {
				t.Fatalf("%d versions meanwhile: Start: %v after %d head ones, want ErrOtherWriter after 7", writes, err, *sent)
			}
			if f := e.fencedNow("b", out); f != history.FencedNot {
				t.Fatalf("Fenced %v, want %v", f, history.FencedNot)
			}
			e.advance(time.Second)
			e.mustWrite(a, end+1)
		}
		e.check()
	}
}
