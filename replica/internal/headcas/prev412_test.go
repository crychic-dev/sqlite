// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package headcas

import (
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/s3mem"
)

// tookOverLate is a takeover by b whose head one is held by the store, and
// a start that gave up: the head one of a process before, which lands
// later. It gives the TakeOver of the restore that goes on.
func (e *env) tookOverLate() bool {
	e.t.Helper()
	e.mustStart("a", local(1), Options{})
	token := e.refused("b", local(1))
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault { return s3mem.Fault{Action: s3mem.Late} }))
	cfg, ctx := e.giveUp(e.config("b"))
	if _, err := Start(ctx, cfg, local(1), Options{TakeOver: token}, e.create); err == nil {
		e.t.Fatal("Start b with its head one held: no error")
	}
	e.store.SetFault(nil)
	if n := len(e.store.Held()); n != 1 {
		e.t.Fatalf("%d held", n)
	}
	return token
}

// The head one of a process before of this disk lands just before the
// head one of this start, whose first read of the head was the version it
// went over: this head one gets 412, the read after it finds the one
// before, which the start takes for its own and is pinned to. It starts
// over from it, a head of this disk, and goes on as a restart, though its
// epoch is past the first read (design 5.3, S6).
func TestStartOwnPreviousAttempt412(t *testing.T) {
	e := newEnv(t)
	token := e.tookOverLate()
	cfg := e.config("b")
	cfg.beforeSend = once(e.store.Held()[0].Release)
	if _, err := e.startWith(cfg, local(1), Options{TakeOver: token}); err != nil {
		t.Fatalf("Start b again: %v", err)
	}
	if h := e.head(); h.Epoch != 3 || h.Runs[len(h.Runs)-1].Open() {
		t.Fatalf("epoch %d, runs %+v, want the head two of epoch 3", h.Epoch, h.Runs)
	}
	e.check()
}

// The same, and another machine goes on from the head one this start
// took for its own before the start reads it again: a version of the same
// epoch past the pin, not this disk's. The start stops with ErrOtherWriter
// and does not go past it.
func TestStartOwnPreviousAttempt412PinnedMovedOn(t *testing.T) {
	e := newEnv(t)
	token := e.tookOverLate()
	cfg := e.config("b")
	released := false
	cfg.beforeSend = func([]byte) error {
		if !released {
			released = true
			return e.store.Held()[0].Release()
		}
		return nil
	}
	reads := 0
	e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
		if !released || r.Op != "GET" || r.Key != testPath+"/head" {
			return s3mem.Fault{}
		}
		if reads++; reads != 2 {
			return s3mem.Fault{}
		}
		// The read of the head again after the one that found the head
		// one before: a version over it of the same epoch comes first.
		return s3mem.Fault{Before: func() {
			raw, _, ok := e.store.Object(testPath + "/head")
			if !ok {
				t.Error("no head")
				return
			}
			h, err := history.DecodeHead(raw)
			if err != nil {
				t.Error(err)
				return
			}
			h.Version, h.Prev = h.Version+1, sha256.Sum256(raw)
			h.Writer.Host = "c"
			b, err := history.EncodeHead(h)
			if err != nil {
				t.Error(err)
				return
			}
			e.put(testPath+"/head", b)
		}}
	})
	var out Outcome
	_, err := e.startWith(cfg, local(1), Options{TakeOver: token, Outcome: &out})
	if !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("Start b again: %v, want ErrOtherWriter", err)
	}
	// The head one it took for its own landed: the disk wrote the head.
	if f := e.fenced("b", out); f != history.FencedWrote {
		t.Fatalf("Fenced %v, want written", f)
	}
	if h := e.head(); h.Writer.Host != "c" || h.Epoch != 2 {
		t.Fatalf("head of %s, epoch %d: the start went past it", h.Writer.Host, h.Epoch)
	}
}
