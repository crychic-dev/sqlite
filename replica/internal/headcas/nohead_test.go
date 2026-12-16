// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package headcas

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/s3mem"
)

// halfMade is a start of the machine name that uploaded what a new replica
// puts before its head, and died: before its head was recorded (sent
// false), or after, before it sent it. It gives the ID of that replica.
func (e *env) halfMade(name string, sent bool) history.ID {
	e.t.Helper()
	cfg := e.config(name)
	var id history.ID
	if sent {
		cfg.beforeSend = func(raw []byte) error {
			h, err := history.DecodeHead(raw)
			if err != nil {
				e.t.Fatal(err)
			}
			id = h.Replica
			return errCrash
		}
	} else {
		create := e.create
		if _, err := Start(context.Background(), cfg, local(1), Options{}, func(ctx context.Context, l history.Layout) (history.Meta, error) {
			id = l.Replica
			if _, err := create(ctx, l); err != nil {
				return history.Meta{}, err
			}
			return history.Meta{}, errCrash
		}); !errors.Is(err, errCrash) {
			e.t.Fatalf("Start %s: %v", name, err)
		}
		return id
	}
	if _, err := e.startWith(cfg, local(1), Options{}); !errors.Is(err, errCrash) {
		e.t.Fatalf("Start %s: %v", name, err)
	}
	return id
}

// objectsOf are the keys of the replica id.
func (e *env) objectsOf(id history.ID) []string {
	return e.keysUnder(testPath + "/" + id.String() + "/")
}

// The head is missing (404): the branch the start takes is table two,
// rows 1 to 4, over what the state file says and a LIST of the path
// (design 5.9).
func TestStartNoHeadBranches(t *testing.T) {
	// Only what a new replica puts before its head, of another machine
	// that died there, such as one with no disk of its own: not a replica
	// that had a head. A new replica, with an ID of its own, and the
	// objects there are left as they are (row 4).
	t.Run("create only of another disk", func(t *testing.T) {
		e := newEnv(t)
		x := e.halfMade("x", false)
		left := e.objectsOf(x)
		if len(left) == 0 {
			t.Fatal("the start of x left nothing")
		}
		s, err := e.start("a", local(1), Options{})
		if err != nil || s.Mode != Created {
			t.Fatalf("Start a: %v", err)
		}
		if id := e.head().Replica; id == x {
			t.Fatalf("the new replica took the ID %s of the one half made", x)
		}
		if got := e.objectsOf(x); !slices.Equal(got, left) {
			t.Fatalf("objects of %s: %v, were %v", x, got, left)
		}
		e.check()
	})

	// The same, with the write that makes the head of x recorded and not
	// sent: another disk's create is no reason to stop.
	t.Run("create only of another disk, recorded", func(t *testing.T) {
		e := newEnv(t)
		x := e.halfMade("x", true)
		s, err := e.start("a", local(1), Options{})
		if err != nil || s.Mode != Created || e.head().Replica == x {
			t.Fatalf("Start a: %v", err)
		}
	})

	// A replica half made here, its head not recorded, and one half made
	// by another disk: a new ID (row 2).
	t.Run("half made here", func(t *testing.T) {
		e := newEnv(t)
		x := e.halfMade("x", false)
		a := e.halfMade("a", false)
		s, err := e.start("a", local(1), Options{})
		if err != nil || s.Mode != Created {
			t.Fatalf("Start a: %v", err)
		}
		if id := e.head().Replica; id == x || id == a {
			t.Fatalf("the new replica took the ID %s of one half made", id)
		}
	})

	// The state file records a replica at this URL, and only what a new
	// replica puts before its head is there: the head of the replica of
	// this disk is gone (row 3b).
	t.Run("recorded here", func(t *testing.T) {
		e := newEnv(t)
		e.mustStart("a", local(1), Options{})
		if err := e.store.Delete(context.Background(), testPath+"/head"); err != nil {
			t.Fatal(err)
		}
		if _, err := e.start("a", local(1), Options{}); !errors.Is(err, ErrHeadMissing) {
			t.Fatalf("Start a: %v, want ErrHeadMissing", err)
		}
	})

	// Another machine makes the head between the read that found none
	// and the LIST: the head is read again, and the start goes the way
	// of a head that is there. It neither stops with ErrHeadMissing nor
	// makes a head of its own.
	t.Run("made between the read and the list", func(t *testing.T) {
		e := newEnv(t)
		made := false
		e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
			if r.Op != "LIST" || made || strings.Contains(r.Key, "/probe/") {
				return s3mem.Fault{}
			}
			made = true
			return s3mem.Fault{Before: func() {
				e.store.SetFault(nil)
				e.mustStart("b", local(1), Options{})
			}}
		})
		if _, err := e.start("a", local(1), Options{}); !errors.Is(err, ErrOtherWriter) {
			t.Fatalf("Start a: %v, want ErrOtherWriter", err)
		}
		if v := e.store.Versions(testPath + "/head"); len(v) != 1 {
			t.Fatalf("%d versions of the head, want the one of b", len(v))
		}
	})

	// The same with objects that only a replica with a head puts, which
	// would stop the start with ErrHeadMissing: the read again finds the
	// head first.
	t.Run("made with more between the read and the list", func(t *testing.T) {
		e := newEnv(t)
		made := false
		e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
			if r.Op != "LIST" || made || strings.Contains(r.Key, "/probe/") {
				return s3mem.Fault{}
			}
			made = true
			return s3mem.Fault{Before: func() {
				e.store.SetFault(nil)
				b := e.mustStart("b", local(1), Options{})
				e.put(b.Layout().Log(e.head().End.Seq+1), []byte("the data object of TXID 2"))
				e.mustWrite(b, 2)
			}}
		})
		if _, err := e.start("a", local(1), Options{}); !errors.Is(err, ErrOtherWriter) {
			t.Fatalf("Start a: %v, want ErrOtherWriter", err)
		}
	})
}

// The write that makes the head of a replica this disk recorded landed
// late, unseen here, another machine took the replica over and wrote it
// on, and the head went missing. The objects of that replica are more
// than a new replica puts before its head: the head is gone, and the
// write recorded is never sent again over it (row 3a).
func TestStartNoHeadOwnCreateWentOn(t *testing.T) {
	e := newEnv(t)
	crashBeforeCreate(t, e)
	st, _, err := LoadState(e.stateFile("a"))
	if err != nil || st.Creating == nil || len(st.Attempts) != 1 {
		t.Fatalf("state file: %+v %v", st, err)
	}
	e.put(testPath+"/head", st.Attempts[0]) // the write lands late
	b := e.mustStart("b", local(1), Options{TakeOver: e.refused("b", local(1))})
	e.put(b.Layout().Log(e.head().End.Seq+1), []byte("the data object of TXID 2"))
	e.mustWrite(b, 2)
	if err := e.store.Delete(context.Background(), testPath+"/head"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.start("a", local(1), Options{}); !errors.Is(err, ErrHeadMissing) {
		t.Fatalf("Start a: %v, want ErrHeadMissing", err)
	}
	if _, _, ok := e.store.Object(testPath + "/head"); ok {
		t.Fatal("a wrote a head over the replica b wrote on")
	}
}
