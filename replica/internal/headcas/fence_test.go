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
	"sync"
	"testing"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
	"github.com/liustack/sqlite/replica/internal/s3mem"
)

// isHeadOne says raw is a head one: its last run is open.
func isHeadOne(raw []byte) bool {
	h, err := history.DecodeHead(raw)
	return err == nil && h.Runs[len(h.Runs)-1].Open()
}

// fenceAt reads the fence at the log key seq.
func (e *env) fenceAt(seq uint64) lsr.Fence {
	e.t.Helper()
	b, _, err := e.store.GetObject(context.Background(), e.layoutOf().Log(seq), 1<<10)
	if err != nil {
		e.t.Fatal(err)
	}
	f, err := lsr.DecodeFence(b)
	if err != nil {
		e.t.Fatal(err)
	}
	return f
}

// counted is a local that counts the calls of its Decide.
func counted(l Local, n *int) Local {
	d := l.Decide
	l.Decide = func(ctx context.Context, m history.Meta, takeOver bool) (Mode, error) {
		*n++
		return d(ctx, m, takeOver)
	}
	return l
}

// A start writes the head one, the fence of its epoch at the key after
// the end, and the head two, which closes its run on the fence and marks
// the start. The writer then goes on after the fence.
func TestStartFence(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	n := len(e.store.Versions(testPath + "/head"))
	c := e.mustStart("a", local(1), Options{})
	if got := len(e.store.Versions(testPath+"/head")) - n; got != 2 {
		t.Fatalf("%d writes of the head, want 2", got)
	}
	h := e.head()
	r := h.Runs[len(h.Runs)-1]
	if h.Epoch != 2 || r.Epoch != 2 || r.Open() || r.FLo != 1 || r.FHi != 1 || r.Lo != 2 || !r.Empty() {
		t.Fatalf("epoch %d, runs %+v", h.Epoch, h.Runs)
	}
	if h.End != (history.Point{Seq: 1, TXID: 1, State: st(1), Time: 1000}) {
		t.Fatalf("end %+v", h.End)
	}
	if !slices.ContainsFunc(h.Marks, func(m history.Mark) bool { return m.TXID == 1 && m.Start == history.Span{From: 1, To: 2} }) {
		t.Fatalf("marks %+v", h.Marks)
	}
	st0, _, _ := LoadState(e.stateFile("a"))
	f := e.fenceAt(1)
	if f.Replica != h.Replica || f.Epoch != 2 || f.TXID != 1 || f.State != st(1) || f.Lineage != st0.Lineage {
		t.Fatalf("fence %+v", f)
	}
	info, err := e.store.Head(context.Background(), e.layoutOf().Log(1))
	if err != nil || info.Metadata[metaEpoch] != "2" || info.Metadata[metaSHA256] == "" {
		t.Fatalf("metadata of the fence %+v, %v", info.Metadata, err)
	}
	e.mustWrite(c, 2)
	if h := e.head(); h.End.Seq != 2 || h.End.TXID != 2 {
		t.Fatalf("end after a write %+v", h.End)
	}
	e.check()
}

// inWay puts b at the log key seq just before the next start puts its
// fence there, and runs also, if given.
func inWay(e *env, seq uint64, b []byte, also func()) {
	inWayAll(e, map[uint64][]byte{seq: b}, also)
}

// inWayAll is inWay at each key of objs.
func inWayAll(e *env, objs map[uint64][]byte, also func()) {
	var mu sync.Mutex
	done := map[uint64]bool{}
	l := e.layoutOf()
	e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
		for seq, b := range objs {
			if r.Op == "PUT" && r.Key == l.Log(seq) {
				return s3mem.Fault{Before: func() {
					// The put below comes back here: done is set first.
					mu.Lock()
					again := done[seq]
					done[seq] = true
					mu.Unlock()
					if again {
						return
					}
					e.putLog(seq, b)
					if also != nil {
						also()
					}
				}}
			}
		}
		return s3mem.Fault{}
	})
}

// A late PUT of the process before on this disk lands where the fence goes:
// the start reads the head, finds its head one, adopts the object and puts its
// fence at the key after. The database is decided again over the end
// that moved.
func TestStartAdoptsLatePut(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	id := e.head().Replica
	late := dataFile(t, id, 2, st(1), st(2), 2000)
	inWay(e, 1, late, nil)
	calls := 0
	s, err := e.start("a", counted(holding(local(2), late), &calls), Options{})
	if err != nil {
		t.Fatal(err)
	}
	h := e.head()
	if h.End != (history.Point{Seq: 2, TXID: 2, State: st(2), Time: 2000}) || s.Mode != Resume || calls != 2 {
		t.Fatalf("end %+v, mode %v, %d decisions", h.End, s.Mode, calls)
	}
	if f := e.fenceAt(2); f.Epoch != 2 || f.TXID != 2 || f.State != st(2) {
		t.Fatalf("fence %+v", f)
	}
	if !slices.ContainsFunc(h.Marks, func(m history.Mark) bool { return m.TXID == 2 && m.Start == history.Span{From: 1, To: 2} }) {
		t.Fatalf("marks %+v", h.Marks)
	}
	e.check()
}

// The object in the way is adopted only while the head is the head one:
// another writer wrote the head meanwhile, and the start stops with
// ErrTakenOver.
func TestStartAdoptChecksHead(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	id := e.head().Replica
	first := e.store.Versions(testPath + "/head")[0].Body
	inWay(e, 1, dataFile(t, id, 2, st(1), st(2), 2000), func() { e.put(testPath+"/head", first) })
	if _, err := e.start("a", local(2), Options{}); !errors.Is(err, ErrTakenOver) {
		t.Fatalf("Start: %v, want ErrTakenOver", err)
	}
}

// A fence of the epoch of the start, or a later one, where its fence goes:
// another start, ErrTakenOver.
func TestStartFenceNewerEpoch(t *testing.T) {
	for _, epoch := range []uint64{2, 3} {
		e := newEnv(t)
		e.mustStart("a", local(1), Options{})
		id := e.head().Replica
		inWay(e, 1, fenceOf(t, id, epoch, 1, st(1)), nil)
		if _, err := e.start("a", local(1), Options{}); !errors.Is(err, ErrTakenOver) {
			t.Fatalf("a fence of epoch %d: %v, want ErrTakenOver", epoch, err)
		}
	}
}

// An object in the way that does not follow the end: the head read again
// is the head one, ErrBroken. The head one was written: Fenced says so.
func TestStartFenceInWayBroken(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	id := e.head().Replica
	inWay(e, 1, dataFile(t, id, 3, st(2), st(3), 3000), nil)
	out := new(Outcome)
	if _, err := e.start("a", local(1), Options{Outcome: out}); !errors.Is(err, ErrBroken) {
		t.Fatalf("Start: %v, want ErrBroken", err)
	}
	if f, ferr := Fenced(e.stateFile("a"), *out); ferr != nil || f != history.FencedWrote {
		t.Fatalf("Fenced %v %v, want %v", f, ferr, history.FencedWrote)
	}
}

// failFence makes every write of a fence fail for good.
func failFence(e *env) {
	e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
		if r.Op == "PUT" && strings.Contains(r.Key, "/log/") {
			return s3mem.Fault{Action: s3mem.Fail, Status: 403, Code: "AccessDenied"}
		}
		return s3mem.Fault{}
	})
}

// headTwoFails makes the start of cfg die as it sends its head two.
func headTwoFails(cfg *Config) error {
	killed := errors.New("killed before the head two")
	cfg.beforeSend = func(raw []byte) error {
		if !isHeadOne(raw) {
			return killed
		}
		return nil
	}
	return killed
}

// A start that died after its head one: the next drops its open run,
// and the start mark of the next head two is from the epoch of the last
// closed run, not of the head one that stopped.
func TestStartCrashAfterFirstWrite(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	failFence(e)
	if _, err := e.start("a", local(1), Options{}); err == nil {
		t.Fatal("Start with its fence refused: no error")
	}
	if h := e.head(); h.Epoch != 2 || !h.Runs[len(h.Runs)-1].Open() {
		t.Fatalf("after the head one: epoch %d, runs %+v", h.Epoch, h.Runs)
	}
	e.store.SetFault(nil)
	e.mustStart("a", local(1), Options{})
	h := e.head()
	// The run of epoch 1 has no data: the fence joins it.
	if h.Epoch != 3 || len(h.Runs) != 1 || h.Runs[0].Epoch != 3 || h.Runs[0].Open() || h.Runs[0].FLo != 1 || h.Runs[0].FHi != 1 {
		t.Fatalf("epoch %d, runs %+v", h.Epoch, h.Runs)
	}
	if !slices.ContainsFunc(h.Marks, func(m history.Mark) bool { return m.TXID == 1 && m.Start == history.Span{From: 1, To: 3} }) {
		t.Fatalf("marks %+v", h.Marks)
	}
	e.check()
}

// A start that died after its fence: the next takes the fence in with
// its head one, and its own fence joins that run, which has no data.
func TestStartCrashAfterFence(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	cfg := e.config("a")
	killed := headTwoFails(&cfg)
	if _, err := e.startWith(cfg, local(1), Options{}); !errors.Is(err, killed) {
		t.Fatalf("Start: %v", err)
	}
	if f := e.fenceAt(1); f.Epoch != 2 {
		t.Fatalf("fence %+v", f)
	}
	e.mustStart("a", local(1), Options{})
	h := e.head()
	r := h.Runs[len(h.Runs)-1]
	if h.Epoch != 3 || len(h.Runs) != 1 || r.Epoch != 3 || r.FLo != 1 || r.FHi != 2 || h.End.Seq != 2 {
		t.Fatalf("epoch %d, end %+v, runs %+v", h.Epoch, h.End, h.Runs)
	}
	if f := e.fenceAt(2); f.Epoch != 3 {
		t.Fatalf("fence %+v", f)
	}
	e.check()
}

// Starts that die after their fence, again and again: each head one
// takes in the fence before, so the runs and the tail stay short.
func TestStartCrashLoopTailBounded(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	for i := range 20 {
		cfg := e.config("a")
		killed := headTwoFails(&cfg)
		if _, err := e.startWith(cfg, local(1), Options{}); !errors.Is(err, killed) {
			t.Fatalf("start %d: %v", i, err)
		}
		if h := e.head(); len(h.Runs) > 2 {
			t.Fatalf("start %d: runs %+v", i, h.Runs)
		}
	}
	c := e.mustStart("a", local(1), Options{})
	if h := e.head(); len(h.Runs) != 1 || h.Runs[0].FHi != 21 {
		t.Fatalf("runs %+v", h.Runs)
	}
	e.mustWrite(c, 2)
	e.check()
}

// The database is decided again only when the end moved: a fence alone,
// one decision.
func TestStartRecheckAfterFenceOnly(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	calls := 0
	if _, err := e.start("a", counted(local(1), &calls), Options{}); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("%d decisions, want 1", calls)
	}
	// An older fence in the way moves the end to it, at the same TXID:
	// the database is not decided again.
	id := e.head().Replica
	inWay(e, 2, fenceOf(t, id, 2, 1, st(1)), nil)
	calls = 0
	if _, err := e.start("a", counted(local(1), &calls), Options{}); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("a fence adopted: %d decisions, want 1", calls)
	}
	e.check()
}

// Two late PUTs in the way: both adopted, and the database decided again
// once, after the fence stood, not at each object.
func TestStartRecheckOnceAfterAdopting(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	id := e.head().Replica
	two, three := dataFile(t, id, 2, st(1), st(2), 2000), dataFile(t, id, 3, st(2), st(3), 3000)
	inWayAll(e, map[uint64][]byte{1: two, 2: three}, nil)
	calls := 0
	if _, err := e.start("a", counted(holding(local(3), two, three), &calls), Options{}); err != nil {
		t.Fatal(err)
	}
	if h := e.head(); h.End.TXID != 3 || h.End.Seq != 3 || calls != 2 {
		t.Fatalf("end %+v, %d decisions, want 2", h.End, calls)
	}
	e.check()
}

// The store goes down once the head one landed: the fence is sent at most
// as often as any other request of a start, and the start fails with no
// deadline from its caller, saying it wrote the head.
func TestStartFenceStoreDownBounded(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	var mu sync.Mutex
	down, puts := false, 0
	e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case !down && r.Op == "PUT" && r.Key == testPath+"/head":
			down = true // after this one
			return s3mem.Fault{}
		case !down:
			return s3mem.Fault{}
		case r.Op == "PUT" && strings.Contains(r.Key, "/log/"):
			if puts++; puts > 100 {
				// Sent again and again: refused for good, so that the
				// test ends.
				return s3mem.Fault{Action: s3mem.Fail, Status: 403, Code: "AccessDenied"}
			}
		}
		return s3mem.Fault{Action: s3mem.Fail, Status: 503, Code: "SlowDown"}
	})
	out := new(Outcome)
	_, err := e.start("a", local(1), Options{Outcome: out})
	if err == nil {
		t.Fatal("Start with the store down: no error")
	}
	if puts > 3 {
		t.Fatalf("the fence sent %d times, want at most 3", puts)
	}
	if f, ferr := Fenced(e.stateFile("a"), *out); ferr != nil || f != history.FencedWrote {
		t.Fatalf("Fenced %v %v, want %v (%v)", f, ferr, history.FencedWrote, err)
	}
}
