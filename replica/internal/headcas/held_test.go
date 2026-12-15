// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package headcas

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/s3mem"
)

// holding is l on a disk whose checked files are files: it holds their
// bytes and no others.
func holding(l Local, files ...[]byte) Local {
	sums := map[history.Digest]bool{}
	for _, b := range files {
		sums[sha256.Sum256(b)] = true
	}
	l.Held = func(_ history.ID, sum history.Digest) bool { return sums[sum] }
	return l
}

// holdingAll is l on a disk that holds the bytes of every log object.
func holdingAll(l Local) Local {
	l.Held = func(history.ID, history.Digest) bool { return true }
	return l
}

// image copies the state file of the machine from to the machine to, as a
// machine started from an image of the disk of from has it.
func (e *env) image(from, to string) {
	e.t.Helper()
	b, err := os.ReadFile(e.stateFile(from))
	if err != nil {
		e.t.Fatal(err)
	}
	if err := os.WriteFile(e.stateFile(to), b, 0o600); err != nil {
		e.t.Fatal(err)
	}
}

// decision is what a Local was asked to decide.
type decision struct {
	end      history.Point
	takeOver bool
}

// recorded is l that notes each decision it is asked for.
func recorded(l Local, out *[]decision) Local {
	d := l.Decide
	l.Decide = func(ctx context.Context, m history.Meta, takeOver bool) (Mode, error) {
		*out = append(*out, decision{end: m.Head.End, takeOver: takeOver})
		return d(ctx, m, takeOver)
	}
	return l
}

// otherWriterOf is the *OtherWriterError of err.
func otherWriterOf(t *testing.T, err error) *OtherWriterError {
	t.Helper()
	var ow *OtherWriterError
	if !errors.As(err, &ow) {
		t.Fatalf("%v, want ErrOtherWriter", err)
	}
	return ow
}

// The head is this disk's and its tail holds data objects this disk
// holds the bytes of (a process before put them and died before the next
// head): the start goes on, and the head one takes them in.
func TestStartOwnHeadTailHeldRestarts(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	id := e.head().Replica
	two := dataFile(t, id, 2, st(1), st(2), 2000)
	three := dataFile(t, id, 3, st(2), st(3), 3000)
	e.putLog(1, two)
	e.putLog(2, three)
	s, err := e.start("a", holding(local(3), two, three), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if h := e.head(); s.Mode != Resume || h.End.TXID != 3 || h.End.Seq != 3 {
		t.Fatalf("mode %v, end %+v", s.Mode, h.End)
	}
	e.check()
}

// A machine started from an image of the disk, after the original put a
// data object it does not hold: the head is its own in bytes, but the
// tail is not on its disk, so it does not write (table two, row 7), and
// nothing goes to the bucket.
func TestStartImageAfterUploadOtherWriter(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	e.image("a", "c")
	id := e.head().Replica
	e.putLog(1, dataFile(t, id, 2, st(1), st(2), 2000))
	n := len(e.store.Versions(testPath + "/head"))
	_, err := e.start("c", local(2), Options{})
	if ow := otherWriterOf(t, err); ow.Unheld != 2 || ow.End.TXID != 2 {
		t.Fatalf("unheld %d, end %+v", ow.Unheld, ow.End)
	}
	if got := len(e.store.Versions(testPath + "/head")); got != n {
		t.Fatalf("%d versions of the head, want %d", got, n)
	}
	if _, _, ok := e.store.Object(e.layoutOf().Log(2)); ok {
		t.Fatal("a fence was put")
	}
}

// The original put a write after the image and one that took the database
// back to the state of the image: the database of the image is at the
// state of the end, and still the tail is not on its disk.
func TestImageAfterTailReturnsToSameState(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	e.image("a", "c")
	id := e.head().Replica
	e.putLog(1, dataFile(t, id, 2, st(1), st(2), 2000))
	e.putLog(2, dataFile(t, id, 3, st(2), st(1), 3000))
	// The database of c is in the state the tail ends in.
	same := Local{Decide: func(_ context.Context, m history.Meta, _ bool) (Mode, error) {
		if m.Head.End.State == st(1) {
			return Resume, nil
		}
		return FullCopy, nil
	}}
	if _, err := e.start("c", same, Options{}); !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("Start: %v, want ErrOtherWriter", err)
	}
}

// The image of an empty database: with no option it does not write. With
// the option that restores an empty database it takes the replica over,
// and fills from it.
func TestStartEmptyImageOtherWriter(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	e.image("a", "c")
	id := e.head().Replica
	e.putLog(1, dataFile(t, id, 2, st(1), st(2), 2000))
	empty := local(0)
	empty.Decide = func(context.Context, history.Meta, bool) (Mode, error) { return Resume, nil }
	if _, err := e.start("c", empty, Options{}); !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("Start: %v, want ErrOtherWriter", err)
	}
	var asked []decision
	s, err := e.start("c", recorded(local(0), &asked), Options{AlwaysTakeOver: true})
	if err != nil {
		t.Fatal(err)
	}
	if !s.TookOver || s.Mode != Fill || len(asked) != 1 || !asked[0].takeOver {
		t.Fatalf("took over %v, mode %v, decisions %+v", s.TookOver, s.Mode, asked)
	}
	e.check()
}

// A late PUT the start adopts at S7 that this disk does not hold: E is
// computed again and fails, the start stops after its head one with no
// head two, and the error says the new end of the data. With the option
// that restores an empty database, the start takes over and the database
// is decided again as a takeover.
func TestStartAdoptRechecksE(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	id := e.head().Replica
	inWay(e, 1, dataFile(t, id, 2, st(1), st(2), 2000), nil)
	out := new(Outcome)
	_, err := e.start("a", local(2), Options{Outcome: out})
	if ow := otherWriterOf(t, err); ow.Unheld != 2 || ow.End.TXID != 2 {
		t.Fatalf("unheld %d, end %+v", ow.Unheld, ow.End)
	}
	if !out.Confirmed {
		t.Fatal("the head one was written, and the outcome does not say so")
	}
	if vs := e.store.Versions(testPath + "/head"); !isHeadOne(vs[len(vs)-1].Body) {
		t.Fatal("a head two was written")
	}

	e = newEnv(t)
	e.mustStart("a", local(1), Options{})
	id = e.head().Replica
	inWay(e, 1, dataFile(t, id, 2, st(1), st(2), 2000), nil)
	var asked []decision
	s, err := e.start("a", recorded(local(0), &asked), Options{AlwaysTakeOver: true})
	if err != nil {
		t.Fatal(err)
	}
	if !s.TookOver || len(asked) != 2 || asked[0].takeOver || !asked[1].takeOver || asked[1].end.TXID != 2 {
		t.Fatalf("took over %v, decisions %+v", s.TookOver, asked)
	}
	e.check()
}

// Once the fence stands over adopted data, the database is decided again
// over the end that moved, as the start decided it at S4 (a restart).
func TestStartRecollectsAfterAdopt(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	id := e.head().Replica
	late := dataFile(t, id, 2, st(1), st(2), 2000)
	inWay(e, 1, late, nil)
	var asked []decision
	s, err := e.start("a", recorded(holding(local(2), late), &asked), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if s.TookOver || s.Mode != Resume || len(asked) != 2 || asked[0].end.TXID != 1 || asked[1].end.TXID != 2 || asked[1].takeOver {
		t.Fatalf("took over %v, mode %v, decisions %+v", s.TookOver, s.Mode, asked)
	}
	e.check()
}

// A start of this disk stopped after it adopted data it does not hold
// (its head one is the head, its tail that data and its fence): the next
// start reads its own head and still finds E false. It does not write,
// unless the option restores an empty database.
func TestStartUnfinishedAdoptedOtherWriter(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	id := e.head().Replica
	inWay(e, 1, dataFile(t, id, 2, st(1), st(2), 2000), nil)
	if _, err := e.start("a", local(2), Options{}); !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("first start: %v, want ErrOtherWriter", err)
	}
	e.store.SetFault(nil)
	n := len(e.store.Versions(testPath + "/head"))
	_, err := e.start("a", local(2), Options{})
	if ow := otherWriterOf(t, err); ow.Unheld != 2 {
		t.Fatalf("unheld %d", ow.Unheld)
	}
	if got := len(e.store.Versions(testPath + "/head")); got != n {
		t.Fatalf("%d versions of the head, want %d", got, n)
	}
	s, err := e.start("a", local(0), Options{AlwaysTakeOver: true})
	if err != nil {
		t.Fatal(err)
	}
	if h := e.head(); !s.TookOver || h.End.TXID != 2 {
		t.Fatalf("took over %v, end %+v", s.TookOver, h.End)
	}
	e.check()
}

// A machine started from an image of a disk whose takeover was refused:
// the state file holds the head of the other writer as its base, not one
// of this disk, so the image does not write it with no token.
func TestStartImageBaseNotOwn(t *testing.T) {
	e := newEnv(t)
	a := e.mustStart("a", local(1), Options{})
	e.mustWrite(a, 3)
	token := TakeOverToken(e.head())
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault {
		return s3mem.Fault{Action: s3mem.Fail, Status: 403, Code: "AccessDenied"}
	}))
	cfg := e.config("b")
	stop := errors.New("given up")
	cfg.Sleep = func(context.Context, time.Duration) error { return stop }
	if _, err := e.startWith(cfg, diverged(1, 9), Options{TakeOver: token}); !errors.Is(err, stop) {
		t.Fatalf("takeover refused: %v", err)
	}
	e.store.SetFault(nil)
	e.image("b", "c")
	if _, err := e.start("c", local(3), Options{}); !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("Start of the image: %v, want ErrOtherWriter", err)
	}
	e.mustWrite(a, 4)
	e.check()
}

// A restart that becomes a takeover at S7, as it adopts data this disk
// does not hold, moves the staging aside before its head two, as a
// takeover found at S4 does before its head one (design 5.3, S6).
func TestStartAdoptTakeOverMovesFirst(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	id := e.head().Replica
	inWay(e, 1, dataFile(t, id, 2, st(1), st(2), 2000), nil)
	l := local(0)
	var moves []bool // each call: the head was still a head one
	l.TakeOver = func(context.Context) error {
		vs := e.store.Versions(testPath + "/head")
		moves = append(moves, isHeadOne(vs[len(vs)-1].Body))
		return nil
	}
	s, err := e.start("a", l, Options{AlwaysTakeOver: true})
	if err != nil {
		t.Fatal(err)
	}
	if !s.TookOver || len(moves) != 1 || !moves[0] {
		t.Fatalf("took over %v, moves aside %v", s.TookOver, moves)
	}
}
