// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"errors"
	"slices"
	"testing"
)

// fence is the fence of epoch after TXID txid in the made up states of st.
func fence(epoch, txid uint64) Appended {
	return Appended{Fence: &Fence{Replica: testReplica, Epoch: epoch, TXID: txid, State: st(txid)}}
}

// checkTake runs CheckNext of next over prev, both sealed first, with the
// log objects objs taken in.
func checkTake(t *testing.T, prev, next Meta, objs []Appended) error {
	t.Helper()
	seal(&prev)
	if err := prev.Validate(); err != nil {
		t.Fatalf("prev: %v", err)
	}
	seal(&next)
	r := testRules()
	r.Appended = objs
	return CheckNext(prev, next, r)
}

// TestCheckNextPushEnd: a version of the same epoch pushes the end over
// data objects only, which go on the run of the epoch, to the last of
// them. An open run takes none: the epoch has not begun.
func TestCheckNextPushEnd(t *testing.T) {
	prev := example()
	next := nextOf(t, prev)
	appendTo(&next, 203)
	good := []Appended{l0(201, false), l0(202, false), l0(203, false)}
	if err := checkTake(t, prev, next, good); err != nil {
		t.Fatal(err)
	}
	for name, objs := range map[string][]Appended{
		"a fence":         {l0(201, false), l0(202, false), l0(203, false), fence(1, 203)},
		"one object less": good[:2],
		"one object more": {l0(201, false), l0(202, false), l0(203, false), l0(204, false)},
	} {
		if err := checkTake(t, prev, next.clone(), objs); !errors.Is(err, ErrAppend) {
			t.Errorf("%s: %v", name, err)
		}
	}
	open := example()
	open.Head.Epoch = 2
	open.Head.Runs = append(open.Head.Runs, Run{Epoch: 2})
	next = nextOf(t, sealed(open))
	next.Head.Runs[1] = NewRun(2, open.Head.End)
	appendTo(&next, 203)
	if err := checkTake(t, open, next, good); !errors.Is(err, ErrAppend) {
		t.Errorf("data on the open run: %v", err)
	}
}

// TestCheckNextTimeOrder: each data object taken in was staged no earlier
// than the one before it, the first no earlier than the end.
func TestCheckNextTimeOrder(t *testing.T) {
	prev := example()
	next := nextOf(t, prev)
	appendTo(&next, 203)
	objs := func() []Appended { return []Appended{l0(201, false), l0(202, false), l0(203, false)} }
	same := objs()
	same[1].Header.Time = same[0].Header.Time
	if err := checkTake(t, prev, next, same); err != nil {
		t.Errorf("same time: %v", err)
	}
	back := objs()
	back[1].Header.Time = back[0].Header.Time - 1
	if err := checkTake(t, prev, next, back); !errors.Is(err, ErrAppend) {
		t.Errorf("time back in the middle: %v", err)
	}
	first := objs()
	first[0].Header.Time = prev.Head.End.Time - 1
	if err := checkTake(t, prev, next, first); !errors.Is(err, ErrAppend) {
		t.Errorf("time back from the end: %v", err)
	}
}

// headOne is the head one a start of epoch writes over prev: the tail objs
// taken in, the open run of the start before taken away, the open run of
// epoch added. Nothing else changes.
func headOne(t *testing.T, prev Meta, epoch uint64, objs []Appended) Meta {
	t.Helper()
	n := nextOf(t, sealed(prev))
	h := n.Head
	if h.Runs[len(h.Runs)-1].Open() {
		h.Runs = h.Runs[:len(h.Runs)-1]
	}
	h, err := take(h, objs)
	if err != nil {
		t.Fatal(err)
	}
	h.Epoch = epoch
	h.Runs = append(h.Runs, Run{Epoch: epoch})
	n.Head = h
	return n
}

// opened is the example after the head one of a start of epoch 2 that
// stopped there: its run open, the end at 200.
func opened(t *testing.T) Meta {
	return headOne(t, example(), 2, nil)
}

// TestCheckNextOpenEpochAdoptsTail: the head one of a new epoch takes in
// the tail after the end, the data of the writer before and the fences of
// the starts that stopped, folds fences with no data between into one run,
// drops the open run of the start before, opens its own, and changes
// nothing else.
func TestCheckNextOpenEpochAdoptsTail(t *testing.T) {
	cases := map[string]struct {
		prev  func() Meta
		epoch uint64
		objs  []Appended
	}{
		"no tail":            {prev: example, epoch: 2},
		"data of the writer": {prev: example, epoch: 2, objs: []Appended{l0(201, false), l0(202, false)}},
		"the fence of a start that stopped": {prev: func() Meta { return opened(t) }, epoch: 3,
			objs: []Appended{fence(2, 200)}},
		"late data, then the fence": {prev: func() Meta { return opened(t) }, epoch: 3,
			objs: []Appended{l0(201, false), fence(2, 201)}},
	}
	for name, c := range cases {
		prev := c.prev()
		next := headOne(t, prev, c.epoch, c.objs)
		if err := checkTake(t, prev, next, c.objs); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	// Two stopped starts: their fences make one run, of the last epoch.
	two := headOne(t, opened(t), 3, []Appended{fence(2, 200)})
	three := headOne(t, two, 4, []Appended{fence(3, 200)})
	if err := checkTake(t, two, three, []Appended{fence(3, 200)}); err != nil {
		t.Fatalf("two stopped starts: %v", err)
	}
	if r := three.Head.Runs[1]; r.Epoch != 3 || r.FLo != 200 || r.FHi != 201 || !r.Empty() || len(three.Head.Runs) != 3 {
		t.Errorf("two stopped starts: runs %+v", three.Head.Runs)
	}

	prev := opened(t)
	objs := []Appended{l0(201, false), fence(2, 201)}
	good := headOne(t, prev, 3, objs)
	bad := map[string]func(m *Meta){
		"no open run": func(m *Meta) { m.Head.Runs = m.Head.Runs[:len(m.Head.Runs)-1] },
		"the end not at the tail's end": func(m *Meta) {
			m.Head.End = Point{Seq: 200, TXID: 201, State: st(201), Time: 201_000}
			m.Head.Runs = m.Head.Runs[:1]
			m.Head.Runs = append(m.Head.Runs, Run{Epoch: 3})
		},
		"the open run of the start before kept": func(m *Meta) {
			m.Head.Runs = append(m.Head.Runs[:len(m.Head.Runs)-1:len(m.Head.Runs)-1], Run{Epoch: 2}, Run{Epoch: 3})
		},
		"a start mark":    func(m *Meta) { addMark(t, m, Mark{TXID: 201, State: st(201), Start: Span{From: 1, To: 3}}) },
		"a file named":    func(m *Meta) { addFiles(m, file(3, L1, 121, 180, 7)) },
		"the floor moves": func(m *Meta) { m.Head.Runs[0] = m.Head.Runs[0].From(121, st(120)) },
	}
	for name, change := range bad {
		n := good.clone()
		change(&n)
		if err := checkTake(t, prev, n, objs); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	if err := checkTake(t, prev, good, objs[:1]); err == nil {
		t.Errorf("a tail object left out: no error")
	}
}

// TestCheckNextOpenEpochAdoptsFull: a full data object of the tail gets a
// full mark at the TXID before it in the head one, and no other does.
func TestCheckNextOpenEpochAdoptsFull(t *testing.T) {
	prev := example()
	objs := []Appended{l0(201, false), l0(202, true), l0(203, false)}
	next := headOne(t, prev, 2, objs)
	if !slices.ContainsFunc(next.Head.Marks, func(k Mark) bool { return k.TXID == 201 && k.Full }) {
		t.Fatalf("no full mark: %+v", next.Head.Marks)
	}
	if err := checkTake(t, prev, next, objs); err != nil {
		t.Fatal(err)
	}
	none := next.clone()
	none.Head.Marks = slices.DeleteFunc(none.Head.Marks, func(k Mark) bool { return k.Full })
	if err := checkTake(t, prev, none, objs); err == nil {
		t.Errorf("no full mark: no error")
	}
	more := next.clone()
	addMark(t, &more, Mark{TXID: 202, State: st(202), Full: true})
	if err := checkTake(t, prev, more, objs); err == nil {
		t.Errorf("a full mark at a data object that is not full: no error")
	}
}
