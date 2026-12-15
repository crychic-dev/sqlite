// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/lsr"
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
	next.Head.Runs[1] = begun(2, open.Head.End)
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
	// Two stopped starts: their fences make one run, of the epoch of the
	// first of them.
	two := headOne(t, opened(t), 3, []Appended{fence(2, 200)})
	three := headOne(t, two, 4, []Appended{fence(3, 200)})
	if err := checkTake(t, two, three, []Appended{fence(3, 200)}); err != nil {
		t.Fatalf("two stopped starts: %v", err)
	}
	if r := three.Head.Runs[1]; r.Epoch != 2 || r.FLo != 200 || r.FHi != 201 || !r.Empty() || len(three.Head.Runs) != 3 {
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
		"a start mark":            func(m *Meta) { addMark(t, m, Mark{TXID: 201, State: st(201), Start: Span{From: 1, To: 3}}) },
		"a file named":            func(m *Meta) { addFiles(m, file(3, L1, 121, 180, 7)) },
		"the floor moves":         func(m *Meta) { m.Head.Runs[0] = m.Head.Runs[0].From(121, st(120)) },
		"the end at another time": func(m *Meta) { m.Head.End.Time++ },
		"a new manifest":          func(m *Meta) { rename(m) },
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
	// The one write of a start before fences, a new epoch with no open run
	// and no fence, is refused: after a run by Validate, and over a first
	// version, whose empty run it takes away, by the rules of an epoch.
	for name, prev := range map[string]Meta{"after a run": example(), "over the first version": firstVersion()} {
		today := nextOf(t, sealed(prev))
		h := &today.Head
		h.Epoch = 2
		h.Runs = append(slices.DeleteFunc(h.Runs, Run.Empty), NewRun(2, h.End))
		addMark(t, &today, Mark{TXID: h.End.TXID, State: h.End.State, Start: Span{From: 1, To: 2}})
		if err := checkTake(t, prev, today, []Appended{}); err == nil {
			t.Errorf("a start of today %s: no error", name)
		}
	}
}

// firstVersion is the first version of a replica of the made up states:
// the snapshot of TXID 1, and the empty run of epoch 1 after it.
func firstVersion() Meta {
	m := example()
	m.Head.Version, m.Head.Prev = 1, Digest{}
	m.Manifest.Files = m.Manifest.Files[:1]
	m.Head.Runs = []Run{NewRun(1, Point{TXID: 1, State: st(1)})}
	m.Head.End = Point{TXID: 1, State: st(1), Time: 1000}
	seal(&m)
	return m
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

// headTwo is the head two of the start of prev's epoch, whose head one
// prev is: the objects S7 adopted and its own fence, objs, taken in, its run
// closed and of its epoch, and a start mark at the end with From.
func headTwo(t *testing.T, prev Meta, objs []Appended, from uint64) Meta {
	t.Helper()
	n := nextOf(t, sealed(prev))
	h := n.Head
	h.Runs = h.Runs[:len(h.Runs)-1]
	h, err := take(h, objs)
	if err != nil {
		t.Fatal(err)
	}
	h.Runs[len(h.Runs)-1].Epoch = h.Epoch
	n.Head = h
	addMark(t, &n, Mark{TXID: h.End.TXID, State: h.End.State, Start: Span{From: from, To: h.Epoch}})
	return n
}

// TestCheckNextAdoptTail: the head two of an epoch takes in what S7
// adopted and its own fence, which closes its run, and adds or extends a
// start mark at the TXID its fence follows, from the epoch of the run
// before its own or from the To of a start mark already there.
func TestCheckNextAdoptTail(t *testing.T) {
	cases := map[string]struct {
		prev func() Meta
		objs []Appended
		from uint64
	}{
		"its fence only": {prev: func() Meta { return opened(t) }, objs: []Appended{fence(2, 200)}, from: 1},
		"a late data object of the writer before": {prev: func() Meta { return opened(t) },
			objs: []Appended{l0(201, false), fence(2, 201)}, from: 1},
		"a late full data object": {prev: func() Meta { return opened(t) },
			objs: []Appended{l0(201, true), fence(2, 201)}, from: 1},
		"the fence of an older start that stopped": {prev: func() Meta {
			return headOne(t, example(), 3, nil)
		}, objs: []Appended{fence(2, 200), fence(3, 200)}, from: 1},
	}
	for name, c := range cases {
		prev := c.prev()
		next := headTwo(t, prev, c.objs, c.from)
		if err := checkTake(t, prev, next, c.objs); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	// A start that wrote nothing after its head two: the next one extends
	// the start mark already at the end.
	first := headTwo(t, opened(t), []Appended{fence(2, 200)}, 1)
	again := headOne(t, first, 3, nil)
	second := headTwo(t, again, []Appended{fence(3, 200)}, 2)
	if err := checkTake(t, again, second, []Appended{fence(3, 200)}); err != nil {
		t.Fatalf("a start after a start that wrote nothing: %v", err)
	}
	if k := second.Head.Marks[len(second.Head.Marks)-1]; k.Start != (Span{From: 1, To: 3}) {
		t.Errorf("the start mark is %+v", k)
	}
	// Its own fence twice.
	twice := []Appended{fence(2, 200), fence(2, 200)}
	if err := checkTake(t, opened(t), headTwo(t, opened(t), twice, 1), twice); !errors.Is(err, ErrAppend) {
		t.Errorf("its own fence twice: %v", err)
	}

	prev := opened(t)
	objs := []Appended{l0(201, false), fence(2, 201)}
	good := headTwo(t, prev, objs, 1)
	for name, c := range map[string]struct {
		objs []Appended
		next func(m *Meta)
	}{
		"no fence of its own":                 {objs: []Appended{l0(201, false)}},
		"the fence of a later epoch":          {objs: []Appended{l0(201, false), fence(3, 201)}},
		"a fence of its epoch before its own": {objs: []Appended{fence(2, 200), l0(201, false), fence(2, 201)}},
		"data after its fence":                {objs: []Appended{fence(2, 200), l0(201, false)}},
		"no start mark": {objs: objs, next: func(m *Meta) {
			m.Head.Marks = m.Head.Marks[:len(m.Head.Marks)-1]
		}},
		"the start mark from the epoch of the head before": {objs: objs, next: func(m *Meta) {
			m.Head.Marks[len(m.Head.Marks)-1].Start.From = 2
		}},
		"the run left open":       {objs: objs, next: func(m *Meta) { m.Head.Runs = append(m.Head.Runs, Run{Epoch: 2}) }},
		"a file named":            {objs: objs, next: func(m *Meta) { addFiles(m, file(2, L1, 121, 180, 7)) }},
		"a new manifest":          {objs: objs, next: func(m *Meta) { rename(m) }},
		"the end at another time": {objs: objs, next: func(m *Meta) { m.Head.End.Time++ }},
	} {
		n := good.clone()
		if c.next != nil {
			c.next(&n)
		}
		if err := checkTake(t, prev, n, c.objs); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

// TestCheckNextFoldEmptyRuns: starts that stop after their fence, again
// and again, leave one run of fences: each head one takes in the fence of
// the start before into it, and the head two that comes at last folds its
// own fence into it too.
func TestCheckNextFoldEmptyRuns(t *testing.T) {
	m := opened(t)
	for epoch := uint64(3); epoch <= 6; epoch++ {
		objs := []Appended{fence(epoch-1, 200)}
		next := headOne(t, m, epoch, objs)
		if err := checkTake(t, m, next, objs); err != nil {
			t.Fatalf("epoch %d: %v", epoch, err)
		}
		if len(next.Head.Runs) != 3 {
			t.Fatalf("epoch %d: runs %+v", epoch, next.Head.Runs)
		}
		m = next
	}
	objs := []Appended{fence(6, 200)}
	// The start mark spans every epoch since the last data: from the run
	// of epoch 1, which holds data, over the starts that stopped.
	two := headTwo(t, m, objs, 1)
	if err := checkTake(t, m, two, objs); err != nil {
		t.Fatal(err)
	}
	want := Run{Epoch: 6, FLo: 200, FHi: 204, Lo: 205, Hi: 204, TXID: 201, Pre: st(200), Post: st(200)}
	if len(two.Head.Runs) != 2 || two.Head.Runs[1] != want || two.Head.End.Seq != 204 {
		t.Errorf("runs %+v, end %+v", two.Head.Runs, two.Head.End)
	}
	// Two runs of fences side by side are one run that was not folded.
	split := two.clone()
	split.Head.Runs[1] = Run{Epoch: 5, FLo: 200, FHi: 203, Lo: 204, Hi: 203, TXID: 201, Pre: st(200), Post: st(200)}
	split.Head.Runs = append(split.Head.Runs, Run{Epoch: 6, FLo: 204, FHi: 204, Lo: 205, Hi: 204, TXID: 201, Pre: st(200), Post: st(200)})
	if err := checkTake(t, m, split, objs); err == nil {
		t.Errorf("runs of fences not folded: no error")
	}
}

// TestCheckNextFullMarkOnlyNamed: a full mark comes with the full data
// object a version takes in, at the TXID before it, and with no object the
// version does not take in.
func TestCheckNextFullMarkOnlyNamed(t *testing.T) {
	ahead := func(m *Meta) { addMark(t, m, Mark{TXID: m.Head.End.TXID, State: m.Head.End.State, Full: true}) }
	// The end pushed over data: a full mark for the next object, not yet in.
	prev := example()
	next := nextOf(t, prev)
	appendTo(&next, 203)
	objs := []Appended{l0(201, false), l0(202, false), l0(203, false)}
	ahead(&next)
	if err := checkTake(t, prev, next, objs); err == nil {
		t.Errorf("push end, a full mark ahead: no error")
	}
	// A head one.
	one := headOne(t, example(), 2, objs)
	ahead(&one)
	if err := checkTake(t, example(), one, objs); err == nil {
		t.Errorf("head one, a full mark ahead: no error")
	}
	// A head two.
	adopted := []Appended{l0(201, false), fence(2, 201)}
	two := headTwo(t, opened(t), adopted, 1)
	ahead(&two)
	if err := checkTake(t, opened(t), two, adopted); err == nil {
		t.Errorf("head two, a full mark ahead: no error")
	}
	two = headTwo(t, opened(t), []Appended{l0(201, true), fence(2, 201)}, 1)
	two.Head.Marks = slices.DeleteFunc(two.Head.Marks, func(k Mark) bool { return k.Full })
	if err := checkTake(t, opened(t), two, []Appended{l0(201, true), fence(2, 201)}); err == nil {
		t.Errorf("head two, a full object with no mark: no error")
	}
}

// fenced is the example after a start of epoch 2 (head one, fence at 200,
// head two) and data 201 to 205 of epoch 2, with an L1 of 121 to 200 made
// long ago.
func fenced(t *testing.T) Meta {
	m := headTwo(t, opened(t), []Appended{fence(2, 200)}, 1)
	m.Manifest.Files = append(m.Manifest.Files, file(1, L1, 121, 200, 4))
	slices.SortFunc(m.Manifest.Files, compareFiles)
	m = nextOf(t, sealed(m))
	r := &m.Head.Runs[1]
	*r = r.To(205, st(205))
	m.Head.End = Point{Seq: r.Hi, TXID: 205, State: st(205), Time: 205_000}
	return sealed(m)
}

// TestCheckNextFloor: the floor moves on over data that merged files made
// L0Keep ago hold, and over fences, which need none, and never goes back.
func TestCheckNextFloor(t *testing.T) {
	prev := fenced(t)
	if err := prev.Validate(); err != nil {
		t.Fatal(err)
	}
	cases := map[string]struct {
		next func(m *Meta)
		is   error
	}{
		"over held data": {next: func(m *Meta) { m.Head.Runs[0] = m.Head.Runs[0].From(121, st(120)) }},
		"over every data object of a past epoch": {next: func(m *Meta) {
			m.Head.Runs = m.Head.Runs[1:]
		}},
		"over the fence after them": {next: func(m *Meta) {
			m.Head.Runs = m.Head.Runs[1:]
			m.Head.Runs[0].FLo = m.Head.Runs[0].Lo
		}},
	}
	for name, c := range cases {
		next := nextOf(t, prev)
		c.next(&next)
		err := checkTake(t, prev, next, []Appended{})
		if c.is == nil && err != nil || c.is != nil && !errors.Is(err, c.is) {
			t.Errorf("%s: %v, want %v", name, err, c.is)
		}
	}
	// Over data that a merged file made a minute ago holds.
	young := fenced(t)
	for i, f := range young.Manifest.Files {
		if f.Level == L1 && f.Max == 200 {
			young.Manifest.Files[i].Made = recent
		}
	}
	young = sealed(young)
	early := nextOf(t, young)
	early.Head.Runs = early.Head.Runs[1:]
	if err := checkTake(t, young, early, []Appended{}); !errors.Is(err, ErrL0Keep) {
		t.Errorf("over data a young merged file holds: %v", err)
	}
	// Back over the fence.
	passed := nextOf(t, prev)
	passed.Head.Runs = passed.Head.Runs[1:]
	passed.Head.Runs[0].FLo = passed.Head.Runs[0].Lo
	passed = sealed(passed)
	back := nextOf(t, passed)
	back.Head.Runs[0].FLo--
	if err := checkTake(t, passed, back, []Appended{}); !errors.Is(err, ErrFloorBack) {
		t.Errorf("back over the fence: %v", err)
	}
}

// TestMergesCutAtFence: an L1 merge takes the data objects of one run, by
// sequence number, and so stops where a fence begins the next run.
func TestMergesCutAtFence(t *testing.T) {
	m := fenced(t)
	m.Manifest.Files = slices.DeleteFunc(m.Manifest.Files, func(f File) bool { return f.Level == L1 && f.Max == 200 })
	m = sealed(m)
	got, err := m.Merges(L1, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []Merge{
		{Level: L1, Min: 121, Max: 200, Lo: 120, Hi: 199, Pre: st(120), Epoch: 1},
		{Level: L1, Min: 201, Max: 205, Lo: 201, Hi: 205, Pre: st(200), Epoch: 2},
	}
	if !slices.EqualFunc(got, want, func(a, b Merge) bool {
		return a.Level == b.Level && a.Min == b.Min && a.Max == b.Max && a.Lo == b.Lo && a.Hi == b.Hi && a.Pre == b.Pre && a.Epoch == b.Epoch
	}) {
		t.Errorf("merges %+v, want %+v", got, want)
	}
}

// trimmed is m trimmed and the version that names what Trim gives, which
// must pass the checks over m.
func trimmed(t *testing.T, m Meta, origin uint64) Meta {
	t.Helper()
	m = sealed(m)
	r := testRules()
	got, _ := m.Trim(r, origin)
	next := nextOf(t, m)
	next.Head.Runs, next.Head.Marks, next.Manifest.Files = got.Head.Runs, got.Head.Marks, got.Manifest.Files
	next.Head.Floor = got.Head.Floor
	if !slices.Equal(m.Manifest.Files, next.Manifest.Files) {
		rename(&next)
	}
	seal(&next)
	if err := CheckNext(m, next, r); err != nil {
		t.Fatalf("the version trimmed: %v", err)
	}
	return next
}

// TestTrimFloor: Trim moves the floor over the data that merged files made
// L0Keep ago hold, one after the other from the floor, to the end of one
// of them: never into a merged file, never to a mark no merged file ends
// at, never over the data object of the chain start O, and over the fences
// of a run only with its data.
func TestTrimFloor(t *testing.T) {
	// L1 121 to 200 and 201 to 205, all made long ago.
	both := func() Meta {
		m := fenced(t)
		m.Manifest.Files = append(m.Manifest.Files, file(2, L1, 201, 205, 5))
		slices.SortFunc(m.Manifest.Files, compareFiles)
		return m
	}
	for name, c := range map[string]struct {
		m      func() Meta
		origin uint64
		floor  uint64 // a sequence number
		first  uint64 // the TXID of the first data object after it
	}{
		"O past the end": {m: both, origin: 206, floor: 205, first: 206},
		"O at the end":   {m: both, origin: 205, floor: 199, first: 201},
		"O inside the first L1 of the epoch before": {m: both, origin: 150, floor: 119, first: 121},
		"O at 1, the snapshot":                      {m: both, origin: 1, floor: 205, first: 206},
		// Nothing holds 121 to 200: the run after them keeps its data,
		// though an L1 holds it.
		"a hole in what merged files hold": {m: func() Meta {
			m := both()
			m.Manifest.Files = slices.DeleteFunc(m.Manifest.Files, func(f File) bool { return f.Level == L1 && f.Max >= 200 })
			m.Manifest.Files = append(m.Manifest.Files, file(2, L1, 201, 204, 5))
			slices.SortFunc(m.Manifest.Files, compareFiles)
			return m
		}, origin: 206, floor: 119, first: 121},
	} {
		got := trimmed(t, c.m(), c.origin)
		h := got.Head
		if h.Floor != c.floor || h.Runs[0].First() != c.first {
			t.Errorf("%s: floor %d, first run %+v, want floor %d from TXID %d", name, h.Floor, h.Runs[0], c.floor, c.first)
		}
	}
}

// TestPlanSeqToTXID: a step of data objects says their sequence numbers,
// from the TXIDs of its run, and stops at the end of the run: the next
// run's data comes after its fences.
func TestPlanSeqToTXID(t *testing.T) {
	m := fenced(t)
	m.Manifest.Files = slices.DeleteFunc(m.Manifest.Files, func(f File) bool { return f.Level == L1 && f.Max == 200 })
	m = sealed(m)
	p, err := m.Plan(205)
	if err != nil {
		t.Fatal(err)
	}
	type l0 struct{ epoch, from, to, lo, hi uint64 }
	var got []l0
	for _, s := range p.Steps {
		if s.Kind == StepL0 {
			got = append(got, l0{s.Epoch, s.From, s.To, s.Lo, s.Hi})
		}
	}
	want := []l0{{1, 121, 200, 120, 199}, {2, 201, 205, 201, 205}}
	if !slices.Equal(got, want) {
		t.Errorf("steps %+v, want %+v", got, want)
	}
	// Into the middle of a run.
	p, err = m.Plan(203)
	if err != nil {
		t.Fatal(err)
	}
	if s := p.Steps[len(p.Steps)-1]; s.Kind != StepL0 || s.From != 201 || s.To != 203 || s.Lo != 201 || s.Hi != 203 {
		t.Errorf("last step %+v", s)
	}
}

// tailOf is the tail of objs after the end of h, as CheckTail gives it.
func tailOf(t *testing.T, h Head, objs []Appended) Tail {
	t.Helper()
	tail := Tail{End: h.End, Data: h.End}
	for i, o := range objs {
		seq := h.End.Seq + 1 + uint64(i)
		if o.Fence != nil {
			tail.Objects = append(tail.Objects, TailObject{Seq: seq, Fence: true, Epoch: o.Fence.Epoch, TXID: tail.End.TXID, Post: tail.End.State, Time: tail.End.Time, SHA256: Digest{byte(seq)}})
			tail.End.Seq = seq
			continue
		}
		d := o.Header
		tail.Objects = append(tail.Objects, TailObject{Seq: seq, TXID: d.MinTXID, Post: o.Post, Time: d.Time, Full: d.Full, SHA256: Digest{byte(seq)}})
		tail.End = Point{Seq: seq, TXID: d.MinTXID, State: o.Post, Time: d.Time}
		tail.Data = tail.End
	}
	tail.Missing = tail.End.Seq + 1
	return tail
}

// TestPlanWithTail: the reader's metadata takes the tail in as the last
// runs, and plans to any TXID of it.
func TestPlanWithTail(t *testing.T) {
	type run0 struct{ epoch, from, to, lo, hi uint64 }
	steps := func(p Plan) []run0 {
		var out []run0
		for _, s := range p.Steps {
			if s.Kind == StepL0 {
				out = append(out, run0{s.Epoch, s.From, s.To, s.Lo, s.Hi})
			}
		}
		return out
	}
	for name, c := range map[string]struct {
		m      func() Meta
		objs   []Appended
		target uint64
		want   []run0
	}{
		"data of the writer": {m: example, objs: []Appended{l0(201, false), l0(202, false), l0(203, false)},
			target: 203, want: []run0{{1, 121, 203, 120, 202}}},
		"the fence of a start after its head one": {m: func() Meta { return opened(t) },
			objs: []Appended{fence(2, 200)}, target: 200, want: []run0{{1, 121, 200, 120, 199}}},
		"late data, a fence": {m: func() Meta { return opened(t) },
			objs: []Appended{l0(201, false), fence(2, 201)}, target: 201, want: []run0{{1, 121, 201, 120, 200}}},
		"a start that stopped before its fence": {m: func() Meta { return opened(t) },
			objs: []Appended{l0(201, false)}, target: 201, want: []run0{{1, 121, 201, 120, 200}}},
		"no tail": {m: example, target: 200, want: []run0{{1, 121, 200, 120, 199}}},
	} {
		m := sealed(c.m())
		v, err := m.WithTail(tailOf(t, m.Head, c.objs))
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if err := v.Validate(); err != nil {
			t.Errorf("%s: the view: %v", name, err)
		}
		p, err := v.Plan(c.target)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if got := steps(p); !slices.Equal(got, c.want) {
			t.Errorf("%s: steps %+v, want %+v", name, got, c.want)
		}
		if v.Head.End.TXID != c.target {
			t.Errorf("%s: the view ends at %+v", name, v.Head.End)
		}
	}
	// The head itself does not reach the tail.
	m := sealed(example())
	if _, err := m.Plan(201); !errors.Is(err, ErrPastEnd) {
		t.Errorf("the head plans into its tail: %v", err)
	}
	// A tail that does not follow the head.
	bad := tailOf(t, m.Head, []Appended{l0(201, false)})
	bad.Objects[0].TXID = 202
	if _, err := m.WithTail(bad); err == nil {
		t.Errorf("a tail that does not follow: no error")
	}
}

// TestPlanTailFullMark: a full data object of the tail has a full mark at
// the TXID before it in the reader's metadata only.
func TestPlanTailFullMark(t *testing.T) {
	m := sealed(example())
	v, err := m.WithTail(tailOf(t, m.Head, []Appended{l0(201, true), l0(202, false), l0(203, true)}))
	if err != nil {
		t.Fatal(err)
	}
	var full []uint64
	for _, k := range v.Head.Marks {
		if k.Full {
			full = append(full, k.TXID)
		}
	}
	if !slices.Equal(full, []uint64{200, 202}) {
		t.Errorf("full marks at %v", full)
	}
	if slices.ContainsFunc(m.Head.Marks, func(k Mark) bool { return k.Full }) {
		t.Errorf("the head got a full mark: %+v", m.Head.Marks)
	}
	if _, err := v.Plan(203); err != nil {
		t.Error(err)
	}
}

// TestPlanTimeInTail: PlanTime on the reader's metadata takes the times of
// the tail's data objects from the tail, and asks for the others by their
// run, sequence number and TXID.
func TestPlanTimeInTail(t *testing.T) {
	m := sealed(example())
	v, err := m.WithTail(tailOf(t, m.Head, []Appended{l0(201, false), l0(202, false), l0(203, false)}))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ at, want uint64 }{{202_500, 202}, {201_000, 201}, {200_500, 200}, {150_000, 150}, {203_000, 203}} {
		asked := 0
		p, err := v.PlanTime(time.UnixMilli(int64(c.at)), func(epoch, seq, txid uint64) (int64, error) {
			asked++
			if txid > 200 || seq != txid-1 || epoch != 1 {
				t.Errorf("at %d: asked epoch %d, sequence number %d, TXID %d", c.at, epoch, seq, txid)
			}
			return int64(txid) * 1000, nil
		})
		if err != nil {
			t.Errorf("at %d: %v", c.at, err)
			continue
		}
		if p.Target != c.want {
			t.Errorf("at %d: target %d, want %d", c.at, p.Target, c.want)
		}
	}
}

// TestPlanLogFirst: the objects a plan reads are the data objects of the
// log first, by sequence number, then the files of its steps in order.
func TestPlanLogFirst(t *testing.T) {
	m := fenced(t)
	m.Manifest.Files = slices.DeleteFunc(m.Manifest.Files, func(f File) bool { return f.Level == L1 && f.Max == 200 })
	m = sealed(m)
	p, err := m.Plan(203)
	if err != nil {
		t.Fatal(err)
	}
	got := p.Fetches()
	var seqs []uint64
	var files []Key
	for i, f := range got {
		if f.Log {
			if len(files) > 0 {
				t.Fatalf("a data object after a file, at %d: %+v", i, f)
			}
			if want, ok := m.Head.TXIDAt(f.Seq); !ok || want != f.TXID {
				t.Errorf("sequence number %d with TXID %d, the head says %d", f.Seq, f.TXID, want)
			}
			seqs = append(seqs, f.Seq)
			continue
		}
		files = append(files, f.File.Key())
	}
	var want []uint64
	for s := uint64(120); s <= 199; s++ {
		want = append(want, s)
	}
	want = append(want, 201, 202, 203)
	if !slices.Equal(seqs, want) {
		t.Errorf("sequence numbers %v, want %v", seqs, want)
	}
	if len(files) != 2 || files[0].Level != Snapshot || files[1].Level != L1 {
		t.Errorf("files %v", files)
	}
}

// TestTake: each log object taken in follows the history, or take says
// which does not.
func TestTake(t *testing.T) {
	h := sealed(example()).Head
	good := []Appended{l0(201, false), fence(1, 201), l0(202, false)}
	if _, err := take(h, good); err != nil {
		t.Fatal(err)
	}
	other := l0(202, true)
	other.Header.PageSize, other.Header.Pre = 512, lsr.Empty(512)
	other.Post.PageSize = 512
	if _, err := take(h, []Appended{l0(201, false), other}); err != nil {
		t.Errorf("a full data object of another page size: %v", err)
	}
	for name, change := range map[string]func(o []Appended){
		"a fence with a data header":  func(o []Appended) { o[1].Header = l0(202, false).Header },
		"a fence of another replica":  func(o []Appended) { o[1].Fence.Replica = ID{9} },
		"a fence of epoch 0":          func(o []Appended) { o[1].Fence.Epoch = 0 },
		"a fence after another TXID":  func(o []Appended) { o[1].Fence.TXID = 200 },
		"a fence in another state":    func(o []Appended) { o[1].Fence.State = st(7) },
		"data of another replica":     func(o []Appended) { o[0].Header.Replica = ID{9} },
		"full data of no valid state": func(o []Appended) { o[2].Header.Full = true; o[2].Post.PageSize = 0 },
		"data from no valid state":    func(o []Appended) { o[0].Header.Pre.PageSize = 3 },
		"data that changes the page size": func(o []Appended) {
			o[2].Post.PageSize = 512
		},
	} {
		objs := slices.Clone(good)
		f := *good[1].Fence
		objs[1].Fence = &f
		change(objs)
		if _, err := take(h, objs); !errors.Is(err, ErrAppend) {
			t.Errorf("%s: %v", name, err)
		}
	}
	open := h
	open.Runs = append(slices.Clone(h.Runs), Run{Epoch: 2})
	if _, err := take(open, good); !errors.Is(err, ErrAppend) {
		t.Errorf("onto an open run: %v", err)
	}
}
