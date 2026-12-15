// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"errors"
	"maps"
	"slices"
	"testing"

	"github.com/liustack/sqlite/replica/internal/lsr"
)

// tailHead is a head of epoch 3 whose end is TXID 200 at sequence number
// 205, at time 200_000.
func tailHead() Head {
	h := example().Head
	h.Epoch = 3
	h.Runs[0].Epoch = 3
	h.End.Seq = 205
	return h
}

// logData is the data object of TXID txid at seq, from the state of txid-1
// to that of txid, made at time.
func logData(seq, txid uint64, time int64) LogObject {
	post := st(txid)
	return LogObject{Seq: seq, SHA256: Digest{byte(seq), byte(txid)}, PostSum: post.Sum, Data: &lsr.Header{
		Replica: testReplica, MinTXID: txid, MaxTXID: txid, Pre: st(txid - 1),
		Pages: post.Pages, PageSize: post.PageSize, Time: time,
	}}
}

// logFence is the fence of epoch at seq that follows TXID txid.
func logFence(seq, epoch, txid uint64) LogObject {
	return LogObject{Seq: seq, SHA256: Digest{byte(seq), 0xfe}, Fence: &Fence{Replica: testReplica, Epoch: epoch, TXID: txid, State: st(txid)}}
}

func logMissing(seq uint64) LogObject { return LogObject{Seq: seq, Missing: true} }

// readWhole is o read whole: the SHA-256 of its bytes is its sha256.
func readWhole(o LogObject) LogObject {
	o.Read = o.SHA256
	return o
}

func TestCheckTail(t *testing.T) {
	h := tailHead()
	end := h.End
	at := func(seq, txid uint64, time int64) Point {
		return Point{Seq: seq, TXID: txid, State: st(txid), Time: time}
	}
	good := []struct {
		name    string
		objects []LogObject
		budget  int
		end     Point // T
		data    Point // D
		missing uint64
		seqs    []uint64 // of the objects of the tail
	}{
		{name: "empty", objects: []LogObject{logMissing(206)}, budget: 10, end: end, data: end, missing: 206},
		{
			name:    "data",
			objects: []LogObject{logData(206, 201, 201_000), logData(207, 202, 202_000), logData(208, 203, 203_000), logMissing(209)},
			budget:  10, end: at(208, 203, 203_000), data: at(208, 203, 203_000), missing: 209, seqs: []uint64{206, 207, 208},
		},
		{
			// A parallel read goes on past the first 404: what it read
			// after is dropped, whatever it is.
			name:    "after the 404",
			objects: []LogObject{logData(206, 201, 201_000), logMissing(207), logData(208, 999, 1), {Seq: 3}},
			budget:  10, end: at(206, 201, 201_000), data: at(206, 201, 201_000), missing: 207, seqs: []uint64{206},
		},
		{
			name:    "same time",
			objects: []LogObject{logData(206, 201, 200_000), logData(207, 202, 200_000), logMissing(208)},
			budget:  10, end: at(207, 202, 200_000), data: at(207, 202, 200_000), missing: 208, seqs: []uint64{206, 207},
		},
		{
			// The fence of a writer that took over, then its data.
			name:    "fence then data",
			objects: []LogObject{logFence(206, 3, 200), logData(207, 201, 201_000), logMissing(208)},
			budget:  10, end: at(207, 201, 201_000), data: at(207, 201, 201_000), missing: 208, seqs: []uint64{206, 207},
		},
		{
			// A tail that ends at a fence: T is the fence, with the TXID,
			// state and time it follows. D is the last data object.
			name:    "ends at a fence",
			objects: []LogObject{logData(206, 201, 201_000), logFence(207, 3, 201), logMissing(208)},
			budget:  10, end: at(207, 201, 201_000), data: at(206, 201, 201_000), missing: 208, seqs: []uint64{206, 207},
		},
		{
			// With no data object, D is the end of the head.
			name:    "only fences",
			objects: []LogObject{logFence(206, 2, 200), logFence(207, 2, 200), logFence(208, 3, 200), logMissing(209)},
			budget:  10, end: Point{Seq: 208, TXID: 200, State: st(200), Time: 200_000}, data: end, missing: 209, seqs: []uint64{206, 207, 208},
		},
		{
			// Objects read whole, whose bytes are of their sha256.
			name:    "read whole",
			objects: []LogObject{readWhole(logData(206, 201, 201_000)), readWhole(logFence(207, 3, 201)), logMissing(208)},
			budget:  10, end: at(207, 201, 201_000), data: at(206, 201, 201_000), missing: 208, seqs: []uint64{206, 207},
		},
		{
			// The 404 is the last key the budget reads.
			name:    "404 at the budget",
			objects: []LogObject{logData(206, 201, 201_000), logData(207, 202, 202_000), logMissing(208)},
			budget:  3, end: at(207, 202, 202_000), data: at(207, 202, 202_000), missing: 208, seqs: []uint64{206, 207},
		},
	}
	for _, c := range good {
		got, err := h.CheckTail(c.objects, c.budget)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		var seqs []uint64
		for _, o := range got.Objects {
			seqs = append(seqs, o.Seq)
		}
		if got.End != c.end || got.Data != c.data || got.Missing != c.missing || !slices.Equal(seqs, c.seqs) {
			t.Errorf("%s: got T %+v, D %+v, 404 at %d, objects %v\nwant T %+v, D %+v, 404 at %d, objects %v",
				c.name, got.End, got.Data, got.Missing, seqs, c.end, c.data, c.missing, c.seqs)
		}
	}

	// What each object of the tail gives.
	full := logData(207, 202, 202_000)
	full.Data.Full = true
	full.Data.Pre = st(1000) // a full object does not follow the state before
	got, err := h.CheckTail([]LogObject{logData(206, 201, 201_000), full, logFence(208, 3, 202), logMissing(209)}, 10)
	if err != nil {
		t.Fatal(err)
	}
	want := []TailObject{
		{Seq: 206, TXID: 201, Post: st(201), Time: 201_000, SHA256: Digest{206, 201}},
		{Seq: 207, TXID: 202, Post: st(202), Time: 202_000, Full: true, SHA256: Digest{207, 202}},
		{Seq: 208, Fence: true, Epoch: 3, TXID: 202, Post: st(202), Time: 202_000, SHA256: Digest{208, 0xfe}},
	}
	if !slices.Equal(got.Objects, want) {
		t.Fatalf("objects\n%+v\nwant\n%+v", got.Objects, want)
	}

	// A tail that does not follow the head: the error says at which
	// sequence number.
	other := logData(207, 202, 202_000)
	other.Data.Replica = [16]byte{9}
	otherFence := logFence(207, 3, 201)
	otherFence.Fence.Replica = ID{9}
	two := logData(207, 202, 202_000)
	two.Data.MaxTXID = 203
	noSum := logData(207, 202, 202_000)
	noSum.SHA256 = Digest{}
	pageSize := logData(207, 202, 202_000)
	pageSize.Data.PageSize = 8192
	pageSize.Data.Pre.PageSize = 4096
	badPost := logData(207, 202, 202_000)
	badPost.Data.PageSize = 1000
	badPre := logData(207, 202, 202_000)
	badPre.Data.Pre = lsr.State{PageSize: 100}
	wrongBytes := logData(207, 202, 202_000)
	wrongBytes.Read = Digest{1}
	fenceState := logFence(207, 3, 201)
	fenceState.Fence.State = st(7)
	broken := []struct {
		name string
		obj  LogObject // at 207, after the data object of 201 at 206
		seq  uint64
	}{
		{"TXID skipped", logData(207, 203, 203_000), 207},
		{"TXID again", logData(207, 201, 201_000), 207},
		{"other state before", func() LogObject { o := logData(207, 202, 202_000); o.Data.Pre = st(77); return o }(), 207},
		{"time goes back", logData(207, 202, 200_999), 207},
		{"other replica", other, 207},
		{"two TXIDs", two, 207},
		{"no sha256", noSum, 207},
		{"bytes not of their sha256", wrongBytes, 207},
		{"page size changed, not full", pageSize, 207},
		{"bad state after", badPost, 207},
		{"bad state before", badPre, 207},
		{"not a log object", LogObject{Seq: 207}, 207},
		{"fence of another replica", otherFence, 207},
		{"fence after another TXID", logFence(207, 3, 200), 207},
		{"fence after another state", fenceState, 207},
		{"fence of a newer epoch", logFence(207, 4, 201), 207},
		{"fence of epoch 0", logFence(207, 0, 201), 207},
	}
	for _, c := range broken {
		_, err := h.CheckTail([]LogObject{logData(206, 201, 201_000), c.obj, logMissing(208)}, 10)
		var te *TailError
		if !errors.As(err, &te) || !errors.Is(err, ErrTail) || te.Seq != c.seq {
			t.Errorf("%s: %v, want ErrTail at %d", c.name, err, c.seq)
		}
	}
	// The first data object follows the end of the head, in time too.
	if _, err := h.CheckTail([]LogObject{logData(206, 201, 199_999), logMissing(207)}, 10); !errors.Is(err, ErrTail) {
		t.Errorf("time before the end: %v", err)
	}
	// Fence epochs never go back.
	_, err = h.CheckTail([]LogObject{logFence(206, 3, 200), logFence(207, 2, 200), logMissing(208)}, 10)
	if te := (*TailError)(nil); !errors.As(err, &te) || te.Seq != 207 {
		t.Errorf("fence epoch back: %v", err)
	}
	// No 404 in the budget.
	_, err = h.CheckTail([]LogObject{logData(206, 201, 201_000), logData(207, 202, 202_000), logMissing(208)}, 2)
	if te := (*TailError)(nil); !errors.As(err, &te) || te.Seq != 207 {
		t.Errorf("budget: %v", err)
	}

	// What the caller gives wrong is not a broken tail.
	both := logData(206, 201, 201_000)
	both.Fence = logFence(206, 3, 200).Fence
	missingData := logData(206, 201, 201_000)
	missingData.Missing = true
	for name, c := range map[string]struct {
		objects []LogObject
		budget  int
	}{
		"not from the end":    {[]LogObject{logData(207, 201, 201_000), logMissing(208)}, 10},
		"a gap":               {[]LogObject{logData(206, 201, 201_000), logMissing(208)}, 10},
		"data and fence":      {[]LogObject{both, logMissing(207)}, 10},
		"missing with data":   {[]LogObject{missingData}, 10},
		"reads end too early": {[]LogObject{logData(206, 201, 201_000)}, 10},
		"nothing read":        {nil, 10},
		"no budget":           {[]LogObject{logMissing(206)}, 0},
	} {
		if _, err := h.CheckTail(c.objects, c.budget); err == nil || errors.Is(err, ErrTail) {
			t.Errorf("%s: %v, want an error that is not ErrTail", name, err)
		}
	}
}

// TestPinned: the states a head and its tail pin (design 4.4): the end,
// the state before and after each run, each mark, and the state after each
// data object of the tail. Two states at one TXID are an error.
func TestPinned(t *testing.T) {
	h := v2()
	h.Marks = append(h.Marks, Mark{TXID: 3, State: st(3), Snapshot: true})
	tail := Tail{
		End:  Point{Seq: 12, TXID: 10, State: st(10), Time: 10_000},
		Data: Point{Seq: 12, TXID: 10, State: st(10), Time: 10_000},
		Objects: []TailObject{
			{Seq: 10, TXID: 9, Post: st(9), Time: 9_000},
			{Seq: 11, Fence: true, Epoch: 4, TXID: 9, Post: st(9), Time: 9_000},
			{Seq: 12, TXID: 10, Post: st(10), Time: 10_000},
		},
		Missing: 13,
	}
	got, err := h.Pinned(tail)
	if err != nil {
		t.Fatal(err)
	}
	want := map[uint64]lsr.State{1: st(1), 3: st(3), 5: st(5), 8: st(8), 9: st(9), 10: st(10)}
	if !maps.Equal(got, want) {
		t.Errorf("pinned %v, want %v", got, want)
	}
	// With an empty tail, the head alone.
	got, err = h.Pinned(Tail{End: h.End, Data: h.End, Missing: h.End.Seq + 1})
	if err != nil {
		t.Fatal(err)
	}
	delete(want, 9)
	delete(want, 10)
	if !maps.Equal(got, want) {
		t.Errorf("pinned by the head %v, want %v", got, want)
	}
	for name, change := range map[string]func(*Head, *Tail){
		"a mark against a run":     func(h *Head, _ *Tail) { h.Marks[1].State = st(99); h.Marks[1].TXID = 5 },
		"a mark against the end":   func(h *Head, _ *Tail) { h.Marks[1].State = st(99); h.Marks[1].TXID = 8 },
		"the tail against the end": func(_ *Head, t *Tail) { t.Objects[0].TXID, t.Objects[0].Post = 8, st(99) },
		"two in the tail":          func(_ *Head, t *Tail) { t.Objects[2].TXID, t.Objects[2].Post = 9, st(99) },
	} {
		h, tail := h, tail
		h.Marks = slices.Clone(h.Marks)
		tail.Objects = slices.Clone(tail.Objects)
		change(&h, &tail)
		if _, err := h.Pinned(tail); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
