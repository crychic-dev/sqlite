// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"errors"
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
