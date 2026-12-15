// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
)

// decideStart goes on from the end of the replica only where the staged
// files and the database prove it, uploads only the chain from the end,
// removes only the files whose bytes the replica holds, and moves every
// other file aside.
func TestDecideStart(t *testing.T) {
	st := func(n uint64) lsr.State { return lsr.State{Sum: lsr.Hash{Lo: n}, Pages: 2, PageSize: 4096} }
	r, other := history.ID{1}, history.ID{2}
	sum := func(name string) [32]byte { return [32]byte{byte(len(name)), name[0], name[len(name)-1]} }
	entry := func(id history.ID, txid, pre, post uint64, kept bool) capture.Entry {
		name := capture.FileName(txid, txid)
		if kept {
			name = capture.KeptName(name)
		}
		return capture.Entry{Name: name, Kept: kept, SHA256: sum(capture.FileName(txid, txid) + string(rune('a'+txid))),
			File: capture.StagedFile{Name: "/stage/" + name, Post: st(post),
				Header: lsr.Header{Replica: id, MinTXID: txid, MaxTXID: txid, Pre: st(pre), Pages: 2, PageSize: 4096}}}
	}
	f := func(txid uint64) capture.Entry { return entry(r, txid, txid-1, txid, false) }
	branch := func(txid uint64) capture.Entry { // same TXID and states, other bytes
		e := f(txid)
		e.SHA256[31] = 1
		return e
	}
	bad := capture.Entry{Name: "0000000000000009-0000000000000009.lsr", Err: errors.New("damaged")}
	m := history.Meta{Head: history.Head{Replica: r, End: history.Point{TXID: 5, State: st(5)}}}
	named := func(_ context.Context, _ history.Meta, txid uint64) (history.Digest, bool, error) {
		return history.Digest(f(txid).SHA256), txid <= 5, nil
	}
	for _, tc := range []struct {
		name    string
		entries []capture.Entry
		goesOn  string // the file the database goes on from
		state   lsr.State
		empty   bool
		take    bool // this disk takes the replica over
		next    history.Next
		from    string
		aside   []string
		drop    []string
	}{
		{name: "staged up to the end", entries: []capture.Entry{f(4), f(5)}, goesOn: f(5).Name, state: st(9),
			next: history.NextIncremental, from: f(5).Name, drop: []string{f(4).Name}},
		{name: "staged after the end", entries: []capture.Entry{f(5), f(6), f(7)}, goesOn: f(7).Name, state: st(9),
			next: history.NextIncremental, from: f(7).Name, drop: []string{f(5).Name}},
		{name: "a gap in the staged files", entries: []capture.Entry{f(5), f(7)}, goesOn: f(7).Name, state: st(9),
			next: history.NextFullCopy, aside: []string{f(7).Name}, drop: []string{f(5).Name}},
		{name: "another state at a TXID", entries: []capture.Entry{f(5), entry(r, 6, 8, 6, false)}, goesOn: f(6).Name, state: st(9),
			next: history.NextFullCopy, aside: []string{f(6).Name}, drop: []string{f(5).Name}},
		{name: "the database goes on from the end, but its file is of another branch", entries: []capture.Entry{branch(5)}, goesOn: f(5).Name, state: st(9),
			next: history.NextFullCopy, aside: []string{f(5).Name}},
		{name: "staged files that end before the end", entries: []capture.Entry{f(3)}, goesOn: f(3).Name, state: st(3),
			next: history.NextFullCopy, drop: []string{f(3).Name}},
		{name: "staged files of another replica", entries: []capture.Entry{entry(other, 6, 5, 6, false)}, goesOn: f(6).Name, state: st(9),
			next: history.NextFullCopy, aside: []string{f(6).Name}},
		{name: "the database at the end, a file after it", entries: []capture.Entry{f(5), f(6)}, state: st(5),
			next: history.NextIncremental, aside: []string{f(6).Name}},
		{name: "the database at the end, its files gone", state: st(5), next: history.NextIncremental},
		{name: "kept files the replica holds, and one it does not", entries: []capture.Entry{entry(r, 3, 2, 3, true), func() capture.Entry {
			e := entry(r, 4, 3, 4, true)
			e.SHA256[31] = 1
			return e
		}(), f(5)}, goesOn: f(5).Name, state: st(9),
			next: history.NextIncremental, from: f(5).Name, aside: []string{capture.KeptName(f(4).Name)}, drop: []string{capture.KeptName(f(3).Name)}},
		{name: "a damaged file", entries: []capture.Entry{f(5), bad}, goesOn: f(5).Name, state: st(9),
			next: history.NextIncremental, from: f(5).Name, aside: []string{bad.Name}},
		{name: "the database elsewhere", entries: []capture.Entry{f(5), f(6)}, state: st(4),
			next: history.NextFullCopy, aside: []string{f(6).Name}, drop: []string{f(5).Name}},
		{name: "empty, with the chain after the end", entries: []capture.Entry{f(5), f(6), f(7)}, empty: true, state: lsr.Empty(4096),
			next: history.NextFill, aside: []string{f(6).Name, f(7).Name}, drop: []string{f(5).Name}},
		{name: "empty at the end", entries: []capture.Entry{f(5)}, empty: true, state: st(5),
			next: history.NextIncremental},
		{name: "a takeover with a chain after the end", entries: []capture.Entry{f(5), f(6), f(7)}, goesOn: f(7).Name, state: st(9), take: true,
			next: history.NextFullCopy, aside: []string{f(6).Name, f(7).Name}, drop: []string{f(5).Name}},
		{name: "a takeover of a database that goes on from the end", entries: []capture.Entry{f(5), f(6)}, goesOn: f(5).Name, state: st(9), take: true,
			next: history.NextIncremental, from: f(5).Name, aside: []string{f(6).Name}},
	} {
		l := capture.Local{Entries: tc.entries, State: tc.state, Empty: tc.empty, PageSize: 4096,
			GoesOnFrom: func(f capture.StagedFile) (bool, error) { return tc.goesOn != "" && f.Name == "/stage/"+tc.goesOn, nil }}
		v, err := decideStart(context.Background(), l, m, named, true, tc.take)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		var aside []string
		for _, a := range v.aside {
			aside = append(aside, a.Name)
		}
		from := ""
		if v.from.Name != "" {
			from = v.from.Name[len("/stage/"):]
		}
		if v.next != tc.next || from != tc.from || !slices.Equal(aside, tc.aside) || !slices.Equal(v.drop, tc.drop) {
			t.Errorf("%s: %v from %q, aside %v, drop %v; want %v from %q, aside %v, drop %v", tc.name,
				v.next, from, aside, v.drop, tc.next, tc.from, tc.aside, tc.drop)
		}
		if (v.next == history.NextFullCopy) != (v.why != nil) {
			t.Errorf("%s: why %v", tc.name, v.why)
		}
	}
}
