// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"testing"

	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
)

// reaches says whether the database goes on from the end of the replica,
// and how, from what capture found: never from a state the replica's end
// is not in the history of.
func TestReaches(t *testing.T) {
	st := func(n uint64) lsr.State { return lsr.State{Sum: lsr.Hash{Lo: n}, Pages: 2, PageSize: 4096} }
	r, other := history.ID{1}, history.ID{2}
	file := func(id history.ID, min, max, pre, post uint64) capture.StagedFile {
		return capture.StagedFile{Name: capture.FileName(min, max), Post: st(post),
			Header: lsr.Header{Replica: id, MinTXID: min, MaxTXID: max, Pre: st(pre), Pages: 2, PageSize: 4096}}
	}
	end := history.Point{TXID: 5, State: st(5)}
	for _, tc := range []struct {
		name string
		l    capture.Local
		want reach
		ok   bool
	}{
		{"staged up to the end", capture.Local{Staged: []capture.StagedFile{file(r, 4, 4, 4, 4), file(r, 5, 5, 4, 5)}, GoesOn: true, State: st(9)}, goOn, true},
		{"staged after the end", capture.Local{Staged: []capture.StagedFile{file(r, 5, 5, 4, 5), file(r, 6, 6, 5, 6), file(r, 7, 7, 6, 7)}, GoesOn: true, State: st(9)}, goOn, true},
		{"a WAL lost after the staged files", capture.Local{Staged: []capture.StagedFile{file(r, 6, 6, 5, 6)}, Lost: true, State: st(9)}, goOn, true},
		{"a gap in the staged files", capture.Local{Staged: []capture.StagedFile{file(r, 5, 5, 4, 5), file(r, 7, 7, 6, 7)}, GoesOn: true, State: st(9)}, 0, false},
		{"another state at a TXID", capture.Local{Staged: []capture.StagedFile{file(r, 5, 5, 4, 5), file(r, 6, 6, 8, 6)}, GoesOn: true, State: st(9)}, 0, false},
		{"staged files that end before the end", capture.Local{Staged: []capture.StagedFile{file(r, 3, 3, 2, 3)}, GoesOn: true, State: st(3)}, 0, false},
		{"staged files of another replica", capture.Local{Staged: []capture.StagedFile{file(other, 5, 5, 4, 5)}, GoesOn: true, State: st(9)}, 0, false},
		{"the database not where its files end", capture.Local{Staged: []capture.StagedFile{file(r, 5, 5, 4, 5)}, State: st(9)}, 0, false},
		{"the database at the end", capture.Local{State: st(5)}, atEnd, true},
		{"the database at the end, its files gone", capture.Local{Staged: []capture.StagedFile{file(r, 3, 3, 2, 3)}, State: st(5)}, atEnd, true},
		{"the database elsewhere", capture.Local{State: st(4)}, 0, false},
		{"a copy that reached the end", capture.Local{State: st(9), Fill: &capture.FillMark{Replica: r, TXID: 5, State: st(5)}, FillReached: true}, filledAt, true},
		{"a copy not reached", capture.Local{State: st(9), Fill: &capture.FillMark{Replica: r, TXID: 5, State: st(5)}}, 0, false},
		{"a copy of another replica", capture.Local{State: st(9), Fill: &capture.FillMark{Replica: other, TXID: 5, State: st(5)}, FillReached: true}, 0, false},
		{"a copy to another end", capture.Local{State: st(9), Fill: &capture.FillMark{Replica: r, TXID: 4, State: st(4)}, FillReached: true}, 0, false},
		{"empty", capture.Local{Empty: true, State: lsr.Empty(4096)}, empty, true},
		{"empty, with files after the end", capture.Local{Empty: true, Staged: []capture.StagedFile{file(r, 6, 6, 5, 6), file(r, 7, 7, 6, 7)}}, empty, true},
		{"empty, with files off the end", capture.Local{Empty: true, Staged: []capture.StagedFile{file(r, 6, 6, 8, 6)}}, 0, false},
	} {
		got, ok := reaches(tc.l, r, end)
		if got != tc.want || ok != tc.ok {
			t.Errorf("%s: %d %v, want %d %v", tc.name, got, ok, tc.want, tc.ok)
		}
	}
}
