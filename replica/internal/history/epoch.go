// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"fmt"
	"slices"
)

// HeadOne is the head one of a start of epoch over m (design 5.3, S6):
// the tail objs taken in after the end of m (take), with the open run of
// a start before dropped, and an open run of epoch last. Nothing else
// changes: the writer sets the version, prev and writer, and CheckNext
// holds it to the rules (checkEpoch).
func (m Meta) HeadOne(epoch uint64, objs []Appended) (Meta, error) {
	h := m.Head
	h.Runs = slices.Clone(h.Runs)
	if n := len(h.Runs); n > 0 && h.Runs[n-1].Open() {
		h.Runs = h.Runs[:n-1]
	}
	h, err := take(h, objs)
	if err != nil {
		return Meta{}, err
	}
	h.Epoch = epoch
	h.Runs = append(h.Runs, Run{Epoch: epoch})
	return Meta{Head: h, Manifest: m.Manifest}, nil
}

// HeadTwo is the head two of a start over its head one m (S9): the open
// run of m dropped, objs taken in (what S7 adopted, then the fence of the
// epoch of m, last), the run of that fence given the epoch of m, and a
// start mark added or extended at the TXID the fence follows. Its From is
// the To of a start mark already there, or else the epoch of the last run
// before the run of the fence that holds data (the first run when none
// does): the runs after it are of starts that wrote no data, whose
// writers end at the same TXID, so the mark spans them. CheckNext holds
// it to the rules (checkHeadTwo).
func (m Meta) HeadTwo(objs []Appended) (Meta, error) {
	h := m.Head
	n := len(h.Runs)
	if n == 0 || !h.Runs[n-1].Open() {
		return Meta{}, fmt.Errorf("%w: a head two over a head with no open run", ErrAppend)
	}
	if n < 2 {
		return Meta{}, fmt.Errorf("%w: a head two with no run before its own", ErrAppend)
	}
	h.Runs = slices.Clone(h.Runs[:n-1])
	i := len(h.Runs) - 1
	for i > 0 && h.Runs[i].Empty() {
		i--
	}
	from := h.Runs[i].Epoch
	h, err := take(h, objs)
	if err != nil {
		return Meta{}, err
	}
	h.Runs[len(h.Runs)-1].Epoch = h.Epoch
	if i := slices.IndexFunc(h.Marks, func(k Mark) bool { return k.TXID == h.End.TXID && k.Start != (Span{}) }); i >= 0 {
		from = h.Marks[i].Start.To
	}
	if h.Marks, err = AddMark(h.Marks, Mark{TXID: h.End.TXID, State: h.End.State, Start: Span{From: from, To: h.Epoch}}); err != nil {
		return Meta{}, err
	}
	return Meta{Head: h, Manifest: m.Manifest}, nil
}
