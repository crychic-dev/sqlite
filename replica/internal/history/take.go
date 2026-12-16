// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"fmt"
	"slices"
)

// take is h with the log objects objs taken into its runs, from the
// sequence number after its end, one after the other. A data object goes
// on the last run. A fence begins a run of its epoch, or joins the last run
// when that run has no data object, which keeps its epoch, so that runs of
// fences alone do not pile up (design 4.2). The end moves to the last object: at a fence, to
// the TXID, state and time the fence follows. A full data object gets a
// full mark at the TXID before it.
//
// Each object follows the history (I2): a data object is of this replica,
// holds the next TXID, applies to the state the history is in (a full one
// to any) and was staged no earlier than the data before it, and a fence
// follows the TXID and state the history is in. The last run of h is
// closed. The epochs of the runs the fences begin are left to Validate.
// Errors are ErrAppend.
func take(h Head, objs []Appended) (Head, error) {
	if len(h.Runs) == 0 || h.Runs[len(h.Runs)-1].Open() {
		return Head{}, fmt.Errorf("%w: log objects taken onto an open run", ErrAppend)
	}
	h.Runs = slices.Clone(h.Runs)
	h.Marks = slices.Clone(h.Marks)
	from := h.End.Seq
	for i, o := range objs {
		seq := from + 1 + uint64(i)
		bad := func(format string, args ...any) (Head, error) {
			return Head{}, fmt.Errorf("%w: sequence number %d: %s", ErrAppend, seq, fmt.Sprintf(format, args...))
		}
		cur := h.End
		last := &h.Runs[len(h.Runs)-1]
		if f := o.Fence; f != nil {
			switch {
			case o.Header != (Appended{}).Header:
				return bad("a fence with a data header")
			case f.Replica != h.Replica:
				return bad("fence of replica %v", f.Replica)
			case f.Epoch < 1:
				return bad("fence of epoch 0")
			case f.TXID != cur.TXID || f.State != cur.State:
				return bad("fence after TXID %d in %v, the history is at TXID %d in %v", f.TXID, f.State, cur.TXID, cur.State)
			}
			if last.Empty() {
				// The run keeps its epoch: a fence alone is of a start
				// that wrote no data, and the start mark of the next
				// start spans from the epoch of the run (HeadTwo).
				last.FHi, last.Lo, last.Hi = seq, seq+1, seq
			} else {
				h.Runs = append(h.Runs, Run{Epoch: f.Epoch, FLo: seq, FHi: seq, Lo: seq + 1, Hi: seq, TXID: cur.TXID + 1, Pre: cur.State, Post: cur.State})
			}
			h.End = Point{Seq: seq, TXID: cur.TXID, State: cur.State, Time: cur.Time}
			continue
		}
		d := o.Header
		switch {
		case d.Replica != h.Replica:
			return bad("data of replica %v", ID(d.Replica))
		case d.MinTXID != cur.TXID+1 || d.MaxTXID != d.MinTXID:
			return bad("data of TXIDs %d to %d after TXID %d", d.MinTXID, d.MaxTXID, cur.TXID)
		case !validState(o.Post) || !d.Full && !validState(d.Pre):
			return bad("data from state %v to %v", d.Pre, o.Post)
		case !d.Full && d.Pre != cur.State:
			return bad("data from state %v after state %v", d.Pre, cur.State)
		case !d.Full && d.Pre.PageSize != o.Post.PageSize:
			return bad("data from page size %d to %d, not full", d.Pre.PageSize, o.Post.PageSize)
		case d.Time < cur.Time:
			return bad("data of time %d after time %d", d.Time, cur.Time)
		}
		*last = last.To(d.MinTXID, o.Post)
		h.End = Point{Seq: seq, TXID: d.MinTXID, State: o.Post, Time: d.Time}
		if d.Full {
			marks, err := AddMark(h.Marks, Mark{TXID: cur.TXID, State: cur.State, Full: true})
			if err != nil {
				return bad("%v", err)
			}
			h.Marks = marks
		}
	}
	return h, nil
}
