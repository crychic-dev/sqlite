// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"errors"
	"fmt"

	"github.com/liustack/sqlite/replica/internal/lsr"
)

// The tail of a version of the head is what the log holds after its end:
// from End.Seq+1, the objects that are there one after the other, up to the
// first key that is not (404). Each follows the one before it. A data
// object holds the next TXID and applies to the state the tail is in (a
// full one to any), is of this replica and was staged no earlier than the
// data before it. A fence follows the TXID and state the tail is in, and
// its epoch is not past the head's and never goes back. Nothing in the tail
// is ever dropped: the next writer to start takes it into the head.

// ErrTail is the error of a tail that does not follow the head (TailError).
// It is not yet a broken replica: the head may have moved on since it was
// read, and the reader reads the head again before it says so.
var ErrTail = errors.New("history: the tail does not follow the head")

// TailError says where a tail stops following its head.
type TailError struct {
	Seq uint64 // the log key
	Why string
}

func (e *TailError) Error() string {
	return fmt.Sprintf("%v: at sequence number %d: %s", ErrTail, e.Seq, e.Why)
}

func (e *TailError) Unwrap() error { return ErrTail }

// Fence is what a fence object says that the tail is checked by: the
// writer of an epoch begins after the TXID and state it follows.
type Fence struct {
	Replica ID
	Epoch   uint64
	TXID    uint64
	State   lsr.State
}

// LogObject is what a read of the log key Seq gave: nothing (Missing), a
// data object (Data, the header of its file, and PostSum, the sum after it
// from its trailer), a fence, or, with none of them, an object that is not
// a log object. SHA256 is its metadata sha256, zero when it has none.
// Read is the SHA-256 of its bytes when the reader read it whole, zero
// when it read only its ends.
type LogObject struct {
	Seq     uint64
	Missing bool
	Data    *lsr.Header
	PostSum lsr.Hash
	Fence   *Fence
	SHA256  Digest
	Read    Digest
}

// TailObject is an object of a tail. Of a data object: its TXID, the state
// after it and the time of its last commit. Of a fence: its epoch, and the
// TXID, state and time it follows.
type TailObject struct {
	Seq    uint64
	Fence  bool
	Epoch  uint64
	TXID   uint64
	Post   lsr.State
	Time   int64
	Full   bool
	SHA256 Digest
}

// Tail is a tail that follows its head. End (T) is where it ends: the last
// object, or the end of the head when it is empty. Data (D) is the last
// data object, or the end of the head when it holds none. Missing is the
// sequence number of the 404 that ends it.
type Tail struct {
	End     Point
	Data    Point
	Objects []TailObject
	Missing uint64
}

// CheckTail checks the tail of h that objects read: from h.End.Seq+1 in
// order, up to and with the first 404, and maybe more, which are dropped.
// A tail that does not follow h is a *TailError, and so is one with no 404
// in the first budget keys. Objects that do not hold a 404 within budget,
// or are not in order from h.End.Seq+1, are the caller's error.
func (h Head) CheckTail(objects []LogObject, budget int) (Tail, error) {
	if budget < 1 {
		return Tail{}, fmt.Errorf("history: a tail read with a budget of %d keys", budget)
	}
	t := Tail{End: h.End, Data: h.End}
	var epoch uint64 // of the last fence
	for i, o := range objects {
		seq := h.End.Seq + 1 + uint64(i)
		bad := func(format string, args ...any) (Tail, error) {
			return Tail{}, &TailError{Seq: seq, Why: fmt.Sprintf(format, args...)}
		}
		switch {
		case i == budget:
			return Tail{}, &TailError{Seq: seq - 1, Why: fmt.Sprintf("no 404 in %d keys after %d", budget, h.End.Seq)}
		case o.Seq != seq:
			return Tail{}, fmt.Errorf("history: the read of sequence number %d is given as the %dth after %d", o.Seq, i+1, h.End.Seq)
		case o.Data != nil && o.Fence != nil, o.Missing && (o.Data != nil || o.Fence != nil):
			return Tail{}, fmt.Errorf("history: the read of sequence number %d gives more than one kind of object", seq)
		case o.Missing:
			t.Missing = seq
			return t, nil
		case o.SHA256 == Digest{}:
			return bad("no sha256")
		case o.Read != Digest{} && o.Read != o.SHA256:
			return bad("sha256 %x, its bytes %x", o.SHA256, o.Read)
		}
		cur := t.End
		switch {
		case o.Data != nil:
			d := o.Data
			post := d.Post(o.PostSum)
			switch {
			case d.Replica != h.Replica:
				return bad("data of replica %v", ID(d.Replica))
			case d.MinTXID != d.MaxTXID:
				return bad("data of TXIDs %d to %d", d.MinTXID, d.MaxTXID)
			case d.MinTXID != cur.TXID+1:
				return bad("data of TXID %d after TXID %d", d.MinTXID, cur.TXID)
			case !validState(post) || !d.Full && !validState(d.Pre):
				return bad("data from state %v to %v", d.Pre, post)
			case !d.Full && d.Pre != cur.State:
				return bad("data from state %v after state %v", d.Pre, cur.State)
			case !d.Full && d.Pre.PageSize != post.PageSize:
				return bad("data from page size %d to %d, not full", d.Pre.PageSize, post.PageSize)
			case d.Time < t.Data.Time:
				return bad("data of time %d after time %d", d.Time, t.Data.Time)
			}
			t.End = Point{Seq: seq, TXID: d.MinTXID, State: post, Time: d.Time}
			t.Data = t.End
			t.Objects = append(t.Objects, TailObject{Seq: seq, TXID: d.MinTXID, Post: post, Time: d.Time, Full: d.Full, SHA256: o.SHA256})
		case o.Fence != nil:
			f := o.Fence
			switch {
			case f.Replica != h.Replica:
				return bad("fence of replica %v", f.Replica)
			case f.Epoch < 1 || f.Epoch > h.Epoch:
				return bad("fence of epoch %d in the tail of a head of epoch %d", f.Epoch, h.Epoch)
			case f.Epoch < epoch:
				return bad("fence of epoch %d after a fence of epoch %d", f.Epoch, epoch)
			case f.TXID != cur.TXID || f.State != cur.State:
				return bad("fence after TXID %d in %v, the tail is at TXID %d in %v", f.TXID, f.State, cur.TXID, cur.State)
			}
			epoch = f.Epoch
			t.End = Point{Seq: seq, TXID: cur.TXID, State: cur.State, Time: cur.Time}
			t.Objects = append(t.Objects, TailObject{Seq: seq, Fence: true, Epoch: f.Epoch, TXID: cur.TXID, Post: cur.State, Time: cur.Time, SHA256: o.SHA256})
		default:
			return bad("not a log object")
		}
	}
	if len(objects) < budget {
		return Tail{}, fmt.Errorf("history: the reads of the tail end at %d keys after %d, before a 404 and before the budget of %d", len(objects), h.End.Seq, budget)
	}
	return Tail{}, &TailError{Seq: h.End.Seq + uint64(budget), Why: fmt.Sprintf("no 404 in %d keys after %d", budget, h.End.Seq)}
}

// WithTail is the metadata a reader has of m and its tail t, which
// CheckTail gave for m.Head (design 5.11 step 3): the tail taken in as the
// last runs (take), so that the end is the end of the tail, and a full
// mark at the TXID before each full data object of it, which no head has
// written yet. An open run stays last when the tail has no fence of its
// epoch. Plans, the full marks of a restore and the checks of a reader
// all use it. It is not a version: it is never written.
func (m Meta) WithTail(t Tail) (Meta, error) {
	h := m.Head
	var open *Run
	if last := h.Runs[len(h.Runs)-1]; last.Open() {
		open = &last
		h.Runs = h.Runs[:len(h.Runs)-1]
	}
	h, err := take(h, t.Appended(h))
	if err != nil {
		return Meta{}, fmt.Errorf("%w: the tail: %w", ErrInvalid, err)
	}
	if h.End != t.End {
		return Meta{}, fmt.Errorf("%w: the tail ends at %+v, its objects at %+v", ErrInvalid, t.End, h.End)
	}
	if open != nil && h.Runs[len(h.Runs)-1].Epoch != open.Epoch {
		h.Runs = append(h.Runs, *open)
	}
	v := m
	v.Head = h
	v.times = make(map[uint64]int64, len(t.Objects))
	for _, o := range t.Objects {
		if !o.Fence {
			v.times[o.TXID] = o.Time
		}
	}
	if err := v.Validate(); err != nil {
		return Meta{}, fmt.Errorf("the metadata with the tail: %w", err)
	}
	return v, nil
}

// Appended is the objects of the tail t of h as a version takes them in
// (Rules.Appended, take): a data object from the state the tail is in.
func (t Tail) Appended(h Head) []Appended {
	objs := make([]Appended, 0, len(t.Objects))
	cur := h.End
	for _, o := range t.Objects {
		if o.Fence {
			objs = append(objs, Appended{Fence: &Fence{Replica: h.Replica, Epoch: o.Epoch, TXID: o.TXID, State: o.Post}})
			continue
		}
		d := lsr.Header{Full: o.Full, Replica: h.Replica, MinTXID: o.TXID, MaxTXID: o.TXID, Pre: cur.State,
			Pages: o.Post.Pages, PageSize: o.Post.PageSize, Time: o.Time}
		objs = append(objs, Appended{Header: d, Post: o.Post})
		cur = Point{TXID: o.TXID, State: o.Post, Time: o.Time}
	}
	return objs
}
