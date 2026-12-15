// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"fmt"
	"slices"
	"sort"
	"unicode/utf8"

	"github.com/liustack/sqlite/replica/internal/lsr"
)

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrInvalid}, args...)...)
}

// validState says s can be the state of a database: a page size of SQLite,
// and the sum 0 when there is no page.
func validState(s lsr.State) bool {
	return lsr.ValidPageSize(s.PageSize) && (s.Pages > 0 || s.Sum == (lsr.Hash{}))
}

// Validate reports the first rule of a head on its own that h breaks.
func (h Head) Validate() error {
	switch {
	case h.Format != Format:
		return invalid("head format %d", h.Format)
	case h.Replica == ID{}:
		return invalid("head of no replica")
	case h.Version < 1:
		return invalid("head version 0")
	case h.Epoch < 1:
		return invalid("head epoch 0")
	case (h.Version == 1) != (h.Prev == Digest{}):
		return invalid("head version %d with prev %v: only version 1 has none", h.Version, h.Prev)
	case h.Writer.Lineage == ID{} || h.Writer.Process == ID{} || h.Writer.Attempt == ID{}:
		return invalid("writer with a zero ID")
	case !utf8.ValidString(h.Writer.Host):
		return invalid("host name not UTF-8")
	case h.End.TXID < 1:
		return invalid("end at TXID 0")
	case !validState(h.End.State):
		return invalid("end in state %v", h.End.State)
	case h.Floor > h.End.Seq:
		return invalid("floor at sequence number %d past the end at %d", h.Floor, h.End.Seq)
	}
	if err := h.validRuns(); err != nil {
		return err
	}
	if err := h.validMarks(); err != nil {
		return err
	}
	if r := h.Manifest; r != nil && (r.Epoch < 1 || r.Epoch > h.Epoch) {
		return invalid("manifest of epoch %d in a head of epoch %d", r.Epoch, h.Epoch)
	}
	return h.validDelta()
}

// validDelta checks Recent and Gone on their own: in order, once each, of
// files, none in both, and only after a manifest.
func (h Head) validDelta() error {
	if h.Manifest == nil && (len(h.Recent) > 0 || len(h.Gone) > 0) {
		return invalid("a delta of files and no manifest")
	}
	for i, f := range h.Recent {
		if err := f.validate(); err != nil {
			return err
		}
		if f.Epoch > h.Epoch {
			return invalid("recent file %v in a head of epoch %d", f.Key(), h.Epoch)
		}
		if i > 0 && compareFiles(h.Recent[i-1], f) >= 0 {
			return invalid("recent file %v after %v", f.Key(), h.Recent[i-1].Key())
		}
	}
	for i, k := range h.Gone {
		if k.Kind != KeyFile {
			return invalid("gone key %v not of a file", k)
		}
		if i > 0 && compareKeys(h.Gone[i-1], k) >= 0 {
			return invalid("gone key %v after %v", k, h.Gone[i-1])
		}
		if _, ok := slices.BinarySearchFunc(h.Recent, k, func(f File, k Key) int { return compareKeys(f.Key(), k) }); ok {
			return invalid("file %v both recent and gone", k)
		}
	}
	return nil
}

// validRuns: the closed runs cover the sequence numbers after the floor up
// to the end, one after the other, each its fences then its data objects,
// and their TXIDs go on from one to the next up to the end. The open run
// can only be the last, of the epoch of the head.
func (h Head) validRuns() error {
	if len(h.Runs) == 0 {
		return invalid("no run")
	}
	closed := h.Runs
	if last := h.Runs[len(h.Runs)-1]; last.Open() {
		if last != (Run{Epoch: last.Epoch}) {
			return invalid("open run of epoch %d with numbers or states %+v", last.Epoch, last)
		}
		if last.Epoch != h.Epoch {
			return invalid("open run of epoch %d in a head of epoch %d", last.Epoch, h.Epoch)
		}
		closed = h.Runs[:len(h.Runs)-1]
	}
	if len(closed) == 0 {
		if h.Floor != h.End.Seq {
			return invalid("no closed run, the floor at %d and the end at %d", h.Floor, h.End.Seq)
		}
		return nil
	}
	seq := h.Floor // the sequence number before the next run
	for i, r := range closed {
		switch {
		case r.Epoch < 1:
			return invalid("run of epoch 0")
		case r.Open():
			return invalid("open run of epoch %d before the last", r.Epoch)
		case r.FLo != seq+1:
			return invalid("run of epoch %d from sequence number %d after %d", r.Epoch, r.FLo, seq)
		case r.FHi+1 < r.FLo || r.Lo != r.FHi+1:
			return invalid("run of epoch %d with fences %d to %d and data from %d", r.Epoch, r.FLo, r.FHi, r.Lo)
		case r.Lo-1 > r.Hi: // not r.Hi+1, which wraps at the largest sequence number
			return invalid("run of epoch %d with data %d to %d", r.Epoch, r.Lo, r.Hi)
		case r.TXID < 1 || r.Hi-r.Lo >= -r.TXID && r.Hi >= r.Lo: // the last TXID wraps
			return invalid("run of epoch %d from TXID %d over %d data objects", r.Epoch, r.TXID, r.Hi-r.Lo+1)
		case !validState(r.Pre) || !validState(r.Post):
			return invalid("run of epoch %d in states %v and %v", r.Epoch, r.Pre, r.Post)
		case r.Empty() && r.Pre != r.Post:
			return invalid("empty run of epoch %d from %v to %v", r.Epoch, r.Pre, r.Post)
		case i < len(closed)-1 && r.Empty():
			return invalid("empty run of past epoch %d", r.Epoch)
		case i > 0 && r.FHi < r.FLo:
			// An epoch begins with its fence. Only the first run may
			// have none: epoch 1 of a new replica, or a run the floor
			// passed the fences of.
			return invalid("run of epoch %d with no fence after the run of epoch %d", r.Epoch, closed[i-1].Epoch)
		}
		if i > 0 {
			p := closed[i-1]
			if r.Epoch <= p.Epoch || r.First() != p.Last()+1 {
				return invalid("run of epoch %d from TXID %d after run of epoch %d to %d", r.Epoch, r.First(), p.Epoch, p.Last())
			}
		}
		seq = r.Hi
	}
	last := closed[len(closed)-1]
	switch {
	case len(closed) == len(h.Runs) && last.Epoch != h.Epoch:
		return invalid("last run of epoch %d in a head of epoch %d", last.Epoch, h.Epoch)
	case last.Hi != h.End.Seq || last.Last() != h.End.TXID || last.Post != h.End.State:
		return invalid("the runs end at sequence number %d, TXID %d in %v, the head at %d, %d in %v",
			last.Hi, last.Last(), last.Post, h.End.Seq, h.End.TXID, h.End.State)
	}
	return nil
}

func (h Head) validMarks() error {
	for i, m := range h.Marks {
		switch {
		case m.TXID < 1 || m.TXID > h.End.TXID:
			return invalid("mark at %d, the end at %d", m.TXID, h.End.TXID)
		case i > 0 && m.TXID <= h.Marks[i-1].TXID:
			return invalid("mark at %d after mark at %d", m.TXID, h.Marks[i-1].TXID)
		case !validState(m.State):
			return invalid("mark at %d in state %v", m.TXID, m.State)
		case !m.Snapshot && !m.Full && m.Start == (Span{}):
			return invalid("mark at %d of no kind", m.TXID)
		case m.Full && m.TXID >= h.End.TXID:
			// The full file comes after the mark, and is in the history.
			return invalid("full mark at %d, the end at %d", m.TXID, h.End.TXID)
		case m.Start != (Span{}) && (m.Start.From < 1 || m.Start.From >= m.Start.To || m.Start.To > h.Epoch):
			return invalid("start %v at %d in a head of epoch %d", m.Start, m.TXID, h.Epoch)
		}
	}
	return nil
}

// Validate reports the first rule of a manifest on its own that m breaks.
func (m Manifest) Validate() error {
	if m.Format != Format {
		return invalid("manifest format %d", m.Format)
	}
	if m.Replica == (ID{}) {
		return invalid("manifest of no replica")
	}
	for i, f := range m.Files {
		if err := f.validate(); err != nil {
			return err
		}
		if i > 0 && compareFiles(m.Files[i-1], f) >= 0 {
			return invalid("file %v after %v", f.Key(), m.Files[i-1].Key())
		}
	}
	return nil
}

func (f File) validate() error {
	k := f.Key()
	switch {
	case f.Level != L1 && f.Level != L2 && f.Level != Snapshot:
		return invalid("file %v of level %d", k, f.Level)
	case f.Epoch < 1:
		return invalid("file %v of epoch 0", k)
	case f.Min < 1 || f.Min > f.Max:
		return invalid("file %v of TXIDs %d to %d", k, f.Min, f.Max)
	case f.Size < 1:
		return invalid("file %v of %d bytes", k, f.Size)
	case !validState(f.Pre) || !validState(f.Post):
		return invalid("file %v in states %v and %v", k, f.Pre, f.Post)
	case (f.Level == Snapshot) != (f.Min == 1):
		// TXID 1 is the snapshot that begins a replica, and only a snapshot
		// starts there.
		return invalid("file %v: a snapshot, and only a snapshot, starts at TXID 1", k)
	case f.Min == 1 && (!f.Full || f.Pre != lsr.Empty(f.Post.PageSize)):
		return invalid("snapshot %v not full from the empty database", k)
	case !f.Full && f.Pre.PageSize != f.Post.PageSize:
		return invalid("file %v changes the page size and is not full", k)
	}
	return nil
}

// Validate reports the first rule of a version that m breaks: of the head,
// of the manifest, and between them.
func (m Meta) Validate() error {
	_, err := m.validate()
	return err
}

// validate is Validate, and gives what m.known gives once m is valid.
func (m Meta) validate() (map[uint64]lsr.State, error) {
	h := m.Head
	if err := h.Validate(); err != nil {
		return nil, err
	}
	if h.Manifest == nil {
		if m.Manifest.Format != 0 || m.Manifest.Replica != (ID{}) || len(m.Manifest.Files) > 0 {
			return nil, invalid("a manifest and a head that names none")
		}
	} else {
		if err := m.Manifest.Validate(); err != nil {
			return nil, err
		}
		if m.Manifest.Replica != h.Replica {
			return nil, invalid("manifest of replica %v in replica %v", m.Manifest.Replica, h.Replica)
		}
	}
	// The delta goes with its manifest: a file gone is one of it, a recent
	// one is not.
	for _, k := range h.Gone {
		if _, ok := slices.BinarySearchFunc(m.Manifest.Files, k, func(f File, k Key) int { return compareKeys(f.Key(), k) }); !ok {
			return nil, invalid("gone file %v not in the manifest", k)
		}
	}
	for _, f := range h.Recent {
		if _, ok := slices.BinarySearchFunc(m.Manifest.Files, f, compareFiles); ok {
			return nil, invalid("recent file %v already in the manifest", f.Key())
		}
	}
	files := m.Files()
	marks := map[uint64]Mark{}
	for _, k := range h.Marks {
		marks[k.TXID] = k
	}
	snapshots := map[uint64]bool{}
	for _, f := range files {
		k := f.Key()
		if f.Epoch > h.Epoch {
			return nil, invalid("file %v in a head of epoch %d", k, h.Epoch)
		}
		if f.Max > h.End.TXID {
			return nil, invalid("file %v past the end %d", k, h.End.TXID)
		}
		if f.Level == Snapshot {
			snapshots[f.Max] = true
			if k, ok := marks[f.Max]; !ok || !k.Snapshot {
				return nil, invalid("snapshot at %d with no snapshot mark", f.Max)
			}
			continue
		}
		// Merging never crosses a mark: the first mark at or after Min is at
		// or after Max.
		if i := sort.Search(len(h.Marks), func(i int) bool { return h.Marks[i].TXID >= f.Min }); i < len(h.Marks) && h.Marks[i].TXID < f.Max {
			return nil, invalid("file %v across the mark at %d", f.Key(), h.Marks[i].TXID)
		}
		if k, ok := marks[f.Min-1]; ok && k.Full && !f.Full {
			return nil, invalid("file %v after the full mark at %d is not full", f.Key(), k.TXID)
		}
	}
	for _, k := range h.Marks {
		if k.Snapshot && !snapshots[k.TXID] {
			return nil, invalid("snapshot mark at %d with no snapshot", k.TXID)
		}
	}
	known, err := m.known()
	if err != nil {
		return nil, err
	}
	// Last, as it encodes the manifest: the SHA-256 the head gives is that
	// of these files, so that a restore, which reads the manifest and
	// checks it, reads these. A manifest whose SHA-256 was computed before
	// is not encoded again (sums).
	if h.Manifest != nil {
		sum, err := sumOf(m.Manifest, h.Manifest.SHA256)
		if err != nil {
			return nil, err
		}
		if sum != h.Manifest.SHA256 {
			return nil, invalid("the head gives the manifest SHA-256 %v, the files are %v", h.Manifest.SHA256, sum)
		}
	}
	return known, nil
}

// known is the TXIDs whose state the metadata says, and the state: those
// the head pins, and the state before and after each file. Two different
// states at one TXID are an error.
func (m Meta) known() (map[uint64]lsr.State, error) {
	p := pins{k: map[uint64]lsr.State{}}
	m.Head.pin(&p)
	for _, f := range m.Files() {
		p.add(f.Min-1, f.Pre, "the pre of file %v", f.Key())
		p.add(f.Max, f.Post, "the post of file %v", f.Key())
	}
	return p.k, p.err
}

// Pinned is the states the history of h and its tail t pin, by TXID
// (design 4.4): the end of h, the state before and after each run, each
// mark, and the state after each data object of t. Two different states
// at one TXID are an error. t is the tail CheckTail gave for h.
func (h Head) Pinned(t Tail) (map[uint64]lsr.State, error) {
	p := pins{k: map[uint64]lsr.State{}}
	h.pin(&p)
	for _, o := range t.Objects {
		if !o.Fence {
			p.add(o.TXID, o.Post, "the data object at sequence number %d of the tail", o.Seq)
		}
	}
	return p.k, p.err
}

// pin adds the states h pins: its end, the state before and after each
// run, and each mark.
func (h Head) pin(p *pins) {
	p.add(h.End.TXID, h.End.State, "the end")
	for _, r := range h.Runs {
		if r.Open() {
			continue
		}
		p.add(r.First()-1, r.Pre, "the pre of the run of epoch %d", r.Epoch)
		p.add(r.Last(), r.Post, "the post of the run of epoch %d", r.Epoch)
	}
	for _, x := range h.Marks {
		p.add(x.TXID, x.State, "a mark")
	}
}

// pins is states by TXID, and the error of the first TXID given two
// different states. TXID 0 is left out: the pre of a snapshot is the empty
// database of its own page size, and snapshots after a full file that
// changed the page size do not agree on it, while no restore stops at
// TXID 0.
type pins struct {
	k   map[uint64]lsr.State
	err error
}

// add adds s at txid. what says where the state comes from, for the error
// only: fmt would allocate for each TXID.
func (p *pins) add(txid uint64, s lsr.State, what string, args ...any) {
	if p.err != nil || txid == 0 {
		return
	}
	if old, ok := p.k[txid]; ok && old != s {
		p.err = invalid("TXID %d in state %v and, by %s, %v", txid, old, fmt.Sprintf(what, args...), s)
		return
	}
	p.k[txid] = s
}
