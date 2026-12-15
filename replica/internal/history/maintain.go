// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"fmt"
	"slices"
	"time"

	"github.com/liustack/sqlite/replica/internal/lsr"
)

// What maintenance changes in a version, besides the files it uploads:
// which merges are due (Merges), and what is due to come off the lists
// (Trim, TrimAt). Each gives what the checks of CheckNext pass, so that a
// version the writer builds with them is written.

// Merge is a file maintenance makes: of level 1 from the data objects of
// the run of epoch Epoch, TXIDs Min to Max at the sequence numbers Lo to
// Hi, or of level 2 from the L1 files Files, which follow one another from
// Min to Max.
type Merge struct {
	Level    int
	Min, Max uint64
	Lo, Hi   uint64    // for level 1
	Pre      lsr.State // the state at Min-1
	Epoch    uint64    // of the run, for level 1
	Files    []File    // for level 2
}

// Merges are the merges into level (L1 or L2) that m has files for. They
// begin after the last file of the level and the oldest snapshot, and
// after the last L2 too for level 1, and go to the end. Each stops at a
// mark, at the end of a run (where the fences of the next one are), and at
// the first of cuts, the TXIDs of the snapshots being made, which have no
// mark yet: none goes past it, since the state there is not one m says, so
// a merge after it waits for the snapshot to be named. A merge of level 2 holds the L1 files that follow
// one another from where it begins, up to a gap.
//
// Each begins at a TXID whose state m says, and ends at a mark, at the end
// of a run, at the end of m, at a cut or at the end of an L1: a state m
// says, or one this epoch confirmed (a cut is a TXID this epoch staged, or
// the end of the epoch before, a mark).
func (m Meta) Merges(level int, cuts []uint64) ([]Merge, error) {
	if level != L1 && level != L2 {
		return nil, fmt.Errorf("%w: merges into level %d", ErrInvalid, level)
	}
	known, err := m.known()
	if err != nil {
		return nil, err
	}
	h := m.Head
	cut := h.End.TXID
	for _, c := range cuts {
		cut = min(cut, c)
	}
	marks := map[uint64]bool{}
	for _, k := range h.Marks {
		marks[k.TXID] = true
	}
	start := m.MergeStart(level)
	var out []Merge
	if level == L1 {
		for t := start; t < cut; {
			i := slices.IndexFunc(h.Runs, func(r Run) bool { return r.First() <= t+1 && t+1 <= r.Last() })
			if i < 0 {
				return nil, fmt.Errorf("%w: TXID %d, after the files merged, is in no run", ErrInvalid, t+1)
			}
			r := h.Runs[i]
			pre, ok := known[t]
			if !ok {
				return nil, fmt.Errorf("%w: the merged files end at TXID %d, of no known state", ErrInvalid, t)
			}
			end := min(r.Last(), cut)
			for _, k := range h.Marks {
				if t < k.TXID && k.TXID < end {
					end = k.TXID
					break
				}
			}
			out = append(out, Merge{Level: L1, Min: t + 1, Max: end, Lo: r.Lo + t + 1 - r.TXID, Hi: r.Lo + end - r.TXID, Pre: pre, Epoch: r.Epoch})
			t = end
		}
		return out, nil
	}
	l1 := map[uint64]File{}
	for _, f := range m.Files() {
		if f.Level == L1 {
			l1[f.Min] = f
		}
	}
	for t := start; t < cut; {
		var group []File
		for t < cut {
			f, ok := l1[t+1]
			if !ok || f.Max > cut || len(group) > 0 && marks[t] {
				break
			}
			group = append(group, f)
			t = f.Max
		}
		if len(group) == 0 {
			break
		}
		out = append(out, Merge{Level: L2, Min: group[0].Min, Max: t, Pre: group[0].Pre, Files: group})
	}
	return out, nil
}

// copyLists is m with lists of its own.
func (m Meta) copyLists() Meta {
	m.Head.Runs = slices.Clone(m.Head.Runs)
	m.Head.Marks = slices.Clone(m.Head.Marks)
	m.Head.Recent = slices.Clone(m.Head.Recent)
	m.Head.Gone = slices.Clone(m.Head.Gone)
	if r := m.Head.Manifest; r != nil {
		c := *r
		m.Head.Manifest = &c
	}
	m.Manifest.Files = slices.Clone(m.Manifest.Files)
	return m
}

// Trim is m with what is due at r.Now taken off its lists, and says
// whether anything was. It takes, in turn:
//
//   - Retention: the oldest snapshot kept is the newest made Retention ago
//     or before. The snapshots before it go, with the files that end at or
//     before it, the marks before it, and the level 0 files up to it. The
//     run of a past epoch left with none goes. The newest snapshot always
//     stays.
//   - The L1 files an L2 holds, all of them together once the youngest was
//     made L1Keep ago: taking one of them only would leave the next with
//     no way in (ErrStranded). They stay while a run starts inside the L2,
//     after the first of them: the TXID before the run is the end of one of
//     them, and nothing else reaches it. The next step pushes the run past
//     them, and the next version takes them. They also stay while the L2
//     reaches the end and a run starts at it: the L2 holds no level 0 file
//     then, and the run goes on only by the ends of the L1 files.
//   - The level 0 files that merged files made L0Keep ago hold, from the
//     start of each run on: its lo goes past them. The run of a past epoch
//     left with none goes, the run of the epoch stays empty.
//
// Neither the retention line nor a run's lo goes past a merged file or a
// snapshot that reaches the end of m: the level 0 file of the end stays
// named, so that a start at the end proves its own staged file by its
// SHA-256 (keepsEnd).
//
// The manifest it names is not changed: the caller names a new one when the
// files changed. It takes files off the manifest itself, not by a delta:
// it is given versions with none.
func (m Meta) Trim(r Rules) (Meta, bool) {
	n := m.copyLists()
	h := &n.Head
	known, err := m.known()
	if err != nil {
		return m, false
	}
	now := r.Now.UnixMilli()
	// Retention.
	snaps := m.snapshots()
	line := r.Now.Add(-r.Retention).UnixMilli()
	k := -1
	for i, s := range snaps {
		if s.Made <= line && m.keepsEnd(s.Max) {
			k = i
		}
	}
	if k > 0 {
		keep := snaps[k]
		n.Manifest.Files = slices.DeleteFunc(n.Manifest.Files, func(f File) bool {
			return f.Max < keep.Max || f.Max == keep.Max && f.Level != Snapshot
		})
		h.Marks = slices.DeleteFunc(h.Marks, func(x Mark) bool { return x.TXID < keep.Max })
		var runs []Run
		for _, x := range h.Runs {
			if x.Epoch != h.Epoch && x.Last() <= keep.Max {
				continue
			}
			if x.First() <= keep.Max {
				x = x.From(keep.Max+1, keep.Post)
			}
			runs = append(runs, x)
		}
		h.Runs = runs
	}
	// The L1 files under an L2.
	var drop []Key
	for _, g := range n.Files() {
		if g.Level != L2 || m.holdsWayIn(g, h.Runs) {
			continue
		}
		var under []Key
		old := true
		for _, f := range n.Files() {
			if f.Level == L1 && g.Min <= f.Min && f.Max <= g.Max {
				under = append(under, f.Key())
				old = old && f.Made <= now-r.L1Keep.Milliseconds()
			}
		}
		if old {
			drop = append(drop, under...)
		}
	}
	n.Manifest.Files = slices.DeleteFunc(n.Manifest.Files, func(f File) bool { return slices.Contains(drop, f.Key()) })
	// The level 0 files under merged files made L0Keep ago.
	holds := map[uint64]File{} // by Min: the one that goes farthest, before the end
	for _, f := range n.Files() {
		if f.Level != Snapshot && f.Made <= now-r.L0Keep.Milliseconds() && m.keepsEnd(f.Max) {
			if g, ok := holds[f.Min]; !ok || f.Max > g.Max {
				holds[f.Min] = f
			}
		}
	}
	var runs []Run
	for _, x := range h.Runs {
		lo := x.First()
		for lo <= x.Last() {
			f, ok := holds[lo]
			if !ok || f.Max > x.Last() {
				break
			}
			lo = f.Max + 1
		}
		if lo > x.First() {
			x = x.From(lo, known[lo-1])
		}
		if x.Empty() && x.Epoch != h.Epoch {
			continue
		}
		runs = append(runs, x)
	}
	h.Runs = runs
	h.SetFloor()
	changed := !slices.Equal(m.Head.Runs, h.Runs) || !slices.Equal(m.Head.Marks, h.Marks) || !slices.Equal(m.Files(), n.Files())
	if !changed {
		return m, false
	}
	return n, true
}

// keepsEnd says the lists may let go of what is up to txid and keep the
// level 0 file of the end named: txid is before the end, or the end is the
// first snapshot, which is no level 0 file. The next start compares the
// staged file of the end with the object the head names for it.
func (m Meta) keepsEnd(txid uint64) bool {
	end := m.Head.End.TXID
	return txid < end || end <= 1
}

// holdsWayIn says the L1 files under the L2 g must stay: a run starts
// inside g (runInside), or at its start while g reaches the end of m. Then
// the level 0 files of the end stay named (keepsEnd), and the run goes on
// only by the ends of those L1 files.
func (m Meta) holdsWayIn(g File, runs []Run) bool {
	if runInside(g, runs) {
		return true
	}
	return !m.keepsEnd(g.Max) && slices.ContainsFunc(runs, func(x Run) bool { return !x.Empty() && x.First() == g.Min })
}

// runInside says a run starts inside the L2 g, after its first TXID: the
// TXID before the run is the end of an L1 file g holds.
func runInside(g File, runs []Run) bool {
	return slices.ContainsFunc(runs, func(x Run) bool { return g.Min < x.First() && x.First() <= g.Max })
}

// TrimAt is when Trim takes something from m next, with no new file: a
// time at or before r.Now when something is due now, false when nothing
// ever is.
func (m Meta) TrimAt(r Rules) (time.Time, bool) {
	var at int64
	ok := false
	soon := func(t int64) {
		if !ok || t < at {
			at, ok = t, true
		}
	}
	snaps := m.snapshots()
	for _, s := range snaps[min(1, len(snaps)):] {
		if m.keepsEnd(s.Max) {
			soon(s.Made + r.Retention.Milliseconds())
		}
	}
	for _, g := range m.Files() {
		if g.Level != L2 || m.holdsWayIn(g, m.Head.Runs) {
			// With a run inside, the L1 files go after the level 0 files,
			// which come due below.
			continue
		}
		var youngest int64
		under := false
		for _, f := range m.Files() {
			if f.Level == L1 && g.Min <= f.Min && f.Max <= g.Max {
				youngest, under = max(youngest, f.Made), true
			}
		}
		if under {
			soon(youngest + r.L1Keep.Milliseconds())
		}
	}
	for _, x := range m.Head.Runs {
		for _, f := range m.Files() {
			if f.Level != Snapshot && !x.Empty() && f.Min == x.First() && f.Max <= x.Last() && m.keepsEnd(f.Max) {
				soon(f.Made + r.L0Keep.Milliseconds())
			}
		}
	}
	if !ok {
		return time.Time{}, false
	}
	return time.UnixMilli(at), true
}

// StateAt is the state m says the database is in at txid, false when m
// says none or does not hold together.
func (m Meta) StateAt(txid uint64) (lsr.State, bool) {
	known, err := m.known()
	if err != nil {
		return lsr.State{}, false
	}
	s, ok := known[txid]
	return s, ok
}

// Snapshots are the snapshots m names, oldest first.
func (m Meta) Snapshots() []File { return m.snapshots() }

// MergeStart is the TXID the merges into level (L1 or L2) of m begin
// after: the end of the last file of the level or above, or the oldest
// snapshot when it is later, 0 with neither. Later versions only move it
// on: the files that set it go at retention only, with the snapshots
// before them.
func (m Meta) MergeStart(level int) uint64 {
	var start uint64
	if s := m.snapshots(); len(s) > 0 {
		start = s[0].Max
	}
	for _, f := range m.Files() {
		if f.Level != Snapshot && f.Level >= level {
			start = max(start, f.Max)
		}
	}
	return start
}
