// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/liustack/sqlite/replica/internal/lsr"
)

var (
	// ErrPastEnd is the error of a target after the end of the history.
	ErrPastEnd = errors.New("history: after the end of the replica")
	// ErrBeforeSnapshot is the error of a target before the oldest
	// snapshot (BeforeSnapshotError).
	ErrBeforeSnapshot = errors.New("history: before the oldest snapshot")
	// ErrUnreachable is the error of a target no named files restore,
	// such as one inside a merged file whose level 0 files are gone
	// (UnreachableError).
	ErrUnreachable = errors.New("history: no files restore this TXID")
)

// BeforeSnapshotError is the error of a target before the oldest snapshot.
type BeforeSnapshotError struct {
	Target uint64 // 0 for a time
	Oldest uint64 // the TXID of the oldest snapshot, 0 if there is none
}

func (e *BeforeSnapshotError) Error() string {
	if e.Target == 0 {
		return fmt.Sprintf("history: before the oldest snapshot, of TXID %d", e.Oldest)
	}
	return fmt.Sprintf("history: TXID %d is before the oldest snapshot, of TXID %d", e.Target, e.Oldest)
}

// Is makes the error ErrBeforeSnapshot.
func (e *BeforeSnapshotError) Is(target error) bool { return target == ErrBeforeSnapshot }

// UnreachableError is the error of a target no named files restore.
// Nearest is the largest TXID up to the target that they do restore.
type UnreachableError struct {
	Target, Nearest uint64
}

func (e *UnreachableError) Error() string {
	return fmt.Sprintf("history: no files restore TXID %d, the nearest TXID before it that restores is %d", e.Target, e.Nearest)
}

// Is makes the error ErrUnreachable.
func (e *UnreachableError) Is(target error) bool { return target == ErrUnreachable }

// StepKind says what a step of a plan applies.
type StepKind uint8

// Kinds of steps.
const (
	StepFile StepKind = iota + 1 // a merged file or a snapshot of the manifest
	StepL0                       // the level 0 files of a run, one TXID after another
)

// Step is a step of a restore: a file of the manifest, or the level 0
// files of the TXIDs From to To of a run.
type Step struct {
	Kind     StepKind
	File     File   // for StepFile
	Epoch    uint64 // of the run, for StepL0
	From, To uint64 // the TXIDs the step applies
	Pre      lsr.State
	// Post is the state after the step when PostKnown. It is not known only
	// for the last step, when it stops at a target whose state the
	// metadata does not say. The restore then checks each file only.
	Post      lsr.State
	PostKnown bool
}

// Plan is how to restore a TXID: the steps in order, the first a snapshot.
type Plan struct {
	Target uint64
	Steps  []Step
}

// planner finds a plan from what a version names, and nothing else.
type planner struct {
	m      Meta
	target uint64
	known  map[uint64]lsr.State
	sorted []uint64          // the TXIDs of known, in order
	starts map[uint64][]File // the files that are not snapshots, by Min
	runs   []Run             // the runs that are not empty
	dead   map[uint64]bool   // TXIDs from which the target cannot be reached
}

func (m Meta) planner(target uint64) (*planner, error) {
	if err := m.Validate(); err != nil {
		return nil, err
	}
	known, err := m.known()
	if err != nil {
		return nil, err
	}
	p := &planner{m: m, target: target, known: known, starts: map[uint64][]File{}, dead: map[uint64]bool{}}
	for t := range known {
		p.sorted = append(p.sorted, t)
	}
	slices.Sort(p.sorted)
	for _, f := range m.Manifest.Files {
		if f.Level != Snapshot {
			p.starts[f.Min] = append(p.starts[f.Min], f)
		}
	}
	// The file that goes farthest first, then the coarser level.
	for _, fs := range p.starts {
		slices.SortFunc(fs, func(a, b File) int {
			return cmp.Or(cmp.Compare(b.Max, a.Max), cmp.Compare(b.Level, a.Level), cmp.Compare(b.Epoch, a.Epoch), cmp.Compare(b.N, a.N))
		})
	}
	for _, r := range m.Head.Runs {
		if !r.Empty() {
			p.runs = append(p.runs, r)
		}
	}
	return p, nil
}

// files are the files that apply at TXID c in state s and stop at or before
// the target, the farthest first.
func (p *planner) files(c uint64, s lsr.State) []File {
	var out []File
	for _, f := range p.starts[c+1] {
		if f.Pre == s && f.Max <= p.target {
			out = append(out, f)
		}
	}
	return out
}

// run is the run whose level 0 files go on from TXID c, if c is a TXID of
// known state s where it can be entered.
func (p *planner) run(c uint64, s lsr.State) (Run, bool) {
	if k, ok := p.known[c]; !ok || k != s {
		return Run{}, false
	}
	for _, r := range p.runs {
		if r.Lo-1 <= c && c < r.Hi {
			return r, true
		}
	}
	return Run{}, false
}

// exits are the TXIDs where a walk through the level 0 files of r from c
// may stop: the target, or a TXID of known state, up to the end of r. First
// those where a file starts (so that as few level 0 files as can be are
// read), then the farthest, then the others, farthest first.
func (p *planner) exits(r Run, c uint64) []uint64 {
	last := min(r.Hi, p.target)
	i := sort.Search(len(p.sorted), func(i int) bool { return p.sorted[i] > c })
	j := sort.Search(len(p.sorted), func(i int) bool { return p.sorted[i] > last })
	var starts, rest []uint64
	for _, x := range p.sorted[i:j] {
		if x != last && len(p.files(x, p.known[x])) > 0 {
			starts = append(starts, x)
		} else if x != last {
			rest = append(rest, x)
		}
	}
	slices.Reverse(rest)
	out := starts
	if _, ok := p.known[last]; ok || last == p.target {
		out = append(out, last)
	}
	return append(out, rest...)
}

// search finds the steps from TXID c in state s to the target, trying the
// steps in the order the planner prefers and going back from a dead end.
func (p *planner) search(c uint64, s lsr.State) ([]Step, bool) {
	if c == p.target {
		return nil, true
	}
	if p.dead[c] {
		return nil, false
	}
	for _, f := range p.files(c, s) {
		if rest, ok := p.search(f.Max, f.Post); ok {
			step := Step{Kind: StepFile, File: f, From: f.Min, To: f.Max, Pre: f.Pre, Post: f.Post, PostKnown: true}
			return append([]Step{step}, rest...), true
		}
	}
	if r, ok := p.run(c, s); ok {
		for _, x := range p.exits(r, c) {
			step := Step{Kind: StepL0, Epoch: r.Epoch, From: c + 1, To: x, Pre: s}
			step.Post, step.PostKnown = p.known[x]
			if x == p.target {
				return []Step{step}, true
			}
			if rest, ok := p.search(x, step.Post); ok {
				return append([]Step{step}, rest...), true
			}
		}
	}
	p.dead[c] = true
	return nil, false
}

// snapshots are the snapshots of m, oldest first.
func (m Meta) snapshots() []File {
	var out []File
	for _, f := range m.Manifest.Files {
		if f.Level == Snapshot {
			out = append(out, f)
		}
	}
	slices.SortFunc(out, func(a, b File) int { return cmp.Compare(a.Max, b.Max) })
	return out
}

// PlanFrom plans a restore of target from the named snapshot s, from the
// metadata alone. A version is written only when it reaches the end from
// every snapshot (CheckNext).
func (m Meta) PlanFrom(s File, target uint64) (Plan, error) {
	p, err := m.planner(target)
	if err != nil {
		return Plan{}, err
	}
	if s.Level != Snapshot || !slices.Contains(m.Manifest.Files, s) {
		return Plan{}, invalid("snapshot %v is not named", s.Key())
	}
	return p.from(s)
}

func (p *planner) from(s File) (Plan, error) {
	switch {
	case p.target > p.m.Head.End.TXID:
		return Plan{}, fmt.Errorf("%w: TXID %d, the end is %d", ErrPastEnd, p.target, p.m.Head.End.TXID)
	case p.target < s.Max:
		return Plan{}, &BeforeSnapshotError{Target: p.target, Oldest: s.Max}
	}
	rest, ok := p.search(s.Max, s.Post)
	if !ok {
		return Plan{}, &UnreachableError{Target: p.target, Nearest: p.nearest()}
	}
	first := Step{Kind: StepFile, File: s, From: s.Min, To: s.Max, Pre: s.Pre, Post: s.Post, PostKnown: true}
	return Plan{Target: p.target, Steps: append([]Step{first}, rest...)}, nil
}

// Plan plans a restore of target from the metadata alone. It starts from
// the newest snapshot at or before the target, and from an
// older one when that one does not reach it.
func (m Meta) Plan(target uint64) (Plan, error) {
	p, err := m.planner(target)
	if err != nil {
		return Plan{}, err
	}
	if target > m.Head.End.TXID {
		return Plan{}, fmt.Errorf("%w: TXID %d, the end is %d", ErrPastEnd, target, m.Head.End.TXID)
	}
	snaps := m.snapshots()
	var oldest uint64
	if len(snaps) > 0 {
		oldest = snaps[0].Max
	}
	if len(snaps) == 0 || target < oldest {
		return Plan{}, &BeforeSnapshotError{Target: target, Oldest: oldest}
	}
	for i := len(snaps) - 1; i >= 0; i-- {
		if snaps[i].Max <= target {
			if plan, err := p.from(snaps[i]); err == nil {
				return plan, nil
			}
		}
	}
	return Plan{}, &UnreachableError{Target: target, Nearest: p.nearest()}
}

// nearest is the largest TXID up to the target that the named files
// restore: the TXIDs of known state reached from a snapshot, and from each
// such TXID inside a run every TXID of the run up to the target.
func (p *planner) nearest() uint64 {
	type node struct {
		c uint64
		s lsr.State
	}
	var best uint64
	seen := map[uint64]bool{}
	var queue []node
	for _, s := range p.m.snapshots() {
		if s.Max <= p.target && !seen[s.Max] {
			seen[s.Max] = true
			queue = append(queue, node{s.Max, s.Post})
		}
	}
	for len(queue) > 0 {
		n := queue[0]
		queue = queue[1:]
		best = max(best, n.c)
		for _, f := range p.files(n.c, n.s) {
			if !seen[f.Max] {
				seen[f.Max] = true
				queue = append(queue, node{f.Max, f.Post})
			}
		}
		if r, ok := p.run(n.c, n.s); ok {
			best = max(best, min(r.Hi, p.target))
			for _, x := range p.exits(r, n.c) {
				if s, ok := p.known[x]; ok && !seen[x] {
					seen[x] = true
					queue = append(queue, node{x, s})
				}
			}
		}
	}
	return best
}

// PlanTime plans a restore of the last TXID staged by the time t, from the
// metadata and the times of level 0 files, which only their headers hold:
// l0Time gives the time of the level 0 file of a TXID of a run, and is
// called only for the TXIDs between the last file of the manifest staged
// by t and the first one after. Times are those the writer staged at, in
// milliseconds, not when SQLite committed. Between two files of the
// manifest it takes the times of the level 0 files to grow with their TXIDs and
// searches them by halves: with a clock that went back, the TXID it gives
// is one staged by t whose next was staged after t.
func (m Meta) PlanTime(t time.Time, l0Time func(epoch, txid uint64) (int64, error)) (Plan, error) {
	if err := m.Validate(); err != nil {
		return Plan{}, err
	}
	at := t.UnixMilli()
	h := m.Head
	if h.End.Time <= at {
		return m.Plan(h.End.TXID)
	}
	// The last file staged by t, and the first after it.
	var lo uint64
	for _, f := range m.Manifest.Files {
		if f.Time <= at {
			lo = max(lo, f.Max)
		}
	}
	if lo == 0 {
		var oldest uint64
		if s := m.snapshots(); len(s) > 0 {
			oldest = s[0].Max
		}
		return Plan{}, &BeforeSnapshotError{Oldest: oldest}
	}
	hi := h.End.TXID
	for _, f := range m.Manifest.Files {
		if f.Time > at && f.Max > lo {
			hi = min(hi, f.Max)
		}
	}
	// The level 0 files of the TXIDs after lo and before hi, as one list.
	type part struct {
		epoch    uint64
		from, to uint64
	}
	var parts []part
	var n uint64
	for _, r := range h.Runs {
		from, to := max(r.Lo, lo+1), min(r.Hi, hi-1)
		if from <= to {
			parts = append(parts, part{r.Epoch, from, to})
			n += to - from + 1
		}
	}
	at2 := func(i uint64) (uint64, uint64) {
		for _, p := range parts {
			if k := p.to - p.from + 1; i >= k {
				i -= k
				continue
			}
			return p.epoch, p.from + i
		}
		panic("history: past the level 0 files")
	}
	// The first file staged after t, by halves in 64 bits: n may be more
	// than an int holds.
	first, end := uint64(0), n
	for first < end {
		mid := first + (end-first)/2
		e, txid := at2(mid)
		ms, err := l0Time(e, txid)
		if err != nil {
			return Plan{}, err
		}
		if ms > at {
			end = mid
		} else {
			first = mid + 1
		}
	}
	target := lo
	if first > 0 {
		_, target = at2(first - 1)
	}
	return m.Plan(target)
}
