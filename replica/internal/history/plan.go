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

// Step is a step of a restore: a file of the manifest, or the data
// objects of the TXIDs From to To of a run, at the sequence numbers Lo to
// Hi.
type Step struct {
	Kind     StepKind
	File     File   // for StepFile
	Epoch    uint64 // of the run, for StepL0
	From, To uint64 // the TXIDs the step applies
	Lo, Hi   uint64 // the sequence numbers, for StepL0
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

// Fetch is an object a restore reads: a data object of the log, at Seq,
// of the run of Epoch, holding TXID, or a file of the manifest.
type Fetch struct {
	Log              bool
	Seq, Epoch, TXID uint64
	File             File
}

// Fetches are the objects p reads: the data objects of the log first, by
// sequence number, then the files of its steps in their order. The log
// goes first (design 5.11 step 5): the floor can take its keys away, and
// one read of the head after them all proves that none was taken away
// and made again before it was read.
func (p Plan) Fetches() []Fetch {
	var logs, files []Fetch
	for _, s := range p.Steps {
		if s.Kind == StepFile {
			files = append(files, Fetch{File: s.File})
			continue
		}
		for t := s.From; t <= s.To; t++ {
			logs = append(logs, Fetch{Log: true, Seq: s.Lo + t - s.From, Epoch: s.Epoch, TXID: t})
		}
	}
	return append(logs, files...)
}

// planner finds a plan from what a version names, and nothing else.
//
// The TXIDs a plan may stop at are the nodes: those of known state and the
// target. An edge goes from a node c to a node x by a file of the manifest
// that starts at c+1 from the state of c and ends at x, or by the level 0
// files of a run from c+1 to x, c and x inside the run. Edges only go
// forward, so one pass from the target down says from which nodes the
// target can be reached (ok), and a pass up from the start then never
// takes an edge to a dead end. Both passes are linear in the nodes and the
// files, but for a binary search to find a run, so the planner allocates
// in proportion to the manifest.
type planner struct {
	m      Meta
	target uint64
	nodes  []uint64       // the nodes up to the target, in order
	at     map[uint64]int // the index of each node
	state  []lsr.State    // of each node, zero for the target when unknown
	known  []bool         // the state of the node is known
	starts map[uint64][]File
	runs   []Run // the runs that are not empty, in order

	ok      []bool // the target can be reached from the node
	depart  []bool // a file that reaches the target starts at the node
	nextOK  []int  // the first node after it with ok, len(nodes) if none
	nextDep []int  // the first node after it with depart, len(nodes) if none
	lastOK  []int  // the last node at or before it with ok, -1 if none
}

func (m Meta) planner(target uint64) (*planner, error) {
	known, err := m.validate()
	if err != nil {
		return nil, err
	}
	return m.plannerOf(known, target), nil
}

// plannerOf is the planner of m, valid, whose known states are known
// (validate): it does not change them.
func (m Meta) plannerOf(known map[uint64]lsr.State, target uint64) *planner {
	p := &planner{m: m, target: target, starts: map[uint64][]File{}}
	for t := range known {
		if t <= target {
			p.nodes = append(p.nodes, t)
		}
	}
	if _, ok := known[target]; !ok {
		p.nodes = append(p.nodes, target)
	}
	slices.Sort(p.nodes)
	n := len(p.nodes)
	p.at = make(map[uint64]int, n)
	p.state = make([]lsr.State, n)
	p.known = make([]bool, n)
	for i, t := range p.nodes {
		p.at[t] = i
		p.state[i], p.known[i] = known[t]
	}
	for _, f := range m.Files() {
		if f.Level != Snapshot && f.Max <= target {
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
	p.solve()
	return p
}

// file is the file a plan takes from node i: the first, in the order the
// planner prefers, from the state of the node to a node that reaches the
// target.
func (p *planner) file(i int) (File, bool) {
	if !p.known[i] {
		return File{}, false
	}
	for _, f := range p.starts[p.nodes[i]+1] {
		if f.Pre == p.state[i] && p.ok[p.at[f.Max]] {
			return f, true
		}
	}
	return File{}, false
}

// run is the run whose level 0 files go on from node i, entered at a TXID
// of known state, and the last node its files reach: its end or the target.
func (p *planner) run(i int) (Run, int, bool) {
	c := p.nodes[i]
	if !p.known[i] {
		return Run{}, 0, false
	}
	// The first run that ends after c.
	k := sort.Search(len(p.runs), func(k int) bool { return p.runs[k].Last() > c })
	if k == len(p.runs) || p.runs[k].First()-1 > c {
		return Run{}, 0, false
	}
	r := p.runs[k]
	last := sort.Search(len(p.nodes), func(j int) bool { return p.nodes[j] > min(r.Last(), p.target) }) - 1
	return r, last, true
}

// solve fills ok, depart and the pointers, from the target down.
func (p *planner) solve() {
	n := len(p.nodes)
	p.ok = make([]bool, n)
	p.depart = make([]bool, n)
	p.nextOK = make([]int, n)
	p.nextDep = make([]int, n)
	p.lastOK = make([]int, n)
	nextOK, nextDep := n, n
	for i := n - 1; i >= 0; i-- {
		p.nextOK[i], p.nextDep[i] = nextOK, nextDep
		switch {
		case p.nodes[i] == p.target:
			p.ok[i] = true
		default:
			if _, ok := p.file(i); ok {
				p.ok[i], p.depart[i] = true, true
			} else if _, last, ok := p.run(i); ok && nextOK <= last {
				p.ok[i] = true
			}
		}
		if p.ok[i] {
			nextOK = i
		}
		if p.depart[i] {
			nextDep = i
		}
	}
	last := -1
	for i := range n {
		if p.ok[i] {
			last = i
		}
		p.lastOK[i] = last
	}
}

// steps are the steps from node i to the target, which ok says it reaches.
func (p *planner) steps(i int) []Step {
	var out []Step
	for p.nodes[i] != p.target {
		c, s := p.nodes[i], p.state[i]
		if f, ok := p.file(i); ok {
			out = append(out, Step{Kind: StepFile, File: f, From: f.Min, To: f.Max, Pre: f.Pre, Post: f.Post, PostKnown: true})
			i = p.at[f.Max]
			continue
		}
		r, last, _ := p.run(i)
		// Leave the run where a file starts, so that as few level 0 files
		// as can be are read, else at its last node, else as far as it
		// reaches.
		x := p.nextDep[i]
		if x > last {
			x = last
			if !p.ok[x] {
				x = p.lastOK[last]
			}
		}
		out = append(out, Step{Kind: StepL0, Epoch: r.Epoch, From: c + 1, To: p.nodes[x], Lo: r.Lo + c + 1 - r.TXID, Hi: r.Lo + p.nodes[x] - r.TXID,
			Pre: s, Post: p.state[x], PostKnown: p.known[x]})
		i = x
	}
	return out
}

// snapshots are the snapshots of m, oldest first.
func (m Meta) snapshots() []File {
	var out []File
	for _, f := range m.Files() {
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
	if s.Level != Snapshot || !slices.Contains(m.Files(), s) {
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
	i := p.at[s.Max] // a snapshot has a mark
	if !p.ok[i] {
		return Plan{}, &UnreachableError{Target: p.target, Nearest: p.nearest()}
	}
	first := Step{Kind: StepFile, File: s, From: s.Min, To: s.Max, Pre: s.Pre, Post: s.Post, PostKnown: true}
	return Plan{Target: p.target, Steps: append([]Step{first}, p.steps(i)...)}, nil
}

// Plan plans a restore of target from the metadata alone. It starts from
// the newest snapshot at or before the target, and from an
// older one when that one does not reach it.
func (m Meta) Plan(target uint64) (Plan, error) {
	if target > m.Head.End.TXID {
		return Plan{}, fmt.Errorf("%w: TXID %d, the end is %d", ErrPastEnd, target, m.Head.End.TXID)
	}
	p, err := m.planner(target)
	if err != nil {
		return Plan{}, err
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
		if snaps[i].Max <= target && p.ok[p.at[snaps[i].Max]] {
			return p.from(snaps[i])
		}
	}
	return Plan{}, &UnreachableError{Target: target, Nearest: p.nearest()}
}

// reach says which nodes a plan reaches from the snapshots up to the
// target, and the largest TXID it reaches: a node, or a TXID of a run past
// a node reached inside it.
func (p *planner) reach() ([]bool, uint64) {
	reached := make([]bool, len(p.nodes))
	for _, s := range p.m.snapshots() {
		if s.Max <= p.target {
			reached[p.at[s.Max]] = true
		}
	}
	var best, until uint64 // until: the level 0 files reached go up to it
	for i, c := range p.nodes {
		if c <= until {
			reached[i] = true
		}
		if !reached[i] {
			continue
		}
		best = max(best, c)
		for _, f := range p.starts[c+1] {
			if f.Pre == p.state[i] {
				reached[p.at[f.Max]] = true
			}
		}
		if r, _, ok := p.run(i); ok {
			until = max(until, min(r.Last(), p.target))
			best = max(best, until)
		}
	}
	return reached, best
}

// nearest is the largest TXID up to the target that the named files
// restore.
func (p *planner) nearest() uint64 {
	_, best := p.reach()
	return best
}

// PlanTime plans a restore of the last TXID staged by the time t, from the
// metadata and the times of data objects, which only their headers hold:
// l0Time gives the time of the data object of a TXID of a run, at its
// sequence number, and is called only for the TXIDs between the last file
// of the manifest staged by t and the first one after, and not for those
// of the tail of a reader's metadata, whose times it has (WithTail). Times are those the writer staged at, in
// milliseconds, not when SQLite committed. The writer never stamps a file
// before the one before it (it holds the time when its clock went back),
// so between two files of the manifest it searches the times of the level
// 0 files by halves, and gives the last TXID staged by t.
func (m Meta) PlanTime(t time.Time, l0Time func(epoch, seq, txid uint64) (int64, error)) (Plan, error) {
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
	for _, f := range m.Files() {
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
	for _, f := range m.Files() {
		if f.Time > at && f.Max > lo {
			hi = min(hi, f.Max)
		}
	}
	// The level 0 files of the TXIDs after lo and before hi, as one list.
	type part struct {
		run      Run
		from, to uint64
	}
	var parts []part
	var n uint64
	for _, r := range h.Runs {
		from, to := max(r.First(), lo+1), min(r.Last(), hi-1)
		if from <= to {
			parts = append(parts, part{r, from, to})
			n += to - from + 1
		}
	}
	at2 := func(i uint64) (Run, uint64) {
		for _, p := range parts {
			if k := p.to - p.from + 1; i >= k {
				i -= k
				continue
			}
			return p.run, p.from + i
		}
		panic("history: past the level 0 files")
	}
	// The first file staged after t, by halves in 64 bits: n may be more
	// than an int holds.
	first, end := uint64(0), n
	for first < end {
		mid := first + (end-first)/2
		r, txid := at2(mid)
		ms, ok := m.times[txid]
		if !ok {
			var err error
			if ms, err = l0Time(r.Epoch, r.Lo+txid-r.TXID, txid); err != nil {
				return Plan{}, err
			}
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
