// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/liustack/sqlite/replica/internal/lsr"
)

// The errors of the checks of a new version against the one before it.
// Each rule has its own. A version that breaks one is a bug of the writer:
// it is never written.
var (
	// ErrNotNext: the version does not follow the one before: another
	// replica or format, a version number that is not one more, a prev
	// that is not the SHA-256 of the one before, an epoch that is not the
	// same or one more.
	ErrNotNext = errors.New("history: not the next version")
	// ErrEndBack: the end went back, or changed without moving.
	ErrEndBack = errors.New("history: the end went back")
	// ErrFloorBack: the floor went back.
	ErrFloorBack = errors.New("history: the floor went back")
	// ErrStateChanged: a TXID whose state both versions say, or whose
	// state the writer confirmed, is in another state.
	ErrStateChanged = errors.New("history: a TXID changed its state")
	// ErrNotRestorable: from a snapshot of the version, the planner does
	// not reach the end with the metadata alone, or the version names no
	// snapshot.
	ErrNotRestorable = errors.New("history: the version does not restore")
	// ErrAppend: log objects taken in other than after the end, onto the
	// run of the epoch, or by the head one and two of a start, or that do
	// not follow the history.
	ErrAppend = errors.New("history: log objects taken in out of place")
	// ErrNameMerged: a merged file named that is not of this epoch, does
	// not start at a known state, or does not hold files the version
	// before names.
	ErrNameMerged = errors.New("history: merged file named out of the rules")
	// ErrNameSnapshot: a snapshot named that is not of this epoch, or at a
	// TXID whose state neither the metadata nor this epoch knows.
	ErrNameSnapshot = errors.New("history: snapshot named out of the rules")
	// ErrFileChanged: a file of one key that differs between the versions
	// (a key is written once).
	ErrFileChanged = errors.New("history: a file changed under its key")
	// ErrManifestReused: a manifest key named again with other files, or a
	// new manifest that is not of this epoch.
	ErrManifestReused = errors.New("history: a manifest key named again")
	// ErrRunPushed: the lo of a run went back, or on to a TXID whose state
	// no mark or merged file says.
	ErrRunPushed = errors.New("history: a run pushed out of the rules")
	// ErrRunRemoved: a run removed that was not pushed empty or before the
	// oldest snapshot.
	ErrRunRemoved = errors.New("history: a run removed out of the rules")
	// ErrMarkRemoved: a mark, or a kind of a mark, removed that is not
	// before the oldest snapshot.
	ErrMarkRemoved = errors.New("history: a mark removed out of the rules")
	// ErrMarkAdded: a mark added out of place: a full mark not at the
	// files appended, a start mark not with a new epoch.
	ErrMarkAdded = errors.New("history: a mark added out of the rules")
	// ErrEpochChange: a new epoch that does more than begin: keep the end
	// and the manifest, open an empty run, add a start mark.
	ErrEpochChange = errors.New("history: a new epoch out of the rules")
	// ErrNamedAgain: a key of a file or a manifest named again after a
	// version took it off the lists (Rules.Dropped).
	ErrNamedAgain = errors.New("history: a key taken off the lists named again")
	// ErrRules: Rules without what the writer must give.
	ErrRules = errors.New("history: the rules lack what the writer knows")
	// ErrLatestSnapshot: the newest snapshot removed.
	ErrLatestSnapshot = errors.New("history: the newest snapshot removed")
	// ErrRetention: a snapshot removed while no newer kept snapshot is
	// older than the retention, or a file removed that only retention
	// could remove and that is not before the oldest snapshot.
	ErrRetention = errors.New("history: removed inside the retention")
	// ErrStranded: a file the version names, after its oldest snapshot,
	// that no restore from a snapshot reaches: an L1 whose way in went,
	// which would no longer restore the minutes it holds.
	ErrStranded = errors.New("history: a named file no restore reaches")
	// ErrL0Keep: level 0 files removed that no merged file made L0Keep
	// ago holds.
	ErrL0Keep = errors.New("history: level 0 files removed too early")
	// ErrL1Keep: an L1 removed that no L2 holds, or made less than L1Keep
	// ago.
	ErrL1Keep = errors.New("history: level 1 file removed too early")
)

// Rules is what the checks need besides the two versions.
type Rules struct {
	// Now is the wall clock of the writer. A wrong clock only changes how
	// far back a time restores.
	Now time.Time
	// L0Keep is how long level 0 files stay after the merged file that
	// holds them was made: 30 minutes.
	L0Keep time.Duration
	// L1Keep is how long an L1 that an L2 holds stays after it was made:
	// 24 hours.
	L1Keep time.Duration
	// Retention: a snapshot goes once a newer one was made Retention ago.
	Retention time.Duration

	// What the writer knows of its own epoch, which the two versions do not
	// say. CheckNext refuses Rules without Confirmed or Dropped (ErrRules),
	// and a version whose end moved without the files it appends
	// (ErrAppend), so that no check passes for want of them.

	// Confirmed gives the state after the level 0 file of a TXID that this
	// epoch uploaded and a confirmed version named, when the writer knows
	// it, and false when it does not. A snapshot or a merged file may end
	// at such a TXID, and every state the next version says must agree
	// with it.
	Confirmed func(txid uint64) (lsr.State, bool)
	// Dropped says a key of this epoch, of a file or a manifest, was taken
	// off the lists by a version this writer confirmed. Such a key is never
	// named again: its deletion is on its way. One epoch is one process,
	// so the writer knows every key its epoch dropped, and a key of an
	// older epoch is never new.
	Dropped func(Key) bool
	// Appended is the log objects next takes in after the end of prev, one
	// for each sequence number up to the end of next, in order: the data
	// objects this epoch counted, the tail (a head one), or what S7 adopted
	// and the fence of the epoch (a head two). None when the end does not
	// move.
	Appended []Appended
}

// pair is two versions and what the checks share about them.
type pair struct {
	prev, next           Meta
	prevKnown, nextKnown map[uint64]lsr.State
	// strong is the TXIDs a run may be pushed to: the marks and the ends of
	// the files of either version.
	strong map[uint64]bool
	oldest uint64 // the TXID of the oldest snapshot of next, 0 if none
	rules  Rules
	// plan is the planner of next to its end, once endPlanner built it.
	plan *planner
}

// endPlanner is the planner of next to its end, built once for the checks
// that need it.
func (p *pair) endPlanner() *planner {
	if p.plan == nil {
		p.plan = p.next.plannerOf(p.nextKnown, p.next.Head.End.TXID)
	}
	return p.plan
}

// CheckNext runs every check of the version next, to be written over prev,
// and returns the first that fails. The writer runs it before each write
// of the head. The checks are, in order: both versions valid, next follows
// prev, one history (states, then the end), a new epoch, the files
// appended, the runs, the
// manifest and its files, the files maintenance takes away, the marks,
// the level 0 files maintenance takes away, and that the version restores
// from every snapshot last, as it costs the most.
func CheckNext(prev, next Meta, r Rules) error {
	if r.Confirmed == nil || r.Dropped == nil {
		return fmt.Errorf("%w: Confirmed and Dropped are needed", ErrRules)
	}
	prevKnown, err := prev.validate()
	if err != nil {
		return fmt.Errorf("the version before: %w", err)
	}
	nextKnown, err := next.validate()
	if err != nil {
		return err
	}
	p := &pair{prev: prev, next: next, rules: r, strong: map[uint64]bool{}, prevKnown: prevKnown, nextKnown: nextKnown}
	for _, m := range []Meta{prev, next} {
		for _, k := range m.Head.Marks {
			p.strong[k.TXID] = true
		}
		for _, f := range m.Files() {
			p.strong[f.Max] = true
		}
	}
	if s := next.snapshots(); len(s) > 0 {
		p.oldest = s[0].Max
	}
	for _, check := range []func() error{
		p.checkFollows, p.checkStates, p.checkEnd, p.checkEpoch, p.checkAppended, p.checkRuns, p.checkFloor, p.checkManifest,
		p.checkFiles, p.checkRemovedFiles, p.checkMarks, p.checkRemovedL0,
		func() error { return next.checkRestorable(p.endPlanner) },
		func() error { return next.checkStranded(p.endPlanner) },
	} {
		if err := check(); err != nil {
			return err
		}
	}
	return nil
}

// CheckFirst checks the first version of a replica: version
// 1, epoch 1, the end at the snapshot of TXID 1, and it restores (checkRestorable).
func CheckFirst(m Meta) error {
	known, err := m.validate()
	if err != nil {
		return err
	}
	h := m.Head
	if h.Version != 1 || h.Epoch != 1 || h.End.TXID != 1 {
		return fmt.Errorf("%w: first version %d of epoch %d ends at %d", ErrNotNext, h.Version, h.Epoch, h.End.TXID)
	}
	// The snapshot of TXID 1, the one file, and the empty run of epoch 1
	// after it, which names no level 0 file.
	s := h.End.State
	files := m.Files()
	if len(files) != 1 || files[0].Level != Snapshot || files[0].Epoch != 1 || files[0].Max != 1 ||
		h.Manifest.Epoch != 1 ||
		!slices.Equal(h.Runs, []Run{NewRun(1, h.End)}) ||
		!slices.Equal(h.Marks, []Mark{{TXID: 1, State: s, Snapshot: true}}) {
		return fmt.Errorf("%w: the first version names more than the snapshot of TXID 1: runs %v, marks %v, files %d", ErrNotNext, h.Runs, h.Marks, len(files))
	}
	return m.checkRestorable(func() *planner { return m.plannerOf(known, m.Head.End.TXID) })
}

func (p *pair) checkFollows() error {
	a, b := p.prev.Head, p.next.Head
	d, err := HeadDigest(a)
	if err != nil {
		return err
	}
	switch {
	case a.Replica != b.Replica || a.Format != b.Format:
		return fmt.Errorf("%w: replica %v format %d after replica %v format %d", ErrNotNext, b.Replica, b.Format, a.Replica, a.Format)
	case b.Version != a.Version+1:
		return fmt.Errorf("%w: version %d after %d", ErrNotNext, b.Version, a.Version)
	case b.Prev != d:
		return fmt.Errorf("%w: prev %v, the version before is %v", ErrNotNext, b.Prev, d)
	case b.Epoch != a.Epoch && b.Epoch != a.Epoch+1:
		return fmt.Errorf("%w: epoch %d after %d", ErrNotNext, b.Epoch, a.Epoch)
	}
	return nil
}

// checkStates: a TXID both versions know is in the same state, and
// one the writer confirmed is in the state it confirmed.
func (p *pair) checkStates() error {
	for t, s := range p.nextKnown {
		if old, ok := p.prevKnown[t]; ok && old != s {
			return fmt.Errorf("%w: TXID %d in state %v, before %v", ErrStateChanged, t, s, old)
		}
		if c, ok := p.rules.Confirmed(t); ok && c != s {
			return fmt.Errorf("%w: TXID %d in state %v, the writer confirmed %v", ErrStateChanged, t, s, c)
		}
	}
	return nil
}

// checkEnd: the end does not go back, and does not change where it
// is. It moves on by sequence number: over a fence, to the TXID and state
// it follows.
func (p *pair) checkEnd() error {
	a, b := p.prev.Head.End, p.next.Head.End
	if b.Seq < a.Seq || b.TXID < a.TXID || b.Seq == a.Seq && b != a {
		return fmt.Errorf("%w: end %+v after %+v", ErrEndBack, b, a)
	}
	return nil
}

// checkFloor: the floor does not go back. What it moves over, the data
// that merged files hold or that is before the oldest snapshot, and fences,
// which need nothing, checkRuns and checkRemovedL0 check.
func (p *pair) checkFloor() error {
	if a, b := p.prev.Head.Floor, p.next.Head.Floor; b < a {
		return fmt.Errorf("%w: floor %d after %d", ErrFloorBack, b, a)
	}
	return nil
}

// checkEpoch: a new epoch only begins. Its head one (design 5.3 S6), whose
// last run is open, takes in the tail after the end (Rules.Appended, take),
// takes away the open run of a start before that stopped, opens its own run
// and changes nothing else: the floor, the manifest and the marks but the
// full marks of the tail stay. A new epoch with no open run is the one
// write of a start of today, with no fence: it keeps the end and the
// manifest, takes away the empty run of the epoch before, opens an empty
// run after the end, and adds or extends a start mark at the end.
func (p *pair) checkEpoch() error {
	a, b := p.prev.Head, p.next.Head
	if b.Epoch == a.Epoch {
		return nil
	}
	bad := func(what string) error {
		return fmt.Errorf("%w: epoch %d after %d %s", ErrEpochChange, b.Epoch, a.Epoch, what)
	}
	if !sameRef(a.Manifest, b.Manifest) || !slices.Equal(p.prev.Files(), p.next.Files()) {
		return bad("changes the manifest")
	}
	if b.Runs[len(b.Runs)-1].Open() {
		x := a
		if x.Runs[len(x.Runs)-1].Open() {
			x.Runs = x.Runs[:len(x.Runs)-1]
		}
		x, err := take(x, p.rules.Appended)
		if err != nil {
			return err
		}
		x.Runs = append(x.Runs, Run{Epoch: b.Epoch})
		switch {
		case b.End != x.End:
			return bad(fmt.Sprintf("ends at %+v, the tail at %+v", b.End, x.End))
		case b.Floor != a.Floor:
			return bad("moves the floor")
		case !slices.Equal(b.Runs, x.Runs):
			return bad(fmt.Sprintf("has the runs %+v, the tail gives %+v", b.Runs, x.Runs))
		case !slices.Equal(b.Marks, x.Marks):
			return bad(fmt.Sprintf("has the marks %+v, the tail gives %+v", b.Marks, x.Marks))
		}
		return nil
	}
	if b.End != a.End {
		return bad("moves the end")
	}
	runs := slices.DeleteFunc(slices.Clone(a.Runs), Run.Empty)
	runs = append(runs, NewRun(b.Epoch, a.End))
	if !slices.Equal(runs, b.Runs) {
		return bad("changes the runs")
	}
	marks, err := AddMark(a.Marks, Mark{TXID: a.End.TXID, State: a.End.State, Start: Span{From: a.Epoch, To: b.Epoch}})
	if err != nil {
		return bad(err.Error())
	}
	if !slices.Equal(marks, b.Marks) {
		return bad("does not add the start mark at the end and nothing else")
	}
	return nil
}

func sameRef(a, b *ManifestRef) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// checkRuns: no run appears but with a new
// epoch, only the run of the epoch grows, a lo goes on only to a TXID a
// mark or a merged file ends at, and a run goes only when it is pushed
// empty or before the oldest snapshot.
func (p *pair) checkRuns() error {
	a, b := p.prev.Head, p.next.Head
	if b.Epoch != a.Epoch || a.Runs[len(a.Runs)-1].Open() {
		return nil // checkEpoch, checkHeadTwo
	}
	before := map[uint64]Run{}
	for _, r := range a.Runs {
		before[r.Epoch] = r
	}
	for _, r := range b.Runs {
		old, ok := before[r.Epoch]
		if !ok {
			return fmt.Errorf("%w: a run of epoch %d appears in epoch %d", ErrAppend, r.Epoch, b.Epoch)
		}
		delete(before, r.Epoch)
		if r.Epoch != b.Epoch && (r.Last() != old.Last() || r.Post != old.Post) {
			return fmt.Errorf("%w: the run of past epoch %d goes to %d, before to %d", ErrAppend, r.Epoch, r.Last(), old.Last())
		}
		if r.Last() < old.Last() {
			return fmt.Errorf("%w: the run of epoch %d goes back to %d from %d", ErrAppend, r.Epoch, r.Last(), old.Last())
		}
		switch {
		case r.First() < old.First():
			return fmt.Errorf("%w: the run of epoch %d from %d, before from %d", ErrRunPushed, r.Epoch, r.First(), old.First())
		case r.First() > old.First() && !p.strong[r.First()-1]:
			return fmt.Errorf("%w: the run of epoch %d pushed to %d, and no mark or merged file ends at %d", ErrRunPushed, r.Epoch, r.First(), r.First()-1)
		case r.First() > old.First() && p.state(r.First()-1) != r.Pre:
			return fmt.Errorf("%w: the run of epoch %d from %d with pre %v, the state there is %v", ErrRunPushed, r.Epoch, r.First(), r.Pre, p.state(r.First()-1))
		}
	}
	for _, r := range before {
		if !p.strong[r.Last()] && r.Last() > p.oldest {
			return fmt.Errorf("%w: the run of epoch %d to %d, which no mark or merged file ends at, after the oldest snapshot at %d", ErrRunRemoved, r.Epoch, r.Last(), p.oldest)
		}
	}
	return nil
}

// state is the state of a TXID either version knows.
func (p *pair) state(t uint64) lsr.State {
	if s, ok := p.nextKnown[t]; ok {
		return s
	}
	return p.prevKnown[t]
}

// checkMarks: a mark goes only before the oldest snapshot, a kept mark
// keeps its kinds (a start may grow its To), a full mark comes only with
// the files appended, a start mark only with a new epoch (checkEpoch) or a
// head two (checkHeadTwo). The snapshot kind follows the snapshots, which
// checkFiles and checkRemovedFiles check.
func (p *pair) checkMarks() error {
	a, b := p.prev.Head, p.next.Head
	after := map[uint64]Mark{}
	for _, k := range b.Marks {
		after[k.TXID] = k
	}
	before := map[uint64]Mark{}
	for _, k := range a.Marks {
		before[k.TXID] = k
		n, ok := after[k.TXID]
		switch {
		case !ok && k.TXID >= p.oldest:
			return fmt.Errorf("%w: the mark at %d, the oldest snapshot at %d", ErrMarkRemoved, k.TXID, p.oldest)
		case !ok:
		case k.Full && !n.Full:
			return fmt.Errorf("%w: the full mark at %d", ErrMarkRemoved, k.TXID)
		case k.Start != (Span{}) && (n.Start.From != k.Start.From || n.Start.To < k.Start.To):
			return fmt.Errorf("%w: the start %v at %d is now %v", ErrMarkRemoved, k.Start, k.TXID, n.Start)
		}
	}
	for _, k := range b.Marks {
		old := before[k.TXID]
		if k.Full && !old.Full && (k.TXID < a.End.TXID || k.TXID >= b.End.TXID) {
			return fmt.Errorf("%w: a full mark at %d, the files appended are %d to %d", ErrMarkAdded, k.TXID, a.End.TXID+1, b.End.TXID)
		}
		if k.Start != old.Start && b.Epoch == a.Epoch && !a.Runs[len(a.Runs)-1].Open() {
			return fmt.Errorf("%w: start %v at %d in the same epoch %d", ErrMarkAdded, k.Start, k.TXID, b.Epoch)
		}
	}
	return nil
}

// checkManifest: a manifest key keeps its files, and
// a new manifest is of this epoch.
func (p *pair) checkManifest() error {
	a, b := p.prev.Head.Manifest, p.next.Head.Manifest
	if b == nil {
		return nil // checkRestorable: no snapshot
	}
	if a != nil && a.Epoch == b.Epoch && a.N == b.N {
		if a.SHA256 != b.SHA256 || !slices.Equal(p.prev.Manifest.Files, p.next.Manifest.Files) {
			return fmt.Errorf("%w: manifest %d of epoch %d with other files", ErrManifestReused, b.N, b.Epoch)
		}
		return nil
	}
	if b.Epoch != p.next.Head.Epoch {
		return fmt.Errorf("%w: a new manifest of epoch %d in epoch %d", ErrManifestReused, b.Epoch, p.next.Head.Epoch)
	}
	if k := (Key{Kind: KeyManifest, Epoch: b.Epoch, N: b.N}); p.rules.Dropped(k) {
		return fmt.Errorf("%w: manifest %v", ErrNamedAgain, k)
	}
	return nil
}

// checkFiles: a key keeps its file, and
// a new file is of this epoch and holds what the version before names.
func (p *pair) checkFiles() error {
	before := map[Key]File{}
	for _, f := range p.prev.Files() {
		before[f.Key()] = f
	}
	for _, f := range p.next.Files() {
		old, ok := before[f.Key()]
		if ok && old != f {
			return fmt.Errorf("%w: %v is %+v, before %+v", ErrFileChanged, f.Key(), f, old)
		}
		if !ok && p.rules.Dropped(f.Key()) {
			return fmt.Errorf("%w: %v", ErrNamedAgain, f.Key())
		}
		if ok {
			continue
		}
		var err error
		if f.Level == Snapshot {
			err = p.nameSnapshot(f)
		} else {
			err = p.nameMerged(f)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// nameSnapshot: a new snapshot is of this epoch, at a TXID of the history
// before, whose state the metadata before says or this epoch confirmed,
// and that state is the state of the snapshot. Its mark, and that no
// merged file crosses it, Validate checks.
func (p *pair) nameSnapshot(f File) error {
	a, b := p.prev.Head, p.next.Head
	if f.Epoch != b.Epoch {
		return fmt.Errorf("%w: snapshot %v in epoch %d", ErrNameSnapshot, f.Key(), b.Epoch)
	}
	if f.Max > a.End.TXID {
		return fmt.Errorf("%w: snapshot %v after the end %d before", ErrNameSnapshot, f.Key(), a.End.TXID)
	}
	s, ok := p.prevKnown[f.Max]
	if !ok {
		s, ok = p.rules.Confirmed(f.Max)
	}
	if !ok {
		return fmt.Errorf("%w: snapshot %v at a TXID of no known state", ErrNameSnapshot, f.Key())
	}
	if s != f.Post {
		return fmt.Errorf("%w: snapshot %v in state %v, the state there is %v", ErrNameSnapshot, f.Key(), f.Post, s)
	}
	return nil
}

// nameMerged: a new merged file is of this epoch, starts at a TXID whose
// state the version before says, crosses none of its marks, and the
// planner goes from its start to its end through files the version
// before names: so it holds named files only, and they are all there. It
// ends in a state the version before says or this epoch confirmed.
// That its pages are theirs the merge checked page by page.
func (p *pair) nameMerged(f File) error {
	a, b := p.prev.Head, p.next.Head
	bad := func(format string, args ...any) error {
		return fmt.Errorf("%w: %v "+format, append([]any{ErrNameMerged, f.Key()}, args...)...)
	}
	switch {
	case f.Epoch != b.Epoch:
		return bad("in epoch %d", b.Epoch)
	case f.Max > a.End.TXID:
		return bad("after the end %d before", a.End.TXID)
	}
	if s, ok := p.prevKnown[f.Min-1]; !ok || s != f.Pre {
		return bad("starts in %v, the state at %d before is %v (known: %v)", f.Pre, f.Min-1, s, ok)
	}
	for _, k := range a.Marks {
		if f.Min <= k.TXID && k.TXID < f.Max {
			return bad("across the mark at %d", k.TXID)
		}
	}
	// A full merged file begins with a full file, which came with its mark.
	if i := slices.IndexFunc(a.Marks, func(k Mark) bool { return k.TXID == f.Min-1 }); f.Full && (i < 0 || !a.Marks[i].Full) {
		return bad("is full with no full mark at %d", f.Min-1)
	}
	pl := p.prev.plannerOf(p.prevKnown, f.Max)
	if i, ok := pl.at[f.Min-1]; !ok || !pl.known[i] || pl.state[i] != f.Pre || !pl.ok[i] {
		return bad("holds files the version before does not name")
	}
	// Its post is a state the version before says, or one this epoch
	// confirmed. checkStates holds it to both, so that no TXID gets another
	// state than an older version gave it, even one the version before
	// no longer says.
	if _, ok := p.prevKnown[f.Max]; !ok {
		if _, ok := p.rules.Confirmed(f.Max); !ok {
			return bad("ends at %d, of no state the version before says or this epoch confirmed", f.Max)
		}
	}
	return nil
}

// checkRemovedFiles: of the files of the manifest, the newest
// snapshot stays, a snapshot goes once a newer kept one was made Retention
// ago, a file that ends at or before the oldest snapshot may go, an L1
// goes once an L2 holds it and it was made L1Keep ago, and an L2 does not
// go otherwise.
func (p *pair) checkRemovedFiles() error {
	after := map[Key]bool{}
	for _, f := range p.next.Files() {
		after[f.Key()] = true
	}
	now := p.rules.Now.UnixMilli()
	snaps := p.prev.snapshots()
	for _, f := range p.prev.Files() {
		if after[f.Key()] {
			continue
		}
		switch {
		case f.Level == Snapshot && f == snaps[len(snaps)-1]:
			return fmt.Errorf("%w: %v", ErrLatestSnapshot, f.Key())
		case f.Level == Snapshot:
			line := p.rules.Now.Add(-p.rules.Retention).UnixMilli()
			kept := false
			for _, s := range p.next.snapshots() {
				kept = kept || s.Max > f.Max && s.Made <= line
			}
			if !kept {
				return fmt.Errorf("%w: snapshot %v, and no newer snapshot kept was made %v ago", ErrRetention, f.Key(), p.rules.Retention)
			}
		case f.Max <= p.oldest:
		case f.Level == L1:
			held := false
			for _, g := range p.next.Files() {
				held = held || g.Level == L2 && g.Min <= f.Min && f.Max <= g.Max
			}
			if !held || f.Made > now-p.rules.L1Keep.Milliseconds() {
				return fmt.Errorf("%w: %v made at %d, held by an L2: %v", ErrL1Keep, f.Key(), f.Made, held)
			}
		default:
			return fmt.Errorf("%w: %v after the oldest snapshot at %d", ErrRetention, f.Key(), p.oldest)
		}
	}
	return nil
}

// checkRemovedL0: the level 0 files that go end at or
// before the oldest snapshot, or a merged file of the next version holds
// them that was made L0Keep ago. A snapshot does not count: the TXIDs
// before it would not restore.
func (p *pair) checkRemovedL0() error {
	after := map[uint64]Run{}
	for _, r := range p.next.Head.Runs {
		after[r.Epoch] = r
	}
	line := p.rules.Now.Add(-p.rules.L0Keep).UnixMilli()
	var holds []File
	for _, f := range p.next.Files() {
		if f.Level != Snapshot && f.Made <= line {
			holds = append(holds, f)
		}
	}
	for _, r := range p.prev.Head.Runs {
		lo, hi := r.First(), r.Last()
		if n, ok := after[r.Epoch]; ok {
			hi = min(hi, n.First()-1)
		}
		lo = max(lo, p.oldest+1)
		if t, ok := firstUnheld(lo, hi, holds); ok {
			return fmt.Errorf("%w: TXID %d of epoch %d, no merged file made %v ago holds it", ErrL0Keep, t, r.Epoch, p.rules.L0Keep)
		}
	}
	return nil
}

// firstUnheld is the first TXID from lo to hi that no file holds.
func firstUnheld(lo, hi uint64, files []File) (uint64, bool) {
	for lo <= hi {
		moved := false
		for _, f := range files {
			if f.Min <= lo && lo <= f.Max {
				if f.Max >= hi {
					return 0, false
				}
				lo, moved = f.Max+1, true
			}
		}
		if !moved {
			return lo, true
		}
	}
	return 0, false
}

// checkRestorable: the version names a snapshot, and from each one
// the planner reaches the end, in the state of the end, with the metadata
// alone.
func (m Meta) checkRestorable(plan func() *planner) error {
	snaps := m.snapshots()
	if len(snaps) == 0 {
		return fmt.Errorf("%w: no snapshot", ErrNotRestorable)
	}
	// One planner for every snapshot: it knows from which TXIDs the end can
	// be reached, and a plan that reaches the end ends in its state, which
	// is the state the metadata gives the end.
	p := plan()
	for _, s := range snaps {
		if !p.ok[p.at[s.Max]] {
			return fmt.Errorf("%w: from the snapshot %v: %w", ErrNotRestorable, s.Key(),
				&UnreachableError{Target: m.Head.End.TXID, Nearest: p.nearest()})
		}
	}
	return nil
}

// Appended is a log object a version takes in after the end of the one
// before, as the writer has it: a data object (Header, its header, and
// Post, the state after it) or a fence (Fence).
type Appended struct {
	Header lsr.Header
	Post   lsr.State
	Fence  *Fence
}

// checkAppended checks the log objects next takes in after the end of
// prev, which the writer gives in Rules.Appended, one for each sequence
// number from the end of prev to the end of next. In a version of the
// epoch of prev whose run is closed they are data objects this epoch
// counted (design 9.1 (a)): they follow the history one after the other
// (take), the end of next is the last of them, a full one has a full mark
// before it and no other one has, and each mark among them is in the
// state they give there. None go on an open run (take). The head one of a
// new epoch takes in the tail (checkEpoch), a new epoch of today none.
func (p *pair) checkAppended() error {
	a, b := p.prev.Head, p.next.Head
	if a.Epoch == b.Epoch && a.Runs[len(a.Runs)-1].Open() {
		return checkHeadTwo(a, b, p.rules.Appended, func() bool {
			return sameRef(a.Manifest, b.Manifest) && slices.Equal(p.prev.Files(), p.next.Files())
		})
	}
	return checkAppended(a, b, p.rules.Appended)
}

func checkAppended(prev, next Head, objs []Appended) error {
	if next.Epoch != prev.Epoch {
		if len(objs) > 0 && !next.Runs[len(next.Runs)-1].Open() {
			return fmt.Errorf("%w: %d log objects taken by a new epoch", ErrAppend, len(objs))
		}
		return nil
	}
	for i, o := range objs {
		if o.Fence != nil {
			return fmt.Errorf("%w: a fence at sequence number %d in epoch %d, which began", ErrAppend, prev.End.Seq+1+uint64(i), next.Epoch)
		}
	}
	x, err := take(prev, objs)
	if err != nil {
		return err
	}
	if x.End != next.End {
		return fmt.Errorf("%w: %d log objects end at %+v, the end is %+v", ErrAppend, len(objs), x.End, next.End)
	}
	marks := map[uint64]Mark{}
	for _, k := range next.Marks {
		marks[k.TXID] = k
	}
	state := prev.End.State
	for _, o := range objs {
		h := o.Header
		t := h.MinTXID
		switch {
		case h.Full != marks[t-1].Full:
			return fmt.Errorf("%w: file %d full %v, with a full mark before it %v", ErrAppend, t, h.Full, marks[t-1].Full)
		case marks[t-1] != (Mark{}) && marks[t-1].State != state:
			return fmt.Errorf("%w: the mark at %d in state %v, the files give %v", ErrAppend, t-1, marks[t-1].State, state)
		}
		state = o.Post
	}
	return nil
}

// checkStranded: every file after the oldest snapshot, and every level 0
// file after it, is on some restore from a snapshot. Taking an L1 away
// while an L2 holds it can leave the next L1 with no way in, and its
// minutes would no longer restore, though the end still does.
func (m Meta) checkStranded(plan func() *planner) error {
	snaps := m.snapshots()
	if len(snaps) == 0 {
		return nil // checkRestorable
	}
	oldest := snaps[0].Max
	p := plan()
	reached, _ := p.reach()
	// in says a node from lo to hi was reached.
	in := func(lo, hi uint64) bool {
		for i := sort.Search(len(p.nodes), func(i int) bool { return p.nodes[i] >= lo }); i < len(p.nodes) && p.nodes[i] <= hi; i++ {
			if reached[i] {
				return true
			}
		}
		return false
	}
	for _, f := range m.Files() {
		if f.Level != Snapshot && f.Max > oldest && !in(f.Min-1, f.Min-1) {
			return fmt.Errorf("%w: %v starts at %d, which no restore reaches", ErrStranded, f.Key(), f.Min-1)
		}
	}
	for _, r := range m.Head.Runs {
		if r.Empty() || r.Last() <= oldest {
			continue
		}
		// The first level 0 file after the oldest snapshot is reached from
		// a node of the run before it.
		first := max(r.First(), oldest+1)
		if !in(r.First()-1, first-1) {
			return fmt.Errorf("%w: the level 0 file of TXID %d of epoch %d, which no restore reaches", ErrStranded, first, r.Epoch)
		}
	}
	return nil
}

// checkHeadTwo checks the head two of a start (design 5.3 S9), over its head
// one, prev, whose last run is open. It takes in what S7 adopted and its
// own fence, the last object, which no other fence of its epoch or later
// comes before (take): its run closes on its fence, folded with runs of
// fences alone before it. It adds or extends a start mark at the TXID its
// fence follows: From is the To of a start mark already there, or else the
// epoch of the last run of prev but its open one, before the objects (a
// fence may join that run when it has no data). Nothing else changes: the floor, the
// manifest, the marks but those of the objects.
func checkHeadTwo(prev, next Head, objs []Appended, files func() bool) error {
	e := next.Epoch
	bad := func(format string, args ...any) error {
		return fmt.Errorf("%w: the head two of epoch %d %s", ErrEpochChange, e, fmt.Sprintf(format, args...))
	}
	n := len(objs)
	if n == 0 || objs[n-1].Fence == nil || objs[n-1].Fence.Epoch != e {
		return fmt.Errorf("%w: the head two of epoch %d does not end with a fence of its epoch", ErrAppend, e)
	}
	for i, o := range objs[:n-1] {
		if o.Fence != nil && o.Fence.Epoch >= e {
			return fmt.Errorf("%w: the head two of epoch %d takes in a fence of epoch %d at sequence number %d", ErrAppend, e, o.Fence.Epoch, prev.End.Seq+1+uint64(i))
		}
	}
	x := prev
	x.Runs = x.Runs[:len(x.Runs)-1]
	if len(x.Runs) == 0 {
		return bad("has no run before its own")
	}
	last := x.Runs[len(x.Runs)-1].Epoch
	x, err := take(x, objs)
	if err != nil {
		return err
	}
	from := last
	if i := slices.IndexFunc(x.Marks, func(k Mark) bool { return k.TXID == x.End.TXID && k.Start != (Span{}) }); i >= 0 {
		from = x.Marks[i].Start.To
	}
	marks, err := AddMark(x.Marks, Mark{TXID: x.End.TXID, State: x.End.State, Start: Span{From: from, To: e}})
	if err != nil {
		return bad("%v", err)
	}
	switch {
	case !files():
		return bad("changes the manifest")
	case next.End != x.End:
		return bad("ends at %+v, its fence at %+v", next.End, x.End)
	case next.Floor != prev.Floor:
		return bad("moves the floor")
	case !slices.Equal(next.Runs, x.Runs):
		return bad("has the runs %+v, its objects give %+v", next.Runs, x.Runs)
	case !slices.Equal(next.Marks, marks):
		return bad("has the marks %+v, its objects and the start give %+v", next.Marks, marks)
	}
	return nil
}
