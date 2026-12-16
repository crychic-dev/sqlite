// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/lsr"
)

func mergesString(ms []Merge) string {
	var parts []string
	for _, m := range ms {
		s := fmt.Sprintf("L%d %d..%d", m.Level, m.Min, m.Max)
		if m.Level == L1 {
			s += fmt.Sprintf(" e%d", m.Epoch)
		} else {
			var in []string
			for _, f := range m.Files {
				in = append(in, fmt.Sprintf("%d-%d", f.Min, f.Max))
			}
			s += " [" + strings.Join(in, " ") + "]"
		}
		parts = append(parts, s)
	}
	return strings.Join(parts, ", ")
}

func TestMerges(t *testing.T) {
	cases := []struct {
		name  string
		m     Meta
		level int
		cuts  []uint64
		want  string
	}{
		// After the L1 to 120, up to the end.
		{"example", example(), L1, nil, "L1 121..200 e1"},
		// A snapshot being made at 150: up to it, and nothing after it
		// until it is named.
		{"cut", example(), L1, []uint64{150}, "L1 121..150 e1"},
		{"cut at the start", example(), L1, []uint64{120}, ""},
		{"cut past the end", example(), L1, []uint64{500}, "L1 121..200 e1"},
		// A mark at 180: the merges stop there and go on after it.
		{"mark", sealed(wideMeta()), L1, nil, "L1 181..200 e1"},
		// Merges stop at the marks and at the end of each run, and begin
		// after the last L1.
		{"epochs", epochs(), L1, nil, "L1 71..90 e2, L1 91..100 e3, L1 101..140 e3"},
		// L2: the L1 files that follow one another, up to a mark.
		{"L2", sealed(wideMeta()), L2, nil, "L2 2..180 [2-120 121-180]"},
		{"L2 cut", sealed(wideMeta()), L2, []uint64{150}, "L2 2..120 [2-120]"},
		{"L2 across marks", epochs(), L2, nil, "L2 2..30 [2-30]"},
	}
	for _, c := range cases {
		got, err := c.m.Merges(c.level, c.cuts)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if s := mergesString(got); s != c.want {
			t.Errorf("%s: %s, want %s", c.name, s, c.want)
		}
	}
	// After an L2 from 2 to 180, the next L2 starts there.
	m := wideMeta()
	addFiles(&m, file(1, L2, 2, 180, 7), file(1, L1, 181, 200, 8))
	seal(&m)
	got, err := m.Merges(L2, nil)
	if err != nil || mergesString(got) != "L2 181..200 [181-200]" {
		t.Errorf("after an L2: %s %v", mergesString(got), err)
	}
	// A TXID after the files merged that no run holds is a bug of the
	// version.
	m = example()
	m.Head.Runs[0] = m.Head.Runs[0].From(150, st(149))
	if _, err := m.Merges(L1, nil); err == nil {
		t.Error("merges from 121 with the run from 150")
	}
}

// wideMeta is wide with no test to fail.
func wideMeta() Meta {
	m := example()
	m.Manifest.Files = append(m.Manifest.Files, file(1, L1, 121, 180, 4), file(1, Snapshot, 1, 180, 5))
	slices.SortFunc(m.Manifest.Files, compareFiles)
	m.Head.Marks = append(m.Head.Marks, Mark{TXID: 180, State: st(180), Snapshot: true})
	return m
}

// Trim takes off the lists what is due, and the version it gives passes
// the checks.
func TestTrim(t *testing.T) {
	hour := int64(time.Hour / time.Millisecond)
	now := testNow.UnixMilli()
	cases := []struct {
		name string
		m    func() Meta
		want func(m *Meta)
	}{
		{"nothing due", func() Meta {
			m := example()
			m.Manifest.Files[1].Made = now - 10*60*1000 // 10 minutes
			return m
		}, nil},
		// The L1 to 120 was made long ago: its level 0 files go.
		{"level 0", example, func(m *Meta) {
			m.Head.Runs[0] = m.Head.Runs[0].From(121, st(120))
		}},
		// An L1 that holds the whole run up to the end: the level 0 file
		// of the end stays named, so the run does not go past the L1.
		{"level 0 all", func() Meta {
			m := example()
			addFiles(&m, file(1, L1, 121, 200, 4))
			return m
		}, func(m *Meta) {
			m.Head.Runs[0] = m.Head.Runs[0].From(121, st(120))
		}},
		// The L1 files under an L2 go together once the youngest is a day
		// old.
		{"L1 young", func() Meta { return layered(1000, 1000, now-23*hour) }, nil},
		{"L1 old", func() Meta { return layered(1000, 1000, 1000) }, func(m *Meta) {
			m.Manifest.Files = slices.DeleteFunc(m.Manifest.Files, func(f File) bool { return f.Level == L1 })
		}},
		// Retention: the newest snapshot made a retention ago is the oldest
		// kept, the ones before it go, with the files, marks and level 0
		// files up to it.
		{"retention", wideMeta, func(m *Meta) {
			m.Manifest.Files = slices.DeleteFunc(m.Manifest.Files, func(f File) bool { return f.Max < 180 || f.Max == 180 && f.Level != Snapshot })
			m.Head.Marks = slices.DeleteFunc(m.Head.Marks, func(k Mark) bool { return k.TXID < 180 })
			m.Head.Runs[0] = m.Head.Runs[0].From(181, st(180))
		}},
		{"retention young", func() Meta {
			m := wideMeta()
			for i := range m.Manifest.Files {
				m.Manifest.Files[i].Made = now - 1000
			}
			return m
		}, nil},
		// Over epochs: the run of a past epoch pushed empty goes.
		{"epochs", epochs, func(m *Meta) {
			// The snapshot at 100 is the newest made a day ago: the one at
			// 1 goes, with the runs, files and marks before 100.
			m.Manifest.Files = slices.DeleteFunc(m.Manifest.Files, func(f File) bool { return f.Max < 100 || f.Max == 100 && f.Level != Snapshot })
			m.Head.Marks = slices.DeleteFunc(m.Head.Marks, func(k Mark) bool { return k.TXID < 100 })
			m.Head.Runs = []Run{m.Head.Runs[2].From(101, st(100))}
		}},
	}
	for _, c := range cases {
		prev := sealed(c.m())
		if err := prev.Validate(); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		r := testRules()
		got, changed := prev.Trim(r, prev.Head.End.TXID)
		want := prev.clone()
		if c.want != nil {
			c.want(&want)
		}
		if changed != (c.want != nil) {
			t.Errorf("%s: changed %v", c.name, changed)
		}
		if !slices.Equal(got.Head.Runs, want.Head.Runs) || !slices.Equal(got.Head.Marks, want.Head.Marks) || !slices.Equal(got.Files(), want.Manifest.Files) {
			t.Errorf("%s:\n got runs %v marks %v files %v\nwant runs %v marks %v files %v", c.name,
				got.Head.Runs, got.Head.Marks, keysOf(got), want.Head.Runs, want.Head.Marks, keysOf(want))
			continue
		}
		if !changed {
			continue
		}
		next := nextOf(t, prev)
		next.Head.Runs, next.Head.Marks, next.Manifest.Files = got.Head.Runs, got.Head.Marks, got.Files()
		rename(&next)
		seal(&next)
		if err := CheckNext(prev, next, r); err != nil {
			t.Errorf("%s: the version trimmed: %v", c.name, err)
		}
	}
}

func keysOf(m Meta) []string {
	var out []string
	for _, f := range m.Files() {
		out = append(out, f.Key().String())
	}
	return out
}

// TrimAt is when Trim takes something next.
func TestTrimAt(t *testing.T) {
	r := testRules()
	m := example()
	m.Manifest.Files[1].Made = testNow.Add(-10 * time.Minute).UnixMilli()
	seal(&m)
	at, ok := m.TrimAt(r, m.Head.End.TXID)
	if want := testNow.Add(20 * time.Minute); !ok || !at.Equal(want) {
		t.Fatalf("level 0 under an L1 of 10 minutes: %v %v, want %v", at, ok, want)
	}
	m.Manifest.Files[1].Made = 1000
	seal(&m)
	if at, ok := m.TrimAt(r, m.Head.End.TXID); !ok || at.After(testNow) {
		t.Fatalf("level 0 under an old L1: %v %v", at, ok)
	}
	// Nothing to take: no time.
	m = example()
	m.Manifest.Files = m.Manifest.Files[:1]
	m.Head.Runs[0] = m.Head.Runs[0].From(2, st(1))
	seal(&m)
	if at, ok := m.TrimAt(r, m.Head.End.TXID); ok {
		t.Fatalf("nothing to take, at %v", at)
	}
	// The L1 under an L2: a day after the youngest.
	young := testNow.Add(-23 * time.Hour).UnixMilli()
	m = layered(1000, young, 1000)
	if at, ok := m.TrimAt(r, m.Head.End.TXID); !ok || !at.Equal(time.UnixMilli(young).Add(24*time.Hour)) {
		t.Fatalf("L1 under an L2: %v %v", at, ok)
	}
}

// sim is a writer of made up states, which merges, takes snapshots and
// trims as the replicator does, every version checked by CheckNext.
type sim struct {
	t     testing.TB
	m     Meta
	r     Rules
	now   time.Time
	n     uint64
	times map[uint64]int64 // of each TXID staged
	// What the epoch knows.
	confirmed map[uint64]bool
	dropped   map[Key]bool
	// l1 are the ends of the L1 files made, and when.
	l1 map[uint64]int64
}

func newSim(t testing.TB, seed uint64) *sim {
	now := time.UnixMilli(1_800_000_000_000).Truncate(time.Hour)
	s0 := st(1)
	snap := File{Epoch: 1, Level: Snapshot, Min: 1, Max: 1, N: 1, Full: true, Pre: lsr.Empty(4096), Post: s0,
		Time: now.UnixMilli(), Made: now.UnixMilli(), Size: 1, SHA256: Digest{1}}
	m := Meta{
		Head: Head{Format: Format, Replica: testReplica, Version: 1, Epoch: 1, Writer: testWriter,
			Runs:  []Run{txRun(1, 2, 1, s0, s0)},
			Marks: []Mark{{TXID: 1, State: s0, Snapshot: true}},
			End:   Point{Seq: 1 - 1, TXID: 1, State: s0, Time: now.UnixMilli()}, Manifest: &ManifestRef{Epoch: 1, N: 2}},
		Manifest: Manifest{Format: Format, Replica: testReplica, Files: []File{snap}},
	}
	seal(&m)
	if err := CheckFirst(m); err != nil {
		t.Fatal(err)
	}
	return &sim{t: t, m: m, now: now, n: 2, times: map[uint64]int64{1: now.UnixMilli()},
		confirmed: map[uint64]bool{}, dropped: map[Key]bool{}, l1: map[uint64]int64{},
		r: Rules{L0Keep: 30 * time.Minute, L1Keep: 24 * time.Hour, Retention: 72 * time.Hour}}
}

func (s *sim) rules(app []Appended) Rules {
	r := s.r
	r.Now = s.now
	r.Confirmed = func(t uint64) (lsr.State, bool) { return st(t), s.confirmed[t] }
	r.Dropped = func(k Key) bool { return s.dropped[k] }
	r.Appended = app
	return r
}

// write writes next after the version of s, with a new manifest when the
// files changed.
func (s *sim) write(next Meta, app []Appended) {
	s.t.Helper()
	prev := s.m
	next.Head.Version = prev.Head.Version + 1
	d, err := HeadDigest(prev.Head)
	if err != nil {
		s.t.Fatal(err)
	}
	next.Head.Prev = d
	next.Head.Writer.Attempt = ID{byte(next.Head.Version), byte(next.Head.Version >> 8), 7}
	if !slices.Equal(prev.Manifest.Files, next.Manifest.Files) {
		s.n++
		next.Head.Manifest = &ManifestRef{Epoch: next.Head.Epoch, N: s.n}
	}
	seal(&next)
	if err := CheckNext(prev, next, s.rules(app)); err != nil {
		s.t.Fatalf("at %v: %v", s.now, err)
	}
	for _, k := range removedOf(prev, next) {
		if k.Epoch == next.Head.Epoch && k.Kind != KeyLog {
			s.dropped[k] = true
		}
	}
	s.m = next
}

func removedOf(prev, next Meta) []Key {
	var out []Key
	kept := map[Key]bool{}
	for _, f := range next.Manifest.Files {
		kept[f.Key()] = true
	}
	for _, f := range prev.Manifest.Files {
		if !kept[f.Key()] {
			out = append(out, f.Key())
		}
	}
	if a, b := prev.Head.Manifest, next.Head.Manifest; a.Epoch != b.Epoch || a.N != b.N {
		out = append(out, Key{Kind: KeyManifest, Epoch: a.Epoch, N: a.N})
	}
	return out
}

// commit appends k level 0 files, a full one first when full.
func (s *sim) commit(k int, full bool) {
	next := s.m.clone()
	h := &next.Head
	var app []Appended
	for i := range k {
		t := h.End.TXID + 1
		isFull := full && i == 0
		if isFull {
			marks, err := AddMark(h.Marks, Mark{TXID: t - 1, State: st(t - 1), Full: true})
			if err != nil {
				s.t.Fatal(err)
			}
			h.Marks = marks
		}
		s.now = s.now.Add(10 * time.Second)
		s.times[t] = s.now.UnixMilli()
		f := l0(t, isFull)
		f.Header.Time = s.times[t]
		app = append(app, f)
		h.Append(st(t), s.times[t])
	}
	s.write(next, app)
	for _, a := range app {
		s.confirmed[a.Header.MaxTXID] = true
	}
}

// merge names the merges into level.
func (s *sim) merge(level int) {
	ms, err := s.m.Merges(level, nil)
	if err != nil {
		s.t.Fatal(err)
	}
	if len(ms) == 0 {
		return
	}
	next := s.m.clone()
	for _, x := range ms {
		s.n++
		full := false
		for _, k := range s.m.Head.Marks {
			full = full || k.TXID == x.Min-1 && k.Full
		}
		next.Manifest.Files = append(next.Manifest.Files, File{Epoch: s.m.Head.Epoch, Level: level, Min: x.Min, Max: x.Max, N: s.n,
			Full: full, Pre: x.Pre, Post: st(x.Max), Time: s.times[x.Max], Made: s.now.UnixMilli(), Size: 1, SHA256: Digest{byte(s.n)}})
		if level == L1 {
			s.l1[x.Max] = s.now.UnixMilli()
		}
	}
	slices.SortFunc(next.Manifest.Files, compareFiles)
	s.write(next, nil)
}

// snapshot names a snapshot of the end.
func (s *sim) snapshot() {
	next := s.m.clone()
	e := s.m.Head.End
	s.n++
	next.Manifest.Files = append(next.Manifest.Files, File{Epoch: s.m.Head.Epoch, Level: Snapshot, Min: 1, Max: e.TXID, N: s.n,
		Full: true, Pre: lsr.Empty(4096), Post: e.State, Time: e.Time, Made: s.now.UnixMilli(), Size: 1, SHA256: Digest{byte(s.n)}})
	slices.SortFunc(next.Manifest.Files, compareFiles)
	marks, err := AddMark(next.Head.Marks, Mark{TXID: e.TXID, State: e.State, Snapshot: true})
	if err != nil {
		s.t.Fatal(err)
	}
	next.Head.Marks = marks
	s.write(next, nil)
}

// trim takes off the lists what is due, the chain start at the end.
func (s *sim) trim() { s.trimFrom(s.m.Head.End.TXID) }

// trimFrom takes off the lists what is due, the chain start O at origin.
// TrimAt must say it is due when it is: a writer that sees nothing due by
// TrimAt does not trim.
func (s *sim) trimFrom(origin uint64) {
	r := s.rules(nil)
	next, changed := s.m.Trim(r, origin)
	next = flat(next)
	if at, ok := s.m.TrimAt(r, origin); changed && (!ok || r.Now.Before(at)) {
		s.t.Fatalf("at %v: Trim takes something, TrimAt says %v %v", r.Now, at, ok)
	}
	if changed {
		s.write(next, nil)
	}
}

// restart begins a new epoch, as a writer that starts again does: the head
// one, the fence after the end, and the head two that takes it in.
func (s *sim) restart() {
	e := s.m.Head.Epoch + 1
	one, err := s.m.HeadOne(e, nil)
	if err != nil {
		s.t.Fatal(err)
	}
	s.confirmed, s.dropped = map[uint64]bool{}, map[Key]bool{}
	s.write(one, []Appended{})
	end := s.m.Head.End
	f := []Appended{{Fence: &Fence{Replica: testReplica, Epoch: e, TXID: end.TXID, State: end.State}}}
	two, err := s.m.HeadTwo(f)
	if err != nil {
		s.t.Fatal(err)
	}
	s.write(two, f)
}

// check: every TXID staged in the last 30 minutes restores, and the end of
// every L1 made in the last day.
func (s *sim) check() {
	s.t.Helper()
	oldest := s.m.snapshots()[0].Max
	for t, ms := range s.times {
		if t <= s.m.Head.End.TXID && t >= oldest && ms >= s.now.Add(-s.r.L0Keep).UnixMilli() {
			if _, err := s.m.Plan(t); err != nil {
				s.t.Fatalf("at %v: TXID %d, staged %v ago: %v", s.now, t, s.now.Sub(time.UnixMilli(ms)), err)
			}
		}
	}
	for t, made := range s.l1 {
		if t >= oldest && made >= s.now.Add(-s.r.L1Keep).UnixMilli() {
			if _, err := s.m.Plan(t); err != nil {
				s.t.Fatalf("at %v: the end %d of an L1 made %v ago: %v", s.now, t, s.now.Sub(time.UnixMilli(made)), err)
			}
		}
	}
}

// Merges, snapshots and trims over three days of made up commits, with
// restarts, full files and idle hours: every version passes the checks, and
// the restores the design promises stay.
func TestMaintainSim(t *testing.T) {
	for seed := range uint64(2) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			s := newSim(t, seed)
			rng := rand.New(rand.NewPCG(seed, 9))
			s.r.Retention = 30 * time.Hour
			end := s.now.Add(60 * time.Hour)
			var lastL1, lastL2, lastSnap time.Time
			steps := 0
			lastSnap = s.now
			for s.now.Before(end) {
				switch rng.IntN(20) {
				case 0:
					s.restart()
				case 1:
					// Idle for up to two hours.
					s.now = s.now.Add(time.Duration(rng.IntN(120)) * time.Minute)
				default:
					s.commit(1+rng.IntN(6), rng.IntN(15) == 0)
				}
				if s.now.Sub(lastL1) >= time.Minute {
					s.merge(L1)
					lastL1 = s.now
				}
				if s.now.Sub(lastL2) >= time.Hour {
					s.merge(L2)
					lastL2 = s.now
				}
				if s.now.Sub(lastSnap) >= 24*time.Hour {
					s.snapshot()
					lastSnap = s.now
				}
				s.trim()
				if steps++; steps%50 == 0 {
					s.check()
				}
			}
			s.check()
			snaps := s.m.snapshots()
			if len(snaps) < 2 || snaps[0].Max == 1 {
				t.Fatalf("snapshots %v: none went", keysOf(s.m))
			}
			var l1, l2 int
			for _, f := range s.m.Manifest.Files {
				switch f.Level {
				case L1:
					l1++
				case L2:
					l2++
				}
			}
			if l1 >= len(s.l1) {
				t.Fatalf("%d L1 made, %d named: none went", len(s.l1), l1)
			}
			t.Logf("version %d, %d snapshots, %d L1, %d L2, runs %d", s.m.Head.Version, len(snaps), l1, l2, len(s.m.Head.Runs))
		})
	}
}

// A writer that trims late, once the L1 files under an L2 may go and the
// level 0 files of the last of them too: the run starts inside the L2,
// after the first L1, and must not lose its way in. The L1 files stay
// until the run went past them, then go.
func TestTrimLateKeepsWayIntoRun(t *testing.T) {
	s := newSim(t, 0)
	s.commit(3, false) // 2 to 4
	s.merge(L1)
	s.commit(1, false) // 5, the end: its level 0 file stays named
	s.now = s.now.Add(31 * time.Minute)
	s.trim()
	if lo := s.m.Head.Runs[0].First(); lo != 5 {
		t.Fatalf("the run starts at %d, want 5", lo)
	}
	s.commit(3, false) // 6 to 8
	s.merge(L1)
	s.merge(L2)
	s.commit(1, false) // 9
	// No trim for a day: the writer was down, or busy.
	s.now = s.now.Add(25 * time.Hour)
	s.trim()
	s.check()
	if r := s.m.Head.Runs[0]; r.First() != 9 {
		t.Fatalf("the run starts at %d after the trim, want 9", r.First())
	}
	s.trim()
	s.check()
	if lv := slices.IndexFunc(s.m.Manifest.Files, func(f File) bool { return f.Level == L1 }); lv >= 0 {
		t.Fatalf("an L1 the L2 holds is kept: %v", keysOf(s.m))
	}
	if _, err := s.m.Plan(8); err != nil {
		t.Fatal(err)
	}
}

// An idle writer whose last L2 reaches the end: the level 0 file of the end
// stays named, the L2 cannot hold the run, so the L1 files under it stay
// and the run goes past the level 0 files of the first of them.
func TestTrimIdleKeepsWayToEnd(t *testing.T) {
	s := newSim(t, 0)
	s.commit(3, false) // 2 to 4
	s.merge(L1)
	s.commit(3, false) // 5 to 7, the end
	s.merge(L1)
	s.merge(L2)
	s.now = s.now.Add(25 * time.Hour)
	for range 3 {
		s.trim()
		s.check()
	}
	if lo := s.m.Head.Runs[0].First(); lo != 5 {
		t.Fatalf("the run starts at %d, want 5: %v", lo, keysOf(s.m))
	}
	if _, err := s.m.Plan(7); err != nil {
		t.Fatal(err)
	}
}

// Retention keeps the newest snapshot always, and takes the old ones only
// once a newer one was made a retention ago.
func TestTrimRetentionKeepsLatest(t *testing.T) {
	s := newSim(t, 0)
	s.r.Retention = 3 * time.Hour
	for range 10 {
		s.commit(3, false)
		s.merge(L1)
		s.snapshot()
		s.now = s.now.Add(2 * time.Hour)
		s.trim()
		s.check()
		snaps := s.m.snapshots()
		last := snaps[len(snaps)-1]
		if last.Max != s.m.Head.End.TXID {
			t.Fatalf("the newest snapshot, of %d, went", s.m.Head.End.TXID)
		}
		line := s.now.Add(-s.r.Retention).UnixMilli()
		old := 0
		for _, f := range snaps {
			if f.Made <= line {
				old++
			}
		}
		if old > 1 {
			t.Fatalf("%d snapshots made a retention ago kept: %v", old, keysOf(s.m))
		}
	}
	if n := len(s.m.snapshots()); n > 3 {
		t.Fatalf("%d snapshots kept with a retention of 3 hours and one every 2", n)
	}
	if _, err := s.m.Plan(1); !errors.Is(err, ErrBeforeSnapshot) {
		t.Fatalf("TXID 1 after retention: %v", err)
	}
}

// flat is m with the files it names in its manifest, and no delta: the
// sims name a new manifest whenever the files change.
func flat(m Meta) Meta {
	m.Manifest.Files = slices.Clone(m.Files())
	m.Head.Recent, m.Head.Gone = nil, nil
	return m
}

// The floor stops at the end of a merged file, never inside one: with an
// L1 of 5 to 10 and the chain start O at 10, whose log object stays named,
// it stays at 4, and the version passes the checks. Once O moves on, it
// goes to 10.
func TestFloorAtMergeEnd(t *testing.T) {
	s := newSim(t, 0)
	s.commit(3, false) // 2 to 4
	s.merge(L1)
	s.commit(6, false) // 5 to 10
	s.merge(L1)
	s.now = s.now.Add(31 * time.Minute)
	s.trimFrom(10)
	if lo := s.m.Head.Runs[0].First(); lo != 5 {
		t.Fatalf("the run starts at %d with O at 10, want 5", lo)
	}
	s.commit(1, false) // 11
	s.trimFrom(11)
	if lo := s.m.Head.Runs[0].First(); lo != 11 {
		t.Fatalf("the run starts at %d with O at 11, want 11", lo)
	}
	s.check()
}
