// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// String is s for test messages: the key of a file, or the L0 files.
func (s Step) String() string {
	if s.Kind == StepL0 {
		return fmt.Sprintf("L0 e%d %d..%d", s.Epoch, s.From, s.To)
	}
	return s.File.Key().String()
}

func planString(p Plan) string {
	var parts []string
	for _, s := range p.Steps {
		parts = append(parts, s.String())
	}
	return strings.Join(parts, ", ")
}

// withFiles is m with the files added and the runs of m replaced, when
// runs is not nil.
func withFiles(m Meta, runs []Run, files ...File) Meta {
	m = m.clone()
	if runs != nil {
		m.Head.Runs = runs
	}
	m.Manifest.Files = append(m.Manifest.Files, files...)
	slices.SortFunc(m.Manifest.Files, compareFiles)
	seal(&m)
	return m
}

func TestPlan(t *testing.T) {
	ex := example()
	// The run of the example with its level 0 files up to 120 gone.
	pushed := []Run{{Epoch: 1, Lo: 121, Hi: 200, Pre: st(120), Post: st(200)}}
	cases := []struct {
		name   string
		m      Meta
		target uint64
		want   string
		last   bool // the state at the target is known
	}{
		// The L1 to 120, then the run from 120 to 200.
		{"example", ex, 200, "e1/9/1-1.0, e1/1/2-120.2, L0 e1 121..200", true},
		{"example inside the run", ex, 150, "e1/9/1-1.0, e1/1/2-120.2, L0 e1 121..150", false},
		{"example at the L1", ex, 120, "e1/9/1-1.0, e1/1/2-120.2", true},
		{"example inside the L1", ex, 60, "e1/9/1-1.0, L0 e1 2..60", false},
		{"example at the snapshot", ex, 1, "e1/9/1-1.0", true},
		{"example after the L1 with level 0 gone", withFiles(ex, pushed), 121, "e1/9/1-1.0, e1/1/2-120.2, L0 e1 121..121", false},
		{"the farthest file first", withFiles(ex, nil, file(1, L1, 121, 150, 4), file(1, L2, 2, 150, 5)), 200,
			"e1/9/1-1.0, e1/2/2-150.5, L0 e1 151..200", true},
		{"leave the run where a file starts", withFiles(ex, nil, file(1, L1, 130, 180, 4)), 190,
			"e1/9/1-1.0, e1/1/2-120.2, L0 e1 121..129, e1/1/130-180.4, L0 e1 181..190", false},
		{"go back from a dead end", withFiles(ex,
			[]Run{{Epoch: 1, Lo: 151, Hi: 200, Pre: st(150), Post: st(200)}},
			file(1, L2, 2, 130, 4), file(1, L1, 2, 100, 5), file(1, L1, 101, 150, 6)), 200,
			"e1/9/1-1.0, e1/1/2-100.5, e1/1/101-150.6, L0 e1 151..200", true},
		{"epochs", epochs(), 140, "e3/9/1-100.5, L0 e3 101..140", true},
		{"across epochs and a full file", epochs(), 95,
			"e1/9/1-1.0, e1/1/2-30.1, L0 e1 31..50, e2/1/51-59.2, e2/1/60-70.4, L0 e2 71..90, L0 e3 91..95", false},
		{"to a start mark", epochs(), 90,
			"e1/9/1-1.0, e1/1/2-30.1, L0 e1 31..50, e2/1/51-59.2, e2/1/60-70.4, L0 e2 71..90", true},
	}
	for _, c := range cases {
		if err := c.m.Validate(); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		p, err := c.m.Plan(c.target)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if got := planString(p); got != c.want {
			t.Errorf("%s:\ngot  %s\nwant %s", c.name, got, c.want)
		}
		if p.Target != c.target {
			t.Errorf("%s: target %d", c.name, p.Target)
		}
		checkChain(t, c.name, c.m, p)
		last := p.Steps[len(p.Steps)-1]
		if last.PostKnown != c.last {
			t.Errorf("%s: the state at the target known: %v", c.name, last.PostKnown)
		}
	}
}

// checkChain checks that the steps of p follow each other: each from the
// TXID and state the one before left.
func checkChain(t *testing.T, name string, m Meta, p Plan) {
	t.Helper()
	known, err := m.known()
	if err != nil {
		t.Fatal(err)
	}
	s := p.Steps[0]
	if s.Kind != StepFile || s.File.Level != Snapshot || s.From != 1 || !s.PostKnown || s.Post != s.File.Post {
		t.Errorf("%s: first step %+v", name, s)
	}
	for i, s := range p.Steps[1:] {
		prev := p.Steps[i]
		if !prev.PostKnown || s.From != prev.To+1 || s.Pre != prev.Post {
			t.Errorf("%s: step %v after %v", name, s, prev)
		}
		if s.Kind == StepL0 {
			if st, ok := known[s.From-1]; !ok || st != s.Pre {
				t.Errorf("%s: %v enters at a state the metadata does not say", name, s)
			}
		}
		if s.PostKnown && known[s.To] != s.Post {
			t.Errorf("%s: %v ends in %v, the metadata says %v", name, s, s.Post, known[s.To])
		}
	}
	if last := p.Steps[len(p.Steps)-1]; last.To != p.Target {
		t.Errorf("%s: ends at %d, not %d", name, last.To, p.Target)
	}
	if p.Target == m.Head.End.TXID && p.Steps[len(p.Steps)-1].Post != m.Head.End.State {
		t.Errorf("%s: does not end in the state of the end", name)
	}
}

func TestPlanRefuses(t *testing.T) {
	ex := example()
	pushed := withFiles(ex, []Run{{Epoch: 1, Lo: 121, Hi: 200, Pre: st(120), Post: st(200)}})
	split := withFiles(ex, []Run{{Epoch: 1, Lo: 121, Hi: 200, Pre: st(120), Post: st(200)}},
		file(1, L1, 2, 60, 4), file(1, L2, 2, 120, 5), file(1, L1, 61, 120, 6))
	split.Manifest.Files = slices.DeleteFunc(split.Manifest.Files, func(f File) bool { return f.N == 2 })
	late := ex.clone()
	late.Manifest.Files[0] = file(1, Snapshot, 1, 120, 7)
	late.Head.Marks[0] = Mark{TXID: 120, State: st(120), Snapshot: true}
	late.Manifest.Files = slices.DeleteFunc(late.Manifest.Files, func(f File) bool { return f.Level == L1 })
	late.Head.Runs[0] = Run{Epoch: 1, Lo: 121, Hi: 200, Pre: st(120), Post: st(200)}
	seal(&split)
	seal(&late)
	cases := []struct {
		name    string
		m       Meta
		target  uint64
		is      error
		nearest uint64 // of ErrUnreachable
		oldest  uint64 // of ErrBeforeSnapshot
	}{
		{"past the end", ex, 201, ErrPastEnd, 0, 0},
		{"TXID 0", ex, 0, ErrBeforeSnapshot, 0, 1},
		{"inside a merged file", pushed, 60, ErrUnreachable, 1, 0},
		{"inside the last of two merged files", split, 90, ErrUnreachable, 60, 0},
		{"before the oldest snapshot", late, 119, ErrBeforeSnapshot, 0, 120},
	}
	for _, c := range cases {
		if err := c.m.Validate(); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		p, err := c.m.Plan(c.target)
		if !errors.Is(err, c.is) {
			t.Errorf("%s: %v (%s), want %v", c.name, err, planString(p), c.is)
			continue
		}
		var u *UnreachableError
		if errors.As(err, &u) && (u.Nearest != c.nearest || u.Target != c.target) {
			t.Errorf("%s: %+v, want nearest %d", c.name, u, c.nearest)
		}
		var b *BeforeSnapshotError
		if errors.As(err, &b) && b.Oldest != c.oldest {
			t.Errorf("%s: %+v, want oldest %d", c.name, b, c.oldest)
		}
		if c.is == ErrUnreachable {
			if _, err := c.m.Plan(c.nearest); err != nil {
				t.Errorf("%s: the nearest %d does not restore: %v", c.name, c.nearest, err)
			}
		}
	}
}

func TestPlanFrom(t *testing.T) {
	m := epochs()
	for _, s := range m.Manifest.Files {
		if s.Level != Snapshot {
			continue
		}
		p, err := m.PlanFrom(s, m.Head.End.TXID)
		if err != nil {
			t.Fatalf("from %v: %v", s.Key(), err)
		}
		checkChain(t, s.Key().String(), m, p)
		if p.Steps[0].File != s {
			t.Errorf("from %v: starts at %v", s.Key(), p.Steps[0])
		}
	}
	if _, err := m.PlanFrom(file(3, Snapshot, 1, 140, 99), 140); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a snapshot the manifest does not name: %v", err)
	}
	if _, err := m.PlanFrom(m.Manifest.Files[1], 99); !errors.Is(err, ErrBeforeSnapshot) {
		t.Fatalf("a target before the snapshot: %v", err)
	}
}

func TestPlanTime(t *testing.T) {
	ex := example()
	pushed := withFiles(ex, []Run{{Epoch: 1, Lo: 121, Hi: 200, Pre: st(120), Post: st(200)}})
	fine := withFiles(ex, nil, file(1, L1, 121, 180, 4), file(1, L2, 2, 180, 5))
	// The time of the level 0 file of TXID t is t seconds, as file() gives
	// the merged files.
	var asked []uint64
	l0 := func(epoch, txid uint64) (int64, error) {
		asked = append(asked, txid)
		return int64(txid) * 1000, nil
	}
	cases := []struct {
		name   string
		m      Meta
		ms     int64
		target uint64
		is     error
	}{
		{"after the end", ex, 300_000, 200, nil},
		{"at the end", ex, 200_000, 200, nil},
		{"inside the run after the L1", ex, 150_500, 150, nil},
		{"at the L1", ex, 120_000, 120, nil},
		{"inside the L1", ex, 50_500, 50, nil},
		{"inside the L1 with level 0 gone", pushed, 50_500, 1, nil},
		{"at the snapshot", ex, 1_999, 1, nil},
		{"before the snapshot", ex, 999, 0, ErrBeforeSnapshot},
		{"the finest level", fine, 130_200, 130, nil},
		{"the finest level after its L1", fine, 179_999, 179, nil},
	}
	for _, c := range cases {
		asked = asked[:0]
		p, err := c.m.PlanTime(time.UnixMilli(c.ms), l0)
		if c.is != nil {
			if !errors.Is(err, c.is) {
				t.Errorf("%s: %v, want %v", c.name, err, c.is)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if p.Target != c.target {
			t.Errorf("%s: target %d, want %d (%s)", c.name, p.Target, c.target, planString(p))
		}
		checkChain(t, c.name, c.m, p)
		if len(asked) > 10 {
			t.Errorf("%s: read the time of %d level 0 files", c.name, len(asked))
		}
	}
	errNo := errors.New("no")
	failing := func(epoch, txid uint64) (int64, error) { return 0, errNo }
	if _, err := ex.PlanTime(time.UnixMilli(150_500), failing); !errors.Is(err, errNo) {
		t.Fatalf("the error of the time of a level 0 file: %v", err)
	}
}

// A run of more level 0 files than an int counts: the search by halves
// still finds the TXID of the time.
func TestPlanTimeHugeRun(t *testing.T) {
	m := example()
	end := uint64(1)<<63 + 122
	m.Head.Runs[0].Hi, m.Head.Runs[0].Post = end, st(end)
	m.Head.End = Point{TXID: end, State: st(end), Time: math.MaxInt64}
	seal(&m)
	calls := 0
	l0 := func(epoch, txid uint64) (int64, error) {
		calls++
		if txid > 1<<40 {
			return math.MaxInt64, nil
		}
		return int64(txid) * 1000, nil
	}
	p, err := m.PlanTime(time.UnixMilli(150_500), l0)
	if err != nil {
		t.Fatal(err)
	}
	if p.Target != 150 || calls == 0 || calls > 70 {
		t.Fatalf("target %d after %d calls, want 150", p.Target, calls)
	}
}

// many is a snapshot at 1, one run from 2 to 2n+1, and an L1 of one TXID at
// each even TXID: a plan of about 2n steps.
func many(n int) Meta {
	m := example()
	end := uint64(2*n + 1)
	m.Manifest.Files = m.Manifest.Files[:1]
	for k := 1; k <= n; k++ {
		t := uint64(2 * k)
		m.Manifest.Files = append(m.Manifest.Files, file(1, L1, t, t, uint64(k)))
	}
	m.Head.Runs[0].Hi, m.Head.Runs[0].Post = end, st(end)
	m.Head.End = Point{TXID: end, State: st(end), Time: int64(end) * 1000}
	seal(&m)
	return m
}

// allocated is the bytes f allocates.
func allocated(f func()) uint64 {
	var a, b runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&a)
	f()
	runtime.ReadMemStats(&b)
	return b.TotalAlloc - a.TotalAlloc
}

// The planner allocates in proportion to the manifest, not its square.
func TestPlanAllocations(t *testing.T) {
	var bytes [2]uint64
	for i, n := range []int{1000, 8000} {
		m := many(n)
		var p Plan
		var err error
		bytes[i] = allocated(func() { p, err = m.Plan(m.Head.End.TXID) })
		if err != nil || len(p.Steps) < n {
			t.Fatalf("%d files: %d steps, %v", n, len(p.Steps), err)
		}
		pl, err := m.planner(m.Head.End.TXID)
		if err != nil {
			t.Fatal(err)
		}
		if err := m.checkRestorable(func() *planner { return pl }); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("1000 files: %d KiB, 8000 files: %d KiB", bytes[0]>>10, bytes[1]>>10)
	// 8 times the files: about 8 times the bytes, 64 times if it grew as the
	// square.
	if bytes[1] > 20*bytes[0] || bytes[1] > 8000*16<<10 {
		t.Fatalf("8 times the files allocate %d bytes, not about 8 times %d", bytes[1], bytes[0])
	}
}
