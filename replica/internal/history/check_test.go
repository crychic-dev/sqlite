// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/lsr"
)

// testNow is long after every made up time of file().
var testNow = time.UnixMilli(10_000_000_000)

func testRules() Rules {
	return Rules{Now: testNow, L0Keep: 30 * time.Minute, L1Keep: 24 * time.Hour, Retention: 24 * time.Hour,
		Confirmed: func(uint64) (lsr.State, bool) { return lsr.State{}, false },
		Dropped:   func(Key) bool { return false }}
}

// l0 is the level 0 file of TXID txid in the made up states of st.
func l0(txid uint64, full bool) Appended {
	h := lsr.Header{Full: full, Replica: testReplica, MinTXID: txid, MaxTXID: txid, Pre: st(txid - 1),
		Pages: st(txid).Pages, PageSize: 4096, Time: int64(txid) * 1000}
	return Appended{Header: h, Post: st(txid)}
}

// appended gives r the level 0 files next appends to prev, in the made up
// states, when the test did not give them.
func appended(r *Rules, prev, next Meta) {
	if r.Appended != nil {
		return
	}
	full := map[uint64]bool{}
	for _, k := range next.Head.Marks {
		full[k.TXID] = k.Full
	}
	r.Appended = []Appended{}
	for t := prev.Head.End.TXID + 1; t <= next.Head.End.TXID; t++ {
		r.Appended = append(r.Appended, l0(t, full[t-1]))
	}
}

// recent is a Made of a minute before testNow.
var recent = testNow.Add(-time.Minute).UnixMilli()

// nextOf is the version after prev with nothing changed.
func nextOf(t *testing.T, prev Meta) Meta {
	t.Helper()
	n := prev.clone()
	n.Head.Version++
	d, err := HeadDigest(prev.Head)
	if err != nil {
		t.Fatal(err)
	}
	n.Head.Prev = d
	n.Head.Writer.Attempt = ID{byte(n.Head.Version), 1}
	return n
}

// appendTo moves the end of m to end, with the run of its epoch.
func appendTo(m *Meta, end uint64) {
	m.Head.End = Point{TXID: end, State: st(end), Time: int64(end) * 1000}
	r := &m.Head.Runs[len(m.Head.Runs)-1]
	r.Hi, r.Post = end, st(end)
}

// rename gives m a new manifest of its epoch.
func rename(m *Meta) {
	m.Head.Manifest = &ManifestRef{Epoch: m.Head.Epoch, N: 100 + m.Head.Version, SHA256: Digest{byte(m.Head.Version)}}
}

// addFiles names files in a new manifest.
func addFiles(m *Meta, files ...File) {
	m.Manifest.Files = append(m.Manifest.Files, files...)
	slices.SortFunc(m.Manifest.Files, compareFiles)
	rename(m)
}

// dropFiles takes the files of these levels and maxes out of m.
func dropFiles(m *Meta, keep func(File) bool) {
	m.Manifest.Files = slices.DeleteFunc(m.Manifest.Files, func(f File) bool { return !keep(f) })
	rename(m)
}

func addMark(t *testing.T, m *Meta, k Mark) {
	t.Helper()
	marks, err := AddMark(m.Head.Marks, k)
	if err != nil {
		t.Fatal(err)
	}
	m.Head.Marks = marks
}

// wide is the example with a second L1 from 121 to 180 and a snapshot at
// 180, every file made long ago.
func wide(t *testing.T) Meta {
	m := example()
	m.Manifest.Files = append(m.Manifest.Files, file(1, L1, 121, 180, 4), file(1, Snapshot, 1, 180, 5))
	slices.SortFunc(m.Manifest.Files, compareFiles)
	addMark(t, &m, Mark{TXID: 180, State: st(180), Snapshot: true})
	return m
}

func TestCheckNextGood(t *testing.T) {
	cases := []struct {
		name  string
		prev  func() Meta
		next  func(m *Meta)
		rules func(r *Rules)
	}{
		{"nothing", example, func(m *Meta) {}, nil},
		{"append", example, func(m *Meta) { appendTo(m, 210) }, nil},
		{"append a full file", example, func(m *Meta) {
			appendTo(m, 210)
			addMark(t, m, Mark{TXID: 200, State: st(200), Full: true})
		}, nil},
		{"name a merged file", example, func(m *Meta) {
			appendTo(m, 201)
			addFiles(m, file(1, L1, 121, 180, 4))
		}, func(r *Rules) {
			r.Confirmed = func(txid uint64) (lsr.State, bool) { return st(txid), txid > 1 && txid <= 200 }
		}},
		{"name a merged file of merged files", func() Meta { return wide(t) }, func(m *Meta) {
			addFiles(m, file(1, L2, 2, 120, 6))
		}, nil},
		{"name a snapshot at a known TXID", example, func(m *Meta) {
			addFiles(m, file(1, Snapshot, 1, 120, 4))
			addMark(t, m, Mark{TXID: 120, State: st(120), Snapshot: true})
		}, nil},
		{"name a snapshot at a TXID this epoch confirmed", example, func(m *Meta) {
			addFiles(m, file(1, Snapshot, 1, 150, 4))
			addMark(t, m, Mark{TXID: 150, State: st(150), Snapshot: true})
		}, func(r *Rules) {
			r.Confirmed = func(txid uint64) (lsr.State, bool) { return st(txid), txid > 1 && txid <= 200 }
		}},
		{"level 0 under an old L1 goes", example, func(m *Meta) {
			m.Head.Runs[0].Lo, m.Head.Runs[0].Pre = 121, st(120)
		}, nil},
		{"L1 under an L2 go", func() Meta {
			m := wide(t)
			m.Manifest.Files = append(m.Manifest.Files, file(1, L2, 2, 120, 6))
			slices.SortFunc(m.Manifest.Files, compareFiles)
			return m
		}, func(m *Meta) {
			dropFiles(m, func(f File) bool { return f.Level != L1 || f.Max != 120 })
		}, nil},
		{"retention", func() Meta { return wide(t) }, func(m *Meta) {
			dropFiles(m, func(f File) bool { return f.Max > 120 && f.Level != L1 || f.Max == 180 })
			m.Head.Marks = slices.DeleteFunc(m.Head.Marks, func(k Mark) bool { return k.TXID == 1 })
			m.Head.Runs[0].Lo, m.Head.Runs[0].Pre = 181, st(180)
		}, nil},
		{"name a full merged file after its mark", func() Meta {
			m := example()
			appendTo(&m, 210)
			addMark(t, &m, Mark{TXID: 200, State: st(200), Full: true})
			return m
		}, func(m *Meta) {
			f := file(1, L1, 201, 210, 4)
			f.Full = true
			addFiles(m, f)
		}, nil},
		{"new epoch", epochs, func(m *Meta) {
			m.Head.Epoch = 4
			m.Head.Runs = append(m.Head.Runs, Run{Epoch: 4, Lo: 141, Hi: 140, Pre: st(140), Post: st(140)})
			addMark(t, m, Mark{TXID: 140, State: st(140), Start: Span{From: 3, To: 4}})
		}, nil},
		{"new epoch after an empty one", func() Meta {
			m := epochs()
			m.Head.Epoch = 4
			m.Head.Runs = append(m.Head.Runs, Run{Epoch: 4, Lo: 141, Hi: 140, Pre: st(140), Post: st(140)})
			m.Head.Marks = append(m.Head.Marks, Mark{TXID: 140, State: st(140), Start: Span{From: 3, To: 4}})
			return m
		}, func(m *Meta) {
			m.Head.Epoch = 5
			m.Head.Runs[3] = Run{Epoch: 5, Lo: 141, Hi: 140, Pre: st(140), Post: st(140)}
			m.Head.Marks[len(m.Head.Marks)-1].Start = Span{From: 3, To: 5}
		}, nil},
	}
	for _, c := range cases {
		prev := sealed(c.prev())
		if err := prev.Validate(); err != nil {
			t.Fatalf("%s: prev: %v", c.name, err)
		}
		next := nextOf(t, prev)
		c.next(&next)
		seal(&next)
		r := testRules()
		if c.rules != nil {
			c.rules(&r)
		}
		appended(&r, prev, next)
		if err := CheckNext(prev, next, r); err != nil {
			t.Errorf("%s: %v", c.name, err)
		}
	}
}

func TestCheckNextRefuses(t *testing.T) {
	cases := []struct {
		name  string
		prev  func() Meta
		next  func(m *Meta)
		rules func(r *Rules)
		is    error
	}{
		// The line of versions.
		{"version skips", example, func(m *Meta) { m.Head.Version++ }, nil, ErrNotNext},
		{"wrong prev", example, func(m *Meta) { m.Head.Prev = Digest{1} }, nil, ErrNotNext},
		{"another replica", example, func(m *Meta) { m.Head.Replica = ID{1}; m.Manifest.Replica = ID{1} }, nil, ErrNotNext},
		{"epoch back", func() Meta {
			m := example()
			m.Head.Epoch, m.Head.Runs[0].Epoch = 2, 2
			return m
		}, func(m *Meta) { m.Head.Epoch, m.Head.Runs[0].Epoch = 1, 1 }, nil, ErrNotNext},
		{"epoch skips", example, func(m *Meta) {
			m.Head.Epoch = 3
			m.Head.Runs = append(m.Head.Runs, Run{Epoch: 3, Lo: 201, Hi: 200, Pre: st(200), Post: st(200)})
			addMark(t, m, Mark{TXID: 200, State: st(200), Start: Span{From: 1, To: 3}})
		}, nil, ErrNotNext},
		{"not valid", example, func(m *Meta) { m.Head.Runs[0].Hi = 199 }, nil, ErrInvalid},

		// One history: no TXID changes its state, the end does not go back.
		{"end goes back", example, func(m *Meta) { appendTo(m, 190) }, nil, ErrEndBack},
		{"end changes its time", example, func(m *Meta) { m.Head.End.Time++ }, nil, ErrEndBack},
		{"end changes its state", example, func(m *Meta) { m.Head.End.State = st(7); m.Head.Runs[0].Post = st(7) }, nil, ErrStateChanged},
		{"a start mark changes its state", epochs, func(m *Meta) {
			m.Head.Runs[1].Post = st(7)
			m.Head.Runs[2].Pre = st(7)
			m.Head.Marks[3].State = st(7)
		}, nil, ErrStateChanged},
		{"state the writer confirmed", example, func(m *Meta) {
			addFiles(m, file(1, Snapshot, 1, 150, 4))
			addMark(t, m, Mark{TXID: 150, State: st(150), Snapshot: true})
		}, func(r *Rules) {
			r.Confirmed = func(txid uint64) (lsr.State, bool) { return st(7), txid == 150 }
		}, ErrStateChanged},

		// Every version restores.
		{"no snapshot", func() Meta {
			m := example()
			m.Head.Manifest = nil
			m.Manifest = Manifest{}
			m.Head.Marks = nil
			return m
		}, func(m *Meta) { appendTo(m, 201) }, nil, ErrNotRestorable},
		{"no way to the end", func() Meta {
			m := example()
			m.Manifest.Files = m.Manifest.Files[:1]
			m.Head.Runs[0].Lo, m.Head.Runs[0].Pre = 121, st(120)
			return m
		}, func(m *Meta) { appendTo(m, 201) }, nil, ErrNotRestorable},

		// Appending.
		{"past run grows", epochs, func(m *Meta) {
			m.Head.Runs[1].Hi, m.Head.Runs[1].Post = 91, st(91)
			m.Head.Runs[2].Lo, m.Head.Runs[2].Pre = 92, st(91)
		}, nil, ErrAppend},
		{"run of a past epoch appears", func() Meta {
			m := epochs()
			m.Head.Runs = slices.Delete(m.Head.Runs, 1, 2)
			m.Manifest.Files = slices.DeleteFunc(m.Manifest.Files, func(f File) bool { return f.Epoch == 2 })
			m.Head.Marks = slices.DeleteFunc(m.Head.Marks, func(k Mark) bool { return k.TXID == 59 })
			return m
		}, func(m *Meta) {
			m.Head.Runs = slices.Insert(m.Head.Runs, 1, Run{Epoch: 2, Lo: 51, Hi: 90, Pre: st(50), Post: st(90)})
		}, nil, ErrAppend},
		{"full mark before the end", example, func(m *Meta) {
			appendTo(m, 210)
			addMark(t, m, Mark{TXID: 150, State: st(150), Full: true})
		}, nil, ErrMarkAdded},
		{"start mark in the epoch", epochs, func(m *Meta) {
			appendTo(m, 141)
			addMark(t, m, Mark{TXID: 140, State: st(140), Start: Span{From: 2, To: 3}})
		}, nil, ErrMarkAdded},

		// A new epoch.
		{"new epoch moves the end", epochs, func(m *Meta) {
			appendTo(m, 141)
			m.Head.Epoch = 4
			m.Head.Runs = append(m.Head.Runs, Run{Epoch: 4, Lo: 142, Hi: 141, Pre: st(141), Post: st(141)})
			addMark(t, m, Mark{TXID: 141, State: st(141), Start: Span{From: 3, To: 4}})
		}, nil, ErrEpochChange},
		{"new epoch with no start mark", epochs, func(m *Meta) {
			m.Head.Epoch = 4
			m.Head.Runs = append(m.Head.Runs, Run{Epoch: 4, Lo: 141, Hi: 140, Pre: st(140), Post: st(140)})
		}, nil, ErrEpochChange},
		{"new epoch with maintenance", epochs, func(m *Meta) {
			m.Head.Epoch = 4
			m.Head.Runs = append(m.Head.Runs, Run{Epoch: 4, Lo: 141, Hi: 140, Pre: st(140), Post: st(140)})
			addMark(t, m, Mark{TXID: 140, State: st(140), Start: Span{From: 3, To: 4}})
			m.Head.Runs[2].Lo, m.Head.Runs[2].Pre = 101, st(100)
		}, nil, ErrEpochChange},

		// Taking away from runs.
		{"lo goes back", func() Meta {
			m := example()
			m.Head.Runs[0].Lo, m.Head.Runs[0].Pre = 121, st(120)
			return m
		}, func(m *Meta) { m.Head.Runs[0].Lo, m.Head.Runs[0].Pre = 2, st(1) }, nil, ErrRunPushed},
		{"lo pushed to no known state", example, func(m *Meta) {
			m.Head.Runs[0].Lo, m.Head.Runs[0].Pre = 101, st(100)
		}, nil, ErrRunPushed},
		{"past run removed at no known state", func() Meta {
			m := epochs()
			m.Head.Marks = slices.Delete(m.Head.Marks, 1, 2)
			return m
		}, func(m *Meta) { m.Head.Runs = m.Head.Runs[1:] }, nil, ErrRunRemoved},

		// Taking away marks.
		{"full mark removed", epochs, func(m *Meta) {
			m.Head.Marks = slices.Delete(m.Head.Marks, 2, 3)
		}, nil, ErrMarkRemoved},
		{"start kind removed", epochs, func(m *Meta) {
			m.Head.Marks[3].Start = Span{}
			m.Head.Marks[3].Full = true
		}, nil, ErrMarkRemoved},

		// Naming files.
		{"merged file of a past epoch", epochs, func(m *Meta) { addFiles(m, file(2, L1, 71, 90, 9)) }, nil, ErrNameMerged},
		{"merged file from no known state", example, func(m *Meta) { addFiles(m, file(1, L1, 131, 180, 4)) }, nil, ErrNameMerged},
		{"full merged file with no full mark", example, func(m *Meta) {
			f := file(1, L1, 121, 180, 4)
			f.Full = true
			addFiles(m, f)
		}, nil, ErrNameMerged},
		{"merged file past the end", example, func(m *Meta) {
			appendTo(m, 210)
			addFiles(m, file(1, L1, 121, 205, 4))
		}, nil, ErrNameMerged},
		{"merged file over files that are gone", func() Meta {
			m := example()
			m.Head.Runs[0].Lo, m.Head.Runs[0].Pre = 121, st(120)
			return m
		}, func(m *Meta) { addFiles(m, file(1, L1, 2, 60, 4)) }, nil, ErrNameMerged},
		{"snapshot at an unknown state", example, func(m *Meta) {
			addFiles(m, file(1, Snapshot, 1, 150, 4))
			addMark(t, m, Mark{TXID: 150, State: st(150), Snapshot: true})
		}, nil, ErrNameSnapshot},
		{"snapshot of a past epoch", epochs, func(m *Meta) {
			addFiles(m, file(2, Snapshot, 1, 90, 9))
			addMark(t, m, Mark{TXID: 90, State: st(90), Snapshot: true})
		}, nil, ErrNameSnapshot},
		{"snapshot past the end", example, func(m *Meta) {
			appendTo(m, 210)
			addFiles(m, file(1, Snapshot, 1, 205, 4))
			addMark(t, m, Mark{TXID: 205, State: st(205), Snapshot: true})
		}, func(r *Rules) {
			r.Confirmed = func(txid uint64) (lsr.State, bool) { return st(txid), true }
		}, ErrNameSnapshot},
		{"file changes under its key", example, func(m *Meta) {
			m.Manifest.Files[1].Size++
			rename(m)
		}, nil, ErrFileChanged},
		{"manifest changes under its key", example, func(m *Meta) {
			m.Manifest.Files = append(m.Manifest.Files, file(1, L1, 121, 180, 4))
		}, nil, ErrManifestReused},
		{"manifest of a past epoch", epochs, func(m *Meta) {
			addFiles(m, file(3, L1, 101, 120, 9))
			m.Head.Manifest.Epoch = 2
		}, nil, ErrManifestReused},

		// What maintenance may take away, and when.
		{"latest snapshot", func() Meta { return wide(t) }, func(m *Meta) {
			dropFiles(m, func(f File) bool { return f.Level != Snapshot || f.Max != 180 })
			m.Head.Marks = slices.DeleteFunc(m.Head.Marks, func(k Mark) bool { return k.TXID == 180 })
		}, nil, ErrLatestSnapshot},
		{"snapshot inside retention", func() Meta {
			m := wide(t)
			m.Manifest.Files[1].Made = recent // the snapshot at 180
			return m
		}, func(m *Meta) {
			dropFiles(m, func(f File) bool { return f.Level != Snapshot || f.Max != 1 })
			m.Head.Marks = slices.DeleteFunc(m.Head.Marks, func(k Mark) bool { return k.TXID == 1 })
		}, nil, ErrRetention},
		{"L2 after the oldest snapshot", func() Meta {
			m := wide(t)
			m.Manifest.Files = append(m.Manifest.Files, file(1, L2, 2, 120, 6))
			slices.SortFunc(m.Manifest.Files, compareFiles)
			return m
		}, func(m *Meta) {
			dropFiles(m, func(f File) bool { return f.Level != L2 })
		}, nil, ErrRetention},
		{"L1 under an L2 made lately", func() Meta {
			m := wide(t)
			l1 := file(1, L1, 2, 120, 2)
			l1.Made = recent
			m.Manifest.Files[2] = l1
			m.Manifest.Files = append(m.Manifest.Files, file(1, L2, 2, 120, 6))
			slices.SortFunc(m.Manifest.Files, compareFiles)
			return m
		}, func(m *Meta) {
			dropFiles(m, func(f File) bool { return f.Level != L1 || f.Max != 120 })
		}, nil, ErrL1Keep},
		{"L1 under no L2", func() Meta { return wide(t) }, func(m *Meta) {
			dropFiles(m, func(f File) bool { return f.Level != L1 || f.Max != 120 })
		}, nil, ErrL1Keep},
		{"level 0 under an L1 made lately", func() Meta {
			m := example()
			m.Manifest.Files[1].Made = recent
			return m
		}, func(m *Meta) {
			m.Head.Runs[0].Lo, m.Head.Runs[0].Pre = 121, st(120)
		}, nil, ErrL0Keep},
		{"level 0 under a snapshot only", func() Meta {
			m := example()
			m.Manifest.Files = append(m.Manifest.Files, file(1, Snapshot, 1, 150, 9))
			slices.SortFunc(m.Manifest.Files, compareFiles)
			addMark(t, &m, Mark{TXID: 150, State: st(150), Snapshot: true})
			return m
		}, func(m *Meta) {
			m.Head.Runs[0].Lo, m.Head.Runs[0].Pre = 151, st(150)
		}, nil, ErrL0Keep},
	}
	for _, c := range cases {
		prev := sealed(c.prev())
		if err := prev.Validate(); err != nil {
			t.Fatalf("%s: prev: %v", c.name, err)
		}
		next := nextOf(t, prev)
		c.next(&next)
		seal(&next)
		r := testRules()
		if c.rules != nil {
			c.rules(&r)
		}
		appended(&r, prev, next)
		err := CheckNext(prev, next, r)
		if !errors.Is(err, c.is) {
			t.Errorf("%s: %v, want %v", c.name, err, c.is)
		} else if testing.Verbose() {
			t.Logf("%s: %v", c.name, err)
		}
	}
}

func TestCheckFirst(t *testing.T) {
	m := example()
	m.Head.Version, m.Head.Prev = 1, Digest{}
	m.Manifest.Files = m.Manifest.Files[:1]
	m.Head.Runs[0] = Run{Epoch: 1, Lo: 2, Hi: 1, Pre: st(1), Post: st(1)}
	m.Head.End = Point{TXID: 1, State: st(1), Time: 1000}
	seal(&m)
	if err := CheckFirst(m); err != nil {
		t.Fatal(err)
	}
	cases := map[string]func(m *Meta){
		"version 2": func(m *Meta) { m.Head.Version, m.Head.Prev = 2, Digest{1} },
		"epoch 2": func(m *Meta) {
			m.Head.Epoch, m.Head.Runs[0].Epoch = 2, 2
		},
		"end 2": func(m *Meta) {
			appendTo(m, 2)
		},
		"no snapshot":       func(m *Meta) { m.Head.Manifest = nil; m.Manifest = Manifest{}; m.Head.Marks = nil },
		"no manifest named": func(m *Meta) { m.Head.Manifest = nil },
		"a level 0 file": func(m *Meta) {
			m.Head.Runs[0] = Run{Epoch: 1, Lo: 1, Hi: 1, Pre: st(1), Post: st(1)}
		},
		"another file": func(m *Meta) {
			f := file(1, Snapshot, 1, 1, 5)
			m.Manifest.Files = append(m.Manifest.Files, f)
			slices.SortFunc(m.Manifest.Files, compareFiles)
		},
		"another mark":          func(m *Meta) { m.Head.Marks[0].Full = true },
		"a manifest of epoch 0": func(m *Meta) { m.Head.Manifest.Epoch = 0 },
	}
	for name, change := range cases {
		c := m.clone()
		change(&c)
		seal(&c)
		if err := CheckFirst(c); err == nil || testing.Verbose() {
			t.Logf("%s: %v", name, err)
		}
		if err := CheckFirst(c); err == nil {
			t.Errorf("%s: taken", name)
		}
	}
}

func TestCheckAppended(t *testing.T) {
	prev := example()
	next := nextOf(t, prev)
	appendTo(&next, 203)
	addMark(t, &next, Mark{TXID: 201, State: st(201), Full: true})
	good := []Appended{l0(201, false), l0(202, true), l0(203, false)}
	if err := checkAppended(prev.Head, next.Head, good); err != nil {
		t.Fatal(err)
	}
	cases := map[string]func(fs []Appended){
		"gap":          func(fs []Appended) { fs[1].Header.MinTXID, fs[1].Header.MaxTXID = 203, 203 },
		"many TXIDs":   func(fs []Appended) { fs[0].Header.MaxTXID = 202 },
		"pre":          func(fs []Appended) { fs[1].Header.Pre = st(7) },
		"first pre":    func(fs []Appended) { fs[0].Header.Pre = st(7) },
		"last post":    func(fs []Appended) { fs[2].Post = st(7) },
		"last time":    func(fs []Appended) { fs[2].Header.Time++ },
		"replica":      func(fs []Appended) { fs[0].Header.Replica = ID{1} },
		"full no mark": func(fs []Appended) { fs[0].Header.Full = true },
		"mark no full": func(fs []Appended) { fs[1].Header.Full = false },
	}
	for name, change := range cases {
		fs := slices.Clone(good)
		change(fs)
		if err := checkAppended(prev.Head, next.Head, fs); !errors.Is(err, ErrAppend) {
			t.Errorf("%s: %v, want ErrAppend", name, err)
		}
	}
	if err := checkAppended(prev.Head, next.Head, good[:2]); !errors.Is(err, ErrAppend) {
		t.Errorf("a file short: %v", err)
	}
	// A full mark gives the state before the full file: the state after the
	// file before it.
	bad := next.clone()
	bad.Head.Marks[1].State = st(7)
	if err := checkAppended(prev.Head, bad.Head, good); !errors.Is(err, ErrAppend) {
		t.Errorf("a full mark in another state: %v", err)
	}
}

// A new manifest whose SHA-256 in the head is not its own is refused.
func TestCheckNextManifestDigest(t *testing.T) {
	prev := example()
	next := nextOf(t, prev)
	rename(&next)
	seal(&next)
	if err := CheckNext(prev, next, testRules()); err != nil {
		t.Fatal(err)
	}
	next.Head.Manifest.SHA256[0] ^= 1
	if err := CheckNext(prev, next, testRules()); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a manifest of another SHA-256: %v", err)
	}
}

// layered is a snapshot at 1, L1 files of 2 to 120, 121 to 180 and 181 to
// 200 made at the given times, an L2 of 2 to 200, and no level 0 file.
func layered(made1, made2, made3 int64) Meta {
	m := example()
	f1, f2, f3 := file(1, L1, 2, 120, 2), file(1, L1, 121, 180, 3), file(1, L1, 181, 200, 4)
	f1.Made, f2.Made, f3.Made = made1, made2, made3
	m.Manifest.Files = []File{m.Manifest.Files[0], f1, file(1, L2, 2, 200, 5), f2, f3}
	slices.SortFunc(m.Manifest.Files, compareFiles)
	m.Head.Runs[0] = Run{Epoch: 1, Lo: 201, Hi: 200, Pre: st(200), Post: st(200)}
	seal(&m)
	return m
}

// An L1 goes only when the L1 files it leaves can still be reached: each
// keeps the restores of its minutes for 24 hours.
func TestCheckNextKeepsL1Reachable(t *testing.T) {
	old, young := int64(1000), testNow.Add(-23*time.Hour).UnixMilli()
	drop := func(m *Meta, maxes ...uint64) {
		dropFiles(m, func(f File) bool { return f.Level != L1 || !slices.Contains(maxes, f.Max) })
		seal(m)
	}
	prev := layered(old, young, young)
	next := nextOf(t, prev)
	drop(&next, 120)
	if err := CheckNext(prev, next, testRules()); !errors.Is(err, ErrStranded) {
		t.Fatalf("an L1 with no way in: %v", err)
	}
	if _, err := next.PlanTime(time.UnixMilli(180_000), func(e, txid uint64) (int64, error) { return int64(txid) * 1000, nil }); err == nil {
		t.Fatal("the version the check refused restores the time of the L1 it strands")
	}
	prev = layered(old, old, old)
	next = nextOf(t, prev)
	drop(&next, 120, 180, 200)
	if err := CheckNext(prev, next, testRules()); err != nil {
		t.Fatalf("all the L1 under the L2: %v", err)
	}
}

// The rules a writer must give: what it confirmed, what it took off the
// lists, and the files it appends. Without them the checks would pass what
// they cannot see.
func TestCheckNextRules(t *testing.T) {
	prev := example()
	next := nextOf(t, prev)
	appendTo(&next, 201)
	r := testRules()
	appended(&r, prev, next)
	if err := CheckNext(prev, next, r); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(r *Rules){
		"no Confirmed": func(r *Rules) { r.Confirmed = nil },
		"no Dropped":   func(r *Rules) { r.Dropped = nil },
	} {
		r := r
		change(&r)
		if err := CheckNext(prev, next, r); !errors.Is(err, ErrRules) {
			t.Errorf("%s: %v, want ErrRules", name, err)
		}
	}
	r.Appended = nil
	if err := CheckNext(prev, next, r); !errors.Is(err, ErrAppend) {
		t.Errorf("no files appended: %v, want ErrAppend", err)
	}
}

// A key a version took off the lists is never named again: its deletion is
// on its way, and a later version would name an object that is gone.
func TestCheckNextNamedAgain(t *testing.T) {
	dropped := func(keys ...Key) func(Key) bool {
		return func(k Key) bool { return slices.Contains(keys, k) }
	}
	// The manifest 3, then 103, then 3 again.
	prev := example()
	mid := nextOf(t, prev)
	rename(&mid) // manifest 106
	seal(&mid)
	r := testRules()
	appended(&r, prev, mid)
	if err := CheckNext(prev, mid, r); err != nil {
		t.Fatal(err)
	}
	back := nextOf(t, mid)
	back.Head.Manifest.Epoch, back.Head.Manifest.N = 1, 3
	seal(&back)
	r.Dropped = dropped(Key{Kind: KeyManifest, Epoch: 1, N: 3})
	if err := CheckNext(mid, back, r); !errors.Is(err, ErrNamedAgain) {
		t.Errorf("a manifest named again: %v", err)
	}

	// An L1 under an L2 taken off, then named again.
	prev = wide(t)
	prev.Manifest.Files = append(prev.Manifest.Files, file(1, L2, 2, 120, 6))
	slices.SortFunc(prev.Manifest.Files, compareFiles)
	seal(&prev)
	gone := nextOf(t, prev)
	dropFiles(&gone, func(f File) bool { return f.Level != L1 || f.Max != 120 })
	seal(&gone)
	r = testRules()
	appended(&r, prev, gone)
	if err := CheckNext(prev, gone, r); err != nil {
		t.Fatal(err)
	}
	again := nextOf(t, gone)
	addFiles(&again, file(1, L1, 2, 120, 2))
	seal(&again)
	r.Dropped = dropped(Key{Kind: KeyFile, Epoch: 1, Level: L1, Min: 2, Max: 120, N: 2})
	if err := CheckNext(gone, again, r); !errors.Is(err, ErrNamedAgain) {
		t.Errorf("an L1 named again: %v", err)
	}
}

// A merged file ends in a state the version before says, or one the
// writer confirmed: else a wrong post would give a TXID another state than
// an older version gave it, with the one in between knowing none.
func TestCheckNextMergedPost(t *testing.T) {
	prev := example()
	appendTo(&prev, 201) // 200 is now inside the run, of no known state
	seal(&prev)
	next := nextOf(t, prev)
	bad := file(1, L1, 121, 200, 4)
	bad.Post = st(999)
	addFiles(&next, bad)
	seal(&next)
	r := testRules()
	appended(&r, prev, next)
	if err := CheckNext(prev, next, r); !errors.Is(err, ErrNameMerged) {
		t.Errorf("a post of no known state: %v, want ErrNameMerged", err)
	}
	r.Confirmed = func(txid uint64) (lsr.State, bool) { return st(txid), txid > 1 }
	if err := CheckNext(prev, next, r); !errors.Is(err, ErrStateChanged) {
		t.Errorf("a post the writer confirmed otherwise: %v, want ErrStateChanged", err)
	}
	good := nextOf(t, prev)
	addFiles(&good, file(1, L1, 121, 200, 4))
	seal(&good)
	if err := CheckNext(prev, good, r); err != nil {
		t.Errorf("a post the writer confirmed: %v", err)
	}
}
