// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package words

import (
	"math/big"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"
)

// The reference: the rules of the three modes over maps and slices, with the
// whole text at once, no window and every way tried.

type refAtom struct {
	start, end, chars int
	kind              uint8
	run               int // the number of its run, 0 for none
}

type ref struct {
	t      *testing.T
	text   string
	atoms  []refAtom
	scores map[string]int64 // of the words, by folded text
	cost   int64
	split  bool // a part was too large to try every way
}

func newRef(t *testing.T, text string, ranges []Range, scores map[string]int64, cost int64) *ref {
	f := &ref{t: t, text: text, scores: scores, cost: cost}
	runs, inThis := 0, 0
	for i, r := range text {
		size := utf8.RuneLen(r)
		if r == utf8.RuneError && !strings.HasPrefix(text[i:], "\ufffd") {
			size = 1
		}
		kind := classOf(fold(r))
		if slices.ContainsFunc(ranges, func(x Range) bool { return x.Lo <= fold(r) && fold(r) <= x.Hi }) {
			kind = script
		}
		var last *refAtom
		if len(f.atoms) > 0 {
			last = &f.atoms[len(f.atoms)-1]
		}
		if last != nil && last.run > 0 && (kind == last.kind || kind == mark) {
			last.end += size
			last.chars++
			continue
		}
		a := refAtom{start: i, end: i + size, chars: 1, kind: kind}
		if kind == mark {
			a.kind = separator
		}
		if inRun(kind) {
			if last == nil || last.run == 0 || inThis == maxRun {
				runs++
				inThis = 0
			}
			a.run = runs
			inThis++
		}
		f.atoms = append(f.atoms, a)
	}
	return f
}

func (f *ref) folded(i, j int) string {
	return string(AppendFolded(nil, f.text[f.atoms[i].start:f.atoms[j-1].end]))
}

func (f *ref) chars(i, j int) (n int) {
	for _, a := range f.atoms[i:j] {
		n += a.chars
	}
	return n
}

// ends gives where the words of two atoms or more from atom i end, the longest
// first.
func (f *ref) ends(i int) (ends []int) {
	for j := min(len(f.atoms), i+maxRun); j > i+1; j-- {
		run := f.atoms[i].run
		isRun := run > 0 && (i == 0 || f.atoms[i-1].run != run) && f.atoms[j-1].run == run && (j == len(f.atoms) || f.atoms[j].run != run)
		_, isWord := f.scores[f.folded(i, j)]
		if isWord || isRun {
			ends = append(ends, j)
		}
	}
	return ends
}

func (f *ref) finest() (ps []Piece) {
	last := 0
	for i, a := range f.atoms {
		ends := f.ends(i)
		for _, j := range ends {
			ps = append(ps, Piece{a.start, f.atoms[j-1].end})
			last = j
		}
		if a.run > 0 || a.kind == script && len(ends) == 0 && last <= i {
			ps = append(ps, Piece{a.start, a.end})
			last = i + 1
		}
	}
	return ps
}

// parts calls do for each part of the text no word crosses.
func (f *ref) parts(do func(a, b int)) {
	a, end := 0, 0
	for i := range f.atoms {
		end = max(end, i+1)
		if e := f.ends(i); len(e) > 0 {
			end = max(end, e[0])
		}
		if end == i+1 {
			do(a, end)
			a = end
		}
	}
}

type refStep struct{ i, j int }

// ways gives every way through the atoms from i up to b, as the ends of its
// pieces, the longest word first.
func (f *ref) ways(i, b int, do func([]refStep)) {
	var way []refStep
	var walk func(i int)
	walk = func(i int) {
		if i == b {
			do(way)
			return
		}
		for _, j := range append(f.ends(i), i+1) {
			way = append(way, refStep{i, j})
			walk(j)
			way = way[:len(way)-1]
		}
	}
	walk(i)
}

const refMost = 14 // atoms of a part for which every way is tried

func (f *ref) emit(ps []Piece, way []refStep) []Piece {
	for _, s := range way {
		if s.j == s.i+1 && f.atoms[s.i].kind == separator {
			continue
		}
		ps = append(ps, Piece{f.atoms[s.i].start, f.atoms[s.j-1].end})
	}
	return ps
}

// coarsest does what IKArbitrator.judge does, step by step.
func (f *ref) coarsest() (ps []Piece) {
	f.parts(func(a, b int) {
		var all []refStep
		for i := a; i < b; i++ {
			for _, j := range f.ends(i) {
				all = append(all, refStep{i, j})
			}
			if f.atoms[i].run > 0 {
				all = append(all, refStep{i, i + 1})
			}
		}
		forward := func(way, list []refStep) (longer, conflicts []refStep) {
			for _, s := range list {
				if len(way) > 0 && s.i < way[len(way)-1].j {
					conflicts = append(conflicts, s)
				} else {
					way = append(way, s)
				}
			}
			return way, conflicts
		}
		way, conflicts := forward(nil, all)
		best := slices.Clone(way)
		for _, c := range slices.Backward(conflicts) {
			for len(way) > 0 && way[len(way)-1].j > c.i {
				way = way[:len(way)-1]
			}
			way, _ = forward(way, all[slices.Index(all, c):])
			if slices.CompareFunc(f.rank(way), f.rank(best), (*big.Int).Cmp) > 0 {
				best = slices.Clone(way)
			}
		}
		at := a
		for _, s := range append(best, refStep{b, b}) {
			for ; at < s.i; at++ {
				ps = f.emit(ps, []refStep{{at, at + 1}})
			}
			if s.i < b {
				ps = f.emit(ps, []refStep{s})
			}
			at = s.j
		}
	})
	return ps
}

// rank gives what LexemePath.compareTo looks at, the larger the better.
func (f *ref) rank(way []refStep) []*big.Int {
	if len(way) == 0 {
		return nil
	}
	chars, place := 0, 0
	even := big.NewInt(1)
	for i, s := range way {
		n := f.chars(s.i, s.j)
		chars += n
		place += (i + 1) * n
		even.Mul(even, big.NewInt(int64(min(n, 10))))
	}
	if most := big.NewInt(1<<31 - 1); even.Cmp(most) > 0 {
		even = most
	}
	begin, end := f.chars(0, way[0].i), f.chars(0, way[len(way)-1].j)
	var r []*big.Int
	for _, n := range []int{chars, -len(way), end - begin, end} {
		r = append(r, big.NewInt(int64(n)))
	}
	return append(r, even, big.NewInt(int64(place)))
}

func (f *ref) byWeight() (ps []Piece) {
	f.parts(func(a, b int) {
		if b-a > refMost {
			f.split = true
			return
		}
		var best []refStep
		var most int64
		f.ways(a, b, func(way []refStep) {
			var score int64
			for _, s := range way {
				if w, ok := f.scores[f.folded(s.i, s.j)]; ok {
					score += w
				} else {
					score -= f.cost * int64(f.chars(s.i, s.j))
				}
			}
			if best == nil || score > most || score == most && len(way) < len(best) {
				best, most = slices.Clone(way), score
			}
		})
		ps = f.emit(ps, best)
	})
	return ps
}
