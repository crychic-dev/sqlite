// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package words cuts text into words with dictionaries, for languages written
// without spaces, such as Chinese. A dictionary is data in a packed form that
// is searched as it lies in the program (Dict), so that it takes no time to
// load and next to no memory. A Cutter cuts with one or more of them and with
// words of the program itself.
//
// Text no dictionary covers, such as Latin words in Chinese, is cut at spaces
// and punctuation, which are never part of a piece unless a word holds them.
package words

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"iter"
	"maps"
	"slices"
	"sync"
)

// A Mode is a way to cut.
type Mode int

const (
	// Finest gives every word of the dictionaries found in the text, those
	// that overlap too, for an index (ik_max_word of the IK analyzer). Pieces
	// are ordered by where they start, the longest first. Words of one
	// character are not looked for. A character that the dictionary covers is
	// a piece of its own when the piece before it, in this order, ends before
	// it and no word starts at it. That is the rule of IK, and it gives some
	// characters inside a longer word too: 共和国, 共和, 国. A run of
	// letters and digits is a piece, and each part of only letters or only
	// digits is one too: win10, win, 10.
	Finest Mode = iota

	// Coarsest gives pieces that do not overlap, by the rules of ik_smart.
	// Where words overlap it starts from the longest word at each place, from
	// left to right, and sees whether another word in one place makes it
	// better: more characters in words, then fewer words, then a longer
	// stretch from the first to the last of them, then words more equal in
	// length, then the longer words later. It does not read weights.
	Coarsest

	// ByWeight gives pieces that do not overlap: those whose counts in the
	// dictionary make them the most probable together, as jieba does without
	// its model for unknown words. With a dictionary that has no weights
	// this is the cut into the fewest pieces.
	ByWeight
)

// A Piece is a part of the text, from byte Start up to byte End.
type Piece struct{ Start, End int }

// A Cutter cuts text. It never changes, and any number of goroutines may use
// it at once. The same text always gives the same pieces.
type Cutter struct {
	dicts []*Dict // the words of the program last, if there are any
	own   map[string]uint32
	n     int // the dictionaries given to New
	// script is the ranges of all dictionaries.
	script []Range
	// cost is what a character in no word costs in ByWeight, the largest
	// cost of the dictionaries. The words of the program have weights made
	// for it.
	cost  int32
	print uint64
}

// rulesVersion goes into Fingerprint. Raise it when a change to this package
// makes it cut some text in another way.
const rulesVersion = 1

// New makes a cutter from dictionaries. Where two of them hold the same word,
// the weight in the first counts. Without any it cuts at spaces and
// punctuation only. Dictionaries with weights and without them go together
// when they cover different scripts: in the same script ByWeight would take
// the words of the one without nearly always.
func New(dicts ...*Dict) *Cutter {
	c := &Cutter{dicts: slices.Clone(dicts), n: len(dicts), cost: 1}
	for _, d := range dicts {
		c.script = append(c.script, d.ranges...)
		c.cost = max(c.cost, d.cost)
	}
	c.setPrint()
	return c
}

// Fingerprint names all that decides how the cutter cuts: the dictionaries,
// the words added and the rules of this package. An index that holds pieces
// can keep it to tell that it was made with other words.
func (c *Cutter) Fingerprint() uint64 { return c.print }

func (c *Cutter) setPrint() {
	b := binary.LittleEndian.AppendUint64(nil, rulesVersion)
	for _, d := range c.dicts {
		b = binary.LittleEndian.AppendUint64(b, d.print)
	}
	sum := sha256.Sum256(b)
	c.print = binary.LittleEndian.Uint64(sum[:])
}

// With gives a cutter that knows these words too, beside the dictionaries,
// which it shares with c, and the words c was given before. A word given again
// replaces the one before. The order of the words does not matter otherwise.
// Every call packs all the words of the program, so add many in one call.
//
// A program that adds words while it runs keeps the cutter in an
// atomic.Pointer and stores the new one: text being cut keeps the words it
// began with.
func (c *Cutter) With(list ...Word) (*Cutter, error) {
	own := maps.Clone(c.own)
	if own == nil {
		own = make(map[string]uint32, len(list))
	}
	for _, w := range list {
		rs, err := normal(w.Text)
		if err != nil {
			return nil, err
		}
		own[string(rs)] = w.Count
	}
	base := New(c.dicts[:c.n]...)
	if len(own) == 0 {
		return base, nil
	}
	all := make([]packWord, 0, len(own))
	for text, count := range own {
		all = append(all, packWord{[]rune(text), uint64(count)})
	}
	base.weigh(all)
	slices.SortFunc(all, func(a, b packWord) int { return slices.Compare(a.text, b.text) })
	data, err := pack(all, nil, true, 1)
	if err != nil {
		return nil, err
	}
	d, err := Open(string(data))
	if err != nil {
		return nil, err
	}
	base.dicts = append(base.dicts, d)
	base.own = own
	base.setPrint()
	return base, nil
}

// weigh turns the counts of the words of a program into weights. A word with
// no count gets the least weight with which it beats every other cut of its
// text alone. Shorter words are weighed first, so that a word also beats the
// shorter ones the program gave, in whatever order they came.
func (c *Cutter) weigh(all []packWord) {
	weighted := slices.ContainsFunc(c.dicts, (*Dict).weighted)
	slices.SortFunc(all, func(a, b packWord) int {
		return cmp.Or(cmp.Compare(len(a.text), len(b.text)), slices.Compare(a.text, b.text))
	})
	known := make(map[string]int32, len(all))
	s := c.scratch()
	defer s.free()
	for i := range all {
		w := &all[i]
		text := string(w.text)
		switch {
		case !weighted:
			w.count = 0
		case w.count > 0:
			w.count = uint64(weightOf(w.count, 255))
		default:
			w.count = uint64(min(max(s.bestWithout(text, known)+1+int64(c.cost), 0), 255))
		}
		known[text] = int32(w.count) - c.cost
	}
}

// bestWithout gives the score of the best cut of the text by weight, with the
// dictionaries and the words known, but not the text itself as one word.
func (s *scratch) bestWithout(text string, known map[string]int32) int64 {
	s.reset(text)
	s.fill()
	n := s.n
	best := make([]int64, n+1)
	for i := n - 1; i >= 0; i-- {
		s.cands = s.cands[:0]
		single := s.words(i)
		if w, ok := known[text[s.atoms[i].start:s.atoms[i+1].start]]; ok {
			single = w
		}
		best[i] = int64(single) + best[i+1]
		for _, c := range s.cands {
			if i > 0 || int(c.end) < n {
				best[i] = max(best[i], int64(c.score)+best[c.end])
			}
		}
		for j := i + 2; j <= n; j++ {
			if w, ok := known[text[s.atoms[i].start:s.atoms[j].start]]; ok && (i > 0 || j < n) {
				best[i] = max(best[i], int64(w)+best[j])
			}
		}
	}
	return best[0]
}

// Cut gives the pieces of the text. It takes any bytes: those that are not
// UTF-8 separate words, as punctuation does. The time is in proportion to the
// length of the text, whatever it holds, and the memory does not grow with
// it.
func (c *Cutter) Cut(text string, mode Mode) iter.Seq[Piece] {
	return func(yield func(Piece) bool) {
		s := c.scratch()
		s.reset(text)
		if mode == Finest {
			s.finest(yield)
		} else {
			s.path(mode, yield)
		}
		s.free()
	}
}

var pool = sync.Pool{New: func() any { return new(scratch) }}

func (c *Cutter) scratch() *scratch {
	s := pool.Get().(*scratch)
	s.c = c
	for len(s.codes) < len(c.dicts) {
		s.codes = append(s.codes, make([]uint16, window))
	}
	if s.atoms == nil {
		s.atoms = make([]atom, window+1)
	}
	return s
}

func (s *scratch) free() {
	s.c, s.text = nil, ""
	pool.Put(s)
}
