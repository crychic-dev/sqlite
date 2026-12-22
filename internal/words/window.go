// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package words

import "unicode/utf8"

// The text is read through a window of atoms, the parts no cut goes into:
// one character of a script a dictionary covers, one separator, or all the
// letters, or all the digits, that follow each other. A word starts and ends
// where an atom does, so T恤 is not found in SHIRT恤, but is in 2022T恤.
//
// Work on an atom looks at most lookahead atoms ahead, whatever the text, and
// a window moves on by a fixed share of its size, so the time is linear.
const (
	window = 2048
	// maxRun is the most atoms of a run of letters and digits, such as the
	// 5 of a1b2c. A longer one is cut there into runs of their own, so
	// that a run always fits into the window. Encoded data of some 700
	// characters gets there.
	maxRun = 256
	// lookahead is the most atoms from the start of a word or run to its end.
	lookahead = max(maxWord, maxRun)
)

// many stands for the code of an atom of more than one character.
const many = manyChars

func inRun(kind uint8) bool { return kind == letter || kind == digit }

type atom struct {
	start int  // where it starts in the text. It ends where the next starts
	pos   int  // how many characters come before it
	r     rune // the character, folded, of an atom of one
	kind  uint8
	run   bool // it starts a run of letters and digits
}

// cand is a word that starts at some atom.
type cand struct {
	end   int32 // the atom after it
	score int32 // its weight less its cost
}

type scratch struct {
	c     *Cutter
	text  string
	atoms []atom     // n of them, and one more that ends the last
	codes [][]uint16 // by dictionary, by atom
	n     int
	at    int // how far the text is read
	run   int // atoms so far in the run the next atom may go on with

	cands  []cand
	first  []int32 // by atom: where its words start in cands
	one    []int32 // by atom: the score of the atom alone
	best   []node
	before []way
}

func (s *scratch) reset(text string) {
	s.text, s.n, s.at, s.run = text, 0, 0, 0
	s.atoms[0] = atom{}
}

// fill reads atoms until the window is full or the text ends.
func (s *scratch) fill() {
	text := s.text
	for s.n < window && s.at < len(text) {
		start := s.at
		r, size := s.char(start)
		kind := s.kindOf(r)
		if kind == mark {
			// A mark that follows nothing it could go with.
			kind = separator
		}
		at := start + size
		chars := 1
		if inRun(kind) {
			for at < len(text) {
				next, size := s.char(at)
				if k := s.kindOf(next); k != kind && k != mark {
					break
				}
				at += size
				chars++
			}
		}
		a := &s.atoms[s.n]
		a.start, a.r, a.kind = start, r, kind
		if inRun(kind) {
			if s.run == maxRun {
				s.run = 0
			}
			a.run = s.run == 0
			s.run++
		} else {
			a.run = false
			s.run = 0
		}
		for i, d := range s.c.dicts {
			code := uint16(many)
			if chars == 1 {
				code = d.code(r)
			}
			s.codes[i][s.n] = code
		}
		s.n++
		s.atoms[s.n] = atom{start: at, pos: a.pos + chars}
		s.at = at
	}
}

// char gives the folded character at a byte of the text and its length.
func (s *scratch) char(at int) (rune, int) {
	if c := s.text[at]; c < utf8.RuneSelf {
		return foldASCII(rune(c)), 1
	}
	r, n := utf8.DecodeRuneInString(s.text[at:])
	return fold(r), n
}

func (s *scratch) kindOf(r rune) uint8 {
	if r >= utf8.RuneSelf {
		for _, x := range s.c.script {
			if x.Lo <= r && r <= x.Hi {
				return script
			}
		}
	}
	return classOf(r)
}

// drop forgets the first k atoms.
func (s *scratch) drop(k int) {
	copy(s.atoms, s.atoms[k:s.n+1])
	for i := range s.c.dicts {
		copy(s.codes[i], s.codes[i][k:s.n])
	}
	s.n -= k
}

// ready gives how many atoms can be worked on: those with all they may look
// at in the window.
func (s *scratch) ready() int {
	if s.at == len(s.text) {
		return s.n
	}
	return s.n - lookahead
}

// words appends the words of more than one atom that start at atom i to
// s.cands, the shortest first, a run being one of them, and gives the score of
// the atom alone.
func (s *scratch) words(i int) (one int32) {
	a := &s.atoms[i]
	from := len(s.cands)
	one = s.unknown(i, i+1)
	found := false
	for di, d := range s.c.dicts {
		own := di == s.c.n
		cost := d.cost
		if own {
			cost = s.c.cost
		}
		codes := s.codes[di][:s.n]
		state := uint32(0)
		for j := i; j < len(codes); j++ {
			var edge uint32
			var weight uint8
			var ok bool
			if codes[j] != many {
				edge, weight, ok = d.step(state, codes[j])
			} else {
				edge, weight, ok = s.stepMany(d, state, j)
			}
			if !ok {
				break
			}
			if edge&wordEnds != 0 {
				score := int32(weight) - cost
				if j == i {
					if own || !found {
						one, found = score, true
					}
				} else {
					s.add(from, cand{int32(j + 1), score}, own)
				}
			}
			if state = edge & targetMask; state == 0 {
				break
			}
		}
	}
	if a.run {
		end := i + 1
		for end < s.n && inRun(s.atoms[end].kind) && !s.atoms[end].run {
			end++
		}
		if end > i+1 {
			s.add(from, cand{int32(end), s.unknown(i, end)}, false)
		}
	}
	return one
}

// unknown gives the score of the atoms from i up to end when no dictionary
// has them: the cost of each character, as jieba has it.
func (s *scratch) unknown(i, end int) int32 {
	return -s.c.cost * int32(min(s.atoms[end].pos-s.atoms[i].pos, 1<<14))
}

// stepMany follows the edges of all the characters of atom j.
func (s *scratch) stepMany(d *Dict, state uint32, j int) (edge uint32, weight uint8, ok bool) {
	for at := s.atoms[j].start; at < s.atoms[j+1].start; {
		if at > s.atoms[j].start {
			if state = edge & targetMask; state == 0 {
				return 0, 0, false
			}
		}
		r, n := s.char(at)
		if edge, weight, ok = d.step(state, d.code(r)); !ok {
			return 0, 0, false
		}
		at += n
	}
	return edge, weight, ok
}

// add puts a word among those from s.cands[from] on, which are sorted by
// their end. A word that is there stays, unless the new one replaces it.
func (s *scratch) add(from int, c cand, replace bool) {
	k := len(s.cands)
	for k > from && s.cands[k-1].end > c.end {
		k--
	}
	if k > from && s.cands[k-1].end == c.end {
		if replace {
			s.cands[k-1] = c
		}
		return
	}
	s.cands = append(s.cands, cand{})
	copy(s.cands[k+1:], s.cands[k:])
	s.cands[k] = c
}
