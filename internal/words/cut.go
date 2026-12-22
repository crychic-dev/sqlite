// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package words

func (s *scratch) emit(i, end int, yield func(Piece) bool) bool {
	return yield(Piece{s.atoms[i].start, s.atoms[end].start})
}

// finest gives every word, see Finest.
func (s *scratch) finest(yield func(Piece) bool) {
	last := 0 // the atom after the last piece
	for {
		s.fill()
		ready := s.ready()
		for i := range ready {
			s.cands = s.cands[:0]
			s.words(i)
			for k := len(s.cands) - 1; k >= 0; k-- {
				last = int(s.cands[k].end)
				if !s.emit(i, last, yield) {
					return
				}
			}
			kind := s.atoms[i].kind
			if inRun(kind) || kind == script && len(s.cands) == 0 && last <= i {
				last = i + 1
				if !s.emit(i, last, yield) {
					return
				}
			}
		}
		if ready == s.n {
			return
		}
		s.drop(ready)
		last -= ready
	}
}

// path gives one way through the text, see Coarsest and ByWeight. The text
// falls into parts no word crosses, and the best way through the text is the
// best way through each part.
func (s *scratch) path(mode Mode, yield func(Piece) bool) {
	if s.best == nil {
		s.first = make([]int32, window+1)
		s.one = make([]int32, window+1)
		s.best = make([]node, window+1)
	}
	for {
		s.fill()
		ready := s.ready()
		s.cands = s.cands[:0]
		from, end := 0, 0 // the part, up to the end of its words so far
		for i := range ready {
			s.first[i] = int32(len(s.cands))
			s.one[i] = s.words(i)
			end = max(end, i+1)
			if k := len(s.cands); k > int(s.first[i]) {
				end = max(end, int(s.cands[k-1].end))
			}
			if end > i+1 {
				continue
			}
			s.first[end] = int32(len(s.cands))
			if _, ok := s.solve(mode, from, end, end, yield); !ok {
				return
			}
			from = end
			s.cands = s.cands[:0]
		}
		if ready == s.n {
			return
		}
		if from == 0 {
			// One part fills the window. Take the way through what is seen
			// of it, and leave its end, where text not yet seen may change
			// the way, for the next window. This happens in text that
			// repeats itself for thousands of characters.
			for i := ready; i <= end; i++ {
				s.first[i] = int32(len(s.cands))
				if i < end {
					s.one[i] = s.unknown(i, i+1)
				}
			}
			var ok bool
			if from, ok = s.solve(mode, 0, end, ready-lookahead, yield); !ok {
				return
			}
		}
		s.drop(from)
	}
}

// node is what is known of a way from an atom to the end of a part.
type node struct {
	next  int32 // the atom after the piece that starts here
	word  bool  // that piece is a word or run, not an atom no word covers
	count int32 // ByWeight: pieces
	score int64 // ByWeight: the sum of the scores
	way         // Coarsest
}

// solve gives the pieces of the atoms from a up to b, in which no word crosses
// a or b. It stops at the first piece that ends at stop or later, and gives
// the atom after it.
func (s *scratch) solve(mode Mode, a, b, stop int, yield func(Piece) bool) (int, bool) {
	if b == a+1 {
		if s.atoms[a].kind == separator {
			return b, true
		}
		return b, s.emit(a, b, yield)
	}
	if mode == ByWeight {
		s.solveWeight(a, b)
	} else {
		s.solveCoarsest(a, b)
	}
	i := a
	for i < b {
		n := s.best[i-a]
		if n.word || s.atoms[i].kind != separator {
			if !s.emit(i, int(n.next), yield) {
				return 0, false
			}
		}
		i = int(n.next)
		if i >= stop {
			break
		}
	}
	return i, true
}

func (s *scratch) solveWeight(a, b int) {
	s.best[b-a] = node{}
	for i := b - 1; i >= a; i-- {
		rest := &s.best[i+1-a]
		best := node{next: int32(i + 1), count: 1 + rest.count, score: int64(s.one[i]) + rest.score}
		for _, c := range s.cands[s.first[i]:s.first[i+1]] {
			rest := &s.best[int(c.end)-a]
			score, count := int64(c.score)+rest.score, 1+rest.count
			// Of two that are as good the longer word goes first, as in jieba.
			if score > best.score || score == best.score && count <= best.count {
				best = node{next: c.end, word: true, count: count, score: score}
			}
		}
		s.best[i-a] = best
	}
}

// Of logarithms to base 2, those of the lengths 1 to 10, times 1<<32. They
// are built from those of the primes, so that equal products are equal sums.
const (
	log2 = 1 << 32
	log3 = 6807362106
	log5 = 9972605231
	log7 = 12057497579
)

var logs = [11]int64{0, 0, log2, log3, 2 * log2, log5, log2 + log3, log7, 3 * log2, 2 * log3, log2 + log5}

// A way is some words after each other, none over another, as the rules of
// Coarsest see them.
type way struct {
	words  int64
	chars  int64 // in the words
	start  int64 // of the first word, in characters
	end    int64 // of the last
	even   int64 // the product of the lengths, none over 10, as a logarithm
	weight int64 // the length of each word times its place, 1 for the first
}

// join puts w before o.
func (w way) join(o *way) way {
	if w.words == 0 {
		return *o
	}
	if o.words == 0 {
		return w
	}
	return way{
		words:  w.words + o.words,
		chars:  w.chars + o.chars,
		start:  w.start,
		end:    o.end,
		even:   w.even + o.even,
		weight: w.weight + o.weight + w.words*o.chars,
	}
}

// better compares two ways by the rules of IK (compareTo of its LexemePath).
func (w *way) better(o *way) bool {
	// IK counts products past 1<<31-1 as equal.
	const most = 31 * log2
	switch even, oeven := min(w.even, most), min(o.even, most); {
	case w.chars != o.chars:
		return w.chars > o.chars
	case w.words != o.words:
		return w.words < o.words
	case w.end-w.start != o.end-o.start:
		return w.end-w.start > o.end-o.start
	case w.end != o.end:
		return w.end > o.end
	case even != oeven:
		return even > oeven
	}
	return w.weight > o.weight
}

// single gives the way of a single word.
func (s *scratch) single(i, end int) way {
	start, stop := int64(s.atoms[i].pos), int64(s.atoms[end].pos)
	n := stop - start
	return way{words: 1, chars: n, start: start, end: stop, even: logs[min(n, 10)], weight: n}
}

// solveCoarsest finds the way ik_smart takes. IK does not compare all ways,
// and the best of all by its rules is often worse: 中华人民共和国是 would be
// 中华人民, 共和, 国是, which has all characters in words. It compares the
// greedy way, which takes the longest word at the first place that has one, and
// goes on after it, with those that leave it once: the greedy words that end
// before some word starts, that word, and then the greedy way from its end.
// It walks each of these ways, and gives up on parts of more than 50 words.
// Here what the rules ask of the greedy words before and after every atom is
// summed up once, so the time is linear and no part is too long.
func (s *scratch) solveCoarsest(a, b int) {
	if s.before == nil {
		s.before = make([]way, window+1)
	}
	s.best[b-a] = node{next: int32(b)}
	for i := b - 1; i >= a; i-- {
		end := i
		if k := s.first[i+1]; k > s.first[i] {
			end = int(s.cands[k-1].end)
		} else if inRun(s.atoms[i].kind) {
			end = i + 1
		}
		if end == i {
			s.best[i-a] = node{next: int32(i + 1), way: s.best[i+1-a].way}
			continue
		}
		s.best[i-a] = node{next: int32(end), word: true, way: s.single(i, end).join(&s.best[end-a].way)}
	}
	// s.before is the way of the greedy words that end at an atom or before.
	var sum way
	for i := a; i < b; {
		n := &s.best[i-a]
		for k := i; k < int(n.next); k++ {
			s.before[k-a] = sum
		}
		if n.word {
			w := s.single(i, int(n.next))
			sum = sum.join(&w)
		}
		i = int(n.next)
	}

	// Of ways as good as each other IK keeps the greedy one, then the one
	// that leaves it last, by the shortest word.
	top, from, to := s.best[0].way, -1, 0
	try := func(i, end int) {
		w := s.single(i, end).join(&s.best[end-a].way)
		if w = s.before[i-a].join(&w); w.better(&top) {
			top, from, to = w, i, end
		}
	}
	for i := b - 1; i >= a; i-- {
		if inRun(s.atoms[i].kind) {
			try(i, i+1)
		}
		for _, c := range s.cands[s.first[i]:s.first[i+1]] {
			try(i, int(c.end))
		}
	}
	if from < 0 {
		return
	}
	for i := from - 1; i >= a && int64(s.atoms[i].pos) >= s.before[from-a].end; i-- {
		s.best[i-a] = node{next: int32(i + 1)}
	}
	s.best[from-a] = node{next: int32(to), word: true}
}
