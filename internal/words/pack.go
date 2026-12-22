// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package words

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"unicode"
	"unicode/utf8"
)

// A Word is a word of a dictionary.
type Word struct {
	Text string
	// Count is how often the word was seen in the text the dictionary was
	// made from. Only ByWeight reads it. In a word a program adds, 0 means
	// just often enough that ByWeight takes the word rather than the pieces
	// the dictionaries cut it into.
	Count uint32
}

// normal gives the folded characters of a word, or why it cannot be one.
func normal(text string) ([]rune, error) {
	if !utf8.ValidString(text) {
		return nil, fmt.Errorf("words: %q is not UTF-8", text)
	}
	rs := []rune(text)
	if len(rs) == 0 {
		return nil, errors.New("words: an empty word")
	}
	if len(rs) > maxWord {
		return nil, fmt.Errorf("words: %q has %d characters, more than %d", text, len(rs), maxWord)
	}
	for i, r := range rs {
		if unicode.IsControl(r) || unicode.IsSpace(r) || r == utf8.RuneError {
			return nil, fmt.Errorf("words: %q holds %U, which no word may", text, r)
		}
		rs[i] = fold(r)
	}
	return rs, nil
}

// weightOf is 8*log2(n), rounded, at least 0 and at most limit. It uses
// integers only, so that every machine packs the same bytes.
func weightOf(n uint64, limit int) int {
	if n <= 1 {
		return 0
	}
	e := bits.Len64(n) - 1
	m := n << (63 - e) // the mantissa, 1 <= m/2^63 < 2
	w := e
	for range 4 { // 3 bits after the point and one to round by
		hi, _ := bits.Mul64(m, m)
		w <<= 1
		if hi>>63 != 0 {
			w |= 1
			m = hi
		} else {
			m = hi << 1
		}
	}
	return min((w+1)>>1, limit)
}

// Pack makes the packed form (see Dict) of a list of words. The script is the
// characters between any two of which a word may start or end, such as the
// ideographs for Chinese. Characters of words outside it, such as the T of
// T恤, are cut only where a run of letters or of digits starts or ends. With
// weighted, the counts of the words go in, one byte more a slot.
//
// Words are folded (see fold). Of words that are then the same, the largest
// count stays. The order of the list does not matter: the same words always
// give the same bytes.
func Pack(list []Word, script []Range, weighted bool) ([]byte, error) {
	all := make([]packWord, 0, len(list))
	for _, w := range list {
		rs, err := normal(w.Text)
		if err != nil {
			return nil, err
		}
		all = append(all, packWord{rs, uint64(max(w.Count, 1))})
	}
	slices.SortFunc(all, func(a, b packWord) int {
		return cmp.Or(slices.Compare(a.text, b.text), cmp.Compare(b.count, a.count))
	})
	all = slices.CompactFunc(all, func(a, b packWord) bool { return slices.Equal(a.text, b.text) })
	cost := 1
	if weighted {
		var total uint64
		for i := range all {
			total += all[i].count
			all[i].count = uint64(weightOf(all[i].count, 255))
		}
		cost = max(1, weightOf(total, 1<<16-1))
	}
	return pack(all, script, weighted, cost)
}

// packWord is a word ready to pack: folded, with its weight in count.
type packWord struct {
	text  []rune
	count uint64
}

type packEdge struct {
	r      rune
	ends   bool
	weight uint8
	to     int32 // the number of a state, 0 for none
}

// pack lays out words that are sorted, all different and have their weights.
func pack(all []packWord, script []Range, weighted bool, cost int) ([]byte, error) {
	// The automaton, by the algorithm of Daciuk and others for sorted words:
	// a branch no later word can change is looked up among those kept, and
	// one that is equal takes its place.
	states := [][]packEdge{nil} // states[0] is no state
	kept := map[string]int32{}
	var open [maxWord + 1][]packEdge // the states along the last word
	var key []byte
	closeFrom := func(depth, to int) {
		for ; depth > to; depth-- {
			es := open[depth]
			key = key[:0]
			for _, e := range es {
				key = binary.LittleEndian.AppendUint32(key, uint32(e.r)<<1|uint32(b2i(e.ends)))
				key = append(key, e.weight)
				key = binary.LittleEndian.AppendUint32(key, uint32(e.to))
			}
			id := int32(0)
			if len(es) > 0 {
				var ok bool
				if id, ok = kept[string(key)]; !ok {
					id = int32(len(states))
					states = append(states, slices.Clone(es))
					kept[string(key)] = id
				}
			}
			open[depth] = open[depth][:0]
			up := open[depth-1]
			up[len(up)-1].to = id
		}
	}
	var last []rune
	longest := 0
	counts := map[rune]int{}
	for _, w := range all {
		same := 0
		for same < len(last) && same < len(w.text) && last[same] == w.text[same] {
			same++
		}
		closeFrom(len(last), same)
		for i := same; i < len(w.text); i++ {
			open[i] = append(open[i], packEdge{r: w.text[i]})
		}
		e := &open[len(w.text)-1][len(open[len(w.text)-1])-1]
		e.ends = true
		if weighted {
			e.weight = uint8(w.count)
		}
		last = w.text
		longest = max(longest, len(w.text))
	}
	closeFrom(len(last), 0)
	root := open[0]

	// Codes, the most frequent character on an edge first, as the edges of a
	// state are looked through in the order of their codes.
	for _, es := range states {
		for _, e := range es {
			counts[e.r]++
		}
	}
	for _, e := range root {
		counts[e.r]++
	}
	chars := make([]rune, 0, len(counts))
	for r := range counts {
		chars = append(chars, r)
	}
	slices.SortFunc(chars, func(a, b rune) int {
		return cmp.Or(cmp.Compare(counts[b], counts[a]), cmp.Compare(a, b))
	})
	if len(chars) >= manyChars {
		return nil, fmt.Errorf("words: %d different characters, more than the %d the packed form holds", len(chars), manyChars-1)
	}
	codes := make(map[rune]uint16, len(chars))
	top := rune(-1)
	for i, r := range chars {
		codes[r] = uint16(i + 1)
		top = max(top, r)
	}

	// The edges: those of the start state each at its code, then the other
	// states one after the other.
	at := uint32(len(chars) + 1)
	first := make([]uint32, len(states))
	for i, es := range states[1:] {
		first[i+1] = at
		at += uint32(len(es))
		if len(es) > scanned {
			at++
		}
	}
	if at > targetMask {
		return nil, fmt.Errorf("words: the dictionary needs %d edges, more than the %d the packed form holds", at, targetMask)
	}
	width := 5 + b2i(weighted)
	edges := make([]byte, int(at)*width)
	put := func(i uint32, code uint16, to uint32, weight uint8) {
		e := edges[int(i)*width:]
		e[0], e[1], e[2], e[3], e[4] = byte(code), byte(code>>8), byte(to), byte(to>>8), byte(to>>16)
		if weighted {
			e[5] = weight
		}
	}
	putEdge := func(i uint32, e packEdge, last bool) {
		put(i, codes[e.r], first[e.to]|uint32(b2i(e.ends))*wordEnds|uint32(b2i(last))*lastEdge, e.weight)
	}
	for _, e := range root {
		putEdge(uint32(codes[e.r]), e, false)
	}
	for i, es := range states[1:] {
		slices.SortFunc(es, func(a, b packEdge) int { return cmp.Compare(codes[a.r], codes[b.r]) })
		i := first[i+1]
		if len(es) > scanned {
			put(i, 0, uint32(len(es)), 0)
			i++
		}
		for k, e := range es {
			putEdge(i+uint32(k), e, k == len(es)-1)
		}
	}

	// The table of codes by character.
	blocks := make([]uint16, (top>>8)+1)
	pages := make([][256]uint16, 1)
	slices.Sort(chars)
	for _, r := range chars {
		b := r >> 8
		if blocks[b] == 0 {
			blocks[b] = uint16(len(pages))
			pages = append(pages, [256]uint16{})
		}
		pages[blocks[b]][r&0xff] = codes[r]
	}

	le := binary.LittleEndian
	out := append([]byte(nil), magic...)
	out = le.AppendUint32(out, at)
	out = le.AppendUint32(out, uint32(len(all)))
	out = le.AppendUint16(out, uint16(len(blocks)))
	out = le.AppendUint16(out, uint16(len(pages)))
	out = le.AppendUint16(out, uint16(len(script)))
	out = le.AppendUint16(out, uint16(cost))
	out = append(out, byte(width), byte(longest))
	out = append(out, make([]byte, headerSize-len(out))...)
	for _, r := range script {
		out = le.AppendUint32(out, uint32(r.Lo))
		out = le.AppendUint32(out, uint32(r.Hi))
	}
	for _, p := range blocks {
		out = le.AppendUint16(out, p)
	}
	for _, p := range pages {
		for _, c := range p {
			out = le.AppendUint16(out, c)
		}
	}
	out = append(out, edges...)
	h := sha256.New()
	h.Write(out[headerSize:])
	h.Write(out[:32])
	copy(out[32:40], h.Sum(nil))
	return out, nil
}

// manyChars is one more than the most characters the form holds. The code
// 0xffff is left out: the cutter uses it (see many).
const manyChars = 1<<16 - 1

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}
