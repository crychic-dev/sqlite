// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package main

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"
)

// sep stands for a separator in what a character folds to.
const sep rune = -1

// The kinds of the table, as tables.go has them.
const (
	kindSep = iota
	kindWord
	kindShort
	kindDrop
	kindCompose
	kindJamo
	kindMark   = 8
	kindRecord = 64
)

type rules struct {
	*data
	short map[string]bool // scripts written without spaces
	pairs map[uint32]rune // base<<16 | mark, both folded
	bases map[rune]bool   // the bases of pairs
	ranks map[rune]int    // of the marks a word keeps
	nrank int
}

func newRules(d *data) *rules {
	g := &rules{data: d, short: map[string]bool{}, pairs: map[uint32]rune{}, bases: map[rune]bool{}, ranks: map[rune]int{}}
	g.findShort()
	g.findPairs()
	g.findRanks()
	return g
}

// findShort finds the scripts written without spaces: those Unicode lets a
// line break inside of, between any two letters (UAX #14). Latin is there
// for its fullwidth letters alone.
func (g *rules) findShort() {
	breaks := []string{"ID", "CJ", "NS", "H2", "H3", "JL", "JV", "JT", "SA", "AK", "AP", "AS"}
	for c := range rune(maxRune + 1) {
		s := g.script[c]
		if g.letter(c) && slices.Contains(breaks, g.lb[c]) && s != "Common" && s != "Latin" {
			g.short[s] = true
		}
	}
}

func (g *rules) letter(c rune) bool {
	return strings.HasPrefix(g.gc[c], "L") || g.gc[c] == "Nl"
}

func (g *rules) isShort(c rune) bool {
	switch {
	case in(c, 0x20000, 0x2FFFD, 0x30000, 0x3FFFD): // Han that is yet to come, too
		return true
	case in(c, 0x3006, 0x3006, 0x3031, 0x3035, 0x303C, 0x303C, 0x30FC, 0x30FC):
		return true
	}
	return g.letter(c) && g.short[g.script[c]]
}

func (g *rules) isMark(c rune) bool {
	return c != sep && strings.HasPrefix(g.gc[c], "M")
}

// dropped reports whether the mark c is left out of a word. The scripts named
// here are read without their marks: those give stress, tone in a
// dictionary, or the short vowels a reader fills in. A mark of any other
// script is a part of the word.
func (g *rules) dropped(c rune) bool {
	switch g.script[c] {
	case "Inherited", "Common", "Greek", "Cyrillic", "Coptic", "Glagolitic", "Old_Permic",
		"Arabic", "Hebrew", "Syriac", "Ethiopic", "Hangul":
		return true
	}
	return in(c,
		0x093C, 0x093C, // nukta of Devanagari, written or not: ज़ and ज
		0x0951, 0x0954, 0xA8E0, 0xA8F1) // the accents of the Veda
}

// kept reports whether c, a letter and a mark in one, is a letter of its own.
func (g *rules) kept(c rune) bool {
	switch g.script[c] {
	case "Cyrillic": // й and ї are, ё ѐ ѝ are not
		return !in(c, 0x0450, 0x0451, 0x045D, 0x045D, 0x0400, 0x0401, 0x040D, 0x040D)
	case "Hiragana", "Katakana":
		return true
	}
	return c == 0x0624 || c == 0x0626 // ؤ ئ
}

// findPairs finds the marks that make another letter of the one before them.
func (g *rules) findPairs() {
	type pair struct{ base, mark, to rune }
	var all []pair
	for c := range rune(maxRune + 1) {
		if g.tag[c] != "" || len(g.decomp[c]) != 2 {
			continue
		}
		mark := g.decomp[c][1]
		if !g.isMark(mark) || !g.dropped(mark) {
			continue
		}
		base := g.spell(g.decomp[c][0])
		if len(base) != 1 {
			continue
		}
		p := pair{base[0], mark, base[0]}
		if g.kept(c) {
			p.to = c
			if f := g.fold[c]; f != nil {
				p.to = f[0]
			}
		}
		if c == 0x06C0 { // ۀ is how Persian writes ه with its hamza
			p.to = 0x0647
		}
		if p.to != p.base {
			g.bases[p.base] = true
		}
		all = append(all, p)
	}
	for _, p := range all {
		if !g.bases[p.base] {
			continue // every mark on it goes
		}
		key := uint32(p.base)<<16 | uint32(p.mark)
		switch old, ok := g.pairs[key]; {
		case p.base > 0xFFFF || p.mark > 0xFFFF:
			panic(fmt.Sprintf("pair %X %X does not fit", p.base, p.mark))
		case ok && old != p.to:
			panic(fmt.Sprintf("pair %X %X gives %X and %X", p.base, p.mark, old, p.to))
		case utf8.RuneLen(p.base) != utf8.RuneLen(p.to):
			// The tokenizer writes the new letter over the old one.
			panic(fmt.Sprintf("pair %X %X changes the length", p.base, p.mark))
		}
		g.pairs[key] = p.to
	}
	// The tokenizer takes the first mark that makes a pair, which is the
	// first in canonical order only if the marks of a base have one class.
	class := map[rune]uint8{}
	for _, key := range sorted(g.pairs) {
		base, ccc := rune(key>>16), g.ccc[key&0xFFFF]
		if old, ok := class[base]; ok && old != ccc {
			panic(fmt.Sprintf("the marks of %X have two classes", base))
		}
		class[base] = ccc
	}
}

// findRanks gives each mark that stays its place in the order marks are
// written in: that of its canonical class, except in Thai, Lao and Burmese.
func (g *rules) findRanks() {
	order := map[rune]int{}
	values := map[int]bool{0: true}
	for c := range rune(maxRune + 1) {
		if !g.isMark(c) || g.dropped(c) || g.ignorable[c] || len(g.nfd(c)) > 1 {
			continue
		}
		o := int(g.ccc[c])
		// A vowel above the letter and a tone look the same in either
		// order, and so do ํ + tone and tone + ํ, a half of ำ. Unicode
		// does not order them, people type both.
		switch {
		case in(c, 0x0E31, 0x0E31, 0x0E34, 0x0E37, 0x0E47, 0x0E47):
			o = 104 // the tones of Thai are 107
		case in(c, 0x0EB1, 0x0EB1, 0x0EB4, 0x0EB7, 0x0EBB, 0x0EBB):
			o = 119 // the tones of Lao are 122
		case c == 0x0E4D || c == 0x0ECD:
			o = 200
		// So do a vowel above and a vowel below. They come before the dot below
		// (7) and the asat (9).
		case in(c, 0x102D, 0x102E):
			o = 2
		case in(c, 0x102F, 0x1030):
			o = 3
		}
		order[c] = o
		values[o] = true
	}
	var vs []int
	for v := range values {
		vs = append(vs, v)
	}
	slices.Sort(vs)
	for c, o := range order {
		g.ranks[c] = slices.Index(vs, o)
	}
	g.nrank = len(vs)
	if kindMark+g.nrank > kindRecord {
		panic("too many ranks")
	}
}

// custom holds what Unicode's data does not say.
var custom = map[rune][]rune{
	'æ': []rune("ae"), 'œ': []rune("oe"), 'ı': []rune("i"), 'ȷ': []rune("j"),
	'þ': []rune("th"), 'ð': []rune("d"),

	// Arabic letters that are typed for one another. ی and ک are the keys of
	// Persian and Urdu for ي and ك, ہ and ۃ those of Urdu for ه and ة.
	0x0671: {0x0627}, 0x0672: {0x0627}, 0x0673: {0x0627}, // ٱ ٲ ٳ
	0x0649: {0x064A}, 0x06CC: {0x064A}, // ى ی
	0x06A9: {0x0643},                                     // ک
	0x0629: {0x0647}, 0x06C1: {0x0647}, 0x06C3: {0x0647}, // ة ہ ۃ

	0x0901: {0x0902}, // ँ is written ं

	// The letters of Malayalam without a vowel. Before Unicode 5.1 they were
	// typed as the letter, a virama and a ZWJ, and both are common (chapter
	// 12.9 of the standard). The ZWJ goes, so ൻ is then written as the letter
	// and a virama alone, which is also how a word ends in a short u: the
	// dative അവന് (to him) becomes one word with അവൻ (he), as every noun in ൻ
	// does. That only finds more. The last four are in old texts alone. ൎ is
	// what ർ was before 1970.
	0x0D7A: {0x0D23, 0x0D4D}, 0x0D7B: {0x0D28, 0x0D4D}, 0x0D7C: {0x0D30, 0x0D4D}, // ൺ ൻ ർ
	0x0D7D: {0x0D32, 0x0D4D}, 0x0D7E: {0x0D33, 0x0D4D}, 0x0D7F: {0x0D15, 0x0D4D}, // ൽ ൾ ൿ
	0x0D54: {0x0D2E, 0x0D4D}, 0x0D55: {0x0D2F, 0x0D4D}, 0x0D56: {0x0D34, 0x0D4D}, 0x0D4E: {0x0D30, 0x0D4D},

	0x30F5: {0x30AB}, 0x30F6: {0x30B1}, // ヵ ヶ of 三ヶ月 and 霞ヶ関, no small kana by sound

	// What stands for an apostrophe cuts as an apostrophe does: Ukrainian
	// м'ята, Hawaiian Hawaiʻi.
	0x02BB: {sep}, 0x02BC: {sep}, 0x02BD: {sep}, 0x02EE: {sep}, 0xA78B: {sep}, 0xA78C: {sep},

	// Whole sentences in one letter, glued to the name before them.
	0xFDFA: {sep}, 0xFDFB: {sep},
}

// latinWith returns the letter of a to z that c is with a stroke, a hook or
// a tail Unicode does not take apart: đ, ł, ø, ħ, ɓ. Its name says so.
func (g *rules) latinWith(c rune) (rune, bool) {
	rest, ok := strings.CutPrefix(g.name[c], "LATIN SMALL LETTER ")
	if !ok || len(rest) < 2 || !strings.HasPrefix(rest[1:], " WITH ") {
		return 0, false
	}
	return rune(rest[0]) - 'A' + 'a', true
}

// expands reports whether c is written for what it decomposes to.
func (g *rules) expands(c rune) bool {
	if g.tag[c] == "" || in(c, 0x3131, 0x318E) { // ㅋㅋ stays as typed
		return false
	}
	switch g.gc[c][0] {
	case 'L', 'N':
		return true
	}
	return g.expandedSymbol(c)
}

// expandedSymbol names the symbols people write instead of letters. The rest,
// such as ™ and №, separate as other symbols do.
func (g *rules) expandedSymbol(c rune) bool {
	return g.gc[c] == "So" && in(c, 0x2460, 0x24FF, 0x2E80, 0x2FDF, 0x3190, 0x319F, 0x3200, 0x33FF) ||
		c == 0x2103 || c == 0x2109 // ℃ ℉
}

// spell gives the letters and marks c is written with, folded one by one.
func (g *rules) spell(c rune) []rune {
	all := func(rs []rune) (out []rune) {
		for _, r := range rs {
			out = append(out, g.spell(r)...)
		}
		return out
	}
	if c == sep {
		return []rune{sep}
	}
	if v, ok := custom[c]; ok {
		return all(v)
	}
	if in(c, 0xAC00, 0xD7A3) {
		return []rune{c}
	}
	if v := g.nfd(c); len(v) > 1 || v[0] != c {
		return all(v)
	}
	if g.isMark(c) {
		return []rune{c}
	}
	if v, ok := g.radical[c]; ok && in(c, 0x2E80, 0x2FDF) {
		return all([]rune{v})
	}
	if v, ok := g.fold[c]; ok {
		return all(v)
	}
	if n := g.gc[c]; n == "Nd" || n == "No" && g.tag[c] == "" && in(c, 0x2460, 0x24FF, 0x2776, 0x2793, 0x1F10B, 0x1F10C) {
		return []rune(g.num[c]) // ٣, ❸
	}
	if g.expands(c) {
		return all(g.decomp[c])
	}
	if v, ok := g.latinWith(c); ok {
		return []rune{v}
	}
	if g.script[c] == "Common" && g.gc[c] == "Lm" && in(c, 0x02B0, 0x02FF) {
		return nil // ʹ ʿ ˈ of transcriptions, ˊ ˇ of Bopomofo
	}
	if g.gc[c] == "Lm" && (g.script[c] == "Arabic" || c == 0x0640) || c == 0x07FA || c == 0x180A {
		return nil // stretches the word, or a small letter of the Quran
	}
	if v, ok := g.han[c]; ok {
		return []rune{v}
	}
	if g.isShort(c) || g.letter(c) || g.gc[c] == "No" || g.gc[c] == "Co" {
		return []rune{c}
	}
	return []rune{sep}
}

// folded gives what c is in the index: letters, marks that stay and sep. closed
// means that a mark after c makes no other letter of it.
func (g *rules) folded(c rune) (out []rune, closed bool) {
	seq := g.spell(c)
	if len(seq) == 1 && g.isMark(seq[0]) && g.plain(seq[0]) == kindCompose {
		return seq, false // the halfwidth ﾞ and ﾟ
	}
	blank := true
	for _, r := range seq {
		blank = blank && (r == sep || g.isMark(r) && g.dropped(r))
	}
	if blank { // ◌ٌ alone, which Unicode writes with a space, goes with the marks
		if slices.Contains(seq, sep) && !(g.letter(c) && len(seq) > 1) {
			return []rune{sep}, false
		}
		return nil, false
	}
	if t := g.tag[c]; t == "<fraction>" {
		seq = append([]rune{sep}, seq...) // 2½ is 2 1/2, not 21/2
	} else if g.enclosedNumber(c, seq) {
		seq = append(append([]rune{sep}, seq...), sep) // ①Install is a bullet and a word
	}
	base := -1
	for _, r := range seq {
		switch {
		case r == sep:
			if len(out) == 0 || out[len(out)-1] != sep {
				out = append(out, sep)
			}
			base = -1
		case g.isMark(r) && g.dropped(r):
			if base >= 0 && !closed {
				if to, ok := g.pairs[uint32(out[base])<<16|uint32(r)]; ok {
					out[base], closed = to, true
				}
			}
		case in(r, 0x1161, 0x1175) && len(out) > 0 && in(out[len(out)-1], 0x1100, 0x1112):
			l := out[len(out)-1] - 0x1100
			out[len(out)-1] = 0xAC00 + l*588 + (r-0x1161)*28
		case in(r, 0x11A8, 0x11C2) && len(out) > 0 && in(out[len(out)-1], 0xAC00, 0xD7A3):
			out[len(out)-1] += r - 0x11A7
		default:
			out = append(out, r)
			if !g.isMark(r) {
				base, closed = len(out)-1, false
			}
		}
	}
	if !in(c, 0x1100, 0x11FF) {
		for i, r := range out {
			if in(r, 0x1100, 0x1112) { // ㉠ is the letter ㄱ, not a part of a syllable
				for j := rune(0x3131); j <= 0x314E; j++ {
					if g.decomp[j][0] == r {
						out[i] = j
					}
				}
			}
		}
	}
	return out, closed && base >= 0 && g.bases[out[base]]
}

func (g *rules) enclosedNumber(c rune, seq []rune) bool {
	if g.tag[c] != "<circle>" && !in(c, 0x2460, 0x24FF, 0x2776, 0x2793, 0x1F10B, 0x1F10C) {
		return false
	}
	for _, r := range seq {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// plain is the kind of a character that is in the index as it is.
func (g *rules) plain(c rune) int {
	switch {
	case g.isMark(c) && g.dropped(c):
		for key := range g.pairs {
			if rune(key&0xFFFF) == c {
				return kindCompose
			}
		}
		return kindDrop
	case g.isMark(c):
		return kindMark + g.ranks[c]
	case in(c, 0x1161, 0x11FF, 0xD7B0, 0xD7C6, 0xD7CB, 0xD7FB):
		return kindJamo
	case g.isShort(c):
		return kindShort
	case g.letter(c), strings.HasPrefix(g.gc[c], "N"), g.gc[c] == "Co":
		return kindWord
	}
	return kindSep
}

// The headers of the records of characters that fold to something else. One
// piece: bit 6 for a letter written without spaces, bit 5 for closed, the
// length. Several: bit 7 and how many, then for each its kind and its length.
const (
	pieceSep = iota
	pieceWord
	pieceShort
	pieceMark // its kind is that of the character it is
)

func (g *rules) record(c rune, seq []rune, closed bool) []byte {
	type piece struct {
		kind int
		text string
	}
	var ps []piece
	for _, r := range seq {
		if r == sep {
			ps = append(ps, piece{pieceSep, ""})
			continue
		}
		k, s := 0, string(r)
		switch p := g.plain(r); p {
		case kindWord:
			k = pieceWord
		case kindShort:
			k = pieceShort
		case kindSep, kindJamo:
			panic(fmt.Sprintf("%X folds to %X", c, r))
		default:
			k = pieceMark
		}
		if f, _ := g.folded(r); k != pieceMark && !slices.Equal(f, []rune{r}) {
			panic(fmt.Sprintf("%X folds to %X, which folds to %X", c, r, f))
		}
		if n := len(ps); k == pieceWord && n > 0 && ps[n-1].kind == k && len(ps[n-1].text)+len(s) < 32 {
			ps[n-1].text += s
			continue
		}
		ps = append(ps, piece{k, s})
	}
	if len(ps) == 1 && (ps[0].kind == pieceWord || ps[0].kind == pieceShort) {
		h := len(ps[0].text)
		if ps[0].kind == pieceShort {
			h |= 1 << 6
		}
		if closed {
			h |= 1 << 5
		}
		return append([]byte{byte(h)}, ps[0].text...)
	}
	if closed || len(ps) > 31 {
		panic(fmt.Sprintf("%X: no record for this", c))
	}
	b := []byte{0x80 | byte(len(ps))}
	for _, p := range ps {
		b = append(b, byte(p.kind<<5|len(p.text)))
		b = append(b, p.text...)
	}
	return b
}

func (g *rules) tables() ([]byte, error) {
	const (
		end        = 0x40000 // what is above has no table, see kindAbove
		upperShift = 10
	)
	var values [end]uint16
	var recs []byte
	at := map[string]int{}
	for c := range rune(maxRune + 1) {
		k := 0
		switch {
		case g.ignorable[c], g.gc[c] == "Cf" && g.script[c] == "Egyptian_Hieroglyphs":
			k = kindDrop
		case g.gc[c] == "" || strings.HasPrefix(g.gc[c], "C") && g.gc[c] != "Co":
			if g.isShort(c) {
				k = kindShort
			}
		default:
			seq, closed := g.folded(c)
			if g.isMark(c) {
				seq, closed = g.spell(c), false // the word it is in decides
			}
			switch {
			case len(seq) == 0:
				k = kindDrop
			case len(seq) == 1 && seq[0] == sep:
				k = kindSep
			case len(seq) == 1 && seq[0] == c:
				k = g.plain(c)
			default:
				r := string(g.record(c, seq, closed))
				o, ok := at[r]
				if !ok {
					o = len(recs)
					at[r] = o
					recs = append(recs, r...)
				}
				k = kindRecord + o
			}
		}
		if k > 0xFFFF {
			return nil, fmt.Errorf("the records take %d bytes, too many for the table", len(recs))
		}
		if c < end {
			values[c] = uint16(k)
		} else if want := kindAbove(c); k != want {
			return nil, fmt.Errorf("%X is kind %d, kindAbove says %d", c, k, want)
		}
	}

	// Two steps to the kind of a character below U+10000, three above, where
	// most of the index would say the same.
	shift, size := 0, 1<<30
	var blocks, index, upperIndex, upper []uint16
	for s := 4; s <= 8; s++ {
		bs, ix := split(values[:], s)
		bmp := 0x10000 >> s
		low, up := split(ix[bmp:], upperShift-s)
		if n := 2 * (len(bs) + bmp + len(low) + len(up)); n < size {
			shift, size, blocks, index, upperIndex, upper = s, n, bs, ix[:bmp], low, up
		}
	}

	var b bytes.Buffer
	b.WriteString(`// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Code generated by internal/multilingual/gen. DO NOT EDIT.
//
// Derived from the Unicode Character Database ` + unicodeVersion + `, copyright 1991-2026
// Unicode, Inc. (LICENSE-UNICODE), and from TSCharacters.txt and
// JPShinjitaiCharacters.txt of OpenCC at commit ` + openCC[:12] + ` (Apache-2.0,
// LICENSE-OPENCC), changed: the characters that are written for one another are
// made one, see hanClasses.

package multilingual

// The kinds of characters. A value from kindRecord on is the offset of a
// record, what the character folds to.
const (
`)
	for _, k := range []struct {
		name string
		v    int
	}{
		{"kindSep", kindSep}, {"kindWord", kindWord}, {"kindShort", kindShort}, {"kindDrop", kindDrop},
		{"kindCompose", kindCompose}, {"kindJamo", kindJamo}, {"kindMark", kindMark}, {"kindRecord", kindRecord},
	} {
		fmt.Fprintf(&b, "\t%s = %d\n", k.name, k.v)
	}
	fmt.Fprintf(&b, ")\n\nconst (\n\tblockShift = %d\n\tupperShift = %d\n\ttableEnd = %#x\n)\n", shift, upperShift, end)
	fmt.Fprintf(&b, "\nvar index = [%d]uint16{", len(index))
	list(&b, index)
	fmt.Fprintf(&b, "}\n\nvar upper = [%d]uint16{", len(upper))
	list(&b, upper)
	fmt.Fprintf(&b, "}\n\nvar upperIndex = [%d]uint16{", len(upperIndex))
	list(&b, upperIndex)
	fmt.Fprintf(&b, "}\n\nvar kinds = [%d]uint16{", len(blocks))
	list(&b, blocks)
	fmt.Fprintf(&b, "}\n\n// pairs are the marks that make another letter of the one before them, by\n// letter<<16 | mark.\nvar pairs = [%d]struct {\n\tkey uint32\n\tto uint16\n}{\n", len(g.pairs))
	for _, key := range sorted(g.pairs) {
		fmt.Fprintf(&b, "\t{%#x, %#x},\n", key, g.pairs[key])
	}
	b.WriteString("}\n\nconst records = \"\" +\n")
	for i := 0; i < len(recs); i += 32 {
		b.WriteString("\t\"")
		for _, c := range recs[i:min(i+32, len(recs))] {
			fmt.Fprintf(&b, "\\x%02x", c)
		}
		b.WriteString("\"")
		if i+32 < len(recs) {
			b.WriteString(" +")
		}
		b.WriteByte('\n')
	}
	fmt.Printf("index %d, kinds %d, records %d, pairs %d bytes, %d in all\n", size-len(blocks)*2, len(blocks)*2, len(recs), len(g.pairs)*8,
		size+len(recs)+len(g.pairs)*8)
	return b.Bytes(), nil
}

// split cuts values into blocks and keeps each block once.
func split(values []uint16, shift int) (blocks, index []uint16) {
	size := 1 << shift
	at := map[string]int{}
	for i := 0; i < len(values); i += size {
		block := values[i : i+size]
		key := fmt.Sprint(block)
		o, ok := at[key]
		if !ok {
			o = len(blocks) >> shift
			at[key] = o
			blocks = append(blocks, block...)
		}
		index = append(index, uint16(o))
	}
	return blocks, index
}

func list(b *bytes.Buffer, vs []uint16) {
	for i, v := range vs {
		if i%24 == 0 {
			b.WriteString("\n\t")
		}
		fmt.Fprintf(b, "%d, ", v)
	}
	b.WriteByte('\n')
}

// kindAbove is what the tokenizer does without a table from U+40000 on, as
// kindOf of the package has it.
func kindAbove(c rune) int {
	switch {
	case in(c, 0xE0000, 0xE0FFF):
		return kindDrop
	case in(c, 0xF0000, 0xFFFFD, 0x100000, 0x10FFFD):
		return kindWord
	}
	return kindSep
}
