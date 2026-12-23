// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package multilingual

import (
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"
)

// This file cuts text a second way: slow, on whole texts taken apart by a
// normalization of its own (testdata/canon.txt), sharing only the table of what
// one character folds to. The tests hold the tokenizer to it.

type token struct {
	text       string
	start, end int
	n          int // Chars
	first      string
}

func (w token) String() string { return fmt.Sprintf("%+q@%d-%d,%d", w.text, w.start, w.end, w.n) }

type canonTables struct {
	ccc    map[rune]int
	decomp map[rune][]rune
	comp   map[[2]rune]rune
}

var canon = func() (c canonTables) {
	b, err := os.ReadFile("testdata/canon.txt")
	if err != nil {
		panic(err)
	}
	c = canonTables{map[rune]int{}, map[rune][]rune{}, map[[2]rune]rune{}}
	for line := range strings.Lines(string(b)) {
		if line[0] == '#' {
			continue
		}
		f := strings.Fields(line)
		r := hex(f[0])
		c.ccc[r], _ = strconv.Atoi(f[1])
		for _, d := range f[2:] {
			c.decomp[r] = append(c.decomp[r], hex(d))
		}
		if d := c.decomp[r]; len(d) == 2 {
			c.comp[[2]rune{d[0], d[1]}] = r
		}
	}
	return c
}()

func hex(s string) rune {
	v, err := strconv.ParseUint(s, 16, 32)
	if err != nil {
		panic(err)
	}
	return rune(v)
}

// apart is the canonical decomposition of r, not reordered.
func apart(r rune) []rune {
	if s := r - 0xAC00; s >= 0 && s < 11172 {
		out := []rune{0x1100 + s/588, 0x1161 + s%588/28}
		if s%28 != 0 {
			out = append(out, 0x11A7+s%28)
		}
		return out
	}
	d := canon.decomp[r]
	if d == nil {
		return []rune{r}
	}
	var out []rune
	for _, c := range d {
		out = append(out, apart(c)...)
	}
	return out
}

func nfd(s string) string {
	var out []rune
	for _, r := range s {
		out = append(out, apart(r)...)
	}
	reorder(out)
	return string(out)
}

func reorder(rs []rune) {
	for i := 0; i < len(rs); {
		j := i
		for j < len(rs) && canon.ccc[rs[j]] != 0 {
			j++
		}
		slices.SortStableFunc(rs[i:j], func(a, b rune) int { return canon.ccc[a] - canon.ccc[b] })
		i = j + 1
	}
}

// recompose puts pairs back together, wherever Unicode has one character for
// them. It is not NFC (it makes characters NFC never does), but it is as equal.
func recompose(s string) string {
	var out []rune
	last := -1 // the last starter
	for _, r := range s {
		if n := len(out); last >= 0 {
			// Only next to its letter, which keeps the text equal.
			if c := canon.comp[[2]rune{out[last], r}]; c != 0 && last == n-1 {
				out[last] = c
				continue
			}
			if c := syllable(out[last], r); c != 0 && last == n-1 {
				out[last] = c
				continue
			}
		}
		out = append(out, r)
		if canon.ccc[r] == 0 {
			last = len(out) - 1
		}
	}
	return string(out)
}

type refPiece struct {
	kind   uint16
	text   string
	closed bool
}

// refPieces reads the table for one character.
func refPieces(r rune) []refPiece {
	k := kindOf(r)
	if k < kindRecord {
		return []refPiece{{k, string(r), false}}
	}
	rec := records[k-kindRecord:]
	if rec[0] < 0x80 {
		return []refPiece{{kindWord + uint16(rec[0]>>6), rec[1 : 1+rec[0]&31], rec[0]&32 != 0}}
	}
	var out []refPiece
	n := rec[0] & 31
	rec = rec[1:]
	for range n {
		p := refPiece{kind: uint16(rec[0] >> 5), text: rec[1 : 1+rec[0]&31]}
		if p.kind == 3 {
			m, _ := utf8.DecodeRuneInString(p.text)
			p.kind = kindOf(m)
		}
		out = append(out, p)
		rec = rec[1+rec[0]&31:]
	}
	return out
}

type refChar struct {
	kind       uint16 // kindSep, kindWord, kindShort
	base       string
	marks      []rune
	closed     bool
	start, end int
}

func (c *refChar) String() string {
	// Sort each stretch between marks of rank 0, then take the first of all.
	for i := 0; i < len(c.marks); {
		j := i
		for j < len(c.marks) && rankOf(c.marks[j]) != 0 {
			j++
		}
		slices.SortStableFunc(c.marks[i:j], func(a, b rune) int { return int(rankOf(a)) - int(rankOf(b)) })
		i = j + 1
	}
	c.marks = slices.CompactFunc(c.marks, func(a, b rune) bool { return a == 0x0D4D && b == a })
	return c.base + string(c.marks[:min(len(c.marks), maxMarks)])
}

func refChars(text string) []refChar {
	var out []refChar
	i := 0
	for i < len(text) {
		r, n := utf8.DecodeRuneInString(text[i:])
		for _, d := range apart(r) {
			for _, p := range refPieces(d) {
				var last *refChar
				if len(out) > 0 && out[len(out)-1].kind != kindSep {
					last = &out[len(out)-1]
				}
				m, _ := utf8.DecodeRuneInString(p.text)
				switch {
				case p.kind <= kindShort:
					out = append(out, refChar{p.kind, p.text, nil, p.closed, i, i + n})
					continue
				case p.kind == kindJamo && last != nil && hangul([]rune(last.base)[0]):
					if s := syllable([]rune(last.base)[0], m); s != 0 && len(last.marks) == 0 {
						last.base = string(s)
					} else {
						last.marks = append(last.marks, m)
					}
				case p.kind == kindJamo:
					out = append(out, refChar{kindShort, p.text, nil, false, i, i + n})
					continue
				case last == nil:
					continue
				case p.kind == kindCompose && !last.closed:
					b, w := utf8.DecodeLastRuneInString(last.base)
					if c := canon.comp[[2]rune{b, m}]; c != 0 {
						last.base = last.base[:len(last.base)-w] + string(AppendFold(nil, c))
						last.closed = true
					}
				case p.kind >= kindMark:
					last.marks = append(last.marks, m)
				}
				last.end = i + n
			}
		}
		i += n
	}
	return out
}

var nasals = map[string]string{"ङ्": "कखगघ", "ञ्": "चछजझ", "ण्": "टठडढ", "न्": "तथदध", "म्": "पफबभ"}

// refWord writes a nasal without a vowel as ं before a stop of its group.
func refWord(run []refChar) []refChar {
	var out []refChar
	for _, c := range run {
		if n := len(out); n > 1 && nasals[out[n-1].String()] != "" && strings.Contains(nasals[out[n-1].String()], c.base) {
			out = out[:n-1]
			out[n-2].marks = append(out[n-2].marks, 0x0902)
		}
		out = append(out, c)
	}
	return out
}

func reference(text string, query bool) []token {
	chars := refChars(text)
	var out []token
	for i := 0; i < len(chars); {
		if chars[i].kind == kindSep {
			i++
			continue
		}
		j := i
		for j < len(chars) && chars[j].kind == chars[i].kind {
			j++
		}
		run := chars[i:j]
		if run[0].kind == kindWord {
			var w strings.Builder
			over := false
			for _, c := range refWord(run) {
				if s := c.String(); !over && w.Len()+len(s) <= maxToken {
					w.WriteString(s)
				} else {
					over = true
				}
			}
			out = append(out, token{w.String(), run[0].start, run[len(run)-1].end, 0, ""})
		} else {
			for k := range run[1:] {
				a, b := run[k].String(), run[k+1].String()
				out = append(out, token{a + b, run[k].start, run[k+1].end, 2, a})
			}
			rest := slices.ContainsFunc(chars[j:], func(c refChar) bool { return c.kind != kindSep })
			if !query || len(run) == 1 || rest {
				c := run[len(run)-1]
				out = append(out, token{c.String(), c.start, c.end, 1, c.String()})
			}
		}
		i = j
	}
	return out
}

func cut(text string, query bool) []token {
	var t Tokenizer
	return cutWith(&t, text, query)
}

func cutWith(t *Tokenizer, text string, query bool) []token {
	var out []token
	t.Reset([]byte(text), query)
	for t.Next() {
		w, start, end := t.Token()
		n, first := t.Chars()
		out = append(out, token{string(w), start, end, n, string(first)})
	}
	return out
}

func words(ts []token) []string {
	out := []string{}
	for _, t := range ts {
		out = append(out, t.text)
	}
	return out
}

func checkReference(t *testing.T, text string) {
	t.Helper()
	for _, query := range []bool{false, true} {
		got, want := cut(text, query), reference(text, query)
		if !slices.Equal(got, want) {
			t.Fatalf("%.300q %+[1]q query=%v:\n got %.900v\nwant %.900v", text, query, got, want)
		}
	}
}
