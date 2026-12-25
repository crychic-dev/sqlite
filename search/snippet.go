// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package search

import (
	"math/bits"
	"unicode"
	"unicode/utf8"

	"github.com/liustack/sqlite/internal/multilingual"
)

// Part is a stretch of a snippet.
type Part struct {
	Text string
	// Hit says the text was looked for.
	Hit bool
}

// Snippet gives the stretch of text that fits query best, of about size
// characters, in parts: what was looked for, and what stands between. The
// parts are the text as it is stored, never HTML: a page escapes each and
// puts its own mark around the hits.
//
//	{{range .Parts}}{{if .Hit}}<mark>{{.Text}}</mark>{{else}}{{.Text}}{{end}}{{end}}
//
// A part "…" stands where text is left out before or after. A text with
// nothing of query gives its beginning, and a size of 0 the whole text.
//
// tokenize is the tokenizer of the table the text is of, as for Expr. For
// chinese1 the hits are the words of query wherever their characters stand
// side by side, and the words of the dictionary inside them.
func Snippet(tokenize, text, query string, size int) ([]Part, error) {
	t, err := named(tokenize)
	if err != nil {
		return nil, err
	}
	marks := t.marks(text, query)
	from, to := 0, len(text)
	if size > 0 {
		from, to = window(text, marks, size)
	}
	var parts []Part
	add := func(s string, hit bool) {
		if s != "" {
			parts = append(parts, Part{s, hit})
		}
	}
	if from > 0 {
		add("…", false)
	}
	at := from
	for _, m := range marks {
		start, end := max(m.start, at), min(m.end, to)
		if start < end {
			add(text[at:start], false)
			add(text[start:end], true)
			at = end
		}
	}
	add(text[at:to], false)
	if to < len(text) {
		add("…", false)
	}
	return parts, nil
}

// A mark is a stretch of the text with words looked for.
type mark struct {
	start, end int
	terms      uint64 // which: a bit for each of cutText.terms (maxTerms)
}

// findMarks gives the stretches of text with a word of c, in order. Those that
// touch are one.
func findMarks(text string, c cutText, camelCase bool, key func(string) string) []mark {
	if len(c.terms) == 0 {
		return nil
	}
	words, alone := map[string]int{}, map[string]int{}
	// A word in camelCase is found as its whole word, and as its parts side
	// by side: the first of them, and the term of the others.
	parts := map[string][]int{}
	for i, t := range c.terms {
		if len(t.parts) > 0 {
			words[key(t.token)] = i
			parts[key(t.parts[0])] = append(parts[key(t.parts[0])], i)
			continue
		}
		if t.prefix {
			alone[key(t.token)] = i
		} else {
			words[key(t.token)] = i
		}
	}
	var marks []mark
	add := func(start, end, term int) {
		// A word in camelCase is marked once its last part is read, and
		// may start before the marks of its parts: it takes them in.
		m := mark{start, end, 1 << term}
		for n := len(marks); n > 0 && m.start <= marks[n-1].end; n = len(marks) {
			last := marks[n-1]
			m = mark{min(m.start, last.start), max(m.end, last.end), m.terms | last.terms}
			marks = marks[:n-1]
		}
		marks = append(marks, m)
	}
	// A character looked for alone is the first of a pair, and ends where
	// the next word starts: it is marked once that is known.
	wait, waitStart, waitEnd := -1, 0, 0
	// The parts of the text not yet matched, as far as they go side by side.
	type open struct{ term, next, start int }
	var going []open
	var t multilingual.Tokenizer
	if camelCase {
		t.Split = multilingual.SplitIndex
	}
	for t.Reset([]byte(text), false); t.Next(); {
		token, start, end := t.Token()
		tok := key(string(token))
		if len(parts) > 0 && !t.Colocated() {
			kept := going[:0]
			for _, o := range going {
				switch tm := c.terms[o.term]; {
				case key(tm.parts[o.next]) != tok:
				case o.next+1 == len(tm.parts):
					add(o.start, end, o.term)
				default:
					kept = append(kept, open{o.term, o.next + 1, o.start})
				}
			}
			going = kept
			for _, i := range parts[tok] {
				going = append(going, open{i, 1, start})
			}
		}
		if wait >= 0 {
			if start > waitStart {
				waitEnd = min(waitEnd, start)
			}
			add(waitStart, waitEnd, wait)
			wait = -1
		}
		if i, ok := words[tok]; ok {
			add(start, end, i)
		}
		if n, first := t.Chars(); n > 0 {
			if i, ok := alone[key(string(first))]; ok {
				wait, waitStart, waitEnd = i, start, end
			}
		}
	}
	if wait >= 0 {
		add(waitStart, waitEnd, wait)
	}
	return marks
}

// window gives the stretch of at most size characters with the most of the
// words looked for, the first of equals.
func window(text string, marks []mark, size int) (from, to int) {
	if utf8.RuneCountInString(text) <= size {
		return 0, len(text)
	}
	if len(marks) > 0 {
		at := make([]int, len(marks)) // where each starts, in characters
		pos, count := 0, 0
		for i, m := range marks {
			count += utf8.RuneCountInString(text[pos:m.start])
			at[i], pos = count, m.start
		}
		best, bestWords, bestMarks := 0, 0, 0
		for i := range marks {
			var terms uint64
			j := i
			for ; j < len(marks) && at[j]-at[i] < size*3/4; j++ {
				terms |= marks[j].terms
			}
			if w := bits.OnesCount64(terms); w > bestWords || w == bestWords && j-i > bestMarks {
				best, bestWords, bestMarks = i, w, j-i
			}
		}
		from = back(text, marks[best].start, size/4)
	}
	to = from
	for n := 0; n < size && to < len(text); n++ {
		_, w := utf8.DecodeRuneInString(text[to:])
		to += w
	}
	if from > 0 && to == len(text) {
		// The text ends before the stretch is full: more of what is before.
		from = back(text, to, size)
	}
	// Neither end cuts a word between spaces, when there is a space near.
	if from > 0 {
		limit := to
		if i := max(from, firstMark(marks, from)); i < limit {
			limit = i
		}
		for i, r := range text[from:limit] {
			if unicode.IsSpace(r) {
				from += i + utf8.RuneLen(r)
				break
			}
		}
		for from < to {
			r, w := utf8.DecodeRuneInString(text[from:])
			if !joined(r) {
				break
			}
			from += w
		}
	}
	if to < len(text) {
		if next, _ := utf8.DecodeRuneInString(text[to:]); !unicode.IsSpace(next) {
			for i, n := to, 0; i > from && n < size/4; n++ {
				r, w := utf8.DecodeLastRuneInString(text[:i])
				i -= w
				if unicode.IsSpace(r) {
					to = i
					break
				}
			}
		}
	}
	// Nor does the end cut a letter from its marks.
	for to < len(text) {
		r, w := utf8.DecodeRuneInString(text[to:])
		if !joined(r) {
			break
		}
		to += w
	}
	return from, to
}

// back gives where the n characters before byte i of text start.
func back(text string, i, n int) int {
	for ; n > 0 && i > 0; n-- {
		_, w := utf8.DecodeLastRuneInString(text[:i])
		i -= w
	}
	return i
}

// firstMark is where the first of marks that ends after byte from starts.
func firstMark(marks []mark, from int) int {
	for _, m := range marks {
		if m.end > from {
			return m.start
		}
	}
	return int(^uint(0) >> 1)
}

// joined says r belongs to the letter before it: a mark, or the vowel am of
// Thai and Lao (U+0E33, U+0EB3), a letter to Unicode but a mark to the eye.
func joined(r rune) bool { return unicode.IsMark(r) || r == 0x0E33 || r == 0x0EB3 }
