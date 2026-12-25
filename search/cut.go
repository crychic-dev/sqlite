// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package search

import (
	"slices"
	"strings"

	"github.com/liustack/sqlite/internal/multilingual"
	"github.com/liustack/sqlite/internal/stem"
)

// maxTerms is how many words of what was typed count. FTS5 takes memory for
// each word of a phrase: a text of 10,000 characters, pasted, would take
// 368 MB.
const maxTerms = 64

// A term is a word of what was typed.
type term struct {
	token string // as the index has it
	// chars says the word is of a script without spaces, where a word is
	// two characters. first is the first of them.
	chars bool
	first string
	// prefix says to look for the words that start with it: a character
	// alone. The index has one alone only at the end of a run, and in a
	// pair anywhere else.
	prefix bool
	// parts are those of a word written in camelCase, for a table that cuts
	// them: token is then the whole word in lower case, and a row has the
	// word when it has the parts side by side or the whole word.
	parts []string
}

// expr asks for the term.
func (t term) expr(q quoter) string {
	if len(t.parts) == 0 {
		return q(t.token, t.prefix)
	}
	return "(" + q(strings.Join(t.parts, " "), false) + " OR " + q(t.token, false) + ")"
}

// A piece is what stands between spaces and punctuation in what was typed.
type piece struct {
	text   string
	prefix bool // of its last word
	// word is set when the piece is one word in camelCase: as typed, its
	// parts side by side or the whole word.
	word *term
}

// cutText is what was typed, whole and cut into pieces and words. No word is
// twice in terms.
type cutText struct {
	whole  piece
	pieces []piece
	terms  []term
	// camelCase says words written in camelCase are cut into their parts.
	camelCase bool
}

func cut(text string, camelCase bool) cutText {
	c := cutText{camelCase: camelCase}
	left := maxTerms
	b := []byte(text)
	from, to := -1, 0 // the piece so far
	first, last := -1, 0
	add := func() {
		used := 0
		if left, used = c.piece(b[from:to], left); used > 0 {
			if first < 0 {
				first = from
			}
			last = from + used
			c.whole = piece{text: text[first:last], prefix: c.pieces[len(c.pieces)-1].prefix}
		}
		from = -1
	}
	var t multilingual.Tokenizer
	for t.Reset(b, false); left > 0 && t.Next(); {
		_, start, end := t.Token()
		if from >= 0 && start > to {
			add()
		}
		if from < 0 {
			from = start
		}
		to = max(to, end)
	}
	if from >= 0 && left > 0 {
		add()
	}
	return c
}

// piece adds the piece b, of which the first left words count. It gives how
// many more do, and how many bytes the words taken are.
func (c *cutText) piece(b []byte, left int) (more, used int) {
	var p piece
	pair := false // the word before is a pair of the same run
	var t multilingual.Tokenizer
	if c.camelCase {
		t.Split = multilingual.SplitQuery
	}
	var group *term // the word in camelCase whose parts are read
	words := 0      // how many words and words in camelCase the piece has
	for t.Reset(b, true); left > 0 && t.Next(); {
		token, _, end := t.Token()
		n, first := t.Chars()
		if i, of := t.Part(); of > 0 {
			// The parts of a word count as the words they are in the
			// index, and the word is one term.
			if i == 1 {
				if left < of {
					// No word after it takes its place.
					left = 0
					break
				}
				whole, _, _ := t.Whole()
				group = &term{token: string(whole)}
			}
			group.parts = append(group.parts, string(token))
			left--
			used = max(used, end)
			pair = false
			if i == of {
				words++
				if p.prefix = false; !c.has(*group) {
					c.terms = append(c.terms, *group)
				}
			}
			continue
		}
		used = max(used, end)
		if n == 1 && pair {
			// The end of a run that goes on with a word, 北 of 台北101:
			// the pair before it has it.
			pair = false
			continue
		}
		pair = n == 2
		left--
		words++
		tm := term{token: string(token), chars: n > 0, first: string(first), prefix: n == 1}
		p.prefix = tm.prefix
		if !c.has(tm) {
			c.terms = append(c.terms, tm)
		}
	}
	if used > 0 {
		if words == 1 && group != nil && len(group.parts) > 0 {
			p.word = group
		}
		p.text = string(b[:used])
		c.pieces = append(c.pieces, p)
	}
	return left, used
}

func (c *cutText) has(t term) bool {
	for _, h := range c.terms {
		if h.token == t.token && h.prefix == t.prefix && slices.Equal(h.parts, t.parts) {
			return true
		}
	}
	return false
}

// phrase asks for the whole text as it was typed: the same words in the same
// order, with nothing but spaces and punctuation between.
func (c *cutText) phrase(q quoter) string {
	if len(c.pieces) == 1 {
		return c.pieces[0].expr(q)
	}
	typed := q(c.whole.text, c.whole.prefix)
	// With the words in camelCase whole too: a row may write iPhone as
	// iphone. A row with one of them each way is not asked for.
	words, whole := make([]string, len(c.pieces)), false
	for i, p := range c.pieces {
		words[i] = p.text
		if p.word != nil {
			words[i], whole = p.word.token, true
		}
	}
	if !whole {
		return typed
	}
	return "(" + typed + " OR " + q(strings.Join(words, " "), c.whole.prefix) + ")"
}

// expr asks for the piece as it was typed.
func (p piece) expr(q quoter) string {
	if p.word != nil {
		return p.word.expr(q)
	}
	return q(p.text, p.prefix)
}

// each asks for each piece as it was typed.
func (c *cutText) each(q quoter) string {
	s := make([]string, len(c.pieces))
	for i, p := range c.pieces {
		s[i] = p.expr(q)
	}
	return strings.Join(s, " AND ")
}

// all asks for every word.
func (c *cutText) all(q quoter) string {
	s := make([]string, len(c.terms))
	for i, t := range c.terms {
		// Not what was typed: one character can be several words (½), and
		// each would be cut into all of them again.
		s[i] = t.expr(q)
	}
	return strings.Join(s, " AND ")
}

// A quoter makes text a string of the query language of FTS5: quote, or for
// a table with the argument stem, stems.
type quoter func(text string, prefix bool) string

// stems is the quoter that asks for the words of English letters and digits
// by their stem.
func stems(camelCase bool) quoter {
	return func(text string, prefix bool) string { return quote(stemText(text, camelCase), prefix) }
}

// stemText gives text with each word of English letters and digits, as the
// tokenizer cuts it in a query, written as the stem a table with the
// argument stem asks for: the marker and its stem (package stem). Only a
// span of the text that gives one word is written again: one character can
// give several (½ gives 1 and 2, ㋀ gives 1 and 月), and those stay as typed.
func stemText(text string, camelCase bool) string {
	type span struct {
		start, end int
		token      []byte
	}
	var spans []span
	var t multilingual.Tokenizer
	if camelCase {
		t.Split = multilingual.SplitQuery
	}
	for t.Reset([]byte(text), true); t.Next(); {
		if t.Colocated() {
			continue
		}
		token, start, end := t.Token()
		if n := len(spans); n > 0 && start < spans[n-1].end {
			// Of the same span as the word before: neither is written again.
			spans[n-1].token = nil
			continue
		}
		spans = append(spans, span{start, end, append([]byte(nil), token...)})
	}
	var b strings.Builder
	at := 0
	for _, s := range spans {
		if !stem.Plain(s.token) {
			continue
		}
		st, ok := stem.Stems(s.token)
		if !ok {
			st = string(s.token)
		}
		b.WriteString(text[at:s.start])
		b.WriteByte(stem.Marker)
		b.WriteString(st)
		at = s.end
	}
	if at == 0 {
		return text
	}
	b.WriteString(text[at:])
	return b.String()
}

// quote makes text a string of the query language of FTS5.
func quote(text string, prefix bool) string {
	// A NUL would end the query. It is no part of a word.
	s := `"` + strings.NewReplacer(`"`, `""`, "\x00", ` `).Replace(text) + `"`
	if prefix {
		s += "*"
	}
	return s
}
