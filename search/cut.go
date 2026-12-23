// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package search

import (
	"strings"

	"github.com/liustack/sqlite/internal/multilingual"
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
}

// A piece is what stands between spaces and punctuation in what was typed.
type piece struct {
	text   string
	prefix bool // of its last word
}

// cutText is what was typed, whole and cut into pieces and words. No word is
// twice in terms.
type cutText struct {
	whole  piece
	pieces []piece
	terms  []term
}

func cut(text string) cutText {
	var c cutText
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
			c.whole = piece{text[first:last], c.pieces[len(c.pieces)-1].prefix}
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
	for t.Reset(b, true); left > 0 && t.Next(); {
		token, _, end := t.Token()
		n, first := t.Chars()
		used = max(used, end)
		if n == 1 && pair {
			// The end of a run that goes on with a word, 北 of 台北101:
			// the pair before it has it.
			pair = false
			continue
		}
		pair = n == 2
		left--
		tm := term{token: string(token), chars: n > 0, first: string(first), prefix: n == 1}
		p.prefix = tm.prefix
		if !c.has(tm) {
			c.terms = append(c.terms, tm)
		}
	}
	if used > 0 {
		p.text = string(b[:used])
		c.pieces = append(c.pieces, p)
	}
	return left, used
}

func (c *cutText) has(t term) bool {
	for _, h := range c.terms {
		if h.token == t.token && h.prefix == t.prefix {
			return true
		}
	}
	return false
}

// phrase asks for the whole text as it was typed: the same words in the same
// order, with nothing but spaces and punctuation between.
func (c *cutText) phrase() string { return quote(c.whole.text, c.whole.prefix) }

// each asks for each piece as it was typed.
func (c *cutText) each() string {
	s := make([]string, len(c.pieces))
	for i, p := range c.pieces {
		s[i] = quote(p.text, p.prefix)
	}
	return strings.Join(s, " AND ")
}

// all asks for every word.
func (c *cutText) all() string { return c.join(" AND ") }

// some asks for any of the words.
func (c *cutText) some() string { return c.join(" OR ") }

func (c *cutText) join(op string) string {
	s := make([]string, len(c.terms))
	for i, t := range c.terms {
		// Not what was typed: one character can be several words (½), and
		// each would be cut into all of them again.
		s[i] = quote(t.token, t.prefix)
	}
	return strings.Join(s, op)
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
