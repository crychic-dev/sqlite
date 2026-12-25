// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package search

import (
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/liustack/sqlite/internal/chinese"
)

// A table of chinese1 has each character of its text at a place of its own,
// and the words the text was cut into at the place of their first character.
// So a string of a query is looked for in one of two ways:
//
//   - as a word: the string alone, when it is one word (chinese1 gives the
//     word for it). It finds the rows cut into that word.
//   - as it is: the characters side by side, whatever words the row was
//     cut into. 布什 as it is finds 宣布什么, and as a word it does not.
//
// What was typed is cut into items as a row is: a word, a run of letters
// and digits, or characters that are in no word.

// maxTyped is how many bytes of what was typed are read.
const maxTyped = 8192

// items cuts what was typed. Its first maxTerms characters and words count,
// a character being what the table has as one.
func items(d *chinese.Dict, text string, camelCase bool) []chinese.Item {
	if len(text) > maxTyped {
		end := maxTyped
		for end > 0 && !utf8.RuneStart(text[end]) {
			end--
		}
		text = text[:end]
	}
	if camelCase {
		return d.ItemsCamelCase(text, maxTerms)
	}
	return d.Items(text, maxTerms)
}

// asWord asks for an item as the index has it: a word as a word.
func asWord(it chinese.Item, q quoter) string {
	if len(it.Parts) > 0 {
		// A word in camelCase: its parts side by side, or the whole word.
		return "(" + q(strings.Join(it.Parts, " "), false) + " OR " + q(it.Text, false) + ")"
	}
	return q(it.Text, false)
}

// asItIs asks for the characters of an item side by side. Those of a word
// are strings of their own: in one string they would be the word again.
func asItIs(it chinese.Item, q quoter) string {
	if it.Kind != chinese.Word {
		return asWord(it, q)
	}
	var s []string
	for _, r := range it.Text {
		s = append(s, quote(string(r), false))
	}
	return strings.Join(s, " + ")
}

// wholes gives the text of the items with each word in camelCase as its
// whole, or "" when there is none.
func wholes(text string, its []chinese.Item) string {
	var b strings.Builder
	at, any := its[0].Start, false
	for _, it := range its {
		if len(it.Parts) > 0 {
			b.WriteString(text[at:it.Start])
			b.WriteString(it.Text)
			at, any = it.End, true
		}
	}
	if !any {
		return ""
	}
	b.WriteString(text[at:its[len(its)-1].End])
	return b.String()
}

// loosestFrom is from how many items a plan has a loosest expression. A
// shorter text often fills the page at a closer level, and the loosest
// would be asked for nothing. It is a variable for the tests.
var loosestFrom = 4

// chinesePlan is the plan of a table of chinese1. s is the quoter of its
// loosest form of a word: with stem, by the stems of English words, asked
// after the words as typed in each Match.
func chinesePlan(d *chinese.Dict, text string, camelCase bool, s quoter, stemmed bool) plan {
	its := items(d, text, camelCase)
	if len(its) == 0 {
		return plan{}
	}
	var words, each, eachStems, eachAsItIs, some []string
	add := func(list *[]string, s string) {
		if !slices.Contains(*list, s) {
			*list = append(*list, s)
		}
	}
	for _, it := range its {
		if it.Kind == chinese.Word {
			add(&words, asWord(it, quote))
		}
		add(&each, asWord(it, quote))
		add(&eachStems, asWord(it, s))
		add(&eachAsItIs, asItIs(it, s))
		add(&some, asWord(it, s))
	}
	for _, it := range its {
		for _, w := range it.Inside {
			add(&some, quote(w, false))
		}
	}
	// A word in more than a quarter of the rows, such as 是 or 在, has next
	// to no score, and FTS5 would score every row that has it: with them a
	// question takes five times as long in 500,000 rows, for 19 of 20 of
	// the same first rows.
	p := plan{all: strings.Join(eachStems, " AND "), words: eachStems, common: 4}
	if len(its) == 1 {
		p.levels = []level{{expr: asWord(its[0], quote), match: Phrase}, {expr: asWord(its[0], s), match: Phrase, stem: stemmed}}
	} else {
		// The text as it was typed, in one string: the punctuation in it
		// stands between the characters, as it does in a row.
		for i, q := range []quoter{quote, s} {
			typed := q(text[its[0].Start:its[len(its)-1].End], false)
			if whole := wholes(text, its); whole != "" {
				// A row may write iPhone as iphone.
				typed = "(" + typed + " OR " + q(whole, false) + ")"
			}
			p.levels = append(p.levels, level{expr: strings.Join(append([]string{typed}, words...), " AND "), match: Phrase, within: typed, stem: stemmed && i == 1}, level{expr: typed, match: Phrase, stem: stemmed && i == 1})
		}
	}
	// Of the characters, the stems: it is the loosest of the levels.
	characters := strings.Join(eachAsItIs, " AND ")
	p.levels = append(p.levels, level{expr: strings.Join(each, " AND "), match: All}, level{expr: p.all, match: All, stem: stemmed}, level{expr: characters, match: Characters})
	if len(its) >= loosestFrom {
		// A row with the text as it was typed, or with all its words, has
		// the characters of each side by side. Of 1,705 questions asked
		// of 500,000 passages, 98 in 100 had no such row, and the text as
		// it was typed costs as much to ask for as the characters.
		p.loosest = characters
	}
	if len(some) > 1 {
		p.some = some
	}
	return p
}

// chineseMarks gives the stretches of text with the characters of an item of
// query side by side, or those of a word inside one, in order. Those that
// touch are one.
func chineseMarks(d *chinese.Dict, text, query string, camelCase bool, key func(string) string) []mark {
	// What is looked for, each as the tokens a row has at its places.
	ids := map[string]int32{}
	var needles [][]int32
	starts := map[int32][]int{} // the needles by their first token
	t := d.Tokenizer()
	t.CamelCase = camelCase
	needle := func(s string) {
		var n []int32
		for t.Reset([]byte(s), false); t.Next(); {
			if t.Colocated() {
				continue
			}
			token, _, _ := t.Token()
			k := key(string(token))
			id, ok := ids[k]
			if !ok {
				id = int32(len(ids))
				ids[k] = id
			}
			n = append(n, id)
		}
		if len(n) == 0 || slices.ContainsFunc(needles, func(have []int32) bool { return slices.Equal(have, n) }) {
			return
		}
		starts[n[0]] = append(starts[n[0]], len(needles))
		needles = append(needles, n)
	}
	for _, it := range items(d, query, camelCase) {
		needle(it.Text)
		if len(it.Parts) > 0 {
			needle(strings.Join(it.Parts, " "))
		}
		for _, w := range it.Inside {
			needle(w)
		}
	}
	if len(needles) == 0 {
		return nil
	}
	type token struct {
		id         int32
		start, end int
	}
	var tokens []token
	wholes := map[int]token{} // a word in camelCase, at the place of its first part
	first := false            // whether the token before is the first part of a word
	for t.Reset([]byte(text), false); t.Next(); {
		b, start, end := t.Token()
		id, ok := ids[key(string(b))]
		if !ok {
			id = -1
		}
		if t.Colocated() {
			if first {
				wholes[len(tokens)-1] = token{id, start, end}
			}
			first = false
			continue
		}
		i, _ := t.Part()
		first = i == 1
		tokens = append(tokens, token{id, start, end})
	}
	var marks []mark
	add := func(start, end, n int) {
		term := uint64(1) << min(n, maxTerms-1)
		if k := len(marks); k > 0 && start <= marks[k-1].end {
			marks[k-1].end = max(marks[k-1].end, end)
			marks[k-1].terms |= term
		} else {
			marks = append(marks, mark{start, end, term})
		}
	}
	for i, tok := range tokens {
		if w, ok := wholes[i]; ok {
			for _, n := range starts[w.id] {
				if len(needles[n]) == 1 {
					add(w.start, w.end, n)
				}
			}
		}
		for _, n := range starts[tok.id] {
			need := needles[n]
			if i+len(need) > len(tokens) {
				continue
			}
			found := true
			for j, id := range need {
				if tokens[i+j].id != id {
					found = false
					break
				}
			}
			if !found {
				continue
			}
			add(tok.start, tokens[i+len(need)-1].end, n)
		}
	}
	return marks
}
