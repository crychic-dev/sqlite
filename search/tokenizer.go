// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package search

import (
	"fmt"
	"slices"
	"strings"

	"github.com/liustack/sqlite/internal/chinese"
	"github.com/liustack/sqlite/internal/ftstable"
	"github.com/liustack/sqlite/internal/multilingual"
	"github.com/liustack/sqlite/internal/stem"
)

// A tokenizer is the one of a table: what was typed is cut as the table
// cuts its rows.
type tokenizer struct {
	// dict is the dictionary and the words of a table of chinese1, and
	// nil for one of multilingual1.
	dict *chinese.Dict
	// camelCase says the table cuts words written in camelCase into their
	// parts (the argument camelcase).
	camelCase bool
	// porter says the table stems the words with the porter tokenizer of
	// FTS5 (tokenize='porter ...'), which Snippet does too.
	porter bool
	// stem says the table has the stems of English words beside them (the
	// argument stem): the words as typed are asked first, then their stems.
	stem bool
}

// tokenizerOf gives the tokenizer of the words of an option tokenize. A
// porter before it stems what the tokenizer gives, as FTS5 does.
func tokenizerOf(words []string) (tokenizer, error) {
	porter := len(words) > 0 && strings.EqualFold(words[0], "porter")
	if porter {
		words = words[1:]
	}
	t, err := innerOf(words)
	t.porter = porter
	if err == nil && porter && t.stem {
		// porter would stem the marked stems again.
		return tokenizer{}, fmt.Errorf("the tokenizer %q has both porter and stem: make the table without porter", strings.Join(words, " "))
	}
	return t, err
}

func innerOf(words []string) (tokenizer, error) {
	switch {
	case len(words) > 0 && strings.EqualFold(words[0], multilingual.Name):
		args, f, err := multilingual.TakeFlags(words[1:])
		if err != nil {
			return tokenizer{}, fmt.Errorf("the tokenizer %s: %w", multilingual.Name, err)
		}
		if len(args) > 0 {
			return tokenizer{}, fmt.Errorf("this version of package search does not know the argument %q of the tokenizer %s", args[0], multilingual.Name)
		}
		return tokenizer{camelCase: f.CamelCase, stem: f.Stem}, nil
	case len(words) > 0 && strings.EqualFold(words[0], chinese.Name):
		d, f, err := chinese.Lookup(words[1:])
		return tokenizer{dict: d, camelCase: f.CamelCase, stem: f.Stem}, err
	}
	// Another tokenizer cuts other words, which would not be found: an
	// empty result would say no row has them.
	return tokenizer{}, fmt.Errorf("the tokenizer %q is neither %s nor %s", strings.Join(words, " "), multilingual.Name, chinese.Name)
}

// named gives the tokenizer of the value of an option tokenize, as a
// program writes it for Expr and Snippet: "multilingual1", "chinese1", or
// "chinese1" with the name of a set of words, each perhaps followed by
// camelcase or stem, or both.
func named(tokenize string) (tokenizer, error) {
	words, err := ftstable.Words(tokenize)
	if err != nil {
		return tokenizer{}, fmt.Errorf("search: %w", err)
	}
	t, err := tokenizerOf(words)
	if err != nil {
		return tokenizer{}, fmt.Errorf("search: %w", err)
	}
	return t, nil
}

// A plan is what to ask FTS5 for what was typed.
type plan struct {
	// levels are the expressions of the rows that fit, from the closest
	// match.
	levels []level
	// loosest is an expression that the rows of every level fit, or "".
	// It is asked before the levels, and when it finds nothing no level
	// is asked (chinese.go).
	loosest string
	// all finds the rows with every part of the text, for Expr.
	all string
	// words are the expressions of the words of the text, each once, for
	// Query.CountWords (words.go).
	words []string
	// some are strings of a query: a row with any of them fits in part.
	some []string
	// common says which of some are left out when the table is large:
	// those in more than one in common of the rows (score.go).
	common uint64
	// ones are the characters that the rows with some are scored by again
	// (score.go).
	ones []string
}

type level struct {
	expr  string
	match Match
	// within is an expression that every row of the level fits, and that
	// costs no more to ask: when it finds nothing, the level is not asked.
	within string
	// stem says the level asks for the stems of the words of a table with
	// the argument stem, after the same level asked with the words as typed.
	stem bool
}

func (t tokenizer) plan(text string) plan {
	text = unmarked(text)
	if t.dict != nil {
		return chinesePlan(t.dict, text, t.camelCase, t.quoter(), t.stem)
	}
	c := cut(text, t.camelCase)
	if len(c.terms) == 0 {
		return plan{}
	}
	// With stem the words as typed come first in each Match, then their
	// stems: a level asked again with stems finds the rows it did and
	// those with a stem, which come after. Without stem s is quote, and a
	// level asked again gives nothing new and costs nothing (finder.ask).
	s := t.quoter()
	p := plan{
		levels: []level{{expr: c.phrase(quote), match: Phrase}, {expr: c.phrase(s), match: Phrase, stem: t.stem}, {expr: c.each(quote), match: All}, {expr: c.all(quote), match: All}, {expr: c.all(s), match: All, stem: t.stem}},
		all:    c.all(s),
		ones:   c.ones(),
		// FTS5 gives a word in more than half of the rows no score.
		common: 2,
	}
	for _, t := range c.terms {
		if e := t.expr(s); !slices.Contains(p.words, e) {
			p.words = append(p.words, e)
		}
	}
	if len(c.terms) > 1 {
		for _, t := range c.terms {
			// Not what was typed: one character can be several words
			// (½), and each would be cut into all of them again.
			p.some = append(p.some, t.expr(s))
		}
	}
	return p
}

// marks gives the stretches of text that were looked for with query.
func (t tokenizer) marks(text, query string) []mark {
	query = unmarked(query)
	if t.dict != nil {
		return chineseMarks(t.dict, text, query, t.camelCase, t.key)
	}
	return findMarks(text, cut(query, t.camelCase), t.camelCase, t.key)
}

// unmarked gives what was typed with the marker of stems as the space it is
// in a row, so that no text asks for a stem by itself.
func unmarked(text string) string {
	return strings.ReplaceAll(text, string(rune(stem.Marker)), " ")
}

// key is what a token of the tokenizer is found by: its stem with porter, and
// with stem the stem a table has beside it, or itself.
func (t tokenizer) key(token string) string {
	switch {
	case t.porter:
		return stem.Porter(token)
	case t.stem:
		if s, ok := stem.Stems([]byte(token)); ok {
			return s
		}
	}
	return token
}

// quoter gives the quoter of the loosest form of a word the table can be
// asked for: with stem by its stem.
func (t tokenizer) quoter() quoter {
	if t.stem {
		return stems(t.camelCase)
	}
	return quote
}
