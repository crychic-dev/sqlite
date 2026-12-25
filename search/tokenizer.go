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
	return t, err
}

func innerOf(words []string) (tokenizer, error) {
	switch {
	case len(words) > 0 && strings.EqualFold(words[0], multilingual.Name):
		args, camelCase := multilingual.TakeCamelCase(words[1:])
		if len(args) > 0 {
			return tokenizer{}, fmt.Errorf("this version of package search does not know the argument %q of the tokenizer %s", args[0], multilingual.Name)
		}
		return tokenizer{camelCase: camelCase}, nil
	case len(words) > 0 && strings.EqualFold(words[0], chinese.Name):
		d, camelCase, err := chinese.Lookup(words[1:])
		return tokenizer{dict: d, camelCase: camelCase}, err
	}
	// Another tokenizer cuts other words, which would not be found: an
	// empty result would say no row has them.
	return tokenizer{}, fmt.Errorf("the tokenizer %q is neither %s nor %s", strings.Join(words, " "), multilingual.Name, chinese.Name)
}

// named gives the tokenizer of the value of an option tokenize, as a
// program writes it for Expr and Snippet: "multilingual1", "chinese1", or
// "chinese1" with the name of a set of words, each perhaps followed by
// camelcase.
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
}

func (t tokenizer) plan(text string) plan {
	if t.dict != nil {
		return chinesePlan(t.dict, text, t.camelCase)
	}
	c := cut(text, t.camelCase)
	if len(c.terms) == 0 {
		return plan{}
	}
	p := plan{
		levels: []level{{expr: c.phrase(), match: Phrase}, {expr: c.each(), match: All}, {expr: c.all(), match: All}},
		all:    c.all(),
		ones:   c.ones(),
		// FTS5 gives a word in more than half of the rows no score.
		common: 2,
	}
	for _, t := range c.terms {
		if e := t.expr(); !slices.Contains(p.words, e) {
			p.words = append(p.words, e)
		}
	}
	if len(c.terms) > 1 {
		for _, t := range c.terms {
			// Not what was typed: one character can be several words
			// (½), and each would be cut into all of them again.
			p.some = append(p.some, t.expr())
		}
	}
	return p
}

// marks gives the stretches of text that were looked for with query.
func (t tokenizer) marks(text, query string) []mark {
	if t.dict != nil {
		return chineseMarks(t.dict, text, query, t.camelCase, t.key)
	}
	return findMarks(text, cut(query, t.camelCase), t.camelCase, t.key)
}

// key is what a token of the tokenizer is in the index: its stem, with
// porter.
func (t tokenizer) key(token string) string {
	if t.porter {
		return stem(token)
	}
	return token
}
