// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package browser

import (
	"encoding/binary"
	"fmt"
	"strings"

	"github.com/liustack/sqlite/internal/chinese"
	"github.com/liustack/sqlite/internal/multilingual"
	"github.com/liustack/sqlite/internal/stem"
)

// The FTS5 tokenizers every connection has, as in package sqlite: chinese1,
// whose dictionary is there only in a program that imports
// github.com/liustack/sqlite/chinese, and multilingual1. They cut text as
// internal/csqlite/tokenizer.go does, for the same tokens in the same files.
var tokenizerNames = []string{multilingual.Name, chinese.Name}

// FTS5_TOKENIZE_QUERY (sqlite3.h).
const tokenizeQuery = 1

// maxToken is FTS5_MAX_TOKEN_SIZE: FTS5 takes no more bytes of a token.
const maxToken = 32768

// A tokenizer cuts the text of the tables of FTS5 made with its name.
type tokenizer interface {
	tokenize(text []byte, flags int, out *tokens)
}

// makeTokenizer makes the tokenizer of a table made with
// tokenize='name args...'.
func makeTokenizer(name string, args []string) (tokenizer, error) {
	switch strings.ToLower(name) {
	case multilingual.Name:
		args, f, err := multilingual.TakeFlags(args)
		if err != nil {
			return nil, fmt.Errorf("the tokenizer %s: %w", multilingual.Name, err)
		}
		if len(args) != 0 {
			return nil, fmt.Errorf("this version of the driver does not know the argument %q of the tokenizer %s", args[0], multilingual.Name)
		}
		return &multilingualTokenizer{camelCase: f.CamelCase, s: stems{on: f.Stem}}, nil
	case chinese.Name:
		d, f, err := chinese.Lookup(args)
		if err != nil {
			return nil, err
		}
		t := d.Tokenizer()
		t.CamelCase = f.CamelCase
		return &chineseTokenizer{t: t, s: stems{on: f.Stem}}, nil
	}
	return nil, fmt.Errorf("no tokenizer %s", name)
}

type multilingualTokenizer struct {
	t         multilingual.Tokenizer
	camelCase bool
	s         stems
}

func (m *multilingualTokenizer) tokenize(text []byte, flags int, out *tokens) {
	query := flags&tokenizeQuery != 0
	m.t.Split = multilingual.NoSplit
	if m.camelCase {
		m.t.Split = multilingual.SplitIndex
		if query {
			m.t.Split = multilingual.SplitQuery
		}
	}
	m.t.Reset(text, query)
	for m.t.Next() {
		token, start, end := m.t.Token()
		m.s.add(out, text, token, start, end, m.t.Colocated(), query)
	}
}

type chineseTokenizer struct {
	t *chinese.Tokenizer
	s stems
}

func (c *chineseTokenizer) tokenize(text []byte, flags int, out *tokens) {
	query := flags&tokenizeQuery != 0
	c.t.Reset(text, query)
	for c.t.Next() {
		token, start, end := c.t.Token()
		c.s.add(out, text, token, start, end, c.t.Colocated(), query)
	}
}

// stems gives the tokens of a table with the argument stem as package
// sqlite does: in a row, after a word that Porter changes, its marked stem at
// the same place; in a query, the marked stem asked for, and the word itself
// beside it when Porter leaves it as it is.
type stems struct {
	on  bool
	buf []byte
}

func (s *stems) add(out *tokens, text, token []byte, start, end int, colocated, query bool) {
	if !s.on {
		out.add(token, start, end, colocated)
		return
	}
	if query {
		if !stem.Asked(text, token, start) {
			out.add(token, start, end, colocated)
			return
		}
		s.buf = append(append(s.buf[:0], stem.Marker), token...)
		out.add(s.buf, start, end, colocated)
		if stem.Bare(token) {
			out.add(token, start, end, true)
		}
		return
	}
	out.add(token, start, end, colocated)
	if st, ok := stem.Stems(token); ok {
		s.buf = append(append(s.buf[:0], stem.Marker), st...)
		out.add(s.buf, start, end, true)
	}
}

// tokens packs the tokens of one text for bridge.js, which hands them to
// FTS5 one by one: for each, its start, its end, 1 when it is colocated and
// its length, 4, 4, 1 and 4 bytes little endian, then its bytes.
type tokens struct{ b []byte }

func (t *tokens) add(token []byte, start, end int, colocated bool) {
	token = token[:min(len(token), maxToken)]
	var c byte
	if colocated {
		c = 1
	}
	t.b = binary.LittleEndian.AppendUint32(t.b, uint32(start))
	t.b = binary.LittleEndian.AppendUint32(t.b, uint32(end))
	t.b = append(t.b, c)
	t.b = binary.LittleEndian.AppendUint32(t.b, uint32(len(token)))
	t.b = append(t.b, token...)
}
