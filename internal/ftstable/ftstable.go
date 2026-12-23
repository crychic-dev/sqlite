// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package ftstable reads the statement an FTS5 table was made with, as
// sqlite_schema keeps it: its tokenizer and where its text is kept. It
// reads the options as FTS5 does (fts5ConfigParse), and what it cannot read
// is an error, never a guess.
package ftstable

import (
	"errors"
	"fmt"
	"strings"
)

// A Table is the statement of an FTS5 table.
type Table struct {
	// Tokenize is the words of the option tokenize, without their quotes:
	// "porter", "multilingual1". It is nil for a table without the option,
	// which FTS5 cuts with unicode61.
	Tokenize []string
	// HasContent says the table has the option content, and Content is its
	// value: the table the text is read from, or "" for a table that keeps
	// no text.
	HasContent bool
	Content    string

	sql      string
	args     [][2]int // where each argument is in sql
	tokenize int      // which argument is the option tokenize, or -1
	end      int      // where the ) of the arguments is
}

var errNotFTS5 = errors.New("not an FTS5 table")

// Parse reads the CREATE VIRTUAL TABLE statement of a table.
func Parse(sql string) (*Table, error) {
	t := &Table{sql: sql, tokenize: -1}
	const create = "create virtual table"
	if len(sql) < len(create) || !strings.EqualFold(sql[:len(create)], create) {
		return nil, errNotFTS5
	}
	i := space(sql, len(create))
	// The name of the table, USING, the name of the module.
	i = space(sql, word(sql, i))
	if j := word(sql, i); !strings.EqualFold(sql[i:j], "using") {
		return nil, errNotFTS5
	} else {
		i = space(sql, j)
	}
	j := word(sql, i)
	if module := sql[i:j]; !strings.EqualFold(module, "fts5") && !strings.EqualFold(unquote(module), "fts5") {
		return nil, errNotFTS5
	}
	if i = space(sql, j); i >= len(sql) || sql[i] != '(' {
		return nil, errors.New("an FTS5 table without columns")
	}
	// The arguments, as SQLite cuts them: at the commas that are in no
	// string and no parentheses. An argument is the text from its first
	// token to its last (sqlite3VtabArgExtend), so the white space and the
	// comments before and after it are no part of it. A comment between two
	// of its tokens is, and FTS5 reads none: such an argument is not read
	// here either.
	i++
	a, b, depth := -1, 0, 0 // the argument so far is sql[a:b]
	for {
		if i = space(sql, i); i >= len(sql) {
			return nil, errors.New("the arguments of the table do not end")
		}
		c := sql[i]
		if depth == 0 && (c == ')' || c == ',') {
			if a < 0 {
				a, b = i, i
			}
			t.args = append(t.args, [2]int{a, b})
			a = -1
			if c == ')' {
				t.end = i
				return t, t.options()
			}
			i++
			continue
		}
		if a < 0 {
			a = i
		}
		switch {
		case c == '\'' || c == '"' || c == '`' || c == '[':
			if i = quoted(sql, i); i < 0 {
				return nil, errors.New("a string of the arguments does not end")
			}
		case c == '(':
			depth++
			i++
		case c == ')':
			depth--
			i++
		default:
			i++
		}
		b = i
	}
}

// options reads the arguments that are options: name = value.
func (t *Table) options() error {
	for n, a := range t.args {
		arg := t.sql[a[0]:a[1]]
		i := bareword(arg, 0)
		j := fts5Space(arg, i)
		if i == 0 || j >= len(arg) || arg[j] != '=' {
			continue // a column
		}
		key := strings.ToLower(arg[:i])
		v := fts5Space(arg, j+1)
		value, end := "", v
		switch {
		case v >= len(arg):
		case arg[v] == '\'' || arg[v] == '"' || arg[v] == '`' || arg[v] == '[':
			if end = fts5Quoted(arg, v); end < 0 {
				return fmt.Errorf("the option %s is not read", arg)
			}
			value = unquote(arg[v:end])
		default:
			end = bareword(arg, v)
			value = arg[v:end]
		}
		if end != len(arg) {
			return fmt.Errorf("the option %s is not read", arg)
		}
		// FTS5 takes the start of a name for the name, and looks for
		// prefix before tokenize, and for content before the others
		// that start like it.
		switch {
		case strings.HasPrefix("prefix", key):
		case strings.HasPrefix("tokenize", key):
			words, err := Words(value)
			if err != nil || t.tokenize >= 0 {
				return fmt.Errorf("the option %s is not read", arg)
			}
			t.Tokenize, t.tokenize = words, n
		case strings.HasPrefix("content", key):
			t.HasContent, t.Content = true, value
		}
	}
	return nil
}

// Words cuts the value of the option tokenize into its words: the name of
// the tokenizer and its arguments, each a word or a string in single quotes.
func Words(value string) ([]string, error) {
	words := []string{}
	for i := fts5Space(value, 0); i < len(value); i = fts5Space(value, i) {
		var j int
		if value[i] == '\'' {
			if j = fts5Quoted(value, i); j < 0 {
				return nil, fmt.Errorf("the tokenizer %q is not read", value)
			}
			words = append(words, unquote(value[i:j]))
		} else {
			if j = bareword(value, i); j == i {
				return nil, fmt.Errorf("the tokenizer %q is not read", value)
			}
			words = append(words, value[i:j])
		}
		i = j
	}
	return words, nil
}

// WithTokenize gives the statement of the table with other words in its
// option tokenize, and all else as it is.
func (t *Table) WithTokenize(words ...string) string {
	for i, w := range words {
		if bareword(w, 0) != len(w) || w == "" {
			words[i] = "'" + strings.ReplaceAll(w, "'", "''") + "'"
		}
	}
	option := "tokenize='" + strings.ReplaceAll(strings.Join(words, " "), "'", "''") + "'"
	if t.tokenize >= 0 {
		a := t.args[t.tokenize]
		return t.sql[:a[0]] + option + t.sql[a[1]:]
	}
	return t.sql[:t.end] + ", " + option + t.sql[t.end:]
}

func white(c byte) bool { return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' }

// space gives where the white space and the comments at i end.
func space(s string, i int) int {
	for i < len(s) {
		switch {
		case white(s[i]):
			i++
		case strings.HasPrefix(s[i:], "\uFEFF"):
			// A byte order mark is white space to SQLite (CC_BOM).
			i += 3
		case strings.HasPrefix(s[i:], "--"):
			if n := strings.IndexByte(s[i:], '\n'); n >= 0 {
				i += n + 1
			} else {
				i = len(s)
			}
		case strings.HasPrefix(s[i:], "/*"):
			if n := strings.Index(s[i+2:], "*/"); n >= 0 {
				i += n + 4
			} else {
				i = len(s)
			}
		default:
			return i
		}
	}
	return i
}

// word gives where the name at i ends: a quoted one at its last quote, and
// any other at white space, a comment or a parenthesis.
func word(s string, i int) int {
	if i < len(s) && (s[i] == '\'' || s[i] == '"' || s[i] == '`' || s[i] == '[') {
		if j := quoted(s, i); j >= 0 {
			return j
		}
		return len(s)
	}
	for i < len(s) && !white(s[i]) && s[i] != '(' && s[i] != ')' && space(s, i) == i {
		i++
	}
	return i
}

// quoted gives where the string that starts at i ends, or -1.
func quoted(s string, i int) int {
	q := s[i]
	if q == '[' {
		q = ']'
	}
	for i++; i < len(s); i++ {
		if s[i] == q {
			if q != ']' && i+1 < len(s) && s[i+1] == q {
				i++
				continue
			}
			return i + 1
		}
	}
	return -1
}

// unquote gives a string without its quotes. One without quotes is itself.
func unquote(s string) string {
	if len(s) < 2 {
		return s
	}
	q := s[0]
	switch q {
	case '[':
		return strings.ReplaceAll(s[1:len(s)-1], "]]", "]")
	case '\'', '"', '`':
		return strings.ReplaceAll(s[1:len(s)-1], string([]byte{q, q}), string(q))
	}
	return s
}

// fts5Space gives where the white space of FTS5 at i ends: spaces, and
// nothing else.
func fts5Space(s string, i int) int {
	for i < len(s) && s[i] == ' ' {
		i++
	}
	return i
}

// fts5Quoted gives where the string of FTS5 that starts at i ends, or -1.
// Unlike SQLite, FTS5 takes ]] in [ ] for one ].
func fts5Quoted(s string, i int) int {
	q := s[i]
	if q == '[' {
		q = ']'
	}
	for i++; i < len(s); i++ {
		if s[i] == q {
			if i+1 < len(s) && s[i+1] == q {
				i++
				continue
			}
			return i + 1
		}
	}
	return -1
}

// bareword gives where the word of FTS5 at i ends: letters of ASCII, digits,
// underscores, the byte 0x1a and every byte of a character beyond ASCII.
func bareword(s string, i int) int {
	for i < len(s) {
		c := s[i]
		if !(c >= 0x80 || c == '_' || c == 0x1a || c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z') {
			break
		}
		i++
	}
	return i
}
