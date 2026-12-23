// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package search finds the rows of an FTS5 table that fit what a person
// typed, in any language, best first. The table is made with the tokenizer
// multilingual1, which every connection of the driver has:
//
//	CREATE VIRTUAL TABLE posts_fts USING fts5(title, body,
//		content='posts', content_rowid='id', tokenize='multilingual1')
//
//	hits, err := search.Find(ctx, db, search.Query{Table: "posts_fts", Text: "北京大学在哪"})
//
// What was typed is taken as text, never as the query language of FTS5: no
// text is a syntax error.
package search

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
)

// Querier runs a query: a *sql.DB, a *sql.Tx or a *sql.Conn.
type Querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// Query says what to look for.
type Query struct {
	// Table is the FTS5 table, made with tokenize='multilingual1'.
	Table string
	// Text is what was typed, as it is. Its first 64 words count. In
	// Chinese, Japanese, Korean and Thai each two characters that follow
	// each other are a word.
	Text string
	// In limits the rows found: a SELECT that gives the rowids allowed,
	// such as "SELECT id FROM posts WHERE tenant_id = ?". Empty allows
	// every row. It is SQL of the program and runs as it is: what a person
	// typed goes in Args, never in it.
	In string
	// Args are the arguments of In.
	Args []any
	// Weights says how much a word counts in each column of the table, in
	// their order, as bm25() of FTS5 takes them. A column with none has
	// weight 1.
	Weights []float64
	// Limit is the most rows given, 20 for 0.
	Limit int
	// Offset skips the first rows, for the next page. The pages end after
	// the rows with all of the words and at most 100 with some.
	Offset int
}

// Match says how closely a row fits the text. A closer match comes first.
type Match int

const (
	// Phrase: the text is in the row as it was typed, but for upper and
	// lower case and accents. Between words with spaces, any spaces and
	// punctuation are the same. In Chinese, Japanese, Korean and Thai,
	// where a space or a punctuation mark ends a run of characters, a row
	// with them in another place is All: 北京 大学 is not a Phrase of
	// 北京大学.
	Phrase Match = iota + 1
	// All: every word of the text is in the row, in any order.
	All
	// Some: a part of the text is in the row.
	Some
)

func (m Match) String() string {
	switch m {
	case Phrase:
		return "phrase"
	case All:
		return "all"
	case Some:
		return "some"
	}
	return "Match(" + strconv.Itoa(int(m)) + ")"
}

// Hit is a row found.
type Hit struct {
	RowID int64
	Match Match
}

const defaultLimit = 20

// Find gives the rows of q.Table that fit q.Text, best first: those with the
// text as it was typed, then those with all of its words, then the best of
// those with some. A text without a letter or a digit finds nothing.
func Find(ctx context.Context, db Querier, q Query) ([]Hit, error) {
	if q.Limit < 0 || q.Offset < 0 {
		return nil, fmt.Errorf("search: Limit %d and Offset %d: want 0 or more", q.Limit, q.Offset)
	}
	limit := q.Limit
	if limit == 0 {
		limit = defaultLimit
	}
	want := math.MaxInt
	if q.Offset < want-limit {
		want = q.Offset + limit
	}
	f := finder{db: db, q: q, text: cut(q.Text)}
	if err := f.table(ctx); err != nil {
		return nil, err
	}
	if len(f.text.terms) == 0 {
		return nil, nil
	}
	hits, err := f.find(ctx, want)
	if err != nil || q.Offset >= len(hits) {
		return nil, err
	}
	return hits[q.Offset:min(want, len(hits))], nil
}

// Expr gives a MATCH expression of FTS5 for what a person typed, for a
// program that writes its own SQL. It finds the rows with every word of the
// text, is never a syntax error, and finds nothing for a text without a
// letter or a digit.
func Expr(text string) string {
	c := cut(text)
	if len(c.terms) == 0 {
		return `""`
	}
	return c.all()
}

type finder struct {
	db      Querier
	q       Query
	text    cutText
	columns []string
}

// table checks that the table is one Find can search, and reads its columns.
func (f *finder) table(ctx context.Context) error {
	if f.q.Table == "" {
		return fmt.Errorf("search: Query.Table is empty")
	}
	rows, err := f.db.QueryContext(ctx, `SELECT sql FROM sqlite_temp_schema WHERE type = 'table' AND name = ?1 COLLATE NOCASE
		UNION ALL SELECT sql FROM sqlite_schema WHERE type = 'table' AND name = ?1 COLLATE NOCASE`, f.q.Table)
	if err != nil {
		return err
	}
	defer rows.Close()
	made := ""
	if rows.Next() {
		if err := rows.Scan(&made); err != nil {
			return err
		}
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if made == "" {
		return fmt.Errorf("search: no such table: %s", f.q.Table)
	}
	// Another tokenizer cuts other words, which would not be found: an
	// empty result would say no row has them.
	if made = strings.ToLower(made); !strings.Contains(made, "fts5") || !strings.Contains(made, "multilingual1") {
		return fmt.Errorf("search: table %s is not an FTS5 table made with tokenize='multilingual1'", f.q.Table)
	}
	if rows, err = f.db.QueryContext(ctx, `SELECT * FROM `+name(f.q.Table)+` LIMIT 0`); err != nil {
		return err
	}
	defer rows.Close()
	if f.columns, err = rows.Columns(); err != nil {
		return err
	}
	if len(f.q.Weights) > len(f.columns) {
		return fmt.Errorf("search: %d weights for the %d columns of %s", len(f.q.Weights), len(f.columns), f.q.Table)
	}
	for _, w := range f.q.Weights {
		if !(w >= 0) || math.IsInf(w, 0) {
			return fmt.Errorf("search: weight %v: want a number of 0 or more", w)
		}
	}
	return rows.Close()
}

// find gives the rows from the closest match to the loosest, until there are
// want of them or no more.
func (f *finder) find(ctx context.Context, want int) ([]Hit, error) {
	var hits []Hit
	seen := map[int64]bool{}
	add := func(ids []int64, m Match) {
		for _, id := range ids {
			if !seen[id] {
				seen[id] = true
				hits = append(hits, Hit{id, m})
			}
		}
	}
	// Each level has every row of the one above: the best want rows of it
	// hold all that are still missing. Of the rows with all the words, those
	// with each piece as it was typed come first.
	before := ""
	for i, expr := range []string{f.text.phrase(), f.text.each(), f.text.all()} {
		if len(hits) >= want {
			break
		}
		if expr == before {
			continue
		}
		before = expr
		ids, err := f.ids(ctx, expr, want)
		if err != nil {
			return nil, err
		}
		if i == 0 {
			add(ids, Phrase)
		} else {
			add(ids, All)
		}
	}
	if len(hits) < want && len(f.text.terms) > 1 {
		ids, err := f.some(ctx)
		if err != nil {
			return nil, err
		}
		add(ids, Some)
	}
	return hits, nil
}

// ids gives the rowids of the best n rows that match expr.
func (f *finder) ids(ctx context.Context, expr string, n int) ([]int64, error) {
	rows, err := f.db.QueryContext(ctx, `SELECT rowid`+f.matching()+` LIMIT ?`, append(slices.Clone(f.q.Args), expr, n)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// matching is the FROM, WHERE and ORDER BY of the rows that match, best
// first. Its arguments are those of In, then the expression.
//
// rowid has a + so that FTS5 does not see the condition: it would take it as
// rowid = ?, and run the whole search again for each rowid In gives. In
// comes before MATCH ? so that its parameters have the numbers it gives
// them, and a new line ends it, and with it a comment at its end.
func (f *finder) matching() string {
	t := name(f.q.Table)
	s := ` FROM ` + t + ` WHERE `
	if strings.TrimSpace(f.q.In) != "" {
		s += `+rowid IN (` + f.q.In + "\n) AND "
	}
	return s + t + ` MATCH ? ORDER BY ` + f.rank() + `, rowid`
}

// rank is the score of a row in SQL: the lower, the better.
func (f *finder) rank() string {
	if len(f.q.Weights) == 0 {
		return `rank`
	}
	s := `bm25(` + name(f.q.Table)
	for _, w := range f.q.Weights {
		s += `, ` + strconv.FormatFloat(w, 'e', -1, 64)
	}
	return s + `)`
}

// name quotes the name of a table or a column. In double quotes SQLite would
// take a name it does not know as a string.
func name(s string) string { return "`" + strings.ReplaceAll(s, "`", "``") + "`" }
