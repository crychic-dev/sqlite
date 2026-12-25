// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package search finds the rows of an FTS5 table that fit what a person
// typed, in any language, best first. The table is made with the tokenizer
// multilingual1, which every connection of the driver has, or with
// chinese1, which cuts Chinese into words with the dictionary of package
// chinese:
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
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/liustack/sqlite/internal/ftstable"
)

// Querier runs a query: a *sql.DB, a *sql.Tx or a *sql.Conn.
type Querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// Query says what to look for.
type Query struct {
	// Table is the FTS5 table, made with tokenize='multilingual1' or
	// tokenize='chinese1'.
	Table string
	// Text is what was typed, as it is. Its first 64 words count, a
	// character of Chinese, Japanese, Korean or Thai as one.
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
	// Order is the order of the rows of each Match: Best, or Newest.
	Order Order
	// CountWords has Find count, for each row it gives, the words of the text
	// the row has (Hit.Words and Hit.Matched). It asks FTS5 for each word
	// once more, about as long as a search for that word alone.
	CountWords bool
	// Limit is the most rows given, 20 for 0.
	Limit int
	// Offset skips the first rows, for the next page. The pages end after
	// the rows with all of the words and at most 100 with some.
	Offset int
}

// Order is the order of the rows within one Match. The rows of a closer
// Match always come first.
type Order int

const (
	// Best: the rows that fit best first, by their Score, and of the same
	// Score the one with the larger rowid.
	Best Order = iota
	// Newest: the rows with the larger rowid first, as in a table of
	// messages, whose rowids grow with time. FTS5 reads its index in that
	// order and stops at the page, and scores no row: a text that most
	// rows have takes no longer than a rare one. Score is 0 and Weights
	// are not used. Of the rows with some of the words, the same best 100
	// come, newest first.
	Newest
)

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
	// Characters: the row has the characters of every word of the text
	// side by side, but as parts of other words: 布什 in 宣布什么. Only a
	// table of chinese1 gives it, which cuts its rows into words. A
	// program that wants no such rows drops them.
	Characters
	// Some: a part of the text is in the row.
	Some
)

func (m Match) String() string {
	switch m {
	case Phrase:
		return "phrase"
	case All:
		return "all"
	case Characters:
		return "characters"
	case Some:
		return "some"
	}
	return "Match(" + strconv.Itoa(int(m)) + ")"
}

// Hit is a row found.
type Hit struct {
	RowID int64
	Match Match
	// Score is how well the row fits what was looked for, the more the
	// better: -bm25() of the row with Query.Weights, or without them minus
	// the rank of the table (bm25() unless the table sets another), for
	// the expression that found it. Of the rows with some of the words of multilingual1,
	// it is that and the score of their Chinese, Japanese and Korean
	// characters. Scores of rows of different Match say nothing of one
	// another. Within one Match, Find may still put first the rows that
	// fit closer in a way the score does not count, such as each piece
	// of the text as it was typed.
	// With Order Newest it is 0. Sorting a Match again by Score mixes the
	// rows of Stem with the others: sort within Match and Stem.
	Score float64
	// Stem says the row was found at its Match by the stems of the words
	// and not by the words as typed, on a table with the argument stem:
	// iOS finds io.Reader so, after build for iOS. It is told for Phrase
	// and All. Some and Characters ask for the stems only, and there it is
	// false.
	Stem bool
	// Words is how many words of the text were looked for, and Matched how
	// many of them the row has, as the table cuts them, with
	// Query.CountWords, else 0. multilingual1 counts each word between
	// spaces, each two characters side by side of Chinese, Japanese and
	// Korean, and a name in camelCase as one. chinese1 counts the words
	// Chinese is cut into, and a row has one when it has it as a word: a
	// row of Characters may have none. A word typed twice counts once, and on
	// a table with the argument stem so do two of one stem (book and books).
	Words, Matched int
}

// A row is the rowid of a row found and its Score.
type row struct {
	id    int64
	score float64
}

const defaultLimit = 20

// Find gives the rows of q.Table that fit q.Text, best first: those with the
// text as it was typed, then those with all of its words, then the best of
// those with some. A text without a letter or a digit finds nothing.
func Find(ctx context.Context, db Querier, q Query) ([]Hit, error) {
	if q.Limit < 0 || q.Offset < 0 {
		return nil, fmt.Errorf("search: Limit %d and Offset %d: want 0 or more", q.Limit, q.Offset)
	}
	if q.Order != Best && q.Order != Newest {
		return nil, fmt.Errorf("search: Order %d: want Best or Newest", q.Order)
	}
	limit := q.Limit
	if limit == 0 {
		limit = defaultLimit
	}
	want := math.MaxInt
	if q.Offset < want-limit {
		want = q.Offset + limit
	}
	f := finder{db: db, q: q}
	if err := f.table(ctx); err != nil {
		return nil, err
	}
	if f.plan = f.tokenizer.plan(q.Text); len(f.plan.levels) == 0 {
		return nil, nil
	}
	hits, err := f.find(ctx, want)
	if err != nil || q.Offset >= len(hits) {
		return nil, err
	}
	hits = hits[q.Offset:min(want, len(hits))]
	if q.CountWords {
		if err := f.count(ctx, hits); err != nil {
			return nil, err
		}
	}
	return hits, nil
}

// Expr gives a MATCH expression of FTS5 for what a person typed, for a
// program that writes its own SQL. tokenize is the tokenizer of the table,
// as its option tokenize names it: "multilingual1", "chinese1", or
// "chinese1" and the name of a set of words, each perhaps followed by
// camelcase or stem, or both. The expression finds the rows with every word
// of the text, or with stem its stem, is never a syntax error, and finds
// nothing for a text without a letter or a digit.
func Expr(tokenize, text string) (string, error) {
	t, err := named(tokenize)
	if err != nil {
		return "", err
	}
	if p := t.plan(text); p.all != "" {
		return p.all, nil
	}
	return `""`, nil
}

type finder struct {
	db        Querier
	q         Query
	tokenizer tokenizer
	plan      plan
	columns   []string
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
	t, err := ftstable.Parse(made)
	if err != nil {
		return fmt.Errorf("search: table %s: %w", f.q.Table, err)
	}
	if f.tokenizer, err = tokenizerOf(t.Tokenize); err != nil {
		return fmt.Errorf("search: table %s: %w", f.q.Table, err)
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
	add := func(rows []row, m Match, stem bool) {
		for _, r := range rows {
			if !seen[r.id] {
				seen[r.id] = true
				hits = append(hits, Hit{RowID: r.id, Match: m, Score: r.score, Stem: stem})
			}
		}
	}
	// The best want rows of a level hold all that are still missing: no
	// more than the rows found so far are in the way. For multilingual1,
	// of the rows with all the words, those with each piece as it was
	// typed come first.
	asked := map[string][]row{}
	ask := func(expr string) ([]row, error) {
		ids, ok := asked[expr]
		if ok {
			return ids, nil
		}
		ids, err := f.ids(ctx, expr, want, f.q.Order == Newest)
		asked[expr] = ids
		return ids, err
	}
	levels := f.plan.levels
	if f.plan.loosest != "" {
		ids, err := ask(f.plan.loosest)
		if err != nil {
			return nil, err
		}
		if len(ids) == 0 {
			levels = nil
		}
	}
	for _, l := range levels {
		if len(hits) >= want {
			break
		}
		if l.within != "" {
			if ids, err := ask(l.within); err != nil || len(ids) == 0 {
				if err != nil {
					return nil, err
				}
				continue
			}
		}
		ids, err := ask(l.expr)
		if err != nil {
			return nil, err
		}
		add(ids, l.match, l.stem)
	}
	if len(hits) < want && len(f.plan.some) > 1 {
		ids, err := f.some(ctx)
		if err != nil {
			return nil, err
		}
		if f.q.Order == Newest {
			for i := range ids {
				ids[i].score = 0
			}
			slices.SortFunc(ids, func(a, b row) int { return cmp.Compare(b.id, a.id) })
		}
		add(ids, Some, false)
	}
	return hits, nil
}

// ids gives the first n rows that match expr: the best first, or the newest
// first with no score.
func (f *finder) ids(ctx context.Context, expr string, n int, newest bool) ([]row, error) {
	score := f.rank()
	if newest {
		score = "0"
	}
	rows, err := f.db.QueryContext(ctx, `SELECT rowid, `+score+f.matching(newest)+` LIMIT ?`, append(slices.Clone(f.q.Args), expr, n)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var found []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.id, &r.score); err != nil {
			return nil, err
		}
		r.score = -r.score
		found = append(found, r)
	}
	return found, rows.Err()
}

// matching is the FROM, WHERE and ORDER BY of the rows that match, best
// first, or newest first. Its arguments are those of In, then the expression.
//
// rowid has a + so that FTS5 does not see the condition: it would take it as
// rowid = ?, and run the whole search again for each rowid In gives. In
// comes before MATCH ? so that its parameters have the numbers it gives
// them, and a new line ends it, and with it a comment at its end.
func (f *finder) matching(newest bool) string {
	t := name(f.q.Table)
	s := ` FROM ` + t + ` WHERE `
	if strings.TrimSpace(f.q.In) != "" {
		s += `+rowid IN (` + f.q.In + "\n) AND "
	}
	if newest {
		return s + t + ` MATCH ? ORDER BY rowid DESC`
	}
	return s + t + ` MATCH ? ORDER BY ` + f.rank() + `, rowid DESC`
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
