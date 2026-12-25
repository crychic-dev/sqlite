// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package chinese gives the driver the dictionary of the FTS5 tokenizer
// chinese1, which cuts Chinese text into words as jieba does. A program
// that imports it, for its dictionary alone or for Words and Rebuild, can
// make and search tables with it:
//
//	import _ "github.com/liustack/sqlite/chinese"
//
//	CREATE VIRTUAL TABLE posts_fts USING fts5(title, body,
//		content='posts', content_rowid='id', tokenize='chinese1')
//
// Package search finds the rows of such a table for what a person typed.
// The dictionary adds about 2.9 MB to the program, which is why it is a
// package of its own. It is the dictionary of jieba
// (github.com/fxsjy/jieba, MIT), and it never changes: an index holds the
// words its rows were cut into, and other words would break it.
//
// The dictionary is from 2014 and has no word made since. Give the
// tokenizer the words of the program with Words.
package chinese

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	ichinese "github.com/liustack/sqlite/internal/chinese"
	"github.com/liustack/sqlite/internal/chinese/jieba"
	"github.com/liustack/sqlite/internal/ftstable"
	"github.com/liustack/sqlite/internal/multilingual"
)

func init() {
	ichinese.Install(sync.OnceValue(func() *ichinese.Dict { return ichinese.New(jieba.Dict()) }))
}

// Words gives the tokenizer words of the program beside those of its
// dictionary: names of products, of people, words newer than the
// dictionary. Of each entry its Chinese counts, every two characters and
// more that stand side by side: 问界M9 adds the word 问界, as M9 is a word
// already, and T恤 or iPhone add nothing and are found as they are. So a
// list of names can be given as it is.
//
// It returns the name of this set of words, name and a fingerprint of the
// words, such as shop_8c1f2a3b9d0e. A table is made with the set by its
// name, tokenize='chinese1 shop_8c1f2a3b9d0e', and Rebuild makes a table
// again with it. name holds lower case letters, digits and underscores.
//
// A table made with one set can be neither searched nor written by a
// program with another: its rows were cut with those words. So call Words
// with the same words every time the program starts, before it uses the
// table, and call Rebuild when the words change. The order of the words
// and a word given twice change nothing.
func Words(name string, words []string) (set string, err error) {
	d, set, err := ichinese.Installed().Words(name, words)
	if err != nil {
		return "", fmt.Errorf("chinese: %w", err)
	}
	ichinese.AddSet(set, d)
	return set, nil
}

// Rebuild makes the FTS5 table again with the tokenizer chinese1 and args,
// what comes after chinese1 in tokenize: the set of words Words gave, or
// nothing for the dictionary alone, then camelcase to cut words written in
// camelCase into their parts and stem to find English words by their stem,
// in any order ("shop_8c1f2a3b9d0e camelcase stem"). stem on a table with
// porter before its tokenizer is an error.
// A table that is made so already is left as it is, at the cost of one
// read, so a program calls Rebuild each time it starts:
//
//	set, err := chinese.Words("shop", []string{"问界", "微信"})
//	...
//	err = chinese.Rebuild(ctx, db, "posts_fts", set)
//
// It is also how a table made with another tokenizer, such as
// multilingual1, becomes one of chinese1, and how a table of chinese1 starts
// or stops cutting camelCase.
//
// The table is made again in one transaction, which holds the write lock
// of the database as long as it takes: about half a minute for 500,000
// paragraphs. Other writes wait for it, 5 seconds, and then fail with
// database is locked, so call it before the program serves requests. A
// table that reads its text from another (content='posts') is indexed
// again from it, every row of it. A table that keeps its own
// text is copied aside in the database and filled again, so the file grows
// by about that text. A table that keeps no text (an empty content option)
// cannot be made again from itself, and is an error. What the program set
// on the table (its rank, automerge and the like) is kept.
func Rebuild(ctx context.Context, db *sql.DB, table, args string) error {
	want := append([]string{ichinese.Name}, strings.Fields(args)...)
	_, f, err := ichinese.Lookup(want[1:])
	if err != nil {
		return fmt.Errorf("chinese: %w", err)
	}
	t, err := read(ctx, db, table)
	if err != nil {
		return err
	}
	if f.Stem && len(inner(t.Tokenize)) != len(t.Tokenize) {
		// porter would stem the marked stems too.
		return fmt.Errorf("chinese: table %s has porter before its tokenizer, which stem would stem again: make it without porter", table)
	}
	if made(t, want) {
		return nil
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	t, err = read(ctx, tx, table)
	if err != nil || made(t, want) {
		return err
	}
	if err := rebuild(ctx, tx, table, t, want); err != nil {
		return fmt.Errorf("chinese: making table %s again: %w", table, err)
	}
	return tx.Commit()
}

type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// read gives the statement the table was made with.
func read(ctx context.Context, db querier, table string) (*ftstable.Table, error) {
	stmts, err := strings1(ctx, db, `SELECT sql FROM main.sqlite_schema WHERE type = 'table' AND name = ? COLLATE NOCASE`, table)
	if err != nil {
		return nil, err
	}
	if len(stmts) == 0 {
		return nil, fmt.Errorf("chinese: no such table: %s", table)
	}
	t, err := ftstable.Parse(stmts[0])
	if err != nil {
		return nil, fmt.Errorf("chinese: table %s: %w", table, err)
	}
	return t, nil
}

// made says the table is made with the tokenizer want. A porter before it
// is kept.
func made(t *ftstable.Table, want []string) bool {
	have := inner(t.Tokenize)
	if len(have) == 0 || !strings.EqualFold(have[0], want[0]) {
		return false
	}
	// The flags in any order and case, as the driver reads them.
	h, hf, herr := multilingual.TakeFlags(have[1:])
	w, wf, werr := multilingual.TakeFlags(want[1:])
	return herr == nil && werr == nil && hf == wf && slices.Equal(h, w)
}

func inner(tokenize []string) []string {
	if len(tokenize) > 0 && strings.EqualFold(tokenize[0], "porter") {
		return tokenize[1:]
	}
	return tokenize
}

// aside holds the text of a table while the table is made again. It is a
// table of the database and not a temporary one: a connection that had a
// temporary table is no longer one the driver merges writes on, and giving
// it up would end a database in memory that lives in it.
const aside = "main.`_liustack_chinese_rebuild`"

func rebuild(ctx context.Context, tx querier, table string, t *ftstable.Table, want []string) error {
	if t.HasContent && t.Content == "" {
		return errors.New("it keeps no text (content=''), so it cannot be filled again from itself: make a new table with the tokenizer and insert the rows again")
	}
	name := quote(table)
	exec := func(q string, args ...any) error {
		_, err := tx.ExecContext(ctx, q, args...)
		return err
	}
	// What the program set on the table, which a new table does not have.
	rows, err := tx.QueryContext(ctx, `SELECT k, v FROM main.`+quote(table+"_config")+` WHERE k <> 'version'`)
	if err != nil {
		return err
	}
	defer rows.Close()
	type setting struct{ k, v any }
	var settings []setting
	for rows.Next() {
		var s setting
		if err := rows.Scan(&s.k, &s.v); err != nil {
			return err
		}
		settings = append(settings, s)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	rows.Close()

	own := !t.HasContent
	columns := ""
	if own {
		// Dropping the table drops its text with it.
		rows, err := tx.QueryContext(ctx, `SELECT * FROM main.`+name+` LIMIT 0`)
		if err != nil {
			return err
		}
		names, err := rows.Columns()
		rows.Close()
		if err != nil {
			return err
		}
		for _, c := range names {
			columns += ", " + quote(c)
		}
		if err := exec(`CREATE TABLE ` + aside + ` AS SELECT rowid` + columns + ` FROM main.` + name); err != nil {
			return err
		}
	}
	if err := exec(`DROP TABLE main.` + name); err != nil {
		return err
	}
	if len(t.Tokenize) > len(inner(t.Tokenize)) {
		want = append([]string{t.Tokenize[0]}, want...)
	}
	if err := exec(t.WithTokenize(want...)); err != nil {
		return err
	}
	for _, s := range settings {
		if err := exec(`INSERT INTO main.`+name+`(`+name+`, rank) VALUES (?, ?)`, s.k, s.v); err != nil {
			return err
		}
	}
	if !own {
		return exec(`INSERT INTO main.` + name + `(` + name + `) VALUES ('rebuild')`)
	}
	if err := exec(`INSERT INTO main.` + name + `(rowid` + columns + `) SELECT * FROM ` + aside + ` ORDER BY 1`); err != nil {
		return err
	}
	return exec(`DROP TABLE ` + aside)
}

// quote quotes the name of a table or a column.
func quote(s string) string { return "`" + strings.ReplaceAll(s, "`", "``") + "`" }

func strings1(ctx context.Context, db querier, q string, args ...any) ([]string, error) {
	rows, err := db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}
