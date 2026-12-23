// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package ftstable_test

import (
	"database/sql"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/liustack/sqlite"
	"github.com/liustack/sqlite/internal/ftstable"
)

type none struct{}

func (none) Tokenize(text string, why sqlite.TokenizeFlag, add func(token string, start, end int, colocated bool) error) error {
	return nil
}

// Parse reads of a statement what FTS5 itself reads of it: the tokenizer
// rec is told its arguments by FTS5, for every way to write the option.
func TestLikeFTS5(t *testing.T) {
	var mu sync.Mutex
	var got []string
	db, err := sqlite.Open(filepath.Join(t.TempDir(), "t.db"), sqlite.WithTokenizer("rec",
		func(args []string) (sqlite.Tokenizer, error) {
			mu.Lock()
			got = append([]string{"rec"}, args...)
			mu.Unlock()
			return none{}, nil
		}))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`CREATE TABLE posts(id INTEGER PRIMARY KEY, a, b)`); err != nil {
		t.Fatal(err)
	}
	for i, c := range []struct {
		stmt    string
		content string // "-" for a table without the option
	}{
		{`CREATE VIRTUAL TABLE t USING fts5(a, b, tokenize='rec')`, "-"},
		{`CREATE VIRTUAL TABLE t USING fts5(a, b, tokenize = 'rec x y')`, "-"},
		{`CREATE VIRTUAL TABLE t USING fts5(a, tokenize="rec 'a b' c", b)`, "-"},
		{`CREATE VIRTUAL TABLE t USING fts5(a, TOKENIZE=rec)`, "-"},
		{`CREATE VIRTUAL TABLE t USING fts5(a, tok='rec   ''it''''s''')`, "-"},
		{`CREATE VIRTUAL TABLE t USING fts5(a, t=[rec x])`, "-"},
		{"CREATE VIRTUAL TABLE t USING fts5(a, tokenize=`rec x`)", "-"},
		{"create virtual table \"t\"\n\tusing FTS5 (a,\n\tb UNINDEXED,\n\ttokenize='rec x',\n\tcontent='posts', content_rowid='id')", "posts"},
		{`CREATE VIRTUAL TABLE [t] USING fts5(a, content='', tokenize='rec')`, ""},
		{`CREATE VIRTUAL TABLE t USING fts5(a, c="posts", tokenize='rec', prefix='2 3')`, "posts"},
		{`CREATE VIRTUAL TABLE t USING fts5(a, "tokenize", tokenize='rec q', detail=full, columnsize=1)`, "-"},
		{`CREATE VIRTUAL TABLE t /* the table */ USING fts5(a, 'b,)' , tokenize='rec')`, "-"},
		{`CREATE VIRTUAL TABLE "a ""using"" fts5(x, tokenize='no')" USING fts5(a, tokenize='rec z')`, "-"},
		// Comments before and after an argument are no part of it.
		{"CREATE VIRTUAL TABLE t USING fts5(a, -- the title\n\tb, /* how it is cut */ tokenize='rec x' -- as rec\n\t, content='posts' /* from, posts) */)", "posts"},
		{"CREATE VIRTUAL TABLE t USING fts5( /* one */ a -- the last\n)", "-"},
		{"CREATE VIRTUAL TABLE t USING fts5(a, tokenize='rec' -- which\n\t)", "-"},
		{"CREATE VIRTUAL TABLE t USING fts5/* the module */(a, tokenize='rec y')", "-"},
		{"CREATE VIRTUAL TABLE t-- the name\nUSING fts5--the module\n(a, tokenize='rec')", "-"},
		// SQLite takes a byte order mark for white space.
		{"CREATE VIRTUAL TABLE t USING fts5(a, /* how */ \uFEFFtokenize='rec z'\uFEFF)", "-"},
	} {
		got = nil
		if _, err := db.Exec(c.stmt); err != nil {
			t.Fatalf("%s: %v", c.stmt, err)
		}
		var name, made string
		if err := db.QueryRow(`SELECT name, sql FROM sqlite_schema WHERE sql LIKE 'CREATE VIRTUAL%'`).Scan(&name, &made); err != nil {
			t.Fatal(err)
		}
		// FTS5 makes the tokenizer as it is first needed.
		if _, err := db.Exec("INSERT INTO `" + strings.ReplaceAll(name, "`", "``") + "`(a) VALUES ('x')"); err != nil && c.content == "-" {
			t.Fatalf("%s: %v", c.stmt, err)
		}
		table, err := ftstable.Parse(made)
		if err != nil {
			t.Fatalf("%s: %v", made, err)
		}
		if !slices.Equal(table.Tokenize, got) {
			t.Errorf("%d: %s\n\tParse reads the tokenizer %q, FTS5 %q", i, made, table.Tokenize, got)
		}
		content := "-"
		if table.HasContent {
			content = table.Content
		}
		if content != c.content {
			t.Errorf("%d: %s\n\tcontent is %q, want %q", i, made, content, c.content)
		}
		// The statement with other words makes the table with them.
		drop(t, db, name)
		got = nil
		again := table.WithTokenize("rec", "new", "it's")
		if _, err := db.Exec(again); err != nil {
			t.Fatalf("%s: %v", again, err)
		}
		db.Exec("INSERT INTO `" + strings.ReplaceAll(name, "`", "``") + "`(a) VALUES ('x')")
		if want := []string{"rec", "new", "it's"}; !slices.Equal(got, want) {
			t.Errorf("%d: %s\n\tFTS5 reads the tokenizer %q", i, again, got)
		}
		if t2, err := ftstable.Parse(again); err != nil || !slices.Equal(t2.Tokenize, got) || t2.HasContent != table.HasContent || t2.Content != table.Content {
			t.Errorf("%d: %s\n\tread again: %+v, %v", i, again, t2, err)
		}
		drop(t, db, name)
	}
}

func drop(t *testing.T, db *sql.DB, name string) {
	t.Helper()
	if _, err := db.Exec("DROP TABLE `" + strings.ReplaceAll(name, "`", "``") + "`"); err != nil {
		t.Fatal(err)
	}
}

// A table without the option has no words, and gets the option at its end.
func TestNoTokenize(t *testing.T) {
	table, err := ftstable.Parse(`CREATE VIRTUAL TABLE t USING fts5(a, b)`)
	if err != nil || table.Tokenize != nil || table.HasContent {
		t.Fatalf("%+v, %v", table, err)
	}
	if got, want := table.WithTokenize("chinese1"), `CREATE VIRTUAL TABLE t USING fts5(a, b, tokenize='chinese1')`; got != want {
		t.Errorf("got %s", got)
	}
}

// What is not the statement of an FTS5 table, or cannot be read for sure, is
// an error.
func TestNotRead(t *testing.T) {
	for _, stmt := range []string{
		``,
		`CREATE TABLE t(a)`,
		`CREATE VIRTUAL TABLE t USING rtree(id, a, b)`,
		`CREATE VIRTUAL TABLE t USING fts5`,
		`CREATE VIRTUAL TABLE t USING fts5(a, tokenize='x'`,
		`CREATE VIRTUAL TABLE t USING fts5(a, tokenize= /* which */ 'x')`,
		`CREATE VIRTUAL TABLE t USING fts5(a, tokenize='x' /* does not end )`,
		`CREATE VIRTUAL TABLE t USING fts5(a, tokenize='x' y)`,
		`CREATE VIRTUAL TABLE t USING fts5(a, tokenize='"x"')`,
	} {
		if table, err := ftstable.Parse(stmt); err == nil {
			t.Errorf("%s: read as %+v", stmt, table)
		}
	}
}
