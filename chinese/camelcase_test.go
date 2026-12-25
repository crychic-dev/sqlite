// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package chinese

import (
	"strings"
	"testing"
)

// What FTS5 finds in a table that cuts words in camelCase, with either
// tokenizer, and that a delete leaves no word behind.
func TestCamelCase(t *testing.T) {
	rows := []string{
		"call NewDetectorConfig now",
		"the detector is new",
		"newdetectorconfig in lower case",
		"用 HTTPServer 处理请求",
		"getIDsByName 和 URLs",
	}
	for _, tokenize := range []string{"multilingual1 camelcase", "chinese1 camelcase", "porter multilingual1 camelcase"} {
		t.Run(tokenize, func(t *testing.T) {
			db := open(t)
			exec(t, db, "CREATE VIRTUAL TABLE t USING fts5(body, tokenize='"+tokenize+"')")
			for _, r := range rows {
				exec(t, db, "INSERT INTO t(body) VALUES (?)", r)
			}
			for _, c := range []struct{ match, want string }{
				{"detector", "1|2"},
				{"Detector", "1|2"},
				{"DetectorConfig", "1"},
				{"NewDetectorConfig", "1"},
				{"newdetectorconfig", "1|3"},
				{"Detect*", "1|2"},
				{"NewDet*", "1"},
				{"server", "4"},
				{"HTTPServer", "4"},
				{"http", "4"},
				{"ids", "5"},
				{"name", "5"},
				{"urls", "5"},
				{"getidsbyname", "5"},
				{`"call newdetectorconfig"`, "1"},
			} {
				if got := list(t, db, "SELECT rowid FROM t WHERE t MATCH ? ORDER BY rowid", c.match); got != c.want {
					t.Errorf("MATCH %q finds %q, want %q", c.match, got, c.want)
				}
			}
			if got := list(t, db, "SELECT highlight(t, 0, '[', ']') FROM t WHERE t MATCH 'detector' AND rowid = 1"); got != "call New[Detector]Config now" {
				t.Errorf("highlight gives %q", got)
			}
			check(t, db, "t")
			exec(t, db, "UPDATE t SET body = 'FooBar' WHERE rowid = 1")
			exec(t, db, "DELETE FROM t WHERE rowid > 1")
			check(t, db, "t")
			exec(t, db, "CREATE VIRTUAL TABLE v USING fts5vocab(t, 'row')")
			if got := list(t, db, "SELECT term FROM v ORDER BY term"); got != "bar|foo|foobar" {
				t.Errorf("the words left are %q, want bar|foo|foobar", got)
			}
		})
	}
	// Without the argument a word is one, as before.
	db := open(t)
	exec(t, db, "CREATE VIRTUAL TABLE t USING fts5(body, tokenize='multilingual1')")
	exec(t, db, "INSERT INTO t(body) VALUES (?)", rows[0])
	if got := list(t, db, "SELECT rowid FROM t WHERE t MATCH 'detector'"); got != "" {
		t.Errorf("multilingual1 alone finds detector in %q", got)
	}
}

// Rebuild reads camelcase as the driver does: in any case, it is the same
// tokenizer, and a table made so is left as it is.
func TestRebuildCamelCaseSpelling(t *testing.T) {
	db := open(t)
	// A table that keeps no text cannot be made again: Rebuild must see
	// there is nothing to do.
	exec(t, db, "CREATE VIRTUAL TABLE t USING fts5(body, content='', tokenize='Chinese1 CamelCase')")
	for _, args := range []string{"camelcase", "CAMELCASE"} {
		if err := Rebuild(t.Context(), db, "t", args); err != nil {
			t.Errorf("%q: %v", args, err)
		}
	}
	if err := Rebuild(t.Context(), db, "t", ""); err == nil {
		t.Error("a table with camelcase made again without it: no error for a table that keeps no text")
	}
}

// Rebuild reads the flags in any order, makes a table with stem, and refuses
// stem on a table with porter before its tokenizer.
func TestRebuildStem(t *testing.T) {
	db := open(t)
	exec(t, db, "CREATE VIRTUAL TABLE e USING fts5(body, content='', tokenize='chinese1 stem camelcase')")
	for _, args := range []string{"camelcase stem", "STEM camelcase", "stem camelcase"} {
		if err := Rebuild(t.Context(), db, "e", args); err != nil {
			t.Errorf("%q: %v", args, err)
		}
	}
	exec(t, db, "CREATE VIRTUAL TABLE t USING fts5(body, tokenize='chinese1 camelcase')")
	exec(t, db, "INSERT INTO t VALUES ('two books'), ('the book')")
	if err := Rebuild(t.Context(), db, "t", "camelcase stem"); err != nil {
		t.Fatal(err)
	}
	var sql string
	if err := db.QueryRow(`SELECT sql FROM sqlite_schema WHERE name = 't'`).Scan(&sql); err != nil || !strings.Contains(sql, "chinese1 camelcase stem") {
		t.Errorf("%q, %v", sql, err)
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM t WHERE t MATCH ?", "\"\x02book\"").Scan(&n); err != nil || n != 2 {
		t.Errorf("the stem of book: %d rows, %v", n, err)
	}
	exec(t, db, "CREATE VIRTUAL TABLE p USING fts5(body, tokenize='porter chinese1')")
	if err := Rebuild(t.Context(), db, "p", "stem"); err == nil {
		t.Error("stem on a table with porter: no error")
	}
}
