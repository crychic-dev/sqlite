// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package csqlite

import (
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

// Split cuts text where sqlite3_complete says a statement ends: not at a
// ';' in a string, an identifier, a comment or the body of a trigger.
func TestSplit(t *testing.T) {
	for _, tc := range []struct {
		sql      string
		stmts    []string
		rest     string
		complete bool
	}{
		{"", nil, "", false},
		{"SELECT 1", nil, "SELECT 1", false},
		{"SELECT 1;", []string{"SELECT 1;"}, "", true},
		{"SELECT 1; SELECT 2;\n", []string{"SELECT 1;", " SELECT 2;"}, "\n", true},
		{"SELECT ';'; SELECT \"a;b\" FROM t; SELECT 2", []string{"SELECT ';';", ` SELECT "a;b" FROM t;`}, " SELECT 2", false},
		{"SELECT 1 -- a;b\n; /* c;d */ SELECT 2;", []string{"SELECT 1 -- a;b\n;", " /* c;d */ SELECT 2;"}, "", true},
		{"CREATE TRIGGER r AFTER INSERT ON t BEGIN INSERT INTO u VALUES (1); DELETE FROM u; END; SELECT 1;",
			[]string{"CREATE TRIGGER r AFTER INSERT ON t BEGIN INSERT INTO u VALUES (1); DELETE FROM u; END;", " SELECT 1;"}, "", true},
		{"CREATE TRIGGER r AFTER INSERT ON t BEGIN INSERT INTO u VALUES (1);", nil, "CREATE TRIGGER r AFTER INSERT ON t BEGIN INSERT INTO u VALUES (1);", false},
		{";;", []string{";", ";"}, "", true},
		{"SELECT 'a", nil, "SELECT 'a", false},
		{"SELECT 1; -- done", []string{"SELECT 1;"}, " -- done", true},
		{"SELECT 1; /* not done", []string{"SELECT 1;"}, " /* not done", false},
	} {
		stmts, rest, complete, err := Split(tc.sql)
		if err != nil {
			t.Fatalf("%q: %v", tc.sql, err)
		}
		if !slices.Equal(stmts, tc.stmts) || rest != tc.rest || complete != tc.complete {
			t.Errorf("Split(%q) = %q, %q, %v, want %q, %q, %v", tc.sql, stmts, rest, complete, tc.stmts, tc.rest, tc.complete)
		}
	}
}

// Text longer than the shadow stack takes is split as any other.
func TestSplitLong(t *testing.T) {
	one := "INSERT INTO t VALUES ('" + strings.Repeat("x", 1000) + "');"
	sql := strings.Repeat(one, 3000)
	stmts, rest, _, err := Split(sql)
	if err != nil {
		t.Fatal(err)
	}
	if len(stmts) != 3000 || rest != "" || stmts[2999] != one {
		t.Fatalf("%d statements, rest %q", len(stmts), rest)
	}
}

func TestKeywords(t *testing.T) {
	words, err := Keywords()
	if err != nil {
		t.Fatal(err)
	}
	if len(words) < 140 || !slices.Contains(words, "SELECT") || !slices.Contains(words, "WITHOUT") || slices.Contains(words, "NAME") {
		t.Fatalf("%d keywords: %v", len(words), words)
	}
}

// ends gives only the ';' outside strings, quoted names and comments, as
// the tokenizer of sqlite3_complete reads them: a statement with many ';'
// in its strings is read once, not once for each.
func TestEnds(t *testing.T) {
	sql := "INSERT INTO t VALUES " + strings.Repeat("('a;b', \"c;d\", [e;f], `g;h`), /* i;j */ -- k;l\n", 2000) + "(1);"
	if got := ends(sql); !slices.Equal(got, []int{len(sql) - 1}) {
		t.Fatalf("ends: %d positions, want only the last", len(got))
	}
	for _, tc := range []struct {
		sql  string
		ends []int
	}{
		{"a;b;", []int{1, 3}},
		{"'a;''b;';", []int{8}},
		{"'a;", nil},
		{"/* ; */;", []int{7}},
		{"/* ;", nil},
		{"- -;", []int{3}},
		{"/;", []int{1}},
		{"-- ;\n;", []int{5}},
		{"-- ;", nil},
		{"[;];", []int{3}},
	} {
		if got := ends(tc.sql); !slices.Equal(got, tc.ends) {
			t.Errorf("ends(%q) = %v, want %v", tc.sql, got, tc.ends)
		}
	}
}

// Split gives what it gave when it asked sqlite3_complete at every ';', on
// text made of pieces that hold ';' in every place.
func TestSplitAsBefore(t *testing.T) {
	pieces := []string{";", "SELECT 1", "'a;b'", "'", "\"x;\"", "\"", "[y;]", "[", "`z;`", "`", "/* c; */", "/*", "*/", "-- d;\n", "--", "\n", " ",
		"CREATE TRIGGER r AFTER INSERT ON t BEGIN", "END", "SELECT 2;", "''", "-", "/"}
	r := rand.New(rand.NewPCG(3, 4))
	for range 20000 {
		var b strings.Builder
		for range 1 + r.IntN(8) {
			b.WriteString(pieces[r.IntN(len(pieces))])
		}
		sql := b.String()
		stmts, rest, complete, err := Split(sql)
		if err != nil {
			t.Fatal(err)
		}
		wantStmts, wantRest, wantComplete := splitEvery(t, sql)
		if !slices.Equal(stmts, wantStmts) || rest != wantRest || complete != wantComplete {
			t.Fatalf("Split(%q) = %q, %q, %v, want %q, %q, %v", sql, stmts, rest, complete, wantStmts, wantRest, wantComplete)
		}
	}
}

// splitEvery is Split as it was: sqlite3_complete at every ';'.
func splitEvery(t *testing.T, sql string) ([]string, string, bool) {
	var stmts []string
	from := 0
	for i := 0; i < len(sql); i++ {
		if sql[i] != ';' {
			continue
		}
		done, err := Complete(sql[from : i+1])
		if err != nil {
			t.Fatal(err)
		}
		if done {
			stmts = append(stmts, sql[from:i+1])
			from = i + 1
		}
	}
	complete, err := Complete(sql)
	if err != nil {
		t.Fatal(err)
	}
	return stmts, sql[from:], complete
}
