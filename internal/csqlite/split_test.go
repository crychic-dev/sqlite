// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package csqlite

import (
	"slices"
	"strings"
	"testing"
)

// Split cuts text where sqlite3_complete says a statement ends: not at a
// ';' in a string, an identifier, a comment or the body of a trigger.
func TestSplit(t *testing.T) {
	for _, tc := range []struct {
		sql   string
		stmts []string
		rest  string
	}{
		{"", nil, ""},
		{"SELECT 1", nil, "SELECT 1"},
		{"SELECT 1;", []string{"SELECT 1;"}, ""},
		{"SELECT 1; SELECT 2;\n", []string{"SELECT 1;", " SELECT 2;"}, "\n"},
		{"SELECT ';'; SELECT \"a;b\" FROM t; SELECT 2", []string{"SELECT ';';", ` SELECT "a;b" FROM t;`}, " SELECT 2"},
		{"SELECT 1 -- a;b\n; /* c;d */ SELECT 2;", []string{"SELECT 1 -- a;b\n;", " /* c;d */ SELECT 2;"}, ""},
		{"CREATE TRIGGER r AFTER INSERT ON t BEGIN INSERT INTO u VALUES (1); DELETE FROM u; END; SELECT 1;",
			[]string{"CREATE TRIGGER r AFTER INSERT ON t BEGIN INSERT INTO u VALUES (1); DELETE FROM u; END;", " SELECT 1;"}, ""},
		{"CREATE TRIGGER r AFTER INSERT ON t BEGIN INSERT INTO u VALUES (1);", nil, "CREATE TRIGGER r AFTER INSERT ON t BEGIN INSERT INTO u VALUES (1);"},
		{";;", []string{";", ";"}, ""},
		{"SELECT 'a", nil, "SELECT 'a"},
	} {
		stmts, rest, err := Split(tc.sql)
		if err != nil {
			t.Fatalf("%q: %v", tc.sql, err)
		}
		if !slices.Equal(stmts, tc.stmts) || rest != tc.rest {
			t.Errorf("Split(%q) = %q, %q, want %q, %q", tc.sql, stmts, rest, tc.stmts, tc.rest)
		}
	}
}

// Text longer than the shadow stack takes is split as any other.
func TestSplitLong(t *testing.T) {
	one := "INSERT INTO t VALUES ('" + strings.Repeat("x", 1000) + "');"
	sql := strings.Repeat(one, 3000)
	stmts, rest, err := Split(sql)
	if err != nil {
		t.Fatal(err)
	}
	if len(stmts) != 3000 || rest != "" || stmts[2999] != one {
		t.Fatalf("%d statements, rest %q", len(stmts), rest)
	}
}
