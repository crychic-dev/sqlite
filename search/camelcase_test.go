// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package search

import (
	"slices"
	"strings"
	"testing"
)

// Find, Snippet and Expr on tables that cut words written in camelCase.
func TestCamelCase(t *testing.T) {
	rows := []string{
		"call NewDetectorConfig now",      // 1
		"the detector is new",             // 2
		"newdetectorconfig in lower case", // 3
		"I dropped my phone",              // 4
		"the iphone case",                 // 5
		"用 HTTPServer 处理请求",               // 6
	}
	for _, tokenize := range []string{"multilingual1 camelcase", "chinese1 camelcase"} {
		t.Run(tokenize, func(t *testing.T) {
			db := openDB(t, `CREATE VIRTUAL TABLE ft USING fts5(x, tokenize='`+tokenize+`')`)
			for _, s := range rows {
				exec(t, db, `INSERT INTO ft VALUES (?)`, s)
			}
			for text, want := range map[string]string{
				"detector":              "1:phrase 2:phrase",
				"NewDetectorConfig":     "1:phrase 3:phrase",
				"DetectorConfig":        "1:phrase",
				"newdetectorconfig":     "1:phrase 3:phrase",
				"iPhone":                "5:phrase",
				"iPhone 手机":             "5:some",
				"HTTPServer":            "6:phrase",
				"server":                "6:phrase",
				"NewDetectorConfig now": "1:phrase 3:some",
			} {
				if got := find(t, db, Query{Text: text}); !sameSet(got, want) {
					t.Errorf("%s: %q, want %q", text, got, want)
				}
			}
			for _, c := range []struct{ text, query, want string }{
				{rows[0], "detector", "call New[Detector]Config now"},
				{rows[0], "NewDetectorConfig", "call [NewDetectorConfig] now"},
				{rows[0], "DetectorConfig", "call New[DetectorConfig] now"},
				{rows[0], "newdetectorconfig", "call [NewDetectorConfig] now"},
				{rows[3], "iPhone", rows[3]},
				{rows[4], "iPhone", "the [iphone] case"},
				{rows[5], "server", "用 HTTP[Server] 处理请求"},
			} {
				p, err := Snippet(tokenize, c.text, c.query, 0)
				if err != nil {
					t.Fatal(err)
				}
				if got := parts(p); got != c.want {
					t.Errorf("Snippet(%q, %q) = %q, want %q", c.text, c.query, got, c.want)
				}
			}
			if got, err := Expr(tokenize, "NewDetectorConfig"); err != nil || got != `("new detector config" OR "newdetectorconfig")` {
				t.Errorf("Expr gives %s, %v", got, err)
			}
		})
	}
}

// sameSet compares two results of find in any order.
func sameSet(a, b string) bool {
	x, y := strings.Fields(a), strings.Fields(b)
	slices.Sort(x)
	slices.Sort(y)
	return slices.Equal(x, y)
}

func TestUnknownArgument(t *testing.T) {
	for _, tokenize := range []string{"multilingual1 foo", "multilingual1 camelcase foo", "porter multilingual1 foo"} {
		if _, err := Expr(tokenize, "x"); err == nil || !strings.Contains(err.Error(), "does not know the argument") {
			t.Errorf("%s: %v", tokenize, err)
		}
	}
	if _, err := Expr("MULTILINGUAL1 CamelCase", "x"); err != nil {
		t.Error(err)
	}
}

// What codex found in the review of camelcase.
func TestCamelCaseReview(t *testing.T) {
	for _, tokenize := range []string{"multilingual1 camelcase", "chinese1 camelcase"} {
		t.Run(tokenize, func(t *testing.T) {
			db := openDB(t, `CREATE VIRTUAL TABLE ft USING fts5(x, tokenize='`+tokenize+`')`)
			for _, s := range []string{"iphone case", "case for iPhone", "iPhone case"} {
				exec(t, db, `INSERT INTO ft VALUES (?)`, s)
			}
			// A row that writes the name in small letters has the text as typed.
			if got := find(t, db, Query{Text: "iPhone case"}); !sameSet(got, "1:phrase 3:phrase 2:all") {
				t.Errorf("iPhone case: %q", got)
			}
			// A name typed with its part, inside a longer name, is marked whole.
			p, err := Snippet(tokenize, "MyNewDetectorConfig", "NewDetectorConfig detector", 0)
			if err != nil {
				t.Fatal(err)
			}
			if got := parts(p); got != "My[NewDetectorConfig]" {
				t.Errorf("Snippet gives %q", got)
			}
		})
	}
	// A name that no longer fits ends what is looked for: no word after it
	// takes its place.
	expr, err := Expr("multilingual1 camelcase", strings.Repeat("w ", maxTerms-1)+"fooBar tail")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(expr, "tail") || strings.Contains(expr, "foo") {
		t.Errorf("Expr gives %s", expr)
	}
}
