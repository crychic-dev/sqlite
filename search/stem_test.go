// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package search

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"math"
	"strings"
	"testing"
)

// With the argument stem a word finds the rows with its stem, and in each
// Match the rows with the word as typed come first.
func TestStem(t *testing.T) {
	ctx := context.Background()
	rows := []string{
		"io.Reader reads bytes",  // 1
		"build for iOS",          // 2
		"the book",               // 3
		"two books",              // 4
		"booked a flight",        // 5
		"please wait",            // 6
		"pleas of guilty",        // 7
		"booking flights 北京大学",   // 8
		"NewDetectorConfig file", // 9
		"the detectors",          // 10
	}
	for _, tokenize := range []string{"multilingual1 stem", "chinese1 stem camelcase", "multilingual1 camelcase stem", "chinese1 STEM"} {
		db := openDB(t, `CREATE VIRTUAL TABLE ft USING fts5(x, tokenize='`+tokenize+`')`)
		for _, s := range rows {
			exec(t, db, `INSERT INTO ft VALUES (?)`, s)
		}
		camel := strings.Contains(tokenize, "camelcase")
		for _, c := range []struct{ text, want string }{
			{"iOS", "2:phrase 1:phrase"},
			{"io", "1:phrase 2:phrase"},
			{"books", "4:phrase 3:phrase 5:phrase 8:phrase"},
			{"book", "3:phrase 4:phrase 5:phrase 8:phrase"},
			{"please", "6:phrase"},
			{"pleas", "7:phrase"},
			{"book flight", "8:phrase 5:all 4:some 3:some"},
			{"booked flights", "8:phrase 5:all 4:some 3:some"},
			{"flights 北京大学", "8:phrase 5:some"},
			{"\x02book", "3:phrase 4:phrase 5:phrase 8:phrase"},
			{"detector", map[bool]string{true: "9:phrase 10:phrase", false: "10:phrase"}[camel]},
		} {
			hits, err := Find(ctx, db, Query{Table: "ft", Text: c.text, Limit: math.MaxInt32})
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, h := range hits {
				got = append(got, fmt.Sprintf("%d:%v", h.RowID, h.Match))
			}
			if g := strings.Join(got, " "); g != c.want {
				t.Errorf("%s %q: %s, want %s", tokenize, c.text, g, c.want)
			}
		}
		// SQL of its own finds the words as they are, and with Expr the
		// stems too.
		if got := ids(t, db, `SELECT rowid FROM ft WHERE ft MATCH 'books'`); got != "4" {
			t.Errorf("%s: MATCH books gives %s", tokenize, got)
		}
		expr, err := Expr(tokenize, "books")
		if err != nil {
			t.Fatal(err)
		}
		if got := ids(t, db, `SELECT rowid FROM ft WHERE ft MATCH ?`, expr); got != "3 4 5 8" {
			t.Errorf("%s: Expr %q gives %s", tokenize, expr, got)
		}
		hits, err := Find(ctx, db, Query{Table: "ft", Text: "book wait", CountWords: true})
		if err != nil || len(hits) == 0 || hits[0].Matched != 1 || hits[0].Words != 2 {
			t.Errorf("%s: CountWords %v %v", tokenize, hits, err)
		}
		if _, err := db.Exec(`INSERT INTO ft(ft, rank) VALUES ('integrity-check', 1)`); err != nil {
			t.Errorf("%s: %v", tokenize, err)
		}
		// FTS5 deletes a row by cutting its text again.
		if _, err := db.Exec(`DELETE FROM ft WHERE rowid % 2 = 0`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO ft(ft, rank) VALUES ('integrity-check', 1)`); err != nil {
			t.Errorf("%s: after deletes: %v", tokenize, err)
		}
		if got := ids(t, db, `SELECT rowid FROM ft WHERE ft MATCH ?`, expr); got != "3 5" {
			t.Errorf("%s: after deletes Expr gives %s", tokenize, got)
		}
	}
}

// ids gives the values of the first column of q, in order.
func ids(t *testing.T, db *sql.DB, q string, args ...any) string {
	t.Helper()
	rows, err := db.Query(q, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		got = append(got, s)
	}
	return strings.Join(got, " ")
}

// Four words and more on chinese1 are first asked as characters: with stem
// that also finds a row that has only the stem of a word.
func TestStemLoosest(t *testing.T) {
	db := openDB(t, `CREATE VIRTUAL TABLE ft USING fts5(x, tokenize='chinese1 stem')`)
	exec(t, db, `INSERT INTO ft VALUES ('北京 上海 red books'), ('北京 上海 red')`)
	hits, err := Find(context.Background(), db, Query{Table: "ft", Text: "北京 上海 red book"})
	if err != nil || len(hits) == 0 || hits[0].RowID != 1 || hits[0].Match != Phrase {
		t.Errorf("%v, %v", hits, err)
	}
}

func TestStemSnippetAndErrors(t *testing.T) {
	pieces, err := Snippet("chinese1 camelcase stem", "two books about NewDetectors", "book detector", 100)
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for _, p := range pieces {
		if p.Hit {
			b.WriteString("[" + p.Text + "]")
		} else {
			b.WriteString(p.Text)
		}
	}
	if b.String() != "two [books] about New[Detectors]" {
		t.Errorf("%s", b.String())
	}
	for _, tokenize := range []string{"porter multilingual1 stem", "porter chinese1 camelcase stem", "multilingual1 stem stem", "chinese1 camelcase stem camelcase"} {
		if _, err := Expr(tokenize, "books"); err == nil {
			t.Errorf("%s: no error", tokenize)
		}
	}
}

// The tokens of a table with stem are frozen: FTS5 deletes a row by cutting
// its text again.
func TestFrozenStem(t *testing.T) {
	texts := []string{
		"Running runners ran; the generalization of relational databases generalizes well. Flies, flying, flew. Agreed agreement agreeably.",
		"func parseHTTPRequest(r *http.Request) error { return NewDetectorConfig(r).validateSettings() } // settings.json, iOS, macOS, IPv4Addresses",
		"我们决定订两张机票 flights booked 北京大学 iPhone15Pro 问界M9 2024 caresses ponies cats feed agreed plastered motoring sing conflated troubling sized hopping tanned falling hissing fizzed failing filing happy sky",
		strings.Repeat("connections ", 50) + strings.Repeat("x", 70) + "s abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijkling",
	}
	h := sha256.New()
	for _, tokenize := range []string{"multilingual1 stem", "multilingual1 camelcase stem", "chinese1 stem", "chinese1 camelcase stem"} {
		db := openDB(t, `CREATE VIRTUAL TABLE ft USING fts5(x, tokenize='`+tokenize+`');
			CREATE VIRTUAL TABLE v USING fts5vocab(ft, instance)`)
		for _, s := range texts {
			exec(t, db, `INSERT INTO ft VALUES (?)`, s)
		}
		rows, err := db.Query(`SELECT doc, offset, term FROM v ORDER BY doc, offset, term`)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var doc, offset int
			var term string
			if err := rows.Scan(&doc, &offset, &term); err != nil {
				t.Fatal(err)
			}
			fmt.Fprintf(h, "%s %d %d %x\n", tokenize, doc, offset, term)
		}
		rows.Close()
	}
	if got := fmt.Sprintf("%x", h.Sum(nil))[:16]; got != "f7be924c348dabe4" {
		t.Errorf("the tokens of stem changed: %s", got)
	}
}

// One character can give several words (½ gives 1 and 2, ㋀ gives 1 and
// 月): each of them is asked for, and none is dropped.
func TestStemOneCharacterSeveralWords(t *testing.T) {
	ctx := context.Background()
	for _, tokenize := range []string{"multilingual1 stem", "chinese1 stem"} {
		db := openDB(t, `CREATE VIRTUAL TABLE ft USING fts5(x, tokenize='`+tokenize+`')`)
		exec(t, db, `INSERT INTO ft VALUES ('1 books'), ('1月 books'), ('1 2')`)
		for _, c := range []struct{ text, want string }{
			{"½", "3:phrase 1:some 2:some"},
			{"㋀ book", "2:phrase 1:some 3:some"},
		} {
			hits, err := Find(ctx, db, Query{Table: "ft", Text: c.text, Limit: 10})
			if err != nil {
				t.Fatalf("%s %q: %v", tokenize, c.text, err)
			}
			var got []string
			for _, h := range hits {
				got = append(got, fmt.Sprintf("%d:%v", h.RowID, h.Match))
			}
			if g := strings.Join(got, " "); g != c.want {
				t.Errorf("%s %q: %s, want %s", tokenize, c.text, g, c.want)
			}
		}
		if _, err := Expr(tokenize, "½ books"); err != nil {
			t.Errorf("%s: %v", tokenize, err)
		}
	}
}

// A name in camelCase and the same letters in small letters are two words:
// the order they are typed in changes nothing.
func TestCamelCaseAndSmallLettersAreTwoWords(t *testing.T) {
	ctx := context.Background()
	for _, tokenize := range []string{"multilingual1 camelcase", "multilingual1 camelcase stem"} {
		db := openDB(t, `CREATE VIRTUAL TABLE ft USING fts5(x, tokenize='`+tokenize+`')`)
		exec(t, db, `INSERT INTO ft VALUES ('book flight')`)
		for _, text := range []string{"bookFlight bookflight", "bookflight bookFlight"} {
			hits, err := Find(ctx, db, Query{Table: "ft", Text: text})
			if err != nil {
				t.Fatal(err)
			}
			if len(hits) != 1 || hits[0].Match != Some {
				t.Errorf("%s %q: %v", tokenize, text, hits)
			}
		}
	}
}

// Hit.Stem tells the rows found by the stems from those with the words as
// typed, in Phrase and All.
func TestHitStem(t *testing.T) {
	ctx := context.Background()
	for _, tokenize := range []string{"multilingual1 stem", "chinese1 stem", "chinese1 camelcase stem", "multilingual1"} {
		db := openDB(t, `CREATE VIRTUAL TABLE ft USING fts5(x, tokenize='`+tokenize+`')`)
		exec(t, db, `INSERT INTO ft VALUES ('build for iOS'), ('io.Reader'), ('setting 声音'), ('settings.json 声音'), ('声音 settings')`)
		on := strings.Contains(tokenize, "stem")
		for _, c := range []struct{ text, want string }{
			{"iOS", "1:phrase 2:phrase+stem"},
			{"setting 声音", "3:phrase 5:all+stem 4:all+stem"},
		} {
			hits, err := Find(ctx, db, Query{Table: "ft", Text: c.text, Limit: 10})
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, h := range hits {
				s := fmt.Sprintf("%d:%v", h.RowID, h.Match)
				if h.Stem {
					s += "+stem"
				}
				got = append(got, s)
			}
			want := c.want
			if !on {
				want = map[string]string{"iOS": "1:phrase", "setting 声音": "3:phrase"}[c.text]
			}
			if g := strings.Join(got, " "); !strings.HasPrefix(g, want) {
				t.Errorf("%s %q: %s, want %s", tokenize, c.text, g, want)
			}
		}
	}
}
