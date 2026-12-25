// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package search

import (
	"math/rand/v2"
	"os"
	"strings"
	"testing"
)

// porterWords are words that take every rule of Porter: stems and suffixes
// side by side, and strings of letters drawn at random, of 1 to 70 letters.
func porterWords() []string {
	stems := []string{"", "a", "b", "y", "ab", "by", "sky", "tr", "cat", "hop", "fil", "fail", "sing", "agre", "conflat", "troubl", "siz", "gener", "rat", "form", "relat", "condit", "valen", "hesit", "digit", "vietnam", "predic", "electr", "hope", "goodn", "adjust", "depend", "adopt", "homolog", "communism", "activ", "bowdler", "effect", "probat", "rate", "cease", "controll", "roll", "univers", "oscill", "news", "ion", "settings", "decid", "flight", "book", "io"}
	suffixes := []string{"", "s", "es", "ies", "sses", "ss", "eed", "ed", "ing", "at", "bl", "iz", "y", "ational", "tional", "enci", "anci", "izer", "logi", "bli", "alli", "entli", "eli", "ousli", "ization", "ation", "ator", "alism", "iveness", "fulness", "ousness", "aliti", "iviti", "biliti", "icate", "ative", "alize", "iciti", "ical", "ful", "ness", "al", "ance", "ence", "er", "ic", "able", "ible", "ant", "ement", "ment", "ent", "ion", "sion", "tion", "ou", "ism", "ate", "iti", "ous", "ive", "ize", "e", "ll", "le"}
	var words []string
	for _, s := range stems {
		for _, a := range suffixes {
			for _, b := range []string{"", "s", "ed", "ing", "ly", "e"} {
				if w := s + a + b; w != "" {
					words = append(words, w)
				}
			}
		}
	}
	r := rand.New(rand.NewPCG(1, 2))
	const letters = "aeiouyybcdlmnrsttsszxw"
	for range 200000 {
		b := make([]byte, 1+r.IntN(12)+r.IntN(2)*r.IntN(60))
		for i := range b {
			b[i] = letters[r.IntN(len(letters))]
		}
		words = append(words, string(b))
	}
	if b, err := os.ReadFile("/usr/share/dict/words"); err == nil {
		for _, w := range strings.Fields(strings.ToLower(string(b))) {
			if strings.Trim(w, "abcdefghijklmnopqrstuvwxyz") == "" {
				words = append(words, w)
			}
		}
	}
	return words
}

// stem gives for each word what the porter tokenizer of FTS5 gives.
func TestPorterIsFTS5s(t *testing.T) {
	db := openDB(t, `CREATE VIRTUAL TABLE p USING fts5(x, tokenize='porter ascii', detail=column);
		CREATE VIRTUAL TABLE v USING fts5vocab(p, instance)`)
	words := porterWords()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for i, w := range words {
		if _, err := tx.Exec(`INSERT INTO p(rowid, x) VALUES (?, ?)`, i+1, w); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(`SELECT doc, term FROM v`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	n, bad := 0, 0
	for rows.Next() {
		var doc int
		var term string
		if err := rows.Scan(&doc, &term); err != nil {
			t.Fatal(err)
		}
		n++
		if got := stem(words[doc-1]); got != term && bad < 20 {
			bad++
			t.Errorf("%q: %q, FTS5 gives %q", words[doc-1], got, term)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if n != len(words) {
		t.Fatalf("%d words, %d terms", len(words), n)
	}
	t.Logf("%d words", n)
}

// On a table of porter, Snippet marks the words that have the stem of a word
// looked for, as FTS5 finds them.
func TestSnippetStems(t *testing.T) {
	for _, c := range []struct{ tokenize, text, query, want string }{
		{"porter multilingual1", "I booked two flights and decided to go", "book flight decide", "I [booked] two [flights] and [decided] to go"},
		{"porter chinese1", "I booked two flights 我们决定了", "book 决定", "I [booked] two flights 我们[决定]了"},
		{"porter chinese1 camelcase", "the NewDetectorConfig settings", "detectors setting", "the New[Detector]Config [settings]"},
		{"porter multilingual1 camelcase", "the NewDetectorConfig settings", "new detectors config", "the [NewDetectorConfig] settings"},
		{"multilingual1", "I booked two flights", "book flight", "I booked two flights"},
	} {
		pieces, err := Snippet(c.tokenize, c.text, c.query, 200)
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
		if b.String() != c.want {
			t.Errorf("%s, %q: %s, want %s", c.tokenize, c.query, b.String(), c.want)
		}
	}
}
