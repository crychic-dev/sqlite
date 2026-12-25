// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package search

import (
	"context"
	"fmt"
	"math"
	"strings"
	"testing"
)

// With CountWords each hit says how many of the words of the text it has,
// as the table cuts them, and of how many.
func TestCountWords(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		tokenize string
		rows     []string
		text     string
		want     string
	}{
		{"multilingual1", []string{"sqlite on a server", "sqlite notes", "a server", "nothing"}, "sqlite server", "1:all 2/2, 3:some 1/2, 2:some 1/2"},
		{"multilingual1", []string{"sqlite on a server"}, "SQLite", "1:phrase 1/1"},
		{"multilingual1", []string{"北京大学", "北京的大学", "大学"}, "北京大学", "1:phrase 3/3, 2:some 2/3, 3:some 1/3"},
		{"multilingual1", []string{"sqlite sqlite", "sqlite"}, "sqlite sqlite server", "1:some 1/2, 2:some 1/2"},
		{"chinese1", []string{"美国总统布什访问北京", "他宣布什么时候出发"}, "布什 出发", "2:characters 1/2, 1:some 1/2"},
		{"chinese1", []string{"北京大学的图书馆", "北京的大学"}, "北京大学 图书馆", "1:all 2/2, 2:some 0/2"},
	} {
		db := openDB(t, `CREATE VIRTUAL TABLE ft USING fts5(x, tokenize='`+c.tokenize+`')`)
		for _, s := range c.rows {
			exec(t, db, `INSERT INTO ft VALUES (?)`, s)
		}
		hits, err := Find(ctx, db, Query{Table: "ft", Text: c.text, CountWords: true, Limit: math.MaxInt32})
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, h := range hits {
			got = append(got, fmt.Sprintf("%d:%v %d/%d", h.RowID, h.Match, h.Matched, h.Words))
		}
		if g := strings.Join(got, ", "); g != c.want {
			t.Errorf("%s %q: %s, want %s", c.tokenize, c.text, g, c.want)
		}
		// Without it, nothing is counted.
		hits, err = Find(ctx, db, Query{Table: "ft", Text: c.text})
		if err != nil {
			t.Fatal(err)
		}
		for _, h := range hits {
			if h.Words != 0 || h.Matched != 0 {
				t.Errorf("%s %q: counted without CountWords: %+v", c.tokenize, c.text, h)
			}
		}
	}
}
