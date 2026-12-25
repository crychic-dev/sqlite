// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package search

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/liustack/sqlite"
)

func openDB(t testing.TB, setup string) *sql.DB {
	t.Helper()
	db, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	exec(t, db, setup)
	return db
}

func exec(t testing.TB, db *sql.DB, q string, args ...any) {
	t.Helper()
	if _, err := db.Exec(q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

const table = `CREATE VIRTUAL TABLE ft USING fts5(x, tokenize='multilingual1')`

// texts opens a database whose table ft has the texts, from rowid 1.
func texts(t testing.TB, texts ...string) *sql.DB {
	t.Helper()
	db := openDB(t, table)
	for _, s := range texts {
		exec(t, db, `INSERT INTO ft VALUES (?)`, s)
	}
	return db
}

// find gives the hits as "rowid:match".
func find(t testing.TB, db Querier, q Query) string {
	t.Helper()
	if q.Table == "" {
		q.Table = "ft"
	}
	hits, err := Find(context.Background(), db, q)
	if err != nil {
		t.Fatalf("%q: %v", q.Text, err)
	}
	s := make([]string, len(hits))
	for i, h := range hits {
		s[i] = fmt.Sprintf("%d:%s", h.RowID, h.Match)
	}
	return strings.Join(s, " ")
}

func TestLevels(t *testing.T) {
	db := texts(t,
		"北京大学的图书馆每天开放",    // 1
		"北京大学图书馆在海淀",      // 2
		"大学里的学生会",         // 3
		"天气很好",            // 4
		"the iphone case", // 5
	)
	for text, want := range map[string]string{
		"北京大学图书馆":     "2:phrase 1:some 3:some",
		"图书馆 北京大学":    "2:all 1:all 3:some",
		"大学生会":        "3:all 1:some 2:some",
		"iPhone":      "5:phrase",
		"case iphone": "5:all",
		"iphone 手机":   "5:some",
		"没有这几个字":      "",
	} {
		if got := find(t, db, Query{Text: text}); !sameHits(got, want) {
			t.Errorf("%s: %q, want %q", text, got, want)
		}
	}
}

// sameHits compares two results of find, the hits of match some in any
// order: in a table this small their scores say little.
func sameHits(a, b string) bool {
	sorted := func(s string) []string {
		f := strings.Fields(s)
		i := slices.IndexFunc(f, func(s string) bool { return strings.HasSuffix(s, ":some") })
		if i >= 0 {
			slices.Sort(f[i:])
		}
		return f
	}
	return slices.Equal(sorted(a), sorted(b))
}

// A character alone is in the index only at the end of a run: what was typed
// must find it anywhere.
func TestCharacterAlone(t *testing.T) {
	db := texts(t, "第5条规定", "2010年的北京", "iPhone手机壳", "喝茶", "茶叶", "台北101大楼", "お茶会")
	for text, want := range map[string]string{
		"第5条":     "1",
		"2010年":   "2",
		"iPhone手": "3",
		"茶":       "4 5 7",
		"台北101":   "6",
		"101大":    "6",
		"お茶":      "7",
	} {
		hits, err := Find(t.Context(), db, Query{Table: "ft", Text: text})
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, h := range hits {
			if h.Match == Phrase {
				ids = append(ids, fmt.Sprint(h.RowID))
			}
		}
		slices.Sort(ids)
		if got := strings.Join(ids, " "); got != want {
			t.Errorf("%s: %s, want %s", text, got, want)
		}
	}
}

// No text is an error, whatever a person types.
func TestAnyText(t *testing.T) {
	db := texts(t, "你好世界", "hello world")
	for text, want := range map[string]string{
		"":              "",
		"   ":           "",
		"!!":            "",
		"👋":             "",
		"\x00":          "",
		"\xff\xfe":      "",
		"你好 👋":          "1:phrase",
		"hello\x00!!":   "2:phrase",
		`"hello`:        "2:phrase",
		`hello" OR "x`:  "2:some",
		"hello AND NOT": "2:some",
		"x:hello*":      "2:some",
		"NEAR(hello, 2": "2:some",
		"^hello + -":    "2:phrase",
		"'; DROP TABLE": "",
	} {
		if got := find(t, db, Query{Text: text}); !sameHits(got, want) {
			t.Errorf("%q: %q, want %q", text, got, want)
		}
		var n int
		if err := db.QueryRow(`SELECT count(*) FROM ft WHERE ft MATCH ?`, expr(t, text)).Scan(&n); err != nil {
			t.Errorf("Expr(%q) = %s: %v", text, expr(t, text), err)
		}
	}
}

func FuzzFind(f *testing.F) {
	db := texts(f, "北京大学图书馆 the iphone case", "Привет мир หนังสือ")
	for _, s := range []string{"北京", `"`, "a\x00b", "第5条*", "\xf0\x9f", "é́́", "ß ﬁ ㍿", "00 0 0"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		if _, err := Find(t.Context(), db, Query{Table: "ft", Text: s}); err != nil {
			t.Errorf("%q: %v", s, err)
		}
		text := ""
		for _, p := range snippet(t, s, s, 0) {
			text += p.Text
		}
		if text != s {
			t.Errorf("the parts of %q are %q", s, text)
		}
		snippet(t, s, s, 5)
	})
}

// A pasted text counts to its 64th word.
func TestLongText(t *testing.T) {
	db := texts(t, strings.Repeat("北京大学", 100))
	for _, text := range []string{strings.Repeat("北京大学", 100_000), strings.Repeat("a b ", 100_000), strings.Repeat("x", 1_000_000)} {
		c := cut(text, false)
		if len(c.terms) > maxTerms || len(c.pieces) > maxTerms || len(c.phrase(quote)) > 2_000_000 {
			t.Errorf("%d words, %d pieces", len(c.terms), len(c.pieces))
		}
		start := time.Now()
		find(t, db, Query{Text: text})
		if d := time.Since(start); d > 2*time.Second {
			t.Errorf("%.10s... took %v", text, d)
		}
	}
	if got := find(t, db, Query{Text: strings.Repeat("北京大学", 50)}); got != "1:phrase" {
		t.Errorf("got %q", got)
	}
}

func TestIn(t *testing.T) {
	db := openDB(t, table+`; CREATE TABLE posts(id INTEGER PRIMARY KEY, tenant INT, state TEXT);
		INSERT INTO posts VALUES (1, 1, 'ok'), (2, 2, 'ok'), (3, 1, 'gone'), (4, 1, 'ok');
		INSERT INTO ft(rowid, x) VALUES (1, 'red apple'), (2, 'red apple'), (3, 'red apple'), (4, 'red pear')`)
	for name, q := range map[string]Query{
		"question":  {In: `SELECT id FROM posts WHERE tenant = ? AND state = ?`, Args: []any{1, "ok"}},
		"numbered":  {In: `SELECT id FROM posts WHERE state = ?2 AND tenant = ?1 AND ?1 > 0`, Args: []any{1, "ok"}},
		"named":     {In: `SELECT id FROM posts WHERE state = :state AND tenant = :t`, Args: []any{sql.Named("state", "ok"), sql.Named("t", 1)}},
		"or":        {In: `SELECT id FROM posts WHERE id = 1 OR id = 4`},
		"comment":   {In: `SELECT id FROM posts WHERE tenant = 1 AND state = 'ok' -- the live ones`},
		"values":    {In: `VALUES (1), (4)`},
		"with null": {In: `SELECT NULL UNION ALL SELECT 1 UNION ALL SELECT 4`},
	} {
		for text, want := range map[string]string{"red apple": "1:phrase 4:some", "red 苹果": "4:some 1:some"} {
			q.Text = text
			if got := find(t, db, q); got != want {
				t.Errorf("%s, %s: %q, want %q", name, text, got, want)
			}
		}
	}
	for name, q := range map[string]Query{
		"too few":  {In: `SELECT id FROM posts WHERE tenant = ? AND state = ?`, Args: []any{1}},
		"too many": {In: `SELECT id FROM posts WHERE tenant = ?`, Args: []any{1, 2}},
	} {
		q.Table, q.Text = "ft", "red"
		if hits, err := Find(t.Context(), db, q); err == nil {
			t.Errorf("%s arguments: %v and no error", name, hits)
		}
	}
}

// A filter that allows many rows must not run the search once for each.
func TestInLarge(t *testing.T) {
	db := openDB(t, table+`; CREATE TABLE posts(id INTEGER PRIMARY KEY, tenant INT);
		WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 20000)
			INSERT INTO posts SELECT i, i % 2 FROM n;
		INSERT INTO ft(rowid, x) SELECT id, 'w' || (id % 7) || ' 北京w' || (id % 5) FROM posts`)
	start := time.Now()
	hits, err := Find(t.Context(), db, Query{Table: "ft", Text: "w1 w2 北京", In: `SELECT id FROM posts WHERE tenant = ?`, Args: []any{1}})
	if err != nil || len(hits) != 20 {
		t.Fatalf("%d hits, %v", len(hits), err)
	}
	// One search takes about 10 ms, and one for each row allowed minutes.
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("took %v", d)
	}
	for _, h := range hits {
		if h.RowID%2 != 1 {
			t.Errorf("row %d is not allowed", h.RowID)
		}
	}
}

// Pages hold each row once, in the order of one long page.
func TestPages(t *testing.T) {
	db := openDB(t, table)
	for i := range 300 {
		exec(t, db, `INSERT INTO ft VALUES (?)`, []string{"北京大学图书馆", "图书馆在北京大学", "北京的天气", "大学生活", "红茶"}[i%5]+strings.Repeat(" 字", i%7))
	}
	all, err := Find(t.Context(), db, Query{Table: "ft", Text: "北京大学图书馆", Limit: 1000})
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 100 {
		t.Fatalf("%d hits", len(all))
	}
	seen := map[int64]bool{}
	for i, h := range all {
		if seen[h.RowID] {
			t.Errorf("row %d is there twice", h.RowID)
		}
		seen[h.RowID] = true
		if i > 0 && h.Match < all[i-1].Match {
			t.Errorf("hit %d is %v after %v", i, h.Match, all[i-1].Match)
		}
	}
	var pages []Hit
	for {
		page, err := Find(t.Context(), db, Query{Table: "ft", Text: "北京大学图书馆", Limit: 7, Offset: len(pages)})
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		pages = append(pages, page...)
	}
	if !slices.Equal(pages, all) {
		t.Errorf("the pages differ from one long page")
	}
}

func TestWeights(t *testing.T) {
	db := openDB(t, `CREATE VIRTUAL TABLE ft USING fts5(title, note UNINDEXED, body, tokenize='multilingual1');
		INSERT INTO ft VALUES ('北京大学', '', '学校'), ('学校', '北京大学', '北京大学'), ('天气', '北京的大学', '晴')`)
	if got := find(t, db, Query{Text: "北京大学", Weights: []float64{10, 0, 1}}); got != "1:phrase 2:phrase" {
		t.Errorf("title first: %s", got)
	}
	if got := find(t, db, Query{Text: "北京大学", Weights: []float64{1, 0, 10}}); got != "2:phrase 1:phrase" {
		t.Errorf("body first: %s", got)
	}
	// The third level, whose score is made here, has the weights too.
	if got := find(t, db, Query{Text: "北京大学 苹果", Weights: []float64{10, 0, 1}}); got != "1:some 2:some" {
		t.Errorf("title first, some: %s", got)
	}
	if got := find(t, db, Query{Text: "北京大学 苹果", Weights: []float64{1, 0, 10}}); got != "2:some 1:some" {
		t.Errorf("body first, some: %s", got)
	}
}

// Every way FTS5 keeps the text works, also not keeping it.
func TestKindsOfTable(t *testing.T) {
	for name, setup := range map[string]string{
		"own":         table,
		"external":    `CREATE TABLE posts(id INTEGER PRIMARY KEY, x TEXT); CREATE VIRTUAL TABLE ft USING fts5(x, content='posts', content_rowid='id', tokenize='multilingual1'); CREATE TRIGGER ai AFTER INSERT ON posts BEGIN INSERT INTO ft(rowid, x) VALUES (new.id, new.x); END`,
		"contentless": `CREATE VIRTUAL TABLE ft USING fts5(x, content='', tokenize='multilingual1')`,
		"porter":      `CREATE VIRTUAL TABLE ft USING fts5(x, tokenize='porter multilingual1')`,
		"no sizes":    `CREATE VIRTUAL TABLE ft USING fts5(x, columnsize=0, tokenize='multilingual1')`,
		"odd name":    "CREATE VIRTUAL TABLE ft USING fts5(`a``\"b c`, tokenize = \"MULTILINGUAL1\")",
	} {
		db := openDB(t, setup)
		into := "ft"
		if name == "external" {
			into = "posts(x)"
		}
		for _, s := range []string{"北京大学图书馆", "北京的天气", "books"} {
			exec(t, db, `INSERT INTO `+into+` VALUES (?)`, s)
		}
		if got := find(t, db, Query{Text: "北京图书馆"}); got != "1:some 2:some" {
			t.Errorf("%s: %s", name, got)
		}
		if name == "porter" {
			if got := find(t, db, Query{Text: "book"}); got != "3:phrase" {
				t.Errorf("%s: %s", name, got)
			}
		}
	}
}

func TestWrongUse(t *testing.T) {
	db := openDB(t, table+`; CREATE VIRTUAL TABLE plain USING fts5(x); CREATE TABLE t(x)`)
	for want, q := range map[string]Query{
		"Table is empty":      {Text: "a"},
		"no such table: nope": {Table: "nope", Text: "a"},
		`table plain: the tokenizer "" is neither multilingual1 nor chinese1`: {Table: "plain", Text: "a"},
		"table t: not an FTS5 table":                                          {Table: "t", Text: "a"},
		"2 weights for the 1 columns":                                         {Table: "ft", Text: "a", Weights: []float64{1, 2}},
		"weight -1":                                                           {Table: "ft", Text: "a", Weights: []float64{-1}},
		"Limit -1 and Offset 0":                                               {Table: "ft", Text: "a", Limit: -1},
	} {
		_, err := Find(t.Context(), db, q)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%+v: %v, want %q", q, err, want)
		}
	}
	// An empty table.
	if got := find(t, db, Query{Text: "北京大学"}); got != "" {
		t.Errorf("an empty table gives %q", got)
	}
}

// parts gives a snippet with its hits in brackets.
func parts(p []Part) string {
	s := ""
	for _, p := range p {
		if p.Hit {
			s += "[" + p.Text + "]"
		} else {
			s += p.Text
		}
	}
	return s
}

func TestSnippet(t *testing.T) {
	for _, c := range []struct {
		text, query string
		size        int
		want        string
	}{
		{"我在北京大学的图书馆", "北京大学 图书馆", 0, "我在[北京大学]的[图书馆]"},
		{"第5条规定", "第5条", 0, "[第5条]规定"},
		{"喝茶和茶叶", "茶", 0, "喝[茶]和[茶]叶"},
		{"The iPhone Case", "iphone", 0, "The [iPhone] Case"},
		{"臺北的<b>天氣</b>", "台北天气", 0, "[臺北]的<b>[天氣]</b>"},
		{"nothing here", "北京", 0, "nothing here"},
		{"nothing here at all", "北京", 12, "nothing here…"},
		{"", "北京", 10, ""},
		{"one two three four five six seven eight nine ten", "seven", 20, "…six [seven] eight…"},
		{"一二三四五六七八九十北京大学甲乙丙丁戊己庚辛壬癸", "北京大学", 8, "…九十[北京大学]甲乙…"},
	} {
		if got := parts(snippet(t, c.text, c.query, c.size)); got != c.want {
			t.Errorf("Snippet(%q, %q, %d) = %q, want %q", c.text, c.query, c.size, got, c.want)
		}
	}
}

func TestVarint(t *testing.T) {
	for want, b := range map[uint64][]byte{
		0: {0}, 127: {0x7f}, 128: {0x81, 0}, 1<<64 - 1: {0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff},
	} {
		if v, n := varint(append(b, 0x55)); v != want || n != len(b) {
			t.Errorf("% x: %d in %d bytes, want %d", b, v, n, want)
		}
	}
	if _, n := varint([]byte{0x81}); n != 0 {
		t.Error("a varint cut short has a length")
	}
}

// A word in most rows is left out of the search for some of the words, as it
// says little. When the others are in few rows, or in none that In allows, it
// is what finds the rest.
func TestCommonWord(t *testing.T) {
	db := openDB(t, table+`; CREATE TABLE posts(id INTEGER PRIMARY KEY, tenant INT)`)
	exec(t, db, `WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2000) INSERT INTO posts SELECT i, i % 2 FROM n`)
	exec(t, db, `INSERT INTO ft(rowid, x) SELECT id, CASE WHEN tenant THEN 'golang 教程' ELSE 'golang 泛型' END FROM posts`)
	if got := find(t, db, Query{Text: "golang 手机壳", Limit: 2}); got != "2000:some 1999:some" {
		t.Errorf("a word of every row and one of none: %q", got)
	}
	if got := find(t, db, Query{Text: "golang rust", Limit: 2}); got != "2000:some 1999:some" {
		t.Errorf("a word of every row and one of none, between spaces: %q", got)
	}
	q := Query{Text: "golang 泛型", Limit: 2, In: "SELECT id FROM posts WHERE tenant = ?", Args: []any{1}}
	if got := find(t, db, q); got != "1999:some 1997:some" {
		t.Errorf("a word that In leaves no row of: %q", got)
	}
}

// FTS5 writes how many rows and words the table has as the transaction
// commits. A search in the transaction that fills the table finds the same
// rows as one after it.
func TestInTransaction(t *testing.T) {
	db := openDB(t, table)
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for _, s := range []string{"北京的天气", "上海的天气", "北京大学"} {
		if _, err := tx.Exec(`INSERT INTO ft VALUES (?)`, s); err != nil {
			t.Fatal(err)
		}
	}
	const want = "1:some 2:some 3:some"
	if got := find(t, tx, Query{Text: "北京 上海"}); !sameHits(got, want) {
		t.Errorf("in the transaction: %q, want %q", got, want)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := find(t, db, Query{Text: "北京 上海"}); !sameHits(got, want) {
		t.Errorf("after it: %q, want %q", got, want)
	}
}

// The rows with the text as it was typed come first, before shorter ones
// with its words in another order.
func TestAsTyped(t *testing.T) {
	long := " and a good many more words, so that the row is the longer of the two by far"
	for text, other := range map[string]string{
		"3.14":       "see 14 and 3",
		"2026-12-23": "on 23 in 2026 room 12",
		"new york":   "York has new parks",
		"foo_bar":    "bar foo",
		"北京 大学":      "大学在北京",
		"北京、上海":      "上海和北京",
	} {
		db := texts(t, other, text+long)
		if got := find(t, db, Query{Text: text}); got != "2:phrase 1:all" {
			t.Errorf("%s: %q", text, got)
		}
	}
}

// A character that is folded into several words is found by Expr too.
func TestExprFindsItself(t *testing.T) {
	db := openDB(t, table)
	for _, s := range []string{"2½kg", "¼cup", "50㎧", "3㏂", "㍿トヨタ", "北㍿", "①Install", "第½章", "5℃以下"} {
		exec(t, db, `DELETE FROM ft`)
		exec(t, db, `INSERT INTO ft VALUES (?)`, s)
		var n int
		if err := db.QueryRow(`SELECT count(*) FROM ft(?)`, expr(t, s)).Scan(&n); err != nil || n != 1 {
			t.Errorf("%s: %s finds %d rows, %v", s, expr(t, s), n, err)
		}
	}
}

// Find uses no name a table of the program could have.
func TestNames(t *testing.T) {
	db := openDB(t, `CREATE VIRTUAL TABLE best USING fts5(x, tokenize='multilingual1')`)
	exec(t, db, `INSERT INTO best VALUES ('北京的天气'), ('上海')`)
	if got := find(t, db, Query{Table: "best", Text: "北京 上海", In: "SELECT rowid FROM best"}); !sameHits(got, "1:some 2:some") {
		t.Errorf("%q", got)
	}
}

// A snippet neither starts nor ends between a letter and its marks, ำ of
// Thai and ຳ of Lao included, which Unicode does not call marks.
func TestSnippetKeepsMarks(t *testing.T) {
	for _, text := range []string{
		"ที่นี่มีน้ำดื่มสะอาดและที่นั่งสำหรับนักท่องเที่ยวทุกคนที่มาเยือนเมืองนี้ทำงานกำลังจำนวนน้ำตาล",
		"ຂ້ອຍກິນນ້ຳຢູ່ບ້ານທຳງານຈຳນວນຫຼາຍນ້ຳຕານແລະນ້ຳມັນຢູ່ເມືອງນີ້",
	} {
		for _, query := range []string{"น้ำดื่ม", "เมือง", "สะอาด", "ນ້ຳ", "ເມືອງ"} {
			for size := 4; size < 70; size++ {
				var b strings.Builder
				for _, p := range snippet(t, text, query, size) {
					b.WriteString(p.Text)
				}
				for _, piece := range strings.Split(b.String(), "…") {
					if piece == "" {
						continue
					}
					i := strings.Index(text, piece)
					first, _ := utf8.DecodeRuneInString(piece)
					next, _ := utf8.DecodeRuneInString(text[i+len(piece):])
					if joined(first) || i+len(piece) < len(text) && joined(next) {
						t.Errorf("%s, size %d: %q cuts a letter from its mark", query, size, piece)
					}
				}
			}
		}
	}
}

func expr(t testing.TB, text string) string {
	t.Helper()
	s, err := Expr("multilingual1", text)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func snippet(t testing.TB, text, query string, size int) []Part {
	t.Helper()
	p, err := Snippet("multilingual1", text, query, size)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// A table whose statement has comments between its columns is searched.
func TestTableWithComments(t *testing.T) {
	db := openDB(t, "CREATE VIRTUAL TABLE ft USING fts5(\n\ttitle, -- what the page is called\n\tbody, /* all of it */\n\ttokenize='multilingual1' -- every language\n)")
	exec(t, db, `INSERT INTO ft(rowid, title, body) VALUES (1, '北京', '我们明天去北京开会')`)
	hits, err := Find(t.Context(), db, Query{Table: "ft", Text: "北京"})
	if err != nil || len(hits) != 1 || hits[0].RowID != 1 {
		t.Fatalf("%+v, %v", hits, err)
	}
}
