// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package search

import (
	"database/sql"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/liustack/sqlite/chinese"
	ichinese "github.com/liustack/sqlite/internal/chinese"
)

const zhTable = `CREATE VIRTUAL TABLE ft USING fts5(x, tokenize='chinese1')`

// zhTexts opens a database whose table ft, of chinese1, has the texts, from
// rowid 1.
func zhTexts(t testing.TB, texts ...string) *sql.DB {
	t.Helper()
	db := openDB(t, zhTable)
	for _, s := range texts {
		exec(t, db, `INSERT INTO ft VALUES (?)`, s)
	}
	return db
}

// Each level of a table of chinese1, by example.
func TestChineseLevels(t *testing.T) {
	db := zhTexts(t,
		"美国总统布什访问北京",      // 1
		"他宣布什么时候出发",       // 2
		"奥地利经济学派的著作",      // 3
		"奥地利的经济，和学派无关",    // 4
		"文化上的交流",          // 5
		"两国的文化交流很多",       // 6
		"他微笑着写信",          // 7
		"我养了猫也养了狗",        // 8
		"猫狗大战",            // 9
		"管理的效率",           // 10
		"黄海、东海、南海",        // 11
		"海南的天气",           // 12
		"北京大学的图书馆",        // 13
		"北京大学图书馆在海淀",      // 14
		"the iPhone case", // 15
	)
	for text, want := range map[string]string{
		// One word: the rows cut into it, then those that only have its
		// characters side by side.
		"布什": "1:phrase 2:characters",
		// As typed and cut the same, then as typed and cut another way
		// (经济学 is a word, and row 3 has 经济 and 学派), then all the
		// words.
		"奥地利经济学": "3:phrase 4:some",
		"奥地利 学派": "3:all 4:all",
		// A long word is found by the words inside it, last.
		"文化交流": "6:phrase 5:some",
		// A word the dictionary does not have is its characters side by
		// side, and never one of them alone.
		"微信":   "",
		"猫狗":   "9:phrase",
		"猫 狗":  "9:all 8:all",
		"效率管理": "10:all",
		// Not across punctuation.
		"海南":          "12:phrase",
		"东海、南海":       "11:phrase",
		"东海 南海":       "11:phrase", // any punctuation is the same
		"北京大学图书馆":     "14:phrase 13:some 1:some",
		"图书馆 北京大学":    "13:all 14:all 1:some",
		"iPhone":      "15:phrase",
		"case iphone": "15:all",
		"iphone 手机":   "15:some",
		"没有这几个字":      "",
	} {
		if got := find(t, db, Query{Text: text}); !sameHits(got, want) {
			t.Errorf("%s: %q, want %q", text, got, want)
		}
	}
}

// A text found in a row as it is, whatever words the row was cut into: any
// stretch of a row, taken from one character to another, finds the row.
func TestChineseFindsWhatIsThere(t *testing.T) {
	rows := []string{
		"美国总统布什访问北京大学图书馆，并发表演讲。他宣布什么时候出发？",
		"奥地利经济学派的著作在过道里，台中有更多的人用微信发抖音",
		"東京都の天気は晴れです。今日は図書館に行きます、食べる物を買う",
		"서울특별시 도서관에서 책을 읽습니다 그리고 北京 에 갑니다",
		"ภาษาไทยไม่มีช่องว่างระหว่างคำ และ ຂ້ອຍກິນນ້ຳຢູ່ບ້ານ",
		"Go 1.27 发布了，iPhone手机壳和T恤都在打折：5℃以下，第5条规定",
		"臺灣的經濟學家說：「效率管理」很重要👍\u200b零宽\ufe0f字符\xff坏字节",
	}
	db := zhTexts(t, rows...)
	rng := rand.New(rand.NewPCG(1, 2))
	d := ichinese.Installed()
	for n := 0; n < 3000; n++ {
		id := rng.IntN(len(rows))
		// The characters of the row, as the index has them.
		var at []int
		tok := d.Tokenizer()
		for tok.Reset([]byte(rows[id]), false); tok.Next(); {
			if b, start, end := tok.Token(); !tok.Colocated() && string(b) != ichinese.Separator {
				at = append(at, start, end)
			}
		}
		i := rng.IntN(len(at) / 2)
		j := i + rng.IntN(min(12, len(at)/2-i))
		text := rows[id][at[2*i]:at[2*j+1]]
		hits, err := Find(t.Context(), db, Query{Table: "ft", Text: text, Limit: len(rows)})
		if err != nil {
			t.Fatalf("%q: %v", text, err)
		}
		found := Match(0)
		for _, h := range hits {
			if h.RowID == int64(id+1) {
				found = h.Match
			}
		}
		if found == 0 || found == Some {
			t.Errorf("%q of row %d is found as %v: %v", text, id+1, found, hits)
		}
	}
}

// A word of what was typed, given to FTS5 as a string, is the word again:
// otherwise the rows with the word would not be found by it.
func TestChineseWordsAreWords(t *testing.T) {
	d := ichinese.Installed()
	tok := d.Tokenizer()
	for _, text := range []string{
		"美国总统布什访问北京大学图书馆并发表演讲他宣布什么时候出发",
		"奥地利经济学派的著作在过道里台中有更多的人用微信发抖音",
		"中华人民共和国中央人民政府今天成立了研究生命的起源",
		"南京市长江大桥结婚的和尚未结婚的工信处女干事",
	} {
		for _, it := range d.Items(text, 0) {
			if it.Kind != ichinese.Word {
				continue
			}
			var got []string
			for tok.Reset([]byte(it.Text), true); tok.Next(); {
				b, _, _ := tok.Token()
				got = append(got, string(b))
			}
			if len(got) != 1 || got[0] != it.Text {
				t.Errorf("the word %s of %s is cut into %q as a string of a query", it.Text, text, got)
			}
		}
	}
}

func TestChineseAnyText(t *testing.T) {
	db := zhTexts(t, "你好世界", "hello world")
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
		"你\x00好":        "1:all",
		`你"好`:           "1:all",
		"你好\x01世界":      "1:all",
	} {
		if got := find(t, db, Query{Text: text}); !sameHits(got, want) {
			t.Errorf("%q: %q, want %q", text, got, want)
		}
		e, err := Expr("chinese1", text)
		if err != nil {
			t.Fatal(err)
		}
		var n int
		if err := db.QueryRow(`SELECT count(*) FROM ft WHERE ft MATCH ?`, e).Scan(&n); err != nil {
			t.Errorf("Expr(%q) = %s: %v", text, e, err)
		}
	}
	// A text with no end.
	long := strings.Repeat("北京大学图书馆", 3000) + strings.Repeat("ภาษาไทย", 3000)
	exec(t, db, `INSERT INTO ft VALUES (?)`, long)
	for _, text := range []string{long, long[len(long)/2:], strings.Repeat("x ", 5000)} {
		if _, err := Find(t.Context(), db, Query{Table: "ft", Text: text}); err != nil {
			t.Errorf("a long text: %v", err)
		}
	}
}

func FuzzChineseFind(f *testing.F) {
	db := zhTexts(f, "北京大学图书馆 the iphone case", "Привет мир หนังสือ 宣布什么")
	for _, s := range []string{"北京", `"`, "a\x00b", "布什", "\xf0\x9f", "é́́", "ß ﬁ ㍿", "00 0 0", "北京大学图书馆，看书"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		if _, err := Find(t.Context(), db, Query{Table: "ft", Text: s}); err != nil {
			t.Errorf("%q: %v", s, err)
		}
		p, err := Snippet("chinese1", s, s, 0)
		if err != nil {
			t.Fatal(err)
		}
		text := ""
		for _, p := range p {
			text += p.Text
		}
		if text != s {
			t.Errorf("the parts of %q are %q", s, text)
		}
		if _, err := Snippet("chinese1", s, s, 5); err != nil {
			t.Fatal(err)
		}
	})
}

func TestChineseSnippet(t *testing.T) {
	for _, c := range []struct {
		text, query string
		size        int
		want        string
	}{
		{"美国总统布什访问北京", "布什", 0, "美国总统[布什]访问北京"},
		{"他宣布什么时候出发", "布什", 0, "他宣[布什]么时候出发"},
		{"我在北京大学的图书馆", "北京大学 图书馆", 0, "我在[北京大学]的[图书馆]"},
		{"北京的大学和图书馆", "北京大学图书馆", 0, "[北京]的[大学]和[图书馆]"},
		{"文化上的交流", "文化交流", 0, "[文化]上的[交流]"},
		{"黄海、东海、南海", "海南", 0, "黄海、东海、南海"},
		{"臺北的<b>天氣</b>", "台北天气", 0, "[臺北]的<b>[天氣]</b>"},
		{"The iPhone Case, iphones", "iphone", 0, "The [iPhone] Case, iphones"},
		{"用微信发消息", "微信", 0, "用[微信]发消息"},
		{"nothing here", "北京", 0, "nothing here"},
		{"", "北京", 10, ""},
		{"一二三四五六七八九十北京大学甲乙丙丁戊己庚辛壬癸", "北京大学", 8, "…九十[北京大学]甲乙…"},
	} {
		p, err := Snippet("chinese1", c.text, c.query, c.size)
		if err != nil {
			t.Fatal(err)
		}
		if got := parts(p); got != c.want {
			t.Errorf("Snippet(%q, %q, %d) = %q, want %q", c.text, c.query, c.size, got, c.want)
		}
	}
}

// The words of the program count for what was typed as they do for the rows.
func TestChineseWords(t *testing.T) {
	set, err := chinese.Words("search", []string{"微信", "问界"})
	if err != nil {
		t.Fatal(err)
	}
	db := openDB(t, `CREATE VIRTUAL TABLE ft USING fts5(x, tokenize='porter chinese1 `+set+`')`)
	for _, s := range []string{"用微信发消息", "他微笑着写信", "微信支付和微信红包", "reading books"} {
		exec(t, db, `INSERT INTO ft VALUES (?)`, s)
	}
	for text, want := range map[string]string{
		"微信":   "3:phrase 1:phrase",
		"微信支付": "3:phrase 1:some",
		"book": "4:phrase",
	} {
		if got := find(t, db, Query{Text: text}); !sameHits(got, want) {
			t.Errorf("%s: %q, want %q", text, got, want)
		}
	}
	e, err := Expr("chinese1 "+set, "微信支付")
	if err != nil || e != `"微信" AND "支付"` {
		t.Errorf("Expr gives %s, %v", e, err)
	}
	if p, err := Snippet("chinese1 "+set, "他微笑着写信，用微信", "微信", 0); err != nil || parts(p) != "他微笑着写信，用[微信]" {
		t.Errorf("Snippet gives %q, %v", parts(p), err)
	}
	// The tokenizer of a table, and one the program names, must be there.
	for _, tokenize := range []string{"chinese1 search_000000000000", "unicode61", "", "chinese1 a b", "multilingual1 x"} {
		if _, err := Expr(tokenize, "x"); err == nil || !strings.HasPrefix(err.Error(), "search: ") {
			t.Errorf("Expr(%q): %v", tokenize, err)
		}
		if _, err := Snippet(tokenize, "x", "x", 0); err == nil {
			t.Errorf("Snippet(%q): %v", tokenize, err)
		}
	}
}

// In a large table a word that a quarter of the rows have does not choose
// the rows with some of the words, unless the other words find too few.
func TestChineseCommonWord(t *testing.T) {
	db := openDB(t, zhTable)
	exec(t, db, `WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2000)
		INSERT INTO ft(rowid, x) SELECT i, CASE WHEN i % 3 = 0 THEN '是，是，是' WHEN i <= 500 THEN '北京的天气今天很好，适合出门散步和看书，晚上可能有小雨' ELSE '上海' END FROM n`)
	// 是 is in a third of the rows and 北京 in a quarter: the rows of 北京
	// are enough, and none with only 是 is among them.
	hits, err := Find(t.Context(), db, Query{Table: "ft", Text: "北京 是 广州", Limit: 300})
	if err != nil || len(hits) != candidates {
		t.Fatalf("%d hits, %v", len(hits), err)
	}
	for _, h := range hits {
		if h.Match != Some || h.RowID%3 == 0 || h.RowID > 500 {
			t.Fatalf("a hit %+v", h)
		}
	}
	// 是 alone, with a word no row has: it finds its rows.
	if got := find(t, db, Query{Text: "是 广州", Limit: 2}); got != "1998:some 1995:some" {
		t.Errorf("a word of a third of the rows and one of none: %q", got)
	}
}

// What was typed counts up to its 64th character, and a character of a
// script that writes marks on its letters is the letter with its marks, as
// the table has it: a long run is cut between characters, and what stands
// after other words is not dropped.
func TestChineseLongRun(t *testing.T) {
	const thai = "นี่มีน้ำดื่มสะอาดให้ผู้เข้าร่วมทุกคนได้ดื่มกันอย่างเพียงพอตลอดทั้งวันนี้และพรุ่งนี้ด้วย"
	db := zhTexts(t, thai, "iPhone 15", "iPhone 15 "+thai)
	ctx := t.Context()
	// Every stretch of the row finds the row, wherever the 64th character falls.
	runes := []rune(thai)
	for from := range 20 {
		text := string(runes[from:])
		res, err := Find(ctx, db, Query{Table: "ft", Text: text})
		if err != nil {
			t.Fatal(err)
		}
		if len(res) == 0 {
			t.Errorf("from %d: %q finds nothing", from, text)
		}
	}
	res, err := Find(ctx, db, Query{Table: "ft", Text: "iPhone 15 " + thai})
	if err != nil {
		t.Fatal(err)
	}
	if len(res) == 0 || res[0].RowID != 3 {
		t.Errorf("the row that has all of it is not first: %+v", res)
	}
}
