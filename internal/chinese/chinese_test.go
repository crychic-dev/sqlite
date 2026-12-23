// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package chinese

import (
	"slices"
	"strings"
	"testing"

	"github.com/liustack/sqlite/internal/chinese/jieba"
)

var chinese1 = New(jieba.Dict())

type token struct {
	text       string
	start, end int
	colocated  bool
}

func cut(d *Dict, text string, query bool) []token { return cutWith(d.Tokenizer(), text, query) }

func cutWith(t *Tokenizer, text string, query bool) (out []token) {
	for t.Reset([]byte(text), query); t.Next(); {
		w, start, end := t.Token()
		out = append(out, token{string(w), start, end, t.Colocated()})
	}
	return out
}

// show writes the words of a position with + between them, and | for
// Separator.
func show(ts []token) string {
	var b strings.Builder
	for i, w := range ts {
		if w.colocated {
			b.WriteByte('+')
		} else if i > 0 {
			b.WriteByte(' ')
		}
		if w.text == Separator {
			w.text = "|"
		}
		b.WriteString(w.text)
	}
	return b.String()
}

// Every rule, by example. What a text gives here never changes.
func TestRules(t *testing.T) {
	for _, c := range []struct{ name, text, want string }{
		{"one way to cut", "宣布什么", "宣+宣布 布 什+什么 么"},
		{"words inside a word", "北京大学图书馆", "北+北京+北京大学+北京大学图书馆 京 大+大学 学 图+图书+图书馆 书+书馆 馆"},
		{"beside each other", "奥地利经济学派", "奥+奥地利 地+地利 利 经+经济 济 学+学派 派"},
		{"not in the dictionary", "用微信发抖音", "用 微 信 发+发抖 抖 音"},
		{"in the dictionary and never cut", "过道很窄", "过 道 很+很窄 窄"},
		{"one character", "茶", "茶"},
		{"traditional", "臺灣大學圖書館", "台+台湾+台湾大学 湾 大+大学 学 图+图书+图书馆 书+书馆 馆"},
		{"folded to no simplified character", "管理", "筦+筦理 理"},
		{"none", "，。 ", ""},
		{"empty", "", ""},

		{"letters and digits", "iPhone15手机壳", "iphone15 手+手机 机 壳"},
		{"letters inside a word of jieba", "穿T恤", "穿 t 恤"},
		{"between letters", "Go语言v1.27发布", "go 语+语言 言 v1 27 发+发布 布"},
		{"accents", "Café时间", "cafe 时+时间 间"},

		{"kana", "食べる物", "食 べ る 物"},
		{"kana with a mark", "か\u3099き", "が き"},
		{"japanese", "コーヒーは東京都で", "コ ー ヒ ー は 东+东京+东京都 京+京都 都 で"},
		{"korean", "한국어 문서", "한 국 어 | 문 서"},
		{"korean in letters", "\u1112\u1161\u11AB국", "한 국"},
		{"thai", "ภาษาไทยที่นี่", "ภ า ษ า ไ ท ย ที่ นี่"},
		{"a mark that stays", "北\u0E35京大学", "北\u0E35 京 大+大学 学"},
		{"a mark that does not", "北\u302A京", "北+北京 京"},
		{"iteration mark", "人々〇", "人 々 〇"},

		{"separator", "黄海、东海、南海", "黄+黄海 海 | 东+东海 海 | 南+南海 海"},
		{"one for many", "（海）……  南！", "海 | 南"},
		{"any script", "東京都、カナダ", "东+东京+东京都 京+京都 都 | カ ナ ダ"},
		{"none beside letters", "海，a，南 b 京", "海 a 南 b 京"},
		{"symbol", "海😀南", "海 | 南"},
		{"control", "海\x00南\x01北", "海 | 南 | 北"},
		{"not UTF-8", "海\xFF南\xE5\x8C", "海 | 南"},
		{"mark on a separator", "海 \u0301南", "海 | 南"},
		{"zero width space", "北\u200B京", "北+北京 京"},
		{"variation selector", "北\uFE00京\U000E0100", "北+北京 京"},
		{"soft hyphen", "北\u00AD京", "北+北京 京"},
		{"newline", "北\n京", "北 | 京"},

		{"one character for four", "㍿です", "株+株式会社 式 会+会社 社 で す"},
		{"in parentheses", "北㈱京", "北 | 株 | 京"},
		{"radical", "⼤学", "大+大学 学"},
		{"compatibility", "\uF9FD", "什"},
		{"plane 2", "在𠀋野", "在 𠀋 野"},
		{"plane 2 for plane 0", "在𠮷野家", "在 吉+吉野+吉野家 野 家"},
		{"han to come", "\U0003FFF0大学", "\U0003FFF0 大+大学 学"},
	} {
		if got := show(cut(chinese1, c.text, false)); got != c.want {
			t.Errorf("%s: %q gives\n %s, want\n %s", c.name, c.text, got, c.want)
		}
	}
}

func TestQuery(t *testing.T) {
	for _, c := range []struct{ name, text, want string }{
		{"a word", "布什", "布什"},
		{"a long word", "北京大学图书馆", "北京大学图书馆"},
		{"no word", "北京大学图书馆看书", "北 京 大 学 图 书 馆 看 书"},
		{"in the dictionary and never cut", "过道", "过 道"},
		{"in the dictionary and never cut", "更多", "更 多"},
		{"spaces around", " 布什\t", "布什"},
		{"punctuation around", "，布什。", "布什"},
		{"a separator inside", "布，什", "布 | 什"},
		{"traditional", "北京大學", "北京大学"},
		{"variation selectors", "布\uFE00什\U000E0100", "布什"},
		{"zero width space", "布\u200B什", "布什"},
		{"㍿", "㍿", "株式会社"},
		{"letters", "SQLite", "sqlite"},
		{"letters beside a word", "布什a", "布 什 a"},
		{"words with a space", "布什 访华", "布 什 | 访 华"},
		{"other scripts", "食べる", "食 べ る"},
		{"kana beside a word", "大学で", "大 学 で"},
		{"one character", "茶", "茶"},
		{"nothing", "。", ""},
	} {
		if got := show(cut(chinese1, c.text, true)); got != c.want {
			t.Errorf("%s: %q gives %s, want %s", c.name, c.text, got, c.want)
		}
	}
}

// matches tells whether FTS5 finds the text by the string: the words of the
// string at positions after each other.
func matches(d *Dict, text, query string) bool {
	at, positions := map[string][]int{}, 0
	for _, w := range cut(d, text, false) {
		if !w.colocated {
			positions++
		}
		at[w.text] = append(at[w.text], positions)
	}
	q := cut(d, query, true)
	if len(q) == 0 {
		return false
	}
	for _, p := range at[q[0].text] {
		if !slices.ContainsFunc(q, func(w token) bool {
			p++
			return !slices.Contains(at[w.text], p-1)
		}) {
			return true
		}
	}
	return false
}

func TestMatch(t *testing.T) {
	for _, c := range []struct {
		text, query string
		want        bool
	}{
		{"宣布什么", "布什", false},
		{"布什访华", "布什", true},
		{"过道很窄", "过道", true},
		{"更多的人", "更多", true},
		{"住在台中", "臺中", true},
		{"黄海、东海、南海", "海南", false},
		{"黄海、东海、南海", "海，南", true},
		{"海南", "海南", true},
		{"海南", "海，南", false},
		{"都市、カナダ", "市カナ", false},
		{"食べる物", "食べ", true},
		{"食べる物", "べる物", true},
		{"北京大学图书馆", "图书馆", true},
		{"北京大学图书馆", "北京大学", true},
		{"北京大学图书馆", "京大", true},
	} {
		if got := matches(chinese1, c.text, c.query); got != c.want {
			t.Errorf("%q finds %q: %v, want %v", c.query, c.text, got, c.want)
		}
	}
}

func TestOffsets(t *testing.T) {
	want := []token{
		{"a", 0, 1, false}, {"北", 1, 7, false}, {"北京", 1, 10, true}, {"京", 7, 10, false},
		{Separator, 10, 13, false},
		{"株", 13, 16, false}, {"株式会社", 13, 16, true}, {"式", 13, 16, false},
		{"会", 13, 16, false}, {"会社", 13, 16, true}, {"社", 13, 16, false},
		{Separator, 16, 16, false}, {"株", 16, 19, false}, {Separator, 19, 19, false}, {"か", 19, 22, false},
	}
	if got := cut(chinese1, "a北\uFE00京，㍿㈱か。", false); !slices.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
	if got := cut(chinese1, " 北\uFE00京，", true); !slices.Equal(got, []token{{"北京", 1, 10, false}}) {
		t.Errorf("got %v", got)
	}
}

func TestItems(t *testing.T) {
	kinds := map[Kind]string{Letters: "", Word: "w:", Chars: "c:"}
	for text, want := range map[string]string{
		"布什":         "w:布什",
		"北京大学图书馆":    "w:北京大学图书馆(北京 北京大学 大学 图书 图书馆 书馆)",
		"管理微信":       "w:筦理 c:微信",
		"更多":         "c:更多",
		"猫 狗":        "c:猫 c:狗",
		"iPhone手机":   "iphone w:手机",
		"我用微信 GPT5。": "c:我用微信 gpt5",
		"微信カード，食べ物":  "c:微信カード c:食べ物",
		"哈哈哈哈":       "w:哈哈哈哈(哈哈 哈哈哈)",
		"，":          "",
	} {
		var got []string
		for _, i := range chinese1.Items(text, 0) {
			s := kinds[i.Kind] + i.Text
			if len(i.Inside) > 0 {
				s += "(" + strings.Join(i.Inside, " ") + ")"
			}
			got = append(got, s)
		}
		if s := strings.Join(got, " "); s != want {
			t.Errorf("%q gives %s, want %s", text, s, want)
		}
	}
	items := chinese1.Items("用 微\uFE00信，臺灣", 0)
	for i, want := range [][2]int{{0, 3}, {4, 13}, {16, 22}} {
		if got := [2]int{items[i].Start, items[i].End}; got != want {
			t.Errorf("item %d is at %d, want %d", i, got, want)
		}
	}
}

// Items with a limit counts as the index does: a run of letters is one, a
// letter with its marks is one, and a word that does not fit is left out.
func TestItemsLimit(t *testing.T) {
	text := func(items []Item) string {
		var s []string
		for _, it := range items {
			s = append(s, it.Text)
		}
		return strings.Join(s, "|")
	}
	for _, c := range []struct {
		typed string
		most  int
		want  string
	}{
		{"iphone 15 北京大学", 0, "iphone|15|北京大学"},
		{"iphone 15 北京大学", 2, "iphone|15"},
		{"iphone 15 北京大学", 5, "iphone|15"},
		{"iphone 15 北京大学", 6, "iphone|15|北京大学"},
		{"ทั้งวัน", 2, "ทั้ง"},
		{"x ทั้งวัน", 2, "x|ทั้"},
	} {
		if got := text(chinese1.Items(c.typed, c.most)); got != c.want {
			t.Errorf("Items(%q, %d) = %q, want %q", c.typed, c.most, got, c.want)
		}
	}
}
