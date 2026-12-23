// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package multilingual

import (
	"bytes"
	"crypto/sha256"
	hexenc "encoding/hex"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

// Every rule, by example. What a text gives here never changes.
func TestRules(t *testing.T) {
	for _, c := range []struct{ name, text, want string }{
		// Scripts written without spaces.
		{"han", "北京大学", "北京 京大 大学 学"},
		{"one", "茶", "茶"},
		{"mixed scripts", "お茶会", "お茶 茶会 会"},
		{"long vowel", "コーヒー", "コー ーヒ ヒー ー"},
		{"iteration marks", "時々〆〇", "时々 々〆 〆〇 〇"},
		{"kana iteration", "いすゞ", "いす すゞ ゞ"},
		{"korean", "서울에서", "서울 울에 에서 서"},
		{"korean letters", "ㅋㅋ", "ㅋㅋ ㅋ"},
		{"thai", "ภาษาไทย", "ภา าษ ษา าไ ไท ทย ย"},
		{"thai marks", "ที่นี่", "ที่นี่ นี่"},
		{"thai repeat", "ๆก", "ๆก ก"},
		{"khmer", "ភាសា", "ភាសា សា"},
		{"lao", "ລາວ", "ລາ າວ ວ"},
		{"burmese", "မြန်မာ", "မြန် န်မာ မာ"},
		{"bopomofo", "ㄅㄧㄢˋ", "ㄅㄧ ㄧㄢ ㄢ"},
		{"yi", "ꆈꌠ", "ꆈꌠ ꌠ"},
		{"javanese", "ꦗꦮ", "ꦗꦮ ꦮ"},
		{"plane 2", "𠀋野家", "𠀋野 野家 家"},
		{"han to come", "\U0003FFF0京", "\U0003FFF0京 京"},
		{"beside digits", "台北101", "台北 北 101"},
		{"beside letters", "iPhone手机壳", "iphone 手机 机壳 壳"},
		{"punctuation", "北京。大学", "北京 京 大学 学"},
		{"middle dot", "マイケル・ジャクソン", "マイ イケ ケル ル ジャ ャク クソ ソン ン"},

		// Words.
		{"latin", "The quick, brown fox", "the quick brown fox"},
		{"digits", "iOS18 3.14", "ios18 3 14"},
		{"case in a word", "NewDetectorConfig", "newdetectorconfig"},
		{"hindi keeps signs", "भारत की भाषा", "भारत की भाषा"},
		{"virama", "विद्या", "विद्या"},
		{"bengali", "বাংলা ভাষা", "বাংলা ভাষা"},
		{"tamil", "தமிழ்", "தமிழ்"},
		{"telugu", "తెలుగు", "తెలుగు"},
		{"thaana", "ދިވެހި", "ދިވެހި"},
		{"tibetan", "བོད་སྐད", "བོད སྐད"},
		{"private use", "a\uE000b", "a\uE000b"},
		{"symbols", "a+b=c ❤️ 👨‍👩‍👧 $5", "a b c 5"},
		{"unassigned", "a\u0378b", "a b"},
		{"control characters", "a\x00b\nc", "a b c"},

		// Written apart and together.
		{"й", "Йод и\u0306од", "йод йод"},
		{"dakuten", "か\u3099 が か", "が が か"},
		{"handakuten", "は\u309Aん ぱん", "ぱん ん ぱん ん"},
		{"jamo", "\u1112\u1161\u11AB\u1100\u1173\u11AF 한글", "한글 글 한글 글"},
		{"syllable and jamo", "하\u11AB", "한"},
		{"old korean", "\u1112\u119E\u11AB", "\u1112\u119E\u11AB"},
		{"bengali vowel", "কো ক\u09C7\u09BE", "ক\u09C7\u09BE ক\u09C7\u09BE"},
		{"marks in another order", "ข\u0E48\u0E38 ข\u0E38\u0E48", "ข\u0E38\u0E48 ข\u0E38\u0E48"},
		{"thai tone first", "ท\u0E48\u0E35 ที่", "ท\u0E35\u0E48 ท\u0E35\u0E48"},
		{"thai am", "น้ำ น\u0E49\u0E4D\u0E32 น\u0E4D\u0E49\u0E32", strings.TrimSpace(strings.Repeat("น\u0E49\u0E4Dา า ", 3))},
		{"lao am", "ນ\u0EC9ຳ ນ\u0ECD\u0EC9າ", "ນ\u0EC9\u0ECDາ າ ນ\u0EC9\u0ECDາ າ"},

		// Compatibility forms.
		{"fullwidth", "ＡＢＣ１２３", "abc123"},
		{"halfwidth kana", "ｶﾞｷﾞｸﾞ ﾊﾟﾝ", "ガギ ギグ グ パン ン"},
		{"halfwidth jamo", "\uFFA1", "ㄱ"},
		{"kangxi radicals", "⼤⽅", "大方 方"},
		{"radicals", "⻄⻑", "西长 长"},
		{"compatibility han", "\uF900\U0002F800", "岂丽 丽"},
		{"ligatures", "ﬁle oﬃce", "file office"},
		{"math letters", "𝐇𝐞𝐥𝐥𝐨 ℝ", "hello r"},
		{"arabic forms", "ﻣﺮﺣﺒﺎ ﷲ", "مرحبا الله"},
		{"spacing harakat", "\uFE70 \uFE71 ا\uFE77ب", "اب"},
		{"kabushiki", "㍿トヨタ", "株式 式会 会社 社ト トヨ ヨタ タ"},
		{"parentheses", "㈱トヨタ", "株 トヨ ヨタ タ"},
		{"units", "5㎏ 25℃ 9㎡", "5kg 25 c 9m2"},
		{"squared kana", "㌔", "キロ ロ"},
		{"month", "㋀", "1 月"},
		{"era", "㍻", "平成 成"},
		{"superscripts", "m² H₂O xⁿ 1ª", "m2 h2o xn 1a"},
		{"roman", "Ⅳ ⅷ", "iv viii"},
		{"circled", "①Install ⑫号 ❸", "1 install 12 号 3"},
		{"circled letters", "Ⓐⓑ", "ab"},
		{"circled han", "㊙㊀", "秘一 一"},
		{"circled jamo", "㉠㉮", "ㄱ가 가"},
		{"fractions", "2½ ⅟", "2 1 2 1"},
		{"signs that separate", "iPhone™ №5 €3 ﷼", "iphone 5 3"},
		{"honorific", "النبيﷺقال", "النبي قال"},

		// Case and accents.
		{"french", "ÉCOLE Où garçon Œuvre", "ecole ou garcon oeuvre"},
		{"german", "Straße STRASSE ẞ Größe", "strasse strasse ss grosse"},
		{"vietnamese", "Đường phố Việt", "duong pho viet"},
		{"polish", "Łódź żółw", "lodz zolw"},
		{"turkish", "İstanbul ISPARTA ılık", "istanbul isparta ilik"},
		{"nordic", "Ærø Þór Ð", "aero thor d"},
		{"strokes and hooks", "ħ ŧ ɓ ƙ ɖ ȷ", "h t b k d j"},
		{"letters of their own", "ŋ ə ɛ ʒ ŋgə", "ŋ ə ɛ ʒ ŋgə"},
		{"stacked", "Z̷̢̛a̴l̸g̶o̷", "zalgo"},
		{"greek", "Αθήνα ΣΊΣΥΦΟΣ ᾳ", "αθηνα σισυφοσ α"},
		{"russian", "Ёлка ёж моско\u0301вский", "елка еж московский"},
		{"other cyrillic", "Їжак ў ќ ѓ ґ ӣ ӯ", "їжак ў ќ ѓ ґ ӣ ӯ"},
		{"accented cyrillic", "ѐ ѝ и\u0300", "е и и"},
		{"stress over й", "и\u0306\u0301 й\u0301", "й й"},
		{"ё and a breve", "ё\u0306 е\u0308\u0306", "е е"},
		{"ї with stress", "і\u0344", "ї"},
		{"titlo", "бг҃ъ", "бгъ"},
		{"armenian", "Հայ և", "հայ եւ"},
		{"georgian", "ᲡᲐ სა", "სა სა"},

		// Han characters that are one.
		{"traditional", "臺灣 繁體字", "台湾 湾 繁体 体字 字"},
		{"later", "乾隆 皇后 後來 著作 看著 裡面 公里", "干隆 隆 皇后 后 后来 来 着作 作 看着 着 里面 面 公里 里"},
		{"two simplified", "錢鍾書 钱锺书 項鍊 项链", "钱钟 钟书 书 钱钟 钟书 书 项炼 炼 项炼 炼"},
		{"characters kept apart", "联系 連系 具体 俱体 坏 坯", "联系 系 连系 系 具体 体 俱体 体 坏 坯"},
		{"their traditional forms", "聯繫 連接 壞 倶", "联系 系 连接 接 坏 俱"},
		{"new forms of Japanese", "広島 廣島 广岛 沢田 澤田 渡辺 渡邊 斎藤 齋藤", "广岛 岛 广岛 岛 广岛 岛 泽田 田 泽田 田 渡边 边 渡边 边 斋藤 藤 斋藤 藤"},
		{"new forms that are other characters", "芸 藝 欠 缺 缶 罐", "芸 艺 欠 缺 缶 罐"},
		{"variants", "群羣 峰峯 啓啟", "群群 群 峰峰 峰 启启 启"},

		// Arabic, Hebrew.
		{"alef", "أحمد إلى آب ٱل", "احمد الي اب ال"},
		{"harakat", "مُحَمَّد الرَّحْمٰن", "محمد الرحمن"},
		{"tatweel", "مـــرحبا", "مرحبا"},
		{"teh marbuta", "مدرسة", "مدرسه"},
		{"hamza stays", "مسؤول رئيس ماء", "مسؤول رئيس ماء"},
		{"hamza apart", "و\u0654 ي\u0654 ا\u0654 ی\u0654", "ؤ ئ ا ئ"},
		{"persian", "کتابی می\u200cخواهم خانهٔ خانۀ", "كتابي ميخواهم خانه خانه"},
		{"urdu", "ہے بھائی", "هے بھائي"},
		{"kurdish", "دە", "دە"},
		{"hebrew", "שָׁלוֹם שׁ צה״ל", "שלום ש צה ל"},
		{"syriac", "ܫܠܳܡܳܐ", "ܫܠܡܐ"},

		// Nukta: written or not in Hindi, a part of the letter in Bengali.
		{"devanagari nukta", "ज़रूरत क\u093Cलम \u0958लम लड़का", "जरूरत कलम कलम लडका"},
		{"bengali nukta", "\u09AF\u09BC \u09DF \u09AF", "\u09AF\u09BC \u09AF\u09BC \u09AF"},
		{"chandrabindu", "चाँद चांद", "चांद चांद"},
		{"hindi nasals", "हिन्दी हिंदी सम्बन्ध संबंध सम्बंध", "हिंदी हिंदी संबंध संबंध संबंध"},
		{"each group", "अङ्क अञ्चल अण्डा अन्त अम्ब", "अंक अंचल अंडा अंत अंब"},
		{"nasals that stay", "जन्म सम्मान अन्न उन्हें अन्य", "जन्म सम्मान अन्न उन्हें अन्य"},
		{"nasal first or last", "न्त भगवन् अन्\u094Dत अनत", "न्त भगवन् अन्\u094Dत अनत"},
		{"nasal of another group", "अन्क अम्त", "अन्क अम्त"},
		{"nasal and nukta", "अण्ड़ अण्\u095C अङ्\u0915\u093C अङ्\u200Dक", "अंड अंड अंक अंक"},
		{"nasal after a sign", "चिन्ता पाण्डे चिंंता", "चिंता पांडे चिंंता"},
		{"vedic accents", "अ॒ग्निमी॑ळे", "अग्निमीळे"},

		// Digits.
		{"arabic digits", "٢٠٢٦ ۲۰۲۶", "2026 2026"},
		{"digits of india", "२०२६ ২০২৬ ௨௦", "2026 2026 20"},
		{"thai digits", "ปี๒๕๖๙", "ปี 2569"},

		// Left out without a break.
		{"variation selector", "葛\U000E0100城", "葛城 城"},
		{"keycap", "1️⃣", "1"},
		{"soft hyphen", "auto\u00ADmatic", "automatic"},
		{"zero width", "foo\u200Bbar ក\u200Bខ \uFEFFx", "foobar កខ ខ x"},
		{"hangul filler", "\u3164a", "a"},
		{"mark on nothing", "\u0301 \u093E a", "a"},
		{"mark after a separator", "x-\u093Ey", "x y"},

		// Apostrophes.
		{"apostrophes", "м'ята мʼята м’ята Hawaiʻi", "м ята м ята м ята hawai i"},
		{"transcription", "Qurʾān rusʹ", "quran rus"},

		// Not UTF-8.
		{"cut in a character", "北\xE4\xBA", "北"},
		{"surrogates", "a\xED\xA0\x80b", "a b"},
		{"overlong", "a\xC1\x81b\xFFc", "a b c"},
		{"empty", "", ""},
	} {
		if got := strings.Join(words(cut(c.text, false)), " "); got != c.want {
			t.Errorf("%s: %q gives\n %q\nwant\n %q", c.name, c.text, got, c.want)
		}
		checkReference(t, c.text)
	}
}

// A query leaves out the last character of a run, unless it is the only one
// or a word comes later.
// TestSame holds texts that must find each other to the same words, and texts
// that must not to different ones.
func TestSame(t *testing.T) {
	for _, c := range [][]string{
		// Malayalam: the chillu letters and how they were typed before Unicode
		// 5.1, with a ZWJ. അവന് is the dative, to him, and becomes one word
		// with അവൻ, he, on purpose.
		{"അവൻ", "അവന്‍", "അവന്"},
		{"എന്റെ", "എൻ്റെ", "എന്‍റെ"},
		{"കേരളത്തിൽ", "കേരളത്തില്‍"},
		{"അവർ", "അവര്‍"},
		{"അവൾ", "അവള്‍"},
		{"കൺ", "കണ്‍"},
		{"വാൿ", "വാക്‍"},
		{"\u0D05\u0D54", "\u0D05\u0D2E\u0D4D"}, // chillu m, y and lll of old texts
		{"\u0D05\u0D55", "\u0D05\u0D2F\u0D4D"},
		{"\u0D05\u0D56", "\u0D05\u0D34\u0D4D"},
		{"\u0D05\u0D4E\u0D2A", "\u0D05ർ\u0D2A"}, // the dot reph, now written ർ
		{"ൽ്പ", "ല്പ"},

		// Japanese names and places.
		{"髙橋", "高橋", "高槗"},
		{"山﨑", "山崎", "山嵜"},
		{"渡邉", "渡邊", "渡辺", "渡边"},
		{"横濵", "横濱", "横浜", "横滨"},
		{"𠮷野家", "吉野家", "𠮷埜家"},
		{"中嶋", "中嶌", "中島"},
		{"栁澤", "柳沢"}, {"桒原", "桑原"}, {"冨士", "富士"}, {"舘野", "館野"}, {"峯岸", "峰岸"},
		{"渕上", "淵上"}, {"圡屋", "土屋"}, {"穐山", "秋山"}, {"舩木", "船木"}, {"寳田", "宝田"},
		{"剱持", "劔持", "劒持", "剣持"},
		{"篭", "籠"}, {"淸水", "清水"}, {"靑木", "青木"}, {"安逹", "安達"}, {"薗田", "園田"},
		{"昻", "昂"}, {"壷", "壺"}, {"新日鐡", "新日鉄"}, {"康煕", "康熈", "康熙"}, {"㐂多", "喜多"},
		{"曻", "昇"}, {"靏田", "靍田", "鶴田"}, {"鴬谷", "鶯谷"}, {"頚", "頸"}, {"頬", "頰"}, {"娯楽", "娛楽"},
		{"太郞", "太郎"}, {"和尙", "和尚"}, {"愼", "慎"}, {"兪", "俞"}, {"裵", "裴"}, {"硏究", "研究"}, {"飮", "飲"},

		{"牠們", "它们"},
		{"什麼時候", "什么时候"},
		{"霞ヶ関", "霞ケ関"}, {"ヶ\u3099", "ゲ"}, {"ヵ国", "カ国"},

		// Vowels of Burmese above and below the letter, in either order.
		{"\u1000\u102D\u102F", "\u1000\u102F\u102D"},
		{"\u1000\u102E\u1030", "\u1000\u1030\u102E"},
		{"\u1000\u102D\u102F\u1037", "\u1000\u102F\u102D\u1037"},
		{"\u1000\u102D\u102F\u1038", "\u1000\u102F\u102D\u1038"},
	} {
		for _, s := range c[1:] {
			for _, query := range []bool{false, true} {
				if a, b := words(cut(c[0], query)), words(cut(s, query)); !slices.Equal(a, b) {
					t.Errorf("%s and %s: %+q and %+q", c[0], s, a, b)
				}
			}
		}
	}
	for _, c := range [][2]string{
		{"斉", "斎"}, {"甚", "什"}, {"崎", "埼"}, {"崎", "碕"}, {"栃", "橡"}, {"祐", "佑"}, {"鮏", "鮭"}, {"国", "囗"},
		{"や", "ゃ"}, {"ツ", "ッ"}, {"か", "ゕ"}, {"カ", "ケ"},
		{"അവന", "അവൻ"}, // without a vowel and with one
		{"അവൻ", "അവൾ"},
		{"\u1000\u102D", "\u1000\u102E"}, {"\u1000\u102F", "\u1000\u1030"},
	} {
		if a, b := words(cut(c[0], false)), words(cut(c[1], false)); slices.Equal(a, b) {
			t.Errorf("%s and %s are both %+q", c[0], c[1], a)
		}
	}
}

func TestQuery(t *testing.T) {
	for _, c := range []struct{ text, want string }{
		{"北京大学", "北京 京大 大学"},
		{"北京", "北京"},
		{"茶", "茶"},
		{"第5条", "第 5 条"},
		{"台北101", "台北 北 101"},
		{"101台北", "101 台北"},
		{"北京 大学", "北京 京 大学"},
		{"北京。", "北京"},
		{"北京 \u0301👋\xFF", "北京"},
		{"สวัสดี", "สวั วัส สดี"},
		{"㍿", "株式 式会 会社"},
		{"Hello World", "hello world"},
		{"", ""},
	} {
		if got := strings.Join(words(cut(c.text, true)), " "); got != c.want {
			t.Errorf("%q gives %q, want %q", c.text, got, c.want)
		}
	}
}

func TestOffsets(t *testing.T) {
	for _, c := range []struct{ text, want string }{
		{"北京 x", "0-6 3-6 7-8"},
		{" Straße!", "1-8"},
		{"a㍿b", "0-1 1-4 1-4 1-4 1-4 4-5"},
		{"2½x", "0-1 1-3 1-4"},
		{"葛\U000E0100城", "0-10 7-10"},
		{"e\u0301\u0301 x", "0-5 6-7"},
		{"น้ำ", "0-9 6-9"},
	} {
		var got []string
		for _, w := range cut(c.text, false) {
			got = append(got, fmt.Sprintf("%d-%d", w.start, w.end))
		}
		if s := strings.Join(got, " "); s != c.want {
			t.Errorf("%q: %s, want %s", c.text, s, c.want)
		}
	}
}

func TestChars(t *testing.T) {
	var tok Tokenizer
	if n, first := tok.Chars(); n != 0 || first != nil {
		t.Errorf("before any text: %d %q", n, first)
	}
	if tok.Next() {
		t.Error("the zero value has a word")
	}
	var got []string
	tok.Reset([]byte("臺か\u3099 abc 茶"), false)
	for tok.Next() {
		n, first := tok.Chars()
		got = append(got, fmt.Sprintf("%d%s", n, first))
		if n == 0 && first != nil {
			t.Errorf("a word has a first character %q", first)
		}
	}
	if s := strings.Join(got, " "); s != "2台 1が 0 1茶" {
		t.Errorf("got %q", s)
	}
	if n, first := tok.Chars(); n != 0 || first != nil || tok.Next() {
		t.Errorf("after the end: %d %q", n, first)
	}
}

// check holds what must be true of any bytes (G2, G3), and that a word cut
// again is itself, so that folding twice is folding once.
func check(t *testing.T, tok *Tokenizer, text string) {
	t.Helper()
	b := []byte(text)
	for _, query := range []bool{false, true} {
		ts := cutWith(tok, text, query)
		if again := cutWith(tok, text, query); !slices.Equal(ts, again) {
			t.Fatalf("%q cut twice gives %v and %v", text, ts, again)
		}
		start, end := 0, 0
		for _, w := range ts {
			if w.start < start || w.end < end || w.start >= w.end || w.end > len(text) {
				t.Fatalf("%q: %q is at %d-%d after %d-%d", text, w.text, w.start, w.end, start, end)
			}
			start, end = w.start, w.end
			if len(w.text) == 0 || len(w.text) > maxToken || !utf8.ValidString(w.text) {
				t.Fatalf("%q gives the word %q", text, w.text)
			}
			if !strings.HasPrefix(w.text, w.first) || (w.n == 1) != (w.first == w.text) || (w.n == 0) != (w.first == "") {
				t.Fatalf("%q: the first character of %q is %q of %d", text, w.text, w.first, w.n)
			}
			if again := cut(w.text, true); len(again) != 1 || again[0].text != w.text || again[0].n != w.n || again[0].first != w.first {
				t.Fatalf("%q: the word %v cut again gives %v", text, w, again)
			}
		}
	}
	singles(t, tok, text)
	if string(b) != text {
		t.Fatal("the text was written to")
	}
}

// singles holds NextSingle to Next: the same words, every character of a script
// without spaces once, and two of them apart where Next makes no pair of them.
func singles(t *testing.T, tok *Tokenizer, text string) {
	t.Helper()
	ts := cutWith(tok, text, false)
	i, end := 0, 0
	for tok.Reset([]byte(text), false); tok.NextSingle(); i++ {
		w, start, stop := tok.Token()
		n, first := tok.Chars()
		if i == len(ts) {
			t.Fatalf("%q: %q comes after the last", text, w)
		}
		want := ts[i]
		if want.n == 2 {
			want.text, want.n, want.end = want.first, 1, stop
		}
		if got := (token{string(w), start, stop, n, string(first)}); got != want {
			t.Fatalf("%q: number %d is %v, want %v", text, i, got, want)
		}
		if i > 0 && ts[i-1].n > 0 && n > 0 && tok.Apart() != (ts[i-1].n == 1) {
			t.Fatalf("%q: %q is apart from the last: %v, and Next gives %v", text, w, tok.Apart(), ts[i-1])
		}
		if stop < end || start >= stop {
			t.Fatalf("%q: %q is at %d-%d after one that ends at %d", text, w, start, stop, end)
		}
		if start > end && i > 0 && !tok.Apart() {
			t.Fatalf("%q: %q is at %d after one that ends at %d, and not apart", text, w, start, end)
		}
		end = stop
	}
	if i != len(ts) {
		t.Fatalf("%q: %d words and characters, want %d", text, i, len(ts))
	}
}

// Every character alone, between letters, and twice.
func TestEveryCharacter(t *testing.T) {
	var tok Tokenizer
	for r := range rune(utf8.MaxRune + 1) {
		if r >= 0x40000 && r%0x1000 > 0x20 && r%0x1000 < 0xFE0 || r >= 0xD800 && r < 0xE000 {
			continue
		}
		s := string(r)
		check(t, &tok, s)
		check(t, &tok, "a"+s+"北"+s+s+"и"+s)
		alone := ""
		for _, c := range refChars(s) {
			if c.kind != kindSep {
				alone += c.String()
			}
		}
		if k := refPieces(r)[0].kind; k < kindMark { // a mark alone is on nothing
			if got := string(AppendFold(nil, r)); got != alone && nfd(s) == s {
				t.Fatalf("AppendFold(%U) is %q, the tokenizer gives %q", r, got, alone)
			}
		}
		if ts := cut(s, false); len(ts) > 0 && Unspaced(r) != (ts[0].n > 0) && refPieces(r)[0].kind != kindSep {
			t.Fatalf("Unspaced(%U) is %v", r, Unspaced(r))
		}
		checkReference(t, s)
		if d := nfd(s); d != s {
			equal(t, s, d)
			equal(t, "и"+s+"\u0301", "и"+d+"\u0301")
		}
	}
}

// equal checks that two texts Unicode calls equal give the same words.
func equal(t *testing.T, a, b string) {
	t.Helper()
	for _, query := range []bool{false, true} {
		if x, y := words(cut(a, query)), words(cut(b, query)); !slices.Equal(x, y) {
			t.Fatalf("%+q gives %+q\n%+q gives %+q", a, x, b, y)
		}
	}
}

var alphabets = [][]rune{
	[]rune("北京大学的在第条臺灣鍾锺葛々〇𠮷邉﨑甚濵"),
	[]rune("ヶケヵおちゃコーヒーがぎぱヷゞｶﾞﾊﾟ\u3099\u309A"),
	[]rune("서울한글\u1100\u1112\u1161\u1173\u11A8\u11AB\u119E\uA960\uD7B0ㅋ"),
	[]rune("ภาษไทยน้ำที่เด็\u0E4D\u0E32\u0E48\u0E35\u0E38"),
	[]rune("မြန်မာဦဤ\u1025\u102D\u102E\u102F\u1030\u1036\u1037\u103A"),
	[]rune("അവനൻരർ\u0D4E\u0D54\u0D3B\u0D3E\u0D4D\u0D4D\u200D"),
	[]rune("abcXYZ019éßæđı\u0301\u0323\u0308ﬁ"),
	[]rune("ийеёЁЙґіїѐѝ\u0300\u0301\u0306\u0308\u0344\u0483"),
	[]rune("αάᾳΣς\u0345\u0313\u0343"),
	[]rune("हिन्दीज़क़ँंःतमबणडङकञचa\u093C\u094D\u0951"),
	[]rune("বাংলাোৌড়য়\u09BC\u09C7\u09BE\u09D7\u09CD"),
	[]rune("ಕೋೊ\u0CC6\u0CC2\u0CD5සෝෞ\u0DD9\u0DCF\u0DCA"),
	[]rune("བོད\u0F71\u0F72\u0F74\u0F73\u0F77\u0F39"),
	[]rune("اأإآويىیكکةۀہە\u0653\u0654\u0655\u064E\u0651\u0670\u0640"),
	[]rune("שלום\u05C1\u05B8\u05BC"),
	[]rune("㍿㈱①½㎏℃™ﷺ㉠ﻻ"),
	[]rune(" .,-。・!'"),
	[]rune("\u200B\u200D\uFE0F\u00AD\U000E0100\u034F\u20E3"),
}

func randomText(r *rand.Rand, n int) string {
	var b strings.Builder
	set := alphabets[r.IntN(len(alphabets))]
	for range n {
		if r.IntN(4) == 0 {
			set = alphabets[r.IntN(len(alphabets))]
		}
		b.WriteRune(set[r.IntN(len(set))])
	}
	return b.String()
}

func TestAgainstReference(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	var tok Tokenizer
	n := 200000
	if testing.Short() {
		n = 20000
	}
	for range n {
		s := randomText(r, 1+r.IntN(20))
		checkReference(t, s)
		check(t, &tok, s)
	}
}

// Texts Unicode calls equal: taken apart, put together, and with marks of
// different classes in another order.
func TestCanonicalEquivalents(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	var marks []rune
	for c, ccc := range canon.ccc {
		if ccc != 0 {
			marks = append(marks, c)
		}
	}
	slices.Sort(marks)
	n := 200000
	if testing.Short() {
		n = 20000
	}
	for range n {
		s := randomText(r, 1+r.IntN(12))
		if r.IntN(2) == 0 {
			rs := []rune(s)
			for range 1 + r.IntN(5) {
				rs = slices.Insert(rs, r.IntN(len(rs)+1), marks[r.IntN(len(marks))])
			}
			s = string(rs)
		}
		d := nfd(s)
		equal(t, s, d)
		equal(t, recompose(d), d)
		swapped := []rune(d)
		for range 20 {
			if i := r.IntN(len(swapped)); i > 0 {
				a, b := canon.ccc[swapped[i-1]], canon.ccc[swapped[i]]
				if a != 0 && b != 0 && a != b {
					swapped[i-1], swapped[i] = swapped[i], swapped[i-1]
				}
			}
		}
		equal(t, string(swapped), d)
	}
}

// NormalizationTest.txt is too large to check in. gen downloads it:
//
//	MULTILINGUAL_DATA=<dir of gen> go test -run TestNormalizationTest ./internal/multilingual
func TestNormalizationTest(t *testing.T) {
	dir := os.Getenv("MULTILINGUAL_DATA")
	if dir == "" {
		t.Skip("MULTILINGUAL_DATA is not set")
	}
	b, err := os.ReadFile(filepath.Join(dir, "NormalizationTest.txt"))
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for line := range strings.Lines(string(b)) {
		line, _, _ = strings.Cut(line, "#")
		f := strings.Split(line, ";")
		if len(f) < 5 {
			continue
		}
		var c [5]string
		for i := range c {
			for _, h := range strings.Fields(f[i]) {
				c[i] += string(hex(h))
			}
		}
		if nfd(c[0]) != c[2] {
			t.Fatalf("the test takes %+q apart as %+q, not %+q", c[0], nfd(c[0]), c[2])
		}
		for _, around := range []string{"", "и", "か", "ក", "ক"} {
			equal(t, around+c[0], around+c[1])
			equal(t, around+c[0], around+c[2])
			equal(t, around+c[3], around+c[4])
		}
		n++
	}
	if n < 19000 {
		t.Errorf("only %d cases", n)
	}
}

// phrase does what FTS5 does with the words of a phrase, the last of them as a
// prefix when star is set.
func phrase(doc, q []token, star bool) bool {
	for i := 0; i+len(q) <= len(doc); i++ {
		ok := true
		for j, w := range q {
			d := doc[i+j].text
			ok = ok && (d == w.text || star && j == len(q)-1 && strings.HasPrefix(d, w.text))
		}
		if ok {
			return true
		}
	}
	return false
}

// runsOf gives the characters of each run of a script without spaces, and a
// word as one string.
func runsOf(s string) (out [][]string, short []bool) {
	chars := refChars(s)
	for i := 0; i < len(chars); {
		j := i
		for j < len(chars) && chars[j].kind == chars[i].kind {
			j++
		}
		var run []string
		switch chars[i].kind {
		case kindShort:
			for _, c := range chars[i:j] {
				run = append(run, c.String())
			}
		case kindWord:
			w := ""
			for _, c := range refWord(chars[i:j]) {
				w += c.String()
			}
			run = []string{w}
		}
		if run != nil {
			out = append(out, run)
			short = append(short, chars[i].kind == kindShort)
		}
		i = j
	}
	return out, short
}

// contains looks for the runs of q in those of doc, as one looks for a string:
// the first run of q ends one of doc, the last starts one, those between
// are the same.
func contains(doc, q string) bool {
	d, dshort := runsOf(doc)
	w, wshort := runsOf(q)
	at := func(run, part []string, from int) bool {
		if from < 0 || from+len(part) > len(run) {
			return false
		}
		return slices.Equal(run[from:from+len(part)], part)
	}
	// The last character of a query may have more marks in the text.
	start := func(run, part []string, from int, short bool) bool {
		if n := len(part) - 1; short && n == 0 {
			return from < len(run) && strings.HasPrefix(run[from], part[0])
		}
		return at(run, part, from)
	}
	for i := 0; i+len(w) <= len(d); i++ {
		ok := true
		for j := range w {
			run, part := d[i+j], w[j]
			switch {
			case dshort[i+j] != wshort[j]:
				ok = false
			case !wshort[j]:
				ok = ok && run[0] == part[0]
			case len(w) == 1:
				found := false
				for from := range run {
					found = found || start(run, part, from, true)
				}
				ok = ok && found
			case j == 0:
				ok = ok && at(run, part, len(run)-len(part))
			case j == len(w)-1:
				ok = ok && start(run, part, 0, true)
			default:
				ok = ok && slices.Equal(run, part)
			}
		}
		if ok {
			return true
		}
	}
	return false
}

// A phrase finds the rows that contain the string (G4), with a star when its
// last word is one character.
func TestPhraseIsSubstring(t *testing.T) {
	sets := [][]rune{
		[]rune("北京大学臺台"), []rune("茶おがか\u3099"), []rune("한글\u1100\u1161"),
		[]rune("กา\u0E49\u0E35ำ"), []rune("15"), []rune("aBé"), []rune("и\u0306й"), []rune("हिन्द"), []rune(" 。-"), []rune("㍿"),
	}
	r := rand.New(rand.NewPCG(5, 6))
	n := 100
	if testing.Short() {
		n = 50
	}
	found, missed := 0, 0
	for range n {
		var docs []string
		var cuts [][]token
		for range 100 {
			var b strings.Builder
			set := sets[r.IntN(len(sets))]
			for range 1 + r.IntN(12) {
				if r.IntN(3) == 0 {
					set = sets[r.IntN(len(sets))]
				}
				b.WriteRune(set[r.IntN(len(set))])
			}
			docs = append(docs, b.String())
			cuts = append(cuts, cut(b.String(), false))
		}
		for range 100 {
			chars := []rune(docs[r.IntN(len(docs))])
			from := r.IntN(len(chars))
			q := string(chars[from : from+1+r.IntN(min(5, len(chars)-from))])
			qs := cut(q, true)
			if len(qs) == 0 {
				continue
			}
			star := qs[len(qs)-1].n == 1
			for i, doc := range docs {
				got, want := phrase(cuts[i], qs, star), contains(doc, q)
				if got != want {
					t.Fatalf("%q in %q: the phrase says %v, the string %v\n%v\n%v", q, doc, got, want, qs, cuts[i])
				}
				if got {
					found++
				} else {
					missed++
				}
			}
		}
	}
	if found < 1000 || missed < 1000 {
		t.Errorf("%d found and %d not: the test says little", found, missed)
	}
}

func TestLongWords(t *testing.T) {
	var tok Tokenizer
	for _, letter := range []string{"a", "A", "é", "ж", "Ж", "ß", "ﬃ", "हि", "न्त", "и\u0306", "й", "ক\u09CB", "ﬁx", "a\u200B"} {
		one := string(cut(letter, false)[0].text)
		for _, before := range []string{"", "x", "Xx", "жxx"} {
			text := before + strings.Repeat(letter, 40000)
			ts := cutWith(&tok, text, false)
			if len(ts) != 1 {
				t.Fatalf("%q: %d words", letter, len(ts))
			}
			w := ts[0]
			if n := len(w.text); n > maxToken || n <= maxToken-len(one) {
				t.Errorf("%q after %q: the word has %d bytes", letter, before, n)
			}
			if w.end != len(text) {
				t.Errorf("%q: the word ends at %d of %d", letter, w.end, len(text))
			}
			if !strings.HasSuffix(w.text, one) && letter != "ﬃ" && letter != "ß" && letter != "ﬁx" && letter != "न्त" {
				t.Errorf("%q: the word ends in %+q", letter, w.text[len(w.text)-8:])
			}
		}
	}
	// The marks of the last letter count, however they are written.
	for n := maxToken - 9; n < maxToken+2; n++ {
		for _, end := range []string{"\u094D", "й", "کۀ", "कि", "न्त", "Xम्ब", "ক\u09CB\u09BC", "ё\u0306x", "ﬃ"} {
			text := strings.Repeat("a", n) + end + "b"
			equal(t, text, nfd(text))
			checkReference(t, text)
			check(t, &tok, text)
		}
	}
	if n := cap(tok.word.buf) + cap(tok.pair) + cap(tok.chars[0].buf) + cap(tok.chars[1].buf); n > 80<<10 {
		t.Errorf("the buffers hold %d bytes", n)
	}
}

func TestManyMarks(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 8))
	kept := []rune("\u094D\u09BC\u09CD\u0E38\u0E48\u0F71\u0F72\u0F74\u0EB8\u0EC8\u0D4D\u0D4D\u0D3B\u102D\u102F\u1037")
	all := append([]rune("\u0301\u0306\u0323\u093E\u09BE\u09CB\u0E34\u0344\u200B\u3099\u0D3E\u1031"), kept...)
	for range 3000 {
		var rs []rune
		for range r.IntN(100) {
			set := kept
			if r.IntN(8) == 0 {
				set = all
			}
			rs = append(rs, set[r.IntN(len(set))])
		}
		base := []string{"и", "क", "ก", "か", "ဥ", "ဦ", "ড়", "한", "\u1100", "ൻ", "မ"}[r.IntN(11)]
		s := base + string(rs) + []string{"x", "न्त"}[r.IntN(2)]
		equal(t, s, nfd(s))
		checkReference(t, s)
	}
}

// The time per byte does not grow with the text, whatever is in it.
func TestLinear(t *testing.T) {
	var tok Tokenizer
	var parts []string
	for _, s := range []string{"a", "A", " ", "北", "臺", "\u0301", "\u094D", "\u0E48\u0E38", "\u093E", "\u200B", "\xFF", "\u1161", "㍿", "ﷺ", "\u3099", "и\u0306", "\U000E0100"} {
		parts = append(parts, s, "北"+s, "и"+s)
	}
	for _, p := range parts {
		for _, first := range []string{"", "北", "и", "ก\u0E48", "\u1100"} {
			text := []byte(first + strings.Repeat(p, 1<<20/len(p)))
			start := time.Now()
			for tok.Reset(text, true); tok.Next(); {
			}
			// Quadratic would be minutes. 1 MB takes some 30ms.
			if d := time.Since(start); d > 5*time.Second {
				t.Errorf("%q then %q: %v for 1 MB", first, p, d)
			}
		}
	}
}

func TestNoAllocations(t *testing.T) {
	var tok Tokenizer
	var text []byte
	for _, s := range samples {
		text = append(text, s.text...)
	}
	text = append(text, strings.Repeat("Ж", 40000)...)
	if n := testing.AllocsPerRun(10, func() {
		for _, query := range []bool{false, true} {
			for tok.Reset(text, query); tok.Next(); {
			}
		}
	}); n != 0 {
		t.Errorf("%v allocations", n)
	}
}

func TestNoGoUnicode(t *testing.T) {
	// Its tables change with the version of Go, and the index with them.
	names, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		b, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasSuffix(name, "_test.go") && bytes.Contains(b, []byte(`"unicode"`)) {
			t.Errorf("%s imports unicode", name)
		}
	}
}

// The words of the samples, and what every character folds to. When one of
// these sums changes, indexes that exist no longer match their text: the
// change belongs in a tokenizer with another name (multilingual2), and
// this one stays as it is.
//
// The words go in as bytes: what %q escapes changes with the version of Go.
func TestFrozen(t *testing.T) {
	h := sha256.New()
	for _, s := range samples {
		one := sha256.New()
		for _, query := range []bool{false, true} {
			for _, w := range cut(s.text, query) {
				fmt.Fprintf(one, "%x %d %d %d %x\n", w.text, w.start, w.end, w.n, w.first)
			}
		}
		if got := hex8(one.Sum(nil)); got != s.sum {
			t.Errorf("%s: the sum of its words is %s, want %s", s.lang, got, s.sum)
		}
	}
	for r := range rune(utf8.MaxRune + 1) {
		for _, w := range cut("a"+string(r)+"か"+string(r)+"и"+string(r)+"ي"+string(r), false) {
			fmt.Fprintf(h, "%x %d %d\n", w.text, w.start, w.end)
		}
	}
	const all = "9c00b3ba22ee9955"
	if got := hex8(h.Sum(nil)); got != all {
		t.Errorf("the sum of all characters is %s, want %s", got, all)
	}
}

func hex8(b []byte) string { return hexenc.EncodeToString(b[:8]) }

func FuzzTokenizer(f *testing.F) {
	for _, s := range samples {
		f.Add([]byte(s.text[:min(200, len(s.text))]))
	}
	f.Add([]byte("㍿a\u0301\xFFกำ\u1100\u1161\u11A8"))
	f.Fuzz(func(t *testing.T, b []byte) {
		s := string(b)
		var tok Tokenizer
		check(t, &tok, s)
		checkReference(t, s)
		if utf8.ValidString(s) {
			d := nfd(s)
			equal(t, s, d)
			equal(t, recompose(d), d)
		}
	})
}

func BenchmarkTokenizer(b *testing.B) {
	for _, s := range samples {
		if !s.bench {
			continue
		}
		b.Run(s.lang, func(b *testing.B) {
			text := []byte(strings.Repeat(s.text+" ", 1+20000/len(s.text)))
			b.SetBytes(int64(len(text)))
			b.ReportAllocs()
			var tok Tokenizer
			n := 0
			for b.Loop() {
				for tok.Reset(text, false); tok.Next(); {
					n++
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(n), "ns/word")
		})
	}
}
