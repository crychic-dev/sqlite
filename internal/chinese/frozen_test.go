// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package chinese

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/liustack/sqlite/internal/chinese/jieba"
)

// samples are texts for TestFrozen: sentences written for this test, and
// article 1 of the Universal Declaration of Human Rights, which is free to use.
// What they say does not matter, that they stay the same does.
var samples = []struct{ name, text, sum string }{
	{"chinese", sampleChinese, "b10276232e99eeaa"},
	{"traditional", "人人生而自由，在尊嚴和權利上一律平等。他們賦有理性和良心，並應以兄弟關係的精神互相對待。臺北101後面的麵店裡，錢鍾書看著項鍊，回覆說計畫沒變。國立臺灣大學圖書館。", "b6f1e65ec595d969"},
	{"words", "宣布什么。北京大学图书馆里的过道很窄。对立的奥地利经济学派则认为更多的人住在台中。他微笑着写信，没有用微信。中华人民共和国国歌、乒乓球拍卖完了、研究生命的起源、南京市长江大桥、结合成分子时、哈哈哈哈哈哈。", "e17a85ba1e3afa65"},
	{"separators", "，海，南。海、  南！海😀南（海）南\x00海\x01南\xFF海\n南 a 海 b，南c，京，", "f95ac69b938bb589"},
	{"attached", "北\uFE00京\U000E0100大\u200B学、北\u0301京北\u0E35京、か\u3099ぎ、\u1112\u1161\u11AB국、葛\U000E0100城", "66a0290966eb2954"},
	{"symbols", "㍿、㈱北京㈱、㍻元年、㋀、①北京②、㎏、½、⼤学、\uF9FD么、ﾊﾞｽ、T恤和A股、4S店", "5516dc67c4dbb4df"},
	{"japanese", "すべての人間は、生まれながらにして自由であり、東京都のカナダ大使館で食べる物。時々〆〇、霞ヶ関の三ヵ月、𠮷野家と𠀋。", "39ee0963a776e226"},
	{"others", "모든 인간은 태어날 때부터 자유로우며. มนุษย์ทั้งหลายเกิดมามีอิสระ น้ำ. All human beings are born free, naïve Straße. हिन्दी में।", "645a1ed0149978e7"},
}

const sampleChinese = "人人生而自由，在尊严和权利上一律平等。他们赋有理性和良心，并应以兄弟关系的精神相对待。" +
	"数据库把所有内容存在一个文件里，2026年发布的版本第5条规定，iPhone手机壳也能搜到。" +
	"写入先进日志，再由检查点搬回主文件，断电以后重新打开，已经提交的数据一条也不会少。" +
	"北京大学图书馆昨天宣布什么时候恢复开放，读者可以在网上查询，也可以打电话问管理员。" +
	"经济学家认为，区块链和人工智能会改变生产方式，但是对普通人的影响还要看十年以后。"

// TestFrozen holds the words of chinese1 still: the dictionary with its
// counts, all that a few texts give, and what every character does beside
// others. When it fails, the change is another tokenizer, with a new name.
func TestFrozen(t *testing.T) {
	h := sha256.New()
	all := make([]string, 0, jieba.Dict().Len())
	for w, n := range jieba.Dict().All() {
		all = append(all, fmt.Sprintf("%s %d\n", w, n))
	}
	slices.Sort(all)
	h.Write([]byte(strings.Join(all, "")))
	const list = "67e49b5b640a894788ba107824693a5deed4296d0a51faeef4b64a85e4de8a02"
	if got := hex.EncodeToString(h.Sum(nil)); got != list {
		t.Errorf("the sum of the dictionary, %d words, is %s, want %s", len(all), got, list)
	}

	for _, s := range samples {
		h.Reset()
		for _, query := range []bool{false, true} {
			for _, w := range cut(chinese1, s.text, query) {
				fmt.Fprintf(h, "%x %d %d %t\n", w.text, w.start, w.end, w.colocated)
			}
			fmt.Fprintln(h)
		}
		for _, q := range strings.FieldsFunc(s.text, func(r rune) bool { return strings.ContainsRune("。、，", r) }) {
			for _, w := range cut(chinese1, q, true) {
				fmt.Fprintf(h, "%x %d %d %t\n", w.text, w.start, w.end, w.colocated)
			}
		}
		if got := hex.EncodeToString(h.Sum(nil)[:8]); got != s.sum {
			t.Errorf("%s: the sum of its words is %s, want %s", s.name, got, s.sum)
		}
	}

	// The kind of every character shows in how it stands between others.
	h.Reset()
	tok := chinese1.Tokenizer()
	for r := range rune(utf8.MaxRune + 1) {
		c := string(r)
		for _, w := range cutWith(tok, "北"+c+"京か"+c+"き"+c+"a"+c+"学", false) {
			fmt.Fprintf(h, "%x %d %d %t\n", w.text, w.start, w.end, w.colocated)
		}
		fmt.Fprintln(h, isHan(r))
	}
	const chars = "06be9effa17e6722"
	if got := hex.EncodeToString(h.Sum(nil)[:8]); got != chars {
		t.Errorf("the sum of all characters is %s, want %s", got, chars)
	}
}

// The tables of package unicode change with the version of Go, and floating
// point with the machine.
func TestNothingThatChanges(t *testing.T) {
	for _, dir := range []string{".", "jieba", "../words"} {
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		if err != nil || len(files) == 0 {
			t.Fatal(files, err)
		}
		for _, f := range files {
			if strings.HasSuffix(f, "_test.go") {
				continue
			}
			b, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			for _, s := range []string{`"unicode"`, "float", "math.Log", "strings.Fields(", "strings.ToLower("} {
				if strings.Contains(string(b), s) {
					t.Errorf("%s has %s", f, s)
				}
			}
		}
	}
}

// camelCode is a text of identifiers for TestFrozenCamelCase.
const camelCode = "func NewDetectorConfig(parseURL string) *HTTPServer { getIDsByName(userID, APIsTest) } " +
	"用HTTPServer处理请求，北京NewCity的iPhone手机壳，utf8Decode和IPv4Addr，get_userName、ABCdef、CaféBar。"

// TestFrozenCamelCase holds still what chinese1 camelcase gives, as
// TestFrozen does for chinese1.
func TestFrozenCamelCase(t *testing.T) {
	h := sha256.New()
	tok := chinese1.Tokenizer()
	tok.CamelCase = true
	texts := []string{camelCode}
	for _, s := range samples {
		texts = append(texts, s.text)
	}
	for _, text := range texts {
		for _, query := range []bool{false, true} {
			for _, w := range cutWith(tok, text, query) {
				fmt.Fprintf(h, "%x %d %d %t\n", w.text, w.start, w.end, w.colocated)
			}
			fmt.Fprintln(h)
		}
	}
	const sum = "a22adcab26adf944"
	if got := hex.EncodeToString(h.Sum(nil)[:8]); got != sum {
		t.Errorf("the sum of the words is %s, want %s", got, sum)
	}
}
