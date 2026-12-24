// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package chinese

import (
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/liustack/sqlite/internal/chinese/jieba"
	"github.com/liustack/sqlite/internal/words"
)

func mustWords(t testing.TB, name string, list ...string) (*Dict, string) {
	t.Helper()
	d, set, err := chinese1.Words(name, list)
	if err != nil {
		t.Fatal(err)
	}
	return d, set
}

func TestWords(t *testing.T) {
	d, set := mustWords(t, "shop", "鸿蒙智行", "问界", "微信", "臺中")
	if set != "shop_08efa7103058" {
		t.Errorf("the set is %s", set)
	}
	if got := show(cut(d, "用微信订问界，在臺中", false)); got != "用 微+微信 信 订 问+问界 界 | 在 台+台中 中" {
		t.Errorf("got %s", got)
	}
	if got := show(cut(d, "鴻蒙智行", true)); got != "鸿蒙智行" {
		t.Errorf("got %s", got)
	}
	if got := show(cut(chinese1, "微信", true)); got != "微 信" {
		t.Errorf("Words changed the Dict it was called on: %s", got)
	}
	if got := d.Items("微信", 0)[0].Kind; got != Word {
		t.Errorf("微信 is of kind %d", got)
	}
}

// The fingerprint is of the words alone, so its value is as frozen as the rules.
func TestFingerprint(t *testing.T) {
	_, a := mustWords(t, "a", "台中", "更多", "微信")
	for _, list := range [][]string{{"更多", "微信", "台中"}, {"微信", "臺中", "更多", "台中", "微\uFE00信"}} {
		if _, b := mustWords(t, "a", list...); a != b {
			t.Errorf("%q gives %s, want %s", list, b, a)
		}
	}
	seen := map[string]bool{a[2:]: true}
	// 台中, 更多 and 中国 are in the dictionary, and count all the same.
	for _, list := range [][]string{{}, {"微信"}, {"微信", "台中"}, {"微信", "更多"}, {"微信", "中国"}, {"台中", "更多"}} {
		_, b := mustWords(t, "a", list...)
		if len(b) != 14 || seen[b[2:]] {
			t.Errorf("%q gives %s, as another list or not 12 digits", list, b)
		}
		seen[b[2:]] = true
	}
	if _, b := mustWords(t, "b_2", "台中", "更多", "微信"); b[4:] != a[2:] {
		t.Errorf("another name gives %s, not the fingerprint of %s", b, a)
	}
}

// Of what a program gives as a word, the Chinese counts: each run of two Han
// characters and more is a word, and the rest is words already or found
// without one. So a list of product names is taken as it is.
func TestWordsTakeTheChinese(t *testing.T) {
	_, want := mustWords(t, "shop", "微信", "问界", "打印机", "北京", "大学", "抖音")
	d, got := mustWords(t, "shop", "微信", "问界M9", "T恤", "iPhone 15", "3D打印机", "北京 大学", "抖音，微信", "wechat",
		"", " ", "茶", "茶\uFE00", "问 界", "问界 ", " 问界", "问，界", "カナダ", "食べ物", "微信\x00", "\xFF微信", "℃度", "北\u0E35京", "，")
	if got != want {
		t.Errorf("the set is %s, and %s for the Chinese words alone", got, want)
	}
	if got := show(cut(d, "问界M9和3D打印机", false)); got != "问+问界 界 m9 和 3d 打+打印+打印机 印+印机 机" {
		t.Errorf("got %s", got)
	}
	if _, none := mustWords(t, "shop", "T恤", "wechat", "茶"); none != mustSet(t, "shop") {
		t.Errorf("words with nothing to add give %s, not the set of no words", none)
	}
}

func mustSet(t *testing.T, name string, list ...string) string {
	t.Helper()
	_, set := mustWords(t, name, list...)
	return set
}

func TestWordsRefuses(t *testing.T) {
	for _, w := range []string{strings.Repeat("长", words.MaxWord+1), "M9" + strings.Repeat("长", words.MaxWord+1)} {
		if _, _, err := chinese1.Words("shop", []string{"微信", w}); err == nil {
			t.Errorf("Words took %q", w)
		}
	}
	for _, name := range []string{"", "Shop", "shop-1", "shop 1", "商店", "shop\x00", "a'b"} {
		if _, _, err := chinese1.Words(name, []string{"微信"}); err == nil {
			t.Errorf("Words took the name %q", name)
		}
	}
	mustWords(t, "shop", "㍿", strings.Repeat("长", words.MaxWord))
}

// corpus is the runs of testdata/jieba.txt.
func corpus(t testing.TB) (runs []string) {
	b, err := os.ReadFile("testdata/jieba.txt")
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.Lines(string(b)) {
		line, _, _ = strings.Cut(line, "\t")
		runs = append(runs, strings.Join(strings.Fields(line), ""))
	}
	return runs
}

// changed counts the runs two dictionaries cut in other ways, and those of them
// without any of the words.
func changed(t testing.TB, a, b *Dict, list ...string) (n, without int) {
	for _, s := range corpus(t) {
		if slices.Equal(pieces(a, s), pieces(b, s)) {
			continue
		}
		n++
		if !slices.ContainsFunc(list, func(w string) bool { return strings.Contains(s, w) }) {
			without++
			t.Logf("%q and %q", pieces(a, s), pieces(b, s))
		}
	}
	return n, without
}

// A word the dictionary has keeps its count when that is larger, so 中国 given
// again changes nothing. 更多 is never cut out by its own count, and is given
// to have it.
func TestWordsOfTheDictionary(t *testing.T) {
	d, _ := mustWords(t, "a", "中国", "北京", "数据库", "时间", "一个")
	if n, _ := changed(t, chinese1, d); n != 0 {
		t.Errorf("%d runs are cut in other ways", n)
	}
	d, _ = mustWords(t, "a", "更多", "台中")
	n, without := changed(t, chinese1, d, "更多", "台中")
	if n == 0 || without != 0 {
		t.Errorf("更多 changes %d runs, %d of them without it", n, without)
	}
	for _, w := range []string{"更多", "台中"} {
		if got := show(cut(d, w, true)); got != w {
			t.Errorf("%s is cut into %s", w, got)
		}
	}
}

// How text is cut depends on the words alone: not on their order, on words
// given twice, or on sets made before.
func TestWordsInAnyOrder(t *testing.T) {
	rnd := rand.New(rand.NewPCG(7, 8))
	var dict []string
	for w := range jieba.Dict().All() {
		if len(w) >= 2*3 {
			dict = append(dict, w)
		}
	}
	slices.Sort(dict)
	runs := corpus(t)
	var list []string
	for range 300 {
		list = append(list, dict[rnd.IntN(len(dict))])
		r := []rune(runs[rnd.IntN(len(runs))])
		at := rnd.IntN(len(r) - 3)
		list = append(list, string(r[at:at+2+rnd.IntN(3)]))
	}
	a, set := mustWords(t, "a", list...)
	for range 5 {
		again := append(slices.Clone(list), list[:50]...)
		rnd.Shuffle(len(again), func(i, j int) { again[i], again[j] = again[j], again[i] })
		first, _ := mustWords(t, "a", again[:100]...)
		b, other, err := first.Words("a", again)
		if err != nil {
			t.Fatal(err)
		}
		if n, _ := changed(t, a, b); n != 0 || set != other {
			t.Fatalf("another order changes %d runs, %s and %s", n, set, other)
		}
	}
	if _, without := changed(t, chinese1, a, list...); without != 0 {
		t.Errorf("%d runs without any of the words are cut in other ways", without)
	}
	for _, w := range list {
		if got := cut(a, w, true); len(got) != 1 {
			t.Errorf("%s was given and is cut into %s", w, show(got))
		}
	}
}

func BenchmarkWords(b *testing.B) {
	var list []string
	for w := range jieba.Dict().All() {
		if len(w) >= 3*3 && len(list) < 10000 {
			list = append(list, w+"们")
		}
	}
	for b.Loop() {
		mustWords(b, "a", list...)
	}
}
