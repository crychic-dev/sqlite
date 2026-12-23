// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package words

import (
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"
)

// cut gives the pieces of a run of any length.
func cut(c *Cutter, text string) (out []string) {
	r := new(Run)
	r.Reset(c)
	rest := []rune(text)
	var held []rune
	for {
		for len(rest) > 0 && r.Len() < Window {
			r.Add(rest[0])
			held, rest = append(held, rest[0]), rest[1:]
		}
		done := len(rest) == 0
		n := r.Cut(done)
		for i := 0; i < n; i = r.End(i) {
			out = append(out, string(held[i:r.End(i)]))
		}
		if done {
			return out
		}
		r.Drop(n)
		held = held[n:]
	}
}

func TestCut(t *testing.T) {
	c := New(mustPack(t, small(t)))
	for text, want := range map[string]string{
		"":          "",
		"国":         "国",
		"龘龘":        "龘 龘",
		"中华人民共和国国歌": "中华人民共和国 国歌",
		"有意见分歧":     "有意见 分歧",
		"研究生命的起源":   "研究 生命 的 起源",
		"南京市长江大桥":   "南京市 长江大桥",
		"乒乓球拍卖完了":   "乒乓球 拍卖 完了",
		"在𠮷野家吃𠮷":    "在 𠮷野家 吃 𠮷",
	} {
		if got := strings.Join(cut(c, text), " "); got != want {
			t.Errorf("%s: got %s, want %s", text, got, want)
		}
	}
}

// Of two ways that are as good the one with the longer word first is taken, as
// by jieba.
func TestCutTie(t *testing.T) {
	c := New(mustPack(t, []Word{{"甲", 10}, {"乙", 20}, {"甲乙", 10}, {"乙丙", 20}, {"丙", 20}}))
	if got := cut(c, "甲乙丙"); !slices.Equal(got, []string{"甲乙", "丙"}) {
		t.Errorf("got %q", got)
	}
}

func TestWords(t *testing.T) {
	c, err := New(mustPack(t, small(t))).With([]string{"华人民", "中华"})
	if err != nil {
		t.Fatal(err)
	}
	r := new(Run)
	r.Reset(c)
	text := []rune("中华人民共和国")
	for _, ch := range text {
		r.Add(ch)
	}
	r.Cut(true)
	var got []string
	for i := range text {
		for _, end := range r.Words(i) {
			got = append(got, string(text[i:end]))
		}
	}
	if want := strings.Fields("中华 中华人民 中华人民共和国 华人 华人民 人民 人民共和国 共和 共和国"); !slices.Equal(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestWith(t *testing.T) {
	list := small(t)
	c := New(mustPack(t, list))
	with := func(c *Cutter, words ...string) *Cutter {
		t.Helper()
		d, err := c.With(words)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	d := with(c, "生命的起源", "究生", "区块链", "有意见分歧", "见分", "中华人民")
	for text, want := range map[string]string{
		"区块链":     "区块链",
		"研究生命的起源": "研究 生命的起源",
		"有意见分歧":   "有意见分歧",
		"见分":      "见分",
		"究生":      "究生",
		"中华人民":    "中华人民",
		// 究生 is not so heavy that it breaks the words around it.
		"研究生": "研究生",
	} {
		if got := strings.Join(cut(d, text), " "); got != want {
			t.Errorf("%s: got %s, want %s", text, got, want)
		}
	}
	if got := cut(c, "区块链"); len(got) != 3 {
		t.Errorf("With changed the cutter it was called on: %q", got)
	}
	if got := cut(with(d, "究生"), "区块链"); len(got) != 3 {
		t.Errorf("With kept the words of the call before: %q", got)
	}
	// A word the dictionary has keeps its count when that is larger.
	for _, w := range list {
		if n, was := d.own.Count(w.Text), c.dict.Count(w.Text); n != 0 && n < was {
			t.Errorf("%s has the count %d, and %d in the dictionary", w.Text, n, was)
		}
	}
	// The count is the smallest that is enough.
	for w, n := range d.own.All() {
		if n == 1 || n == c.dict.Count(w) {
			continue
		}
		less := New(d.dict)
		own := []Word{{w, n - 1}}
		for v, n := range d.own.All() {
			if v != w {
				own = append(own, Word{v, n})
			}
		}
		less.own = mustPack(t, own)
		if got := cut(less, w); len(got) == 1 {
			t.Errorf("%s has the count %d, and a smaller one is enough", w, n)
		}
	}
}

func TestWithInAnyOrder(t *testing.T) {
	c := New(mustPack(t, small(t)))
	list := []string{"生命的起源", "究生", "区块", "区块链", "链接", "有意见分歧", "见分", "中华人民", "块链", "命的"}
	want, err := c.With(list)
	if err != nil {
		t.Fatal(err)
	}
	for range 20 {
		rand.Shuffle(len(list), func(i, j int) { list[i], list[j] = list[j], list[i] })
		got, err := c.With(append(list, list[0], list[5]))
		if err != nil || got.own.edges != want.own.edges || !slices.Equal(got.own.counts, want.own.counts) {
			t.Fatalf("the order %q changes the words, %v", list, err)
		}
	}
}

// ref cuts with maps and the whole run at once.
func ref(counts map[string]uint32, cost int64, text []rune) (out []string) {
	best, next := make([]int64, len(text)+1), make([]int, len(text))
	for i := len(text) - 1; i >= 0; i-- {
		best[i] = math.MinInt64
		for j := i + 1; j <= min(len(text), i+MaxWord); j++ {
			n := counts[string(text[i:j])]
			if j == i+1 {
				n = max(n, 1)
			}
			if n == 0 {
				continue
			}
			if s := log2(uint64(n)) - cost + best[j]; s >= best[i] {
				best[i], next[i] = s, j
			}
		}
	}
	for i := 0; i < len(text); i = next[i] {
		out = append(out, string(text[i:next[i]]))
	}
	return out
}

func TestRandomRuns(t *testing.T) {
	list := small(t)
	base := New(mustPack(t, list))
	var units []string
	for _, w := range list {
		units = append(units, w.Text, string([]rune(w.Text)[:1]))
	}
	units = append(units, "龘", "哈", "哈")
	rnd := rand.New(rand.NewPCG(5, 6))
	some := func(most int) string {
		var b strings.Builder
		for range 1 + rnd.IntN(most) {
			b.WriteString(units[rnd.IntN(len(units))])
		}
		return b.String()
	}
	for i := range 3000 {
		counts, c := sum(list), base
		if i%2 == 1 {
			var own []string
			for range 1 + rnd.IntN(5) {
				own = append(own, some(3))
			}
			var err error
			if c, err = base.With(own); err != nil {
				t.Fatal(err)
			}
			for w, n := range c.own.All() {
				if counts[w] > n {
					t.Fatalf("%s has a lower count than in the dictionary", w)
				}
				counts[w] = n
			}
			for _, w := range own {
				if got := cut(c, w); len(got) != 1 {
					t.Fatalf("%q was added with %q and is cut into %q", w, own, got)
				}
			}
		}
		text := some(12)
		if i%300 == 0 {
			text = some(6000) // over the ends of windows
		}
		if got, want := cut(c, text), ref(counts, c.cost, []rune(text)); !slices.Equal(got, want) {
			t.Fatalf("%q:\n got %q\nwant %q", text, got, want)
		}
	}
}

// Text that gives no place to stop, in time linear in its length.
func TestHardRuns(t *testing.T) {
	long := strings.Repeat("长", MaxWord)
	c := New(mustPack(t, append(small(t), Word{long, 5}, Word{"长长", 9})))
	for _, unit := range []string{"哈", "龘", "长", "乒乓球拍卖完了有意见分歧人民共和"} {
		text := strings.Repeat(unit, 1<<20/len(unit))
		start := time.Now()
		got := cut(c, text)
		if strings.Join(got, "") != text {
			t.Fatalf("%s: the pieces are not the text", unit)
		}
		if d := time.Since(start); d > 20*time.Second {
			t.Errorf("%s: %v for 1 MB", unit, d)
		}
	}
	for pad := Window - MaxWord - 3; pad < Window+3; pad++ {
		got := cut(c, strings.Repeat("龘", pad)+long+strings.Repeat("龘", Window))
		if len(got) != pad+1+Window || got[pad] != long {
			t.Fatalf("a word after %d characters: %d pieces", pad, len(got))
		}
	}
}
