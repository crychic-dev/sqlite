// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package chinese

import (
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/liustack/sqlite/internal/chinese/jieba"
	"github.com/liustack/sqlite/internal/multilingual"
	"github.com/liustack/sqlite/internal/words"
)

// The reference: the rules over the whole text at once, with maps and every
// way to cut a run tried from its end.

var counts = func() map[string]uint32 {
	m := map[string]uint32{}
	for w, n := range jieba.Dict().All() {
		m[w] = n
	}
	return m
}()

type refChar struct {
	text       string
	start, end int
	short, han bool
	apart      bool
}

func refChars(text string) (cs []refChar) {
	var m multilingual.Tokenizer
	for m.Reset([]byte(text), false); m.NextSingle(); {
		b, start, end := m.Token()
		n, _ := m.Chars()
		c := refChar{string(b), start, end, n == 1, false, m.Apart()}
		r, size := utf8.DecodeRuneInString(c.text)
		c.han = c.short && size == len(c.text) && slices.ContainsFunc(han[:], func(s [2]rune) bool { return s[0] <= r && r <= s[1] })
		cs = append(cs, c)
	}
	return cs
}

// refRun gives where the piece of each character of a run ends.
func refRun(run []refChar) []int {
	total := math.Log2(refTotal)
	best, end := make([]float64, len(run)+1), make([]int, len(run))
	for i := len(run) - 1; i >= 0; i-- {
		best[i] = math.Inf(-1)
		w := ""
		for j := i; j < min(len(run), i+refLongest); j++ {
			w += run[j].text
			n := counts[w]
			if j == i {
				n = max(n, 1)
			}
			if n == 0 {
				continue
			}
			// A little more for a longer word, which wins a tie.
			if s := math.Log2(float64(n)) - total + best[j+1]; s >= best[i]-1e-9 {
				best[i], end[i] = s, j+1
			}
		}
	}
	for i := 0; i < len(run); {
		e := end[i]
		for ; i < e; i++ {
			end[i] = e
		}
	}
	return end
}

var refTotal, refLongest = func() (t float64, longest int) {
	for w, n := range counts {
		t += float64(n)
		longest = max(longest, utf8.RuneCountInString(w))
	}
	return
}()

func reference(text string, query bool) (out []token) {
	cs := refChars(text)
	for i := 0; i < len(cs); {
		j := i + 1
		for cs[i].han && j < len(cs) && cs[j].han && !cs[j].apart {
			j++
		}
		run := cs[i:j]
		if run[0].apart && run[0].short && i > 0 && cs[i-1].short {
			out = append(out, token{Separator, min(cs[i-1].end, run[0].start), run[0].start, false})
		}
		var end []int
		if run[0].han {
			end = refRun(run)
		}
		if query && len(run) == len(cs) && len(run) > 1 && end[0] == len(run) {
			w := token{"", run[0].start, run[len(run)-1].end, false}
			for _, c := range run {
				w.text += c.text
			}
			return []token{w}
		}
		for k, c := range run {
			out = append(out, token{c.text, c.start, c.end, false})
			if !c.han || query {
				continue
			}
			w := c.text
			for e := k + 1; e < end[k]; e++ {
				if w += run[e].text; counts[w] > 0 {
					out = append(out, token{w, c.start, run[e].end, true})
				}
			}
		}
		i = j
	}
	return out
}

// check holds what must be true of any bytes.
func check(t *testing.T, tok *Tokenizer, text string) {
	t.Helper()
	index := cutWith(tok, text, false)
	query := cutWith(tok, text, true)
	if again := cutWith(tok, text, false); !slices.Equal(index, again) {
		t.Fatalf("%q cut twice gives %v and %v", text, index, again)
	}
	if want := reference(text, false); !slices.Equal(index, want) {
		at := 0
		for at < min(len(index), len(want)) && index[at] == want[at] {
			at++
		}
		t.Fatalf("%.300q, word %d:\n got %v\nwant %v", text, at, index[at:min(len(index), at+9)], want[at:min(len(want), at+9)])
	}
	if want := reference(text, true); !slices.Equal(query, want) {
		t.Fatalf("%q as a query:\n got %v\nwant %v", text, query, want)
	}

	// I4: start never goes back, the first word has a position of its own, and
	// no position has a word twice.
	start := 0
	has := map[string]bool{}
	var here []string
	for i, w := range index {
		sep := w.text == Separator
		if w.start < start || w.end < w.start || w.end == w.start && !sep || w.end > len(text) {
			t.Fatalf("%q: %v after one at %d", text, w, start)
		}
		start = w.start
		if i == 0 && (w.colocated || sep) || sep && (w.colocated || i == len(index)-1 || index[i-1].text == Separator) {
			t.Fatalf("%q: %v is number %d of %d", text, w, i, len(index))
		}
		if !w.colocated {
			here = here[:0]
		}
		if slices.Contains(here, w.text) || w.text == "" || !utf8.ValidString(w.text) {
			t.Fatalf("%q: %v beside %q", text, w, here)
		}
		here = append(here, w.text)
		has[w.text] = true
	}

	// I3: all of the text as a query finds the text, and the words it is cut
	// into are in its index.
	for _, w := range query {
		if w.colocated || !has[w.text] {
			t.Fatalf("%q as a query gives %v, which its index does not have", text, w)
		}
	}
	if len(query) > 0 && !matches(chinese1, text, text) {
		t.Fatalf("%q does not find itself", text)
	}
	items := chinese1.Items(text, 0)
	from, end := 0, 0
	for _, i := range items {
		// A symbol such as ㋀, 1月, is in two items.
		if i.Start < from || i.End < end || i.Start >= i.End || i.End > len(text) {
			t.Fatalf("%.300q: the item %v after one at %d-%d", text, i, from, end)
		}
		from, end = i.Start, i.End
		again := cut(chinese1, i.Text, true)
		var s string
		for _, w := range again {
			s += w.text
		}
		if one := len(again) == 1; s != i.Text || i.Kind == Chars && one != (len(refChars(s)) == 1) || i.Kind != Chars && !one {
			t.Fatalf("%.300q: the item %v cut again gives %v", text, i, again)
		}
		for _, w := range append(i.Inside, i.Text) {
			if i.Kind != Chars && !has[w] {
				t.Fatalf("%.300q: the item %v has %q, which the index does not have", text, i, w)
			}
		}
	}
	whole := len(query) == 1 && len(refChars(query[0].text)) > 1
	if whole != (len(items) == 1 && items[0].Kind == Word) {
		t.Fatalf("%q is one word as a query: %v, and the items are %v", text, whole, items)
	}
}

// units are what random texts are made of, each a whole character or more.
var units = func() []string {
	out := []string{
		"宣布什么", "台中", "过道", "和尚未", "食べる物", "カナダ", "東京都", "，", "。", " ", "  ", "、", "😀", "iPhone15", "M9", "A", "がぎ",
		"か\u3099", "北\u200B京", "布\uFE00什", "葛\U000E0100城", "한국어", "\u1112\u1161\u11AB", "ภาษาไทย", "ที่", "㍿", "㈱", "𠮷", "々", "〇",
		"二〇二四", "café", "·", "\n", "(", ")", "\u3000", "ｱｲ", "ｶﾞ", "℃", "½", "⼀", "㍻", "㋀", "\x00", "\x01", "\xFF", "\xE5\x8C", "台灣大學",
		"後面", "乾", "A股", "T恤", "北京大学图书馆", "奥地利经济学派", "微信", "ー", "\U0003FFF0", "北\u0E35", "北\u0301", "哈哈", "欣", "ﷺ",
	}
	rnd := rand.New(rand.NewPCG(1, 2))
	all := slices.Sorted(func(yield func(string) bool) {
		for w := range counts {
			if !yield(w) {
				return
			}
		}
	})
	for range 400 {
		w := all[rnd.IntN(len(all))]
		r, _ := utf8.DecodeLastRuneInString(w)
		out = append(out, w, string(r))
	}
	return out
}()

func randomUnits(rnd *rand.Rand, n int) (us []string) {
	for range 1 + rnd.IntN(n) {
		us = append(us, units[rnd.IntN(len(units))])
	}
	return us
}

func TestRandomText(t *testing.T) {
	rnd := rand.New(rand.NewPCG(3, 4))
	tok := chinese1.Tokenizer()
	for i := range 20000 {
		n := 10
		if i%1000 == 0 {
			n = 6000 // over the ends of windows
		}
		check(t, tok, strings.Join(randomUnits(rnd, n), ""))
	}
}

func TestEveryCharacter(t *testing.T) {
	tok := chinese1.Tokenizer()
	for r := range rune(utf8.MaxRune + 1) {
		if testing.Short() && r%7 != 0 {
			continue
		}
		for _, query := range []bool{false, true} {
			s := "a" + string(r) + "北" + string(r) + "京か" + string(r) + "き" + string(r)
			if got, want := cutWith(tok, s, query), reference(s, query); !slices.Equal(got, want) {
				t.Fatalf("%q query=%v:\n got %v\nwant %v", s, query, got, want)
			}
		}
	}
}

// Any part of a text is found by its characters, whatever words the text is
// cut into there, as long as it does not start or end inside a character or a
// run of letters. search asks for the characters of a string that is one word
// in this way.
func TestPartsAreFound(t *testing.T) {
	rnd := rand.New(rand.NewPCG(5, 6))
	wordy := func(s string, last bool) bool { // starts or ends with a letter
		cs := refChars(s)
		if len(cs) == 0 {
			return false
		}
		if last {
			return !cs[len(cs)-1].short
		}
		return !cs[0].short
	}
	texts := 0
	for range 20000 {
		us := randomUnits(rnd, 12)
		a := rnd.IntN(len(us))
		b := a + 1 + rnd.IntN(len(us)-a)
		if a > 0 && wordy(us[a-1], true) && wordy(us[a], false) || b < len(us) && wordy(us[b-1], true) && wordy(us[b], false) {
			continue
		}
		text, part := strings.Join(us, ""), strings.Join(us[a:b], "")
		// Bytes that become a character with those beside them, and a jamo
		// that goes on with a syllable, are not whole characters.
		if !utf8.ValidString(text) {
			continue
		}
		var q []string
		for _, w := range cut(chinese1, part, true) {
			if cs := refChars(w.text); len(cs) > 1 {
				for _, c := range cs {
					q = append(q, c.text)
				}
			} else {
				q = append(q, w.text)
			}
		}
		if len(q) == 0 {
			continue
		}
		var at []string
		for _, w := range cut(chinese1, text, false) {
			if !w.colocated {
				at = append(at, w.text)
			}
		}
		found := false
		for i := 0; i+len(q) <= len(at) && !found; i++ {
			found = slices.Equal(at[i:i+len(q)], q)
		}
		if !found {
			t.Fatalf("%q is not found in %q:\n%q\n%q", part, text, q, at)
		}
		texts++
	}
	if texts < 10000 {
		t.Errorf("only %d texts", texts)
	}
}

// Text with no place to stop: the time is linear in its length and the memory
// does not grow with it.
func TestLinear(t *testing.T) {
	tok := chinese1.Tokenizer()
	for _, unit := range []string{"哈", "龘", "a", "北京大学生前来应聘", "，", "海，", "\xFF", "\u0301", "中华人民共和国", "人民"} {
		text := []byte(strings.Repeat(unit, 4<<20/len(unit)))
		start, n := time.Now(), 0
		for tok.Reset(text, false); tok.Next(); {
			n++
		}
		if d := time.Since(start); d > 30*time.Second {
			t.Errorf("%q: %v for 4 MB, %d words", unit, d, n)
		}
	}
	if n := cap(tok.chars); n > 2*words.Window {
		t.Errorf("the tokenizer keeps %d characters", n)
	}
}

func TestNoAllocations(t *testing.T) {
	tok := chinese1.Tokenizer()
	text := []byte(sampleChinese + camelCode)
	run := func() {
		for _, camelCase := range []bool{false, true} {
			tok.CamelCase = camelCase
			for tok.Reset(text, false); tok.Next(); {
			}
			for tok.Reset(text[:12], true); tok.Next(); {
			}
		}
	}
	run()
	if n := testing.AllocsPerRun(10, run); n > 0 {
		t.Errorf("%v allocations for a text", n)
	}
}

func FuzzTokenizer(f *testing.F) {
	for _, s := range samples {
		f.Add(s.text[:min(200, len(s.text))])
	}
	f.Add("北\uFE00京㍿㈱か\u3099\xFF\xE5海，南\x00\x01T恤")
	f.Fuzz(func(t *testing.T, s string) {
		if len(s) < 5000 {
			check(t, chinese1.Tokenizer(), s)
		}
	})
}

func BenchmarkTokenizer(b *testing.B) {
	for _, query := range []bool{false, true} {
		name := "index"
		if query {
			name = "query"
		}
		b.Run(name, func(b *testing.B) {
			text := []byte(strings.Repeat(sampleChinese, 1+20000/len(sampleChinese)))
			b.SetBytes(int64(len(text)))
			b.ReportAllocs()
			tok := chinese1.Tokenizer()
			for b.Loop() {
				for tok.Reset(text, query); tok.Next(); {
				}
			}
		})
	}
	// The same text by multilingual1.
	b.Run("multilingual1", func(b *testing.B) {
		text := []byte(strings.Repeat(sampleChinese, 1+20000/len(sampleChinese)))
		b.SetBytes(int64(len(text)))
		b.ReportAllocs()
		var tok multilingual.Tokenizer
		for b.Loop() {
			for tok.Reset(text, false); tok.Next(); {
			}
		}
	})
}
