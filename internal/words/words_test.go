// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package words

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func cut(c *Cutter, text string, mode Mode) []string {
	var out []string
	for p := range c.Cut(text, mode) {
		out = append(out, text[p.Start:p.End])
	}
	return out
}

func small(t testing.TB) *Cutter {
	return New(mustPack(t, readList(t, "testdata/small.txt"), han, true))
}

func TestCut(t *testing.T) {
	c := small(t)
	for _, x := range []struct {
		mode Mode
		text string
		want string // pieces, a space between
	}{
		// The example of the README of the IK analyzer.
		{Finest, "中华人民共和国国歌", "中华人民共和国 中华人民 中华 华人 人民共和国 人民 共和国 共和 国国 国歌"},
		{Coarsest, "中华人民共和国国歌", "中华人民共和国 国歌"},
		{ByWeight, "中华人民共和国国歌", "中华人民共和国 国歌"},

		// The last piece before 国 in the order of the pieces is 共和, which
		// ends before it, so 国 is a piece, as in IK.
		{Finest, "共和国", "共和国 共和 国"},
		{Coarsest, "共和国", "共和国"},

		// Where the fewest words and the counts differ.
		{Coarsest, "有意见分歧", "有意 见分歧"},
		{ByWeight, "有意见分歧", "有意见 分歧"},
		{ByWeight, "研究生命的起源", "研究 生命 的 起源"},
		{ByWeight, "南京市长江大桥", "南京市 长江大桥"},
		{Coarsest, "南京市长江大桥", "南京市 长江大桥"},
		{ByWeight, "乒乓球拍卖完了", "乒乓球 拍卖 完了"},

		// Latin letters and digits: a run is a piece, and its parts are.
		{Finest, "买iPhone15手机", "买 iPhone15 iPhone 15 手机"},
		{Coarsest, "买iPhone15手机", "买 iPhone15 手机"},
		{ByWeight, "买iPhone15手机", "买 iPhone15 手机"},
		{Finest, "Hello, world. café Привет naïve", "Hello world café Привет naïve"},
		{Finest, "e\u0301te\u0301 \u0301x", "e\u0301te\u0301 x"},

		// Words with them, in any case and width.
		{Finest, "3d打印机", "3d打印 3d 3 d 打印机 打印 机"},
		{Coarsest, "3D打印机", "3D 打印机"},
		{ByWeight, "３Ｄ打印", "３Ｄ打印"},
		{Finest, "唱卡拉ok吧", "唱 卡拉ok ok 吧"},
		{Coarsest, "2022T恤", "2022 T恤"},
		{Coarsest, "用C++写AT&T", "用 C++ 写 AT&T"},
		{Finest, "c++", "c++ c"},
		{Coarsest, "卡尔·马克思说", "卡尔·马克思 说"},
		// A word does not start or end inside a run of letters.
		{Finest, "SHIRT恤", "SHIRT 恤"},
		{Finest, "34S店", "34S 34 S 店"},

		// Past U+FFFF.
		{Finest, "在𠮷野家吃𠮷", "在 𠮷野家 𠮷野 家 吃 𠮷"},
		{Coarsest, "在𠮷野家吃𠮷😀", "在 𠮷野家 吃 𠮷"},

		// What is no text.
		{Finest, "", ""},
		{Coarsest, " \x00\t，。！", ""},
		{Finest, "北\xff京\x00北京\xe5\x8c", "北 京 北京"},
	} {
		if got := strings.Join(cut(c, x.text, x.mode), " "); got != x.want {
			t.Errorf("mode %d, %q:\n got %s\nwant %s", x.mode, x.text, got, x.want)
		}
	}
}

func TestCutOffsets(t *testing.T) {
	var got []Piece
	for p := range small(t).Cut("a，中国\xff人民", Coarsest) {
		got = append(got, p)
	}
	if want := []Piece{{0, 1}, {4, 10}, {11, 17}}; !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestCutStops(t *testing.T) {
	c := small(t)
	text := "中华人民共和国国歌，北京大学生前来应聘 abc123"
	for _, m := range []Mode{Finest, Coarsest, ByWeight} {
		all := cut(c, text, m)
		for n := range all {
			var got []string
			for p := range c.Cut(text, m) {
				if got = append(got, text[p.Start:p.End]); len(got) == n+1 {
					break
				}
			}
			if !slices.Equal(got, all[:n+1]) {
				t.Fatalf("the first %d: %q, want %q", n+1, got, all[:n+1])
			}
		}
	}
}

func TestWith(t *testing.T) {
	c := small(t)
	const text = "江大桥研究生命"
	before := cut(c, text, ByWeight)
	d, err := c.With(Word{Text: "生命的起源"}, Word{Text: "究生"}, Word{Text: "区块链"}, Word{Text: "有意见分歧"}, Word{Text: "见分"})
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range []struct {
		mode Mode
		text string
		want string
	}{
		{Finest, "区块链", "区块链"},
		{Coarsest, "研究生命的起源", "研究 生命的起源"},
		{ByWeight, "研究生命的起源", "研究 生命的起源"},
		// Without a count a word is taken over the pieces of its text, those
		// the program gave too.
		{ByWeight, "有意见分歧", "有意见分歧"},
		{ByWeight, "见分", "见分"},
		// And it is not so heavy that it breaks the words around it.
		{ByWeight, "研究生", "研究生"},
	} {
		if got := strings.Join(cut(d, x.text, x.mode), " "); got != x.want {
			t.Errorf("mode %d, %q: got %s, want %s", x.mode, x.text, got, x.want)
		}
	}
	if got := cut(c, text, ByWeight); !slices.Equal(got, before) {
		t.Errorf("With changed the cutter it was called on: %q, before %q", got, before)
	}
	// A count given makes a word as strong as that, in place of the one of the
	// dictionary too.
	e, err := d.With(Word{Text: "中华人民", Count: 1})
	if err != nil {
		t.Fatal(err)
	}
	if got := cut(d, "中华人民", ByWeight); !slices.Equal(got, []string{"中华人民"}) {
		t.Errorf("got %q", got)
	}
	if got := cut(e, "中华人民", ByWeight); !slices.Equal(got, []string{"中华", "人民"}) {
		t.Errorf("got %q", got)
	}
	// On a dictionary without counts a word of the program is one piece less.
	f, err := New(mustPack(t, texts("研究", "生命"), han, false)).With(Word{Text: "生命科学", Count: 3})
	if err != nil {
		t.Fatal(err)
	}
	if got := cut(f, "研究生命科学", ByWeight); !slices.Equal(got, []string{"研究", "生命科学"}) {
		t.Errorf("got %q", got)
	}
}

func TestFingerprint(t *testing.T) {
	c := small(t)
	with := func(c *Cutter, words ...Word) uint64 {
		d, err := c.With(words...)
		if err != nil {
			t.Fatal(err)
		}
		return d.Fingerprint()
	}
	a, b := Word{Text: "区块链"}, Word{Text: "元宇宙"}
	x, err := c.With(a)
	if err != nil {
		t.Fatal(err)
	}
	if with(c, a, b) != with(c, b, a) || with(x, b) != with(c, a, b) {
		t.Error("the order the words come in changes the fingerprint")
	}
	if with(c) != c.Fingerprint() {
		t.Error("With of no words changes the fingerprint")
	}
	prints := []uint64{c.Fingerprint(), New().Fingerprint(), with(c, a), with(c, b), with(c, a, b), with(c, Word{Text: "区块链", Count: 9}), with(New(), a)}
	slices.Sort(prints)
	if len(slices.Compact(prints)) != 7 {
		t.Error("two cutters that differ have the same fingerprint")
	}
}

// Two dictionaries, one for each script.
func TestTwoDictionaries(t *testing.T) {
	thai := mustPack(t, texts("ภาษา", "ไทย", "ภาษาไทย", "ที่"), []Range{{0x0e01, 0x0e3a}, {0x0e40, 0x0e4e}}, false)
	c := New(mustPack(t, readList(t, "testdata/small.txt"), han, true), thai)
	const text = "学生ที่ภาษาไทย中国abc"
	for mode, want := range map[Mode]string{
		Finest:   "学生 ที่ ภาษาไทย ภาษา ไทย 中国 abc",
		Coarsest: "学生 ที่ ภาษาไทย 中国 abc",
		ByWeight: "学生 ที่ ภาษาไทย 中国 abc",
	} {
		if got := strings.Join(cut(c, text, mode), " "); got != want {
			t.Errorf("mode %d: got %s, want %s", mode, got, want)
		}
	}
	// With no dictionary for a script it is a run of letters.
	if got := cut(New(thai), "中国人 ภาษา", Finest); !slices.Equal(got, []string{"中国人", "ภาษา"}) {
		t.Errorf("got %q", got)
	}
}

func TestManyGoroutines(t *testing.T) {
	c := small(t)
	text := strings.Repeat("南京市长江大桥，研究生命的起源 abc123 哈哈哈哈哈。", 200)
	want := map[Mode][]string{}
	for _, m := range []Mode{Finest, Coarsest, ByWeight} {
		want[m] = cut(c, text, m)
	}
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 10 {
				d, err := c.With(Word{Text: fmt.Sprintf("新词%d", g)})
				if err != nil || len(cut(d, fmt.Sprintf("新词%d", g), Coarsest)) != 1 {
					t.Error("a word added is not found", err)
				}
				m := Mode(i % 3)
				if !slices.Equal(cut(c, text, m), want[m]) {
					t.Error("other pieces than alone")
				}
			}
		})
	}
	wg.Wait()
}

// check holds the pieces of a text to what is true of any: in order, inside
// the text, and in one line for a path.
func check(t *testing.T, text string, ps []Piece, mode Mode) {
	t.Helper()
	for i, p := range ps {
		if p.Start < 0 || p.Start >= p.End || p.End > len(text) {
			t.Fatalf("mode %d: %v of %d bytes", mode, p, len(text))
		}
		if i == 0 {
			continue
		}
		o := ps[i-1]
		if mode == Finest && (p.Start < o.Start || p.Start == o.Start && p.End >= o.End) || mode != Finest && p.Start < o.End {
			t.Fatalf("mode %d: %v after %v", mode, p, o)
		}
	}
}

// Long texts are cut through a window. What goes on where one window ends
// must not show.
func TestLongText(t *testing.T) {
	c := small(t)
	part := "南京市长江大桥，研究生命的起源abc123大学生3D打印机 哈哈哈哈哈？中华人民共和国国歌𠮷野家"
	for _, m := range []Mode{Finest, Coarsest, ByWeight} {
		one := cut(c, part+"。", m)
		for _, pad := range []string{"", "。", "。。。", "a。"} {
			const n = 1500
			got := cut(c, pad+strings.Repeat(part+"。", n), m)
			if strings.HasPrefix(pad, "a") {
				got = got[1:]
			}
			if len(got) != n*len(one) {
				t.Fatalf("mode %d, pad %q: %d pieces, want %d", m, pad, len(got), n*len(one))
			}
			for i, s := range got {
				if s != one[i%len(one)] {
					t.Fatalf("mode %d, pad %q: piece %d is %q, want %q", m, pad, i, s, one[i%len(one)])
				}
			}
		}
	}
}

// Text that gives no place to stop, in time linear in its length and memory
// that does not grow.
func TestHardText(t *testing.T) {
	c := small(t)
	const size = 2 << 20
	for name, unit := range map[string]string{
		"one word that overlaps itself": "哈",
		"unknown characters":            "龘",
		"letters":                       "a",
		"letters and digits":            "a1",
		"marks":                         "\u0301",
		"spaces":                        " ",
		"NUL":                           "\x00",
		"not UTF-8":                     "\xff",
		"half a character":              "\xe5\x8c",
		"words that overlap":            "乒乓球拍卖完了有意见分歧人民共和",
	} {
		t.Run(name, func(t *testing.T) {
			long := strings.Repeat(unit, size/len(unit))
			for _, m := range []Mode{Finest, Coarsest, ByWeight} {
				run := func(text string) (time.Duration, uint64, int) {
					var a, b runtime.MemStats
					runtime.ReadMemStats(&a)
					start := time.Now()
					n, end := 0, 0
					for p := range c.Cut(text, m) {
						if m != Finest && p.Start < end {
							t.Fatalf("mode %d: a piece at %d after one up to %d", m, p.Start, end)
						}
						end = p.End
						n++
					}
					d := time.Since(start)
					runtime.ReadMemStats(&b)
					return d, b.TotalAlloc - a.TotalAlloc, n
				}
				d, bytes, n := run(long)
				if bytes > 4<<20 {
					t.Errorf("mode %d: %d bytes of memory", m, bytes)
				}
				if d > 60*time.Second {
					t.Errorf("mode %d: %v for %d bytes", m, d, size)
				}
				t.Logf("mode %d: %v, %d pieces, %d bytes of memory", m, d, n, bytes)
			}
		})
	}
}

// A word is as long as it gets, and lies over the ends of windows.
func TestLongestWords(t *testing.T) {
	long := strings.Repeat("长", maxWord-1) + "短"
	c := New(mustPack(t, texts(long, "长长"), han, false))
	for pad := window - maxWord - 3; pad < window+3; pad++ {
		text := strings.Repeat("。", pad) + long + strings.Repeat("。", window)
		if got := cut(c, text, Coarsest); !slices.Equal(got, []string{long}) {
			t.Fatalf("pad %d: %d pieces", pad, len(got))
		}
	}
	// A run longer than any is cut into runs, at the same places wherever it
	// is.
	run := strings.Repeat("a1", window)
	want := cut(New(), run, Coarsest)
	if len(want) != 2*window/maxRun {
		t.Errorf("%d runs", len(want))
	}
	for pad := range 5 {
		if got := cut(New(), strings.Repeat(" ", pad*777)+run, Coarsest); !slices.Equal(got, want) {
			t.Errorf("pad %d: other pieces", pad)
		}
	}
}

// oracle compares cutters over one dictionary with the reference.
type oracle struct {
	dict   *Dict
	base   *Cutter
	scores map[string]int64
}

func newOracle(t testing.TB, list []Word) *oracle {
	o := &oracle{dict: mustPack(t, list, han, true), scores: map[string]int64{}}
	o.base = New(o.dict)
	for _, w := range list {
		text := string(AppendFolded(nil, w.Text))
		weight, _ := o.dict.look(text)
		o.scores[text] = int64(weight) - int64(o.dict.cost)
	}
	return o
}

func (o *oracle) check(t *testing.T, text string, words []Word) {
	t.Helper()
	c, scores := o.base, o.scores
	if with, err := o.base.With(words...); err == nil && len(words) > 0 {
		c, scores = with, maps.Clone(scores)
		for _, w := range words {
			k := string(AppendFolded(nil, w.Text))
			weight, ok := c.dicts[1].look(k)
			if !ok {
				t.Fatalf("%q was added and is not there", w.Text)
			}
			scores[k] = int64(weight) - int64(o.dict.cost)
		}
	}
	r := newRef(t, text, han, scores, int64(o.dict.cost))
	for mode, want := range map[Mode]func() []Piece{Finest: r.finest, Coarsest: r.coarsest, ByWeight: r.byWeight} {
		got := slices.Collect(c.Cut(text, mode))
		check(t, text, got, mode)
		r.split = false
		if want := want(); !r.split && !slices.Equal(got, want) {
			t.Fatalf("mode %d of %q with %v:\n got %q\nwant %q", mode, text, words, pieces(text, got), pieces(text, want))
		}
		if again := slices.Collect(c.Cut(text, mode)); !slices.Equal(got, again) {
			t.Fatalf("mode %d of %q gives other pieces the second time", mode, text)
		}
	}
}

// Random texts and words from the characters and words of the small list.
func TestRandomText(t *testing.T) {
	list := readList(t, "testdata/small.txt")
	o := newOracle(t, list)
	var units []string
	for _, w := range list {
		units = append(units, w.Text)
		for _, r := range w.Text {
			units = append(units, string(r))
		}
	}
	units = append(units, "a", "Z", "1", "９", "Ａ", "é", "\u0301", " ", "，", "\xff", "\xe5\x8c", "龘", "カ", "😀", "ab12", "x9y8z7")
	rnd := rand.New(rand.NewPCG(5, 6))
	some := func(most int) string {
		var b strings.Builder
		for range 1 + rnd.IntN(most) {
			b.WriteString(units[rnd.IntN(len(units))])
		}
		return b.String()
	}
	for range 5000 {
		var words []Word
		for range rnd.IntN(4) {
			if w := some(3); !strings.ContainsAny(w, " \xff\xe5\x8c") {
				words = append(words, Word{Text: w, Count: uint32(rnd.IntN(3) * 50)})
			}
		}
		o.check(t, some(12), words)
	}
}

func FuzzCut(f *testing.F) {
	for _, s := range []string{
		"中华人民共和国国歌", "南京市长江大桥，研究生命的起源", "2022T恤3D打印机ab12", "用C++写AT&T卡尔·马克思卡拉OK",
		"在𠮷野家吃𠮷", "北\xff京\x00北京\xe5\x8c", "e\u0301\u0301 ３Ｄ打印哈哈哈哈哈", "乒乓球拍卖完了有意见分歧",
	} {
		f.Add(s, "长江 研究生命 a1", uint16(0))
		f.Add(s, "", uint16(300))
	}
	o := newOracle(f, readList(f, "testdata/small.txt"))
	f.Fuzz(func(t *testing.T, text, own string, pad uint16) {
		if len(text) > 600 || len(own) > 200 {
			return
		}
		var words []Word
		for i, s := range strings.Fields(own) {
			words = append(words, Word{Text: s, Count: uint32(i % 3 * 50)})
		}
		// Separators before the text put it anywhere in the first window.
		o.check(t, strings.Repeat(" ", int(pad)%(window+9))+text, words)
	})
}

func pieces(text string, ps []Piece) (out []string) {
	for _, p := range ps {
		out = append(out, text[p.Start:p.End])
	}
	return out
}
