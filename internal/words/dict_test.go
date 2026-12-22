// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package words

import (
	"bytes"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode"
)

// han is a script for the tests, with kana and what is past U+FFFF.
var han = []Range{{0x4e00, 0x9fff}, {0x3041, 0x309f}, {0x30a1, 0x30fa}, {0x20000, 0x3ffff}}

// readList reads a word list, a word and maybe a count a line.
func readList(t testing.TB, file string) []Word {
	t.Helper()
	b, err := os.ReadFile(file)
	if err != nil {
		t.Skip(err)
	}
	var list []Word
	for line := range strings.Lines(strings.TrimPrefix(string(b), "\ufeff")) {
		f := strings.Fields(line)
		if len(f) == 0 {
			continue
		}
		w := Word{Text: f[0]}
		if len(f) > 1 {
			n, err := strconv.ParseUint(f[1], 10, 32)
			if err != nil {
				t.Fatal(err)
			}
			w.Count = uint32(n)
		}
		list = append(list, w)
	}
	return list
}

func mustPack(t testing.TB, list []Word, script []Range, weighted bool) *Dict {
	t.Helper()
	b, err := Pack(list, script, weighted)
	if err != nil {
		t.Fatal(err)
	}
	d, err := Open(string(b))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func texts(list ...string) []Word {
	var ws []Word
	for _, s := range list {
		ws = append(ws, Word{Text: s})
	}
	return ws
}

// look finds a folded word in the dictionary.
func (d *Dict) look(word string) (weight uint8, ok bool) {
	state := uint32(0)
	var e uint32
	for i, r := range []rune(word) {
		if i > 0 && state == 0 {
			return 0, false
		}
		if e, weight, ok = d.step(state, d.code(r)); !ok {
			return 0, false
		}
		state = e & targetMask
	}
	return weight, e&wordEnds != 0
}

// checkWords holds the dictionary to a map of the same list: every word with
// its weight, every start of a word, and words with one character changed.
func checkWords(t *testing.T, d *Dict, list []Word, weighted bool) {
	t.Helper()
	want := map[string]uint32{}
	var chars []rune
	for _, w := range list {
		rs, err := normal(w.Text)
		if err != nil {
			t.Fatal(err)
		}
		want[string(rs)] = max(want[string(rs)], w.Count, 1)
		chars = append(chars, rs[0])
	}
	if d.Len() != len(want) {
		t.Errorf("Len is %d, want %d", d.Len(), len(want))
	}
	rnd := rand.New(rand.NewPCG(1, 2))
	check := func(s string) {
		n, in := want[s]
		w, ok := d.look(s)
		if ok != in {
			t.Fatalf("%q found: %v, want %v", s, ok, in)
		}
		if ok && weighted {
			if exact := 8 * math.Log2(float64(n)); math.Abs(float64(w)-exact) > 0.51 {
				t.Fatalf("%q weighs %d, want %.2f", s, w, exact)
			}
		}
	}
	for s := range want {
		rs := []rune(s)
		for i := 1; i <= len(rs); i++ {
			check(string(rs[:i]))
		}
		rs[rnd.IntN(len(rs))] = chars[rnd.IntN(len(chars))]
		check(string(rs))
		check(s + string(chars[rnd.IntN(len(chars))]))
	}
}

func TestPackHoldsTheList(t *testing.T) {
	list := readList(t, "testdata/small.txt")
	// A state with many edges, and words with common ends.
	for r := range rune(500) {
		list = append(list, Word{Text: "不" + string(0x5000+3*r), Count: uint32(r)}, Word{Text: string(0x6000+r) + "生命", Count: 7})
	}
	for _, weighted := range []bool{false, true} {
		checkWords(t, mustPack(t, list, han, weighted), list, weighted)
	}
}

func TestPackIsTheSameInAnyOrder(t *testing.T) {
	list := readList(t, "testdata/small.txt")
	a, err := Pack(list, han, true)
	if err != nil {
		t.Fatal(err)
	}
	for range 5 {
		rand.Shuffle(len(list), func(i, j int) { list[i], list[j] = list[j], list[i] })
		if b, err := Pack(append(list, list[3]), han, true); err != nil || !bytes.Equal(a, b) {
			t.Fatal("another order of the list gives other bytes", err)
		}
	}
}

// The form means nothing by a character: scripts with combining marks, long
// words and characters past U+FFFF are held like any other.
func TestPackOtherScripts(t *testing.T) {
	long := strings.Repeat("កម្ពុជា", 18) // 126 characters
	list := texts("ភាសាខ្មែរ", "ព្រះរាជាណាចក្រកម្ពុជា", long, "ภาษาไทย", "ที่", "ພາສາລາວ", "မြန်မာ", "𠮷野家", "\U0010fffd", "é", "e\u0301")
	checkWords(t, mustPack(t, list, nil, false), list, false)
}

func TestPackRefuses(t *testing.T) {
	for _, s := range []string{"", "\xff", "a\x00b", "two words", "全　角", "\ufffd", strings.Repeat("长", 129), "a\nb"} {
		if _, err := Pack(texts(s), han, false); err == nil {
			t.Errorf("Pack took %q", s)
		}
		if _, err := New().With(Word{Text: s}); err == nil {
			t.Errorf("With took %q", s)
		}
	}
	var many []Word
	for r := rune(0x20000); len(many) < 1<<16; r++ {
		many = append(many, Word{Text: string(r)})
	}
	if _, err := Pack(many, han, false); err == nil {
		t.Error("Pack took 65,536 different characters")
	}
	if _, err := Pack(many[:manyChars-1], han, false); err != nil {
		t.Error(err)
	}
}

func TestPackEmpty(t *testing.T) {
	c := New(mustPack(t, nil, han, true))
	if got := cut(c, "中国 ok", Finest); !slices.Equal(got, []string{"中", "国", "ok"}) {
		t.Errorf("got %q", got)
	}
}

func TestOpenDamaged(t *testing.T) {
	b, err := Pack(readList(t, "testdata/small.txt"), han, true)
	if err != nil {
		t.Fatal(err)
	}
	for n := range len(b) {
		if n < 200 || n%97 == 0 {
			if _, err := Open(string(b[:n])); err == nil {
				t.Fatalf("Open took the first %d of %d bytes", n, len(b))
			}
		}
	}
	if _, err := Open(string(b) + "x"); err == nil {
		t.Error("Open took a byte too many")
	}
	// Bytes changed may give wrong words, but no panic and no endless loop.
	rnd := rand.New(rand.NewPCG(3, 4))
	for range 3000 {
		x := bytes.Clone(b)
		for range 1 + rnd.IntN(50) {
			x[rnd.IntN(len(x))] = byte(rnd.Uint32())
		}
		d, err := Open(string(x))
		if err != nil {
			continue
		}
		c := New(d)
		for _, m := range []Mode{Finest, Coarsest, ByWeight} {
			for range c.Cut("中华人民共和国国歌 3D打印机卡拉OK𠮷野家", m) {
			}
		}
	}
}

func TestWeightOf(t *testing.T) {
	for _, n := range []uint64{0, 1, 2, 3, 5, 7, 100, 883634, 3188252, 60101967, 1<<32 - 1, 1 << 40, math.MaxUint64} {
		want := 8 * math.Log2(float64(max(n, 1)))
		if got := weightOf(n, 1000); math.Abs(float64(got)-want) > 0.51 {
			t.Errorf("weightOf(%d) is %d, want %.2f", n, got, want)
		}
	}
	for i, l := range logs[1:] {
		if want := math.Log2(float64(i+1)) * (1 << 32); math.Abs(float64(l)-want) > 2 {
			t.Errorf("the logarithm of %d is %d, want %.0f", i+1, l, want)
		}
	}
}

// The table of kinds is that of package unicode at the version it was made
// from.
func TestClassTable(t *testing.T) {
	if unicode.Version != classVersion {
		t.Skipf("this Go has Unicode %s, the table %s", unicode.Version, classVersion)
	}
	for r := range rune(unicode.MaxRune + 1) {
		want := uint8(separator)
		switch {
		case 'A' <= r && r <= 'Z':
			continue // folded before
		case unicode.Is(unicode.Nd, r):
			want = digit
		case unicode.In(r, unicode.L, unicode.N, unicode.Co):
			want = letter
		case unicode.Is(unicode.M, r):
			want = mark
		}
		if got := classOf(r); got != want {
			t.Fatalf("%U is of kind %d, want %d", r, got, want)
		}
	}
}
