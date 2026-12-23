// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package words

import (
	"bytes"
	"maps"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// small reads the word list of the tests, a word and its count a line.
func small(t testing.TB) []Word {
	t.Helper()
	b, err := os.ReadFile("testdata/small.txt")
	if err != nil {
		t.Fatal(err)
	}
	var list []Word
	for line := range strings.Lines(string(b)) {
		f := strings.Fields(line)
		n, err := strconv.ParseUint(f[1], 10, 32)
		if err != nil {
			t.Fatal(err)
		}
		list = append(list, Word{f[0], uint32(n)})
	}
	return list
}

func mustPack(t testing.TB, list []Word) *Dict {
	t.Helper()
	b, err := Pack(list)
	if err != nil {
		t.Fatal(err)
	}
	d, err := Open(string(b))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func sum(list []Word) map[string]uint32 {
	m := map[string]uint32{}
	for _, w := range list {
		m[w.Text] += w.Count
	}
	return m
}

// checkWords holds the dictionary to a map of the same list: every word with
// its count, every start of a word, and words with one character changed.
func checkWords(t *testing.T, list []Word) {
	t.Helper()
	d, want := mustPack(t, list), sum(list)
	if got := maps.Collect(d.All()); !maps.Equal(got, want) || d.Len() != len(want) {
		t.Errorf("All gives %d words and Len is %d, want %d", len(got), d.Len(), len(want))
	}
	check := func(s string) {
		if got := d.Count(s); got != want[s] {
			t.Fatalf("%q has the count %d, want %d", s, got, want[s])
		}
	}
	check("")
	rnd := rand.New(rand.NewPCG(1, 2))
	some := func() rune { return []rune(list[rnd.IntN(len(list))].Text)[0] }
	for s := range want {
		rs := []rune(s)
		for i := 1; i <= len(rs); i++ {
			check(string(rs[:i]))
		}
		check(s + string(some()))
		rs[rnd.IntN(len(rs))] = some()
		check(string(rs))
	}
}

func TestPackHoldsTheList(t *testing.T) {
	list := small(t)
	// A state with many edges, words with common ends and a word given twice.
	for r := range rune(500) {
		list = append(list, Word{"不" + string(0x5000+3*r), uint32(r + 1)}, Word{string(0x6000+r) + "生命", 7})
	}
	checkWords(t, append(list, list[3], list[3]))
	// Long words, characters past U+FFFF and of other scripts.
	checkWords(t, []Word{{strings.Repeat("长", MaxWord), 1}, {"長", math.MaxUint32}, {"𠮷野家", 3}, {"ภาษาไทย", 3}, {"\U0010fffd", 1 << 31}})
}

func TestPackIsTheSameInAnyOrder(t *testing.T) {
	list := small(t)
	a, err := Pack(list)
	if err != nil {
		t.Fatal(err)
	}
	for range 5 {
		rand.Shuffle(len(list), func(i, j int) { list[i], list[j] = list[j], list[i] })
		if b, err := Pack(list); err != nil || !bytes.Equal(a, b) {
			t.Fatal("another order of the list gives other bytes", err)
		}
	}
}

func TestPackRefuses(t *testing.T) {
	for _, list := range [][]Word{
		{{"", 1}}, {{"\xff", 1}}, {{"长", 0}}, {{strings.Repeat("长", MaxWord+1), 1}},
		{{"长", math.MaxUint32}, {"长", 1}},
	} {
		if _, err := Pack(list); err == nil {
			t.Errorf("Pack took %v", list)
		}
	}
	var many, counts []Word
	for i := range uint32(1<<16 + 1) {
		many = append(many, Word{string(rune(0x20000 + i)), 1})
		counts = append(counts, Word{string(rune(0x4e00+i>>8)) + string(rune(0x5e00+i&0xff)), i + 1})
	}
	if _, err := Pack(many[:1<<16]); err == nil {
		t.Error("Pack took 65,536 different characters")
	}
	if _, err := Pack(counts); err == nil {
		t.Error("Pack took 65,537 different counts")
	}
	checkWords(t, many[:1<<16-1])
	checkWords(t, counts[:1<<16])
}

func TestOpenRefuses(t *testing.T) {
	b, err := Pack(small(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"", string(b[:20]), string(b[:len(b)-1]), string(b) + "x", "x" + string(b[1:])} {
		if _, err := Open(s); err == nil {
			t.Errorf("Open took %d of %d bytes", len(s), len(b))
		}
	}
}

func TestLog2(t *testing.T) {
	last := int64(-1)
	for _, n := range []uint64{1, 2, 3, 5, 7, 100, 883634, 883635, 3188252, 60101967, 1<<32 - 1, 1 << 40, math.MaxUint64} {
		got := log2(n)
		if want := math.Log2(float64(n)) * (1 << 32); math.Abs(float64(got)-want) > 2 {
			t.Errorf("log2(%d) is %d, want %.1f", n, got, want)
		}
		if got <= last {
			t.Errorf("log2(%d) is not above that of the number before", n)
		}
		last = got
	}
	if log2(1) != 0 || log2(1<<20) != 20<<32 {
		t.Error("the logarithm of a power of two is not exact")
	}
}

func FuzzPack(f *testing.F) {
	f.Add("中国 中国人 国人 人 中国")
	f.Fuzz(func(t *testing.T, s string) {
		var list []Word
		for i, w := range strings.Fields(strings.ToValidUTF8(s, "")) {
			if w = strings.Trim(w, "\x00"); w != "" && len(w) <= MaxWord && !slices.Contains([]byte(w), 0) {
				list = append(list, Word{w, uint32(i%5 + 1)})
			}
		}
		if len(list) > 0 {
			checkWords(t, list)
		}
	})
}
