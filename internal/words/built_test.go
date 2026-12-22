// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package words

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// These tests and benchmarks read the dictionaries that
//
//	go run ./internal/words/gen
//
// puts in .build/words, and are left out when they are not there.

var built = []string{"zh-ik", "zh-jieba", "zh-jieba-small"}

func openBuilt(t testing.TB, name string) *Dict {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", ".build", "words", name+".dict"))
	if err != nil {
		t.Skip("no dictionary built: ", err)
	}
	d, err := Open(string(b))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestBuiltHoldsTheList(t *testing.T) {
	for _, name := range built {
		t.Run(name, func(t *testing.T) {
			d := openBuilt(t, name)
			list := readList(t, filepath.Join("..", "..", ".build", "words", "src", name+".txt"))
			checkWords(t, d, list, d.weighted())
			b, err := Pack(list, d.Script(), d.weighted())
			if err != nil {
				t.Fatal(err)
			}
			// The bytes are those of the generator, on every machine.
			if again, err := Open(string(b)); err != nil || again.print != d.print {
				t.Errorf("packed again the list gives other bytes, %v", err)
			}
		})
	}
}

// The examples of the README of the IK analyzer, and of its tests, with its
// dictionary.
//
// The README gives 中华人民共和国国歌 cut by ik_max_word as 中华人民共和国,
// 中华人民, 中华, 华人, 人民共和国, 人民, 人, 民, 共和国, 共和, 和, 国国,
// 国歌. That was another dictionary: the main.dic beside that README has no
// words of one character and no 国国. IK itself, run with that file, gives
// what is here, with 国 for the rule of single characters (see Finest).
func TestBuiltIK(t *testing.T) {
	c := New(openBuilt(t, "zh-ik"))
	for _, x := range []struct {
		mode Mode
		text string
		want string
	}{
		{Finest, "中华人民共和国国歌", "中华人民共和国 中华人民 中华 华人 人民共和国 人民 共和国 共和 国 国歌"},
		{Coarsest, "中华人民共和国国歌", "中华人民共和国 国歌"},
		// Not 中华人民, 共和, 国是, which has more characters in words (see
		// solveCoarsest).
		{Coarsest, "中华人民共和国是", "中华人民共和国 是"},
		{Finest, "菩\U000f112e龟龙麟凤凤", "菩 \U000f112e 龟龙麟凤 凤"},
		{Finest, "菩𠮷龟龙麟凤凤", "菩 𠮷 龟龙麟凤 凤"},
		{Finest, "2023年人才", "2023 年 人才"},
		{Coarsest, "RS12345678901", "RS12345678901"},
		{Finest, "RS12345678901", "RS12345678901 RS 12345678901"},
	} {
		if got := strings.Join(cut(c, x.text, x.mode), " "); got != x.want {
			t.Errorf("mode %d, %q:\n got %s\nwant %s", x.mode, x.text, got, x.want)
		}
	}
}

// Examples of the README of jieba, whose cut without the model for unknown
// words ByWeight is.
func TestBuiltJieba(t *testing.T) {
	c := New(openBuilt(t, "zh-jieba"))
	for text, want := range map[string]string{
		"我来到北京清华大学":     "我 来到 北京 清华大学",
		"中华人民共和国国歌":     "中华人民共和国 国歌",
		"如果放到post中将出错":  "如果 放到 post 中将 出错",
		"「台中」正确应该不会被切开": "台 中 正确 应该 不会 被 切开",
	} {
		if got := strings.Join(cut(c, text, ByWeight), " "); got != want {
			t.Errorf("%q: got %s, want %s", text, got, want)
		}
	}
	// The README of jieba raises the count of 台中 by suggest_freq.
	c, err := c.With(Word{Text: "台中"})
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(cut(c, "「台中」正确应该不会被切开", ByWeight), " "); got != "台中 正确 应该 不会 被 切开" {
		t.Errorf("with 台中 added: got %s", got)
	}
}

func BenchmarkCut(b *testing.B) {
	// WORDS_TEXT names a file to cut. The default is Chinese docs, which
	// hold much code and Latin text.
	file := os.Getenv("WORDS_TEXT")
	if file == "" {
		file = filepath.Join("..", "..", "docs", "start", "philosophy.zh-CN.md")
	}
	data, err := os.ReadFile(file)
	if err != nil {
		b.Fatal(err)
	}
	text := string(data)
	for _, name := range built {
		b.Run(name, func(b *testing.B) {
			c := New(openBuilt(b, name))
			for mode, name := range []string{"finest", "coarsest", "byweight"} {
				b.Run(name, func(b *testing.B) {
					b.SetBytes(int64(len(text)))
					b.ReportAllocs()
					for b.Loop() {
						for range c.Cut(text, Mode(mode)) {
						}
					}
				})
			}
		})
	}
}

// A short text, as a query is.
func BenchmarkCutShort(b *testing.B) {
	c := New(openBuilt(b, "zh-ik"))
	b.ReportAllocs()
	for b.Loop() {
		for range c.Cut("南京市长江大桥", Coarsest) {
		}
	}
}

func BenchmarkWith(b *testing.B) {
	c := New(openBuilt(b, "zh-jieba"))
	list := readList(b, filepath.Join("..", "..", ".build", "words", "src", "zh-ik.txt"))[:10000]
	for b.Loop() {
		if _, err := c.With(list...); err != nil {
			b.Fatal(err)
		}
	}
}

// The heap a dictionary takes beside its data, which lies in the program, and
// the memory of a cutter with 10,000 words of its own.
func TestBuiltHeap(t *testing.T) {
	openBuilt(t, "zh-ik")
	b, err := os.ReadFile(filepath.Join("..", "..", ".build", "words", "zh-ik.dict"))
	if err != nil {
		t.Fatal(err)
	}
	data := string(b)
	live := func() uint64 {
		runtime.GC()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return m.HeapAlloc
	}
	before := live()
	d, err := Open(data)
	if err != nil {
		t.Fatal(err)
	}
	c := New(d)
	for range c.Cut("中华人民共和国", Coarsest) {
	}
	opened := live() - before
	if opened > 512<<10 {
		t.Errorf("a cutter takes %d bytes of heap", opened)
	}
	var list []Word
	for i := range 10000 {
		list = append(list, Word{Text: string(rune(0x4e00+i%5000)) + string(rune(0x5000+i/7)) + "词"})
	}
	before = live()
	c, err = c.With(list...)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("a cutter: %d bytes, 10,000 words: %d bytes", opened, live()-before)
	runtime.KeepAlive(c)
	runtime.KeepAlive(list)
}
