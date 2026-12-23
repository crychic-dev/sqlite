// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package chinese

import (
	"math"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/liustack/sqlite/internal/chinese/jieba"
)

// TestLikeJieba holds the cut of a run to that of jieba 0.42.1 in its exact
// mode without the model for unknown words (HMM=False).
//
// testdata/jieba.txt has the runs of Han characters, five long and more, of the
// Chinese docs of this repository, and 2,000 made of words that lie over each
// other. jieba cut them with the dictionary of this package, written back as
// its text form. A second cut on a line, after a tab, is that of jieba with its
// own dictionary, where it differs because two words are one here.
//
// The two may differ only where two ways to cut are as good as each other but
// for the rounding of their sums. CHINESE_JIEBA names another file to compare.
func TestLikeJieba(t *testing.T) {
	file := os.Getenv("CHINESE_JIEBA")
	if file == "" {
		file = "testdata/jieba.txt"
	}
	b, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	dict := jieba.Dict()
	total := 0.0
	for _, n := range dict.All() {
		total += float64(n)
	}
	score := func(ws []string) (s float64) {
		for _, w := range ws {
			w, _ := Fold(w)
			s += math.Log2(float64(max(dict.Count(w), 1)) / total)
		}
		return s
	}
	runs, differ, folded := 0, 0, 0
	for line := range strings.Lines(string(b)) {
		cut, own, two := strings.Cut(strings.TrimSpace(line), "\t")
		want := strings.Fields(cut)
		got := pieces(chinese1, strings.Join(want, ""))
		runs++
		if two {
			folded++
			if slices.Equal(got, strings.Fields(own)) {
				t.Errorf("%q: cut as by the dictionary not folded", got)
			}
		}
		if slices.Equal(got, want) {
			continue
		}
		differ++
		gap := math.Abs(score(got) - score(want))
		t.Logf("%q, and jieba %q, %g apart", got, want, gap)
		if gap > 1e-6 {
			t.Errorf("%q is not as good as %q", got, want)
		}
	}
	t.Logf("%d runs, %d differ, %d by folding", runs, differ, folded)
}

// pieces gives the pieces of a run as it is written.
func pieces(d *Dict, text string) (out []string) {
	skip := 0
	t := d.Tokenizer()
	for t.Reset([]byte(text), false); t.Next(); {
		switch {
		case t.kind != character:
		case skip > 0:
			skip--
		default:
			_, start, end := t.Token()
			if skip = t.size - 1; skip > 0 {
				end = t.chars[t.piece-1].end
			}
			out = append(out, text[start:end])
		}
	}
	return out
}
