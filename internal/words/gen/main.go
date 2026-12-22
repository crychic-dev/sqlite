// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Gen makes the packed dictionaries of internal/words from word lists other
// projects publish. Run it from the root of the repository:
//
//	go run ./internal/words/gen            # all of them
//	go run ./internal/words/gen zh-ik      # one of them
//	go run ./internal/words/gen -classes   # classtable.go
//
// It downloads a list once into .build/words/src, checks its SHA-256, and
// writes .build/words/<name>.dict. Neither is checked in. The same list always
// gives the same bytes.
package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"go/format"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/liustack/sqlite/internal/words"
)

// A source is a published word list: a word a line, with its count after a
// space if weighted.
type source struct {
	name     string
	url      string
	sha256   string
	license  string
	script   []words.Range
	weighted bool
}

// chinese is what the IK analyzer cuts one character at a time where no word
// is: ideographs, and the characters of Japanese and Korean between them.
var chinese = []words.Range{
	{Lo: 0x4e00, Hi: 0x9fff},   // CJK unified ideographs
	{Lo: 0x3400, Hi: 0x4dbf},   // extension A
	{Lo: 0x20000, Hi: 0x3ffff}, // the planes of ideographs, extension B and on
	{Lo: 0xf900, Hi: 0xfaff},   // compatibility ideographs
	{Lo: 0x2e80, Hi: 0x2fdf},   // radicals
	{Lo: 0x3005, Hi: 0x3007},   // iteration mark, closing mark, zero
	{Lo: 0x3041, Hi: 0x309f},   // hiragana
	{Lo: 0x30a1, Hi: 0x30fa},   // katakana, without its middle dot
	{Lo: 0x30fc, Hi: 0x30ff},
	{Lo: 0x31f0, Hi: 0x31ff}, // small katakana
	{Lo: 0xff66, Hi: 0xff9f}, // half width katakana
	{Lo: 0xac00, Hi: 0xd7a3}, // hangul syllables
	{Lo: 0x1100, Hi: 0x11ff}, // hangul jamo
	{Lo: 0x3131, Hi: 0x318e}, // hangul compatibility jamo
}

const (
	ikCommit    = "6d2d70fd1a237cbf75cde254e8e4d6319b81266c" // 2026-06-30
	jiebaCommit = "67fa2e36e72f69d9134b8a1037b83fbb070b9775" // 2020-02-15
)

var sources = []source{
	{
		name:    "zh-ik",
		url:     "https://raw.githubusercontent.com/infinilabs/analysis-ik/" + ikCommit + "/config/main.dic",
		sha256:  "25c969b3c3028877ea40fddb0839f7e1977662365fef58546b245bb777178f4f",
		license: "Apache-2.0, INFINI Labs",
		script:  chinese,
	},
	{
		name:     "zh-jieba",
		url:      "https://raw.githubusercontent.com/fxsjy/jieba/" + jiebaCommit + "/jieba/dict.txt",
		sha256:   "7197c3211ddd98962b036cdf40324d1ea2bfaa12bd028e68faa70111a88e12a8",
		license:  "MIT, Sun Junyi",
		script:   chinese,
		weighted: true,
	},
	{
		name:     "zh-jieba-small",
		url:      "https://raw.githubusercontent.com/fxsjy/jieba/" + jiebaCommit + "/extra_dict/dict.txt.small",
		sha256:   "479cf8cc37e78bc908ae330d9153375547d4ff7f7d03a1ac4d4908d3677ff664",
		license:  "MIT, Sun Junyi",
		script:   chinese,
		weighted: true,
	},
}

func main() {
	dir := flag.String("dir", filepath.Join(".build", "words"), "where the dictionaries go")
	classes := flag.Bool("classes", false, "write internal/words/classtable.go from the Unicode tables of this Go")
	flag.Parse()
	if err := run(*dir, *classes, flag.Args()); err != nil {
		fmt.Fprintln(os.Stderr, "gen:", err)
		os.Exit(1)
	}
}

func run(dir string, classes bool, names []string) error {
	if classes {
		return writeClasses(filepath.Join("internal", "words", "classtable.go"))
	}
	for _, n := range names {
		if !slices.ContainsFunc(sources, func(s source) bool { return s.name == n }) {
			return fmt.Errorf("no word list %q", n)
		}
	}
	for _, s := range sources {
		if len(names) > 0 && !slices.Contains(names, s.name) {
			continue
		}
		list, err := s.get(filepath.Join(dir, "src"))
		if err != nil {
			return err
		}
		all, err := parse(list, s.weighted)
		if err != nil {
			return fmt.Errorf("%s: %w", s.name, err)
		}
		data, err := words.Pack(all, s.script, s.weighted)
		if err != nil {
			return fmt.Errorf("%s: %w", s.name, err)
		}
		d, err := words.Open(string(data))
		if err != nil {
			return fmt.Errorf("%s: %w", s.name, err)
		}
		if err := os.WriteFile(filepath.Join(dir, s.name+".dict"), data, 0o644); err != nil {
			return err
		}
		fmt.Printf("%s.dict: %d words, %d bytes, SHA-256 %x (%s)\n", s.name, d.Len(), len(data), sha256.Sum256(data), s.license)
	}
	return nil
}

// get gives the bytes of the list, from the download before if there is one.
func (s source) get(dir string) ([]byte, error) {
	file := filepath.Join(dir, s.name+".txt")
	if b, err := os.ReadFile(file); err == nil && s.check(b) == nil {
		return b, nil
	}
	resp, err := http.Get(s.url)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s: %s", s.url, resp.Status)
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", s.url, err)
	}
	if err := s.check(b); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return b, os.WriteFile(file, b, 0o644)
}

func (s source) check(b []byte) error {
	sum := sha256.Sum256(b)
	if got := hex.EncodeToString(sum[:]); got != s.sha256 {
		return fmt.Errorf("%s has SHA-256 %s, want %s", s.url, got, s.sha256)
	}
	return nil
}

func parse(list []byte, weighted bool) ([]words.Word, error) {
	var all []words.Word
	sc := bufio.NewScanner(bytes.NewReader(bytes.TrimPrefix(list, []byte("\ufeff"))))
	for n := 1; sc.Scan(); n++ {
		f := strings.Fields(sc.Text())
		if len(f) == 0 {
			continue
		}
		w := words.Word{Text: f[0]}
		if weighted {
			if len(f) < 2 {
				return nil, fmt.Errorf("line %d: no count", n)
			}
			c, err := strconv.ParseUint(f[1], 10, 32)
			if err != nil {
				return nil, fmt.Errorf("line %d: %w", n, err)
			}
			w.Count = uint32(c)
		} else if len(f) > 1 {
			return nil, fmt.Errorf("line %d: more than a word", n)
		}
		all = append(all, w)
	}
	return all, sc.Err()
}

// writeClasses writes the table of letters, digits and marks above ASCII.
// Letters are what FTS5's unicode61 takes for parts of words: the categories
// L, N and Co, here with the decimal digits (Nd) apart.
func writeClasses(file string) error {
	var b bytes.Buffer
	fmt.Fprintf(&b, `// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Code generated by go run ./internal/words/gen -classes. DO NOT EDIT.

package words

// classVersion is the version of Unicode classTable is from.
const classVersion = %q

var classTable = [...]classRange{
`, unicode.Version)
	kind := func(r rune) string {
		switch {
		case unicode.Is(unicode.Nd, r):
			return "digit"
		case unicode.In(r, unicode.L, unicode.N, unicode.Co):
			return "letter"
		case unicode.Is(unicode.M, r):
			return "mark"
		}
		return ""
	}
	lo, last := rune(0x80), kind(0x80)
	for r := rune(0x81); r <= unicode.MaxRune+1; r++ {
		k := kind(r)
		if k == last {
			continue
		}
		if last != "" {
			fmt.Fprintf(&b, "{%#x, %#x, %s},\n", lo, r-1, last)
		}
		lo, last = r, k
	}
	b.WriteString("}\n")
	src, err := format.Source(b.Bytes())
	if err != nil {
		return err
	}
	return os.WriteFile(file, src, 0o644)
}
