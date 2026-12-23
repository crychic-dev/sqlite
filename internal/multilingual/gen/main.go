// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Gen writes the tables of package multilingual from the data of Unicode and
// OpenCC, at versions pinned by their SHA-256:
//
//	go run ./internal/multilingual/gen <dir>
//
// downloads into dir what is not there yet, checks it, and writes
// internal/multilingual/tables.go and internal/multilingual/testdata/canon.txt.
// Run it from the root of the repository.
//
// The tables are frozen: an index of a user was cut with them, and its rows
// are taken out by cutting their text again. A change of what any text gives
// needs a tokenizer of another name.
package main

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"go/format"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

const (
	unicodeVersion = "18.0.0"
	openCC         = "025f371dc76b598d77384fbdab90c937471844d8" // ver.1.4.2
)

const (
	ucd    = "https://www.unicode.org/Public/" + unicodeVersion + "/ucd/"
	opencc = "https://raw.githubusercontent.com/BYVoid/OpenCC/" + openCC + "/data/dictionary/"
)

var sources = []struct{ url, sum string }{
	{ucd + "UnicodeData.txt", "0736451de439ae7baf1425136617da495e09ee5afbe6e394374db7009ea08950"},
	{ucd + "LineBreak.txt", "ae8cf1970c73f3f1a12d77852df96c4b2b1723ca8b388e36bb5739250c6849de"},
	{ucd + "Scripts.txt", "0071fd81b6aeae25f6e8bce8efec3066a6476a91b49bdb2f52dc76e817862a6a"},
	{ucd + "DerivedCoreProperties.txt", "09c928886a178fcafd93c29e4bd59073a058e5a100b716d425cb563ab50f68c9"},
	{ucd + "CaseFolding.txt", "a004797658a457bec4dc11683e39f69249ea3b595b752dbea6721c4c9f587b0d"},
	{ucd + "EquivalentUnifiedIdeograph.txt", "c86c80f6a0d1d47c9a5aadfbf1c26f1a732d662d9ccb0ed2d397919ecc47bf72"},
	{ucd + "Unihan.zip", "4c93ea9c1f636451729a840978f1667a53886af37ba854fdcce109721c63d43e"},
	// Read by TestNormalizationTest, not by gen.
	{ucd + "NormalizationTest.txt", "25a50d816764b04abfb4a646d3eb2b2a803284c3873d9a06757b94fe4513dde3"},
	{opencc + "TSCharacters.txt", "737c21c66f55a419dd6956cb3089476cdefc5a36877452631617696df1e5d925"},
	{opencc + "JPShinjitaiCharacters.txt", "12cec7250b873ef52b36d8f92218d4f92c0aaf5d8cd7c58fe42d9785bdcdc43a"},
}

const maxRune = 0x10FFFF

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: go run ./internal/multilingual/gen <dir>")
		os.Exit(2)
	}
	if err := run(os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, "gen:", err)
		os.Exit(1)
	}
}

func run(dir string) error {
	pkg := filepath.Join("internal", "multilingual")
	if _, err := os.Stat(filepath.Join(pkg, "gen", "main.go")); err != nil {
		return fmt.Errorf("%v (run it from the root of the repository)", err)
	}
	files := map[string][]byte{}
	for _, s := range sources {
		b, err := fetch(dir, s.url, s.sum)
		if err != nil {
			return err
		}
		files[path.Base(s.url)] = b
	}
	d, err := parse(files)
	if err != nil {
		return err
	}
	g := newRules(d)
	src, err := g.tables()
	if err != nil {
		return err
	}
	src, err = format.Source(src)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(pkg, "tables.go"), src, 0o644); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(pkg, "testdata", "canon.txt"), d.canon(), 0o644)
}

// fetch returns the file of url, from dir when it is there.
func fetch(dir, url, sum string) ([]byte, error) {
	name := filepath.Join(dir, path.Base(url))
	b, err := os.ReadFile(name)
	if os.IsNotExist(err) {
		if b, err = download(url); err != nil {
			return nil, err
		}
		if err = os.MkdirAll(dir, 0o755); err == nil {
			err = os.WriteFile(name, b, 0o644)
		}
	}
	if err != nil {
		return nil, err
	}
	if got := sha256.Sum256(b); hex.EncodeToString(got[:]) != sum {
		return nil, fmt.Errorf("%s: SHA-256 is %x, want %s", name, got, sum)
	}
	return b, nil
}

func download(url string) ([]byte, error) {
	resp, err := http.Get(url)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s: %s", url, resp.Status)
	}
	return io.ReadAll(resp.Body)
}

// data is what the files say of each character.
type data struct {
	name, gc, script, lb []string
	ccc                  []uint8
	tag                  []string // the kind of a compatibility decomposition, "<circle>"
	decomp               [][]rune // one step, canonical when tag is empty
	num                  []string // the numeric value
	ignorable            []bool   // Default_Ignorable_Code_Point
	fold                 map[rune][]rune
	radical              map[rune]rune // the Han character a radical stands for
	han                  map[rune]rune // Han characters that are one in the index
}

func parse(files map[string][]byte) (*data, error) {
	n := maxRune + 1
	d := &data{
		name: make([]string, n), gc: make([]string, n), script: make([]string, n), lb: make([]string, n),
		ccc: make([]uint8, n), tag: make([]string, n), decomp: make([][]rune, n), num: make([]string, n),
		ignorable: make([]bool, n), fold: map[rune][]rune{}, radical: map[rune]rune{},
	}
	first := rune(0)
	for f := range fields(files["UnicodeData.txt"], ";") {
		r := hexRune(f[0])
		if strings.HasSuffix(f[1], ", First>") {
			first = r
			continue
		}
		lo := r
		if strings.HasSuffix(f[1], ", Last>") {
			lo = first
		}
		ccc, err := strconv.Atoi(f[3])
		if err != nil {
			return nil, err
		}
		for c := lo; c <= r; c++ {
			d.name[c], d.gc[c], d.ccc[c], d.num[c] = f[1], f[2], uint8(ccc), f[8]
			seq := f[5]
			if strings.HasPrefix(seq, "<") {
				d.tag[c], seq, _ = strings.Cut(seq, " ")
			}
			d.decomp[c] = hexRunes(seq)
		}
	}
	property := func(file string, set func(c rune, v string)) {
		for f := range fields(files[file], ";") {
			a, b, ok := strings.Cut(f[0], "..")
			if !ok {
				b = a
			}
			for c := hexRune(a); c <= hexRune(b); c++ {
				set(c, f[1])
			}
		}
	}
	property("LineBreak.txt", func(c rune, v string) { d.lb[c] = v })
	property("Scripts.txt", func(c rune, v string) { d.script[c] = v })
	property("DerivedCoreProperties.txt", func(c rune, v string) {
		if v == "Default_Ignorable_Code_Point" {
			d.ignorable[c] = true
		}
	})
	property("EquivalentUnifiedIdeograph.txt", func(c rune, v string) { d.radical[c] = hexRune(v) })
	for f := range fields(files["CaseFolding.txt"], ";") {
		if f[1] == "C" || f[1] == "F" {
			d.fold[hexRune(f[0])] = hexRunes(f[2])
		}
	}
	gb, err := gb2312(files["Unihan.zip"])
	if err != nil {
		return nil, err
	}
	d.han = hanClasses(files["TSCharacters.txt"], files["JPShinjitaiCharacters.txt"], gb)
	return d, nil
}

// fields yields the fields of each line of a file of Unicode, without comments.
func fields(b []byte, sep string) func(func([]string) bool) {
	return func(yield func([]string) bool) {
		for line := range strings.Lines(string(b)) {
			line, _, _ = strings.Cut(line, "#")
			if strings.TrimSpace(line) == "" {
				continue
			}
			f := strings.Split(line, sep)
			for i := range f {
				f[i] = strings.TrimSpace(f[i])
			}
			if !yield(f) {
				return
			}
		}
	}
}

func hexRune(s string) rune {
	v, err := strconv.ParseUint(strings.TrimSpace(s), 16, 32)
	if err != nil {
		panic(err)
	}
	return rune(v)
}

func hexRunes(s string) []rune {
	var out []rune
	for _, f := range strings.Fields(s) {
		out = append(out, hexRune(f))
	}
	return out
}

// gb2312 returns the Han characters of GB 2312, the common ones of Chinese
// written with simplified characters, with their place in it.
func gb2312(unihan []byte) (map[rune]int, error) {
	z, err := zip.NewReader(bytes.NewReader(unihan), int64(len(unihan)))
	if err != nil {
		return nil, err
	}
	f, err := z.Open("Unihan_IRGSources.txt")
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(f)
	if err != nil {
		return nil, err
	}
	out := map[rune]int{}
	for f := range fields(b, "\t") {
		if at, ok := strings.CutPrefix(f[2], "G0-"); ok && f[1] == "kIRG_GSource" {
			out[hexRune(f[0][2:])] = int(hexRune(at))
		}
	}
	if len(out) != 6763 {
		return nil, fmt.Errorf("GB 2312 has 6763 Han characters, not %d", len(out))
	}
	return out, nil
}

// apart are lines of the tables that are not followed: they would make two common
// characters one that mean different things. 連 is 连, and Japanese writes it
// for 聯 (联) too. 坏 was 坯, and 俱 was 具, in old texts alone.
var apart = map[[2]rune]bool{{'連', '聯'}: true, {'坏', '坯'}: true, {'俱', '具'}: true}

// variants are characters that are another way to write the one after them, in
// names above all, which the tables of OpenCC do not have. Those of a line are
// read alike and mean the same as its last one. "sem" and "z" say that Unihan
// links the two (kSemanticVariant, kZVariant). Where it does not, it gives both
// the same readings and definition, unless something else is said. Two characters
// that can be two words stay apart, however often one is taken for the other:
// 斉 (齊) and 斎 (齋), 崎 and 埼 and 碕, 祐 and 佑.
var variants = []string{
	// Names of people and places in Japan.
	"髙高",  // sem
	"﨑嵜崎", // sem. 﨑 is no compatibility character, whatever its block says
	"邉邊",
	"濵濱", // sem
	"浜濱", // 横浜. In China 浜 is a creek, 河浜, and will find the bank 河滨
	"𠮷吉", // the same readings, Unihan has no definition
	"嶋嶌島",
	"栁柳", // sem
	"桒桑", // the same readings, Unihan has no definition
	"冨富",
	"渕淵", // the same readings, Unihan defines 渕 by another sense of 淵
	"圡土", // the same readings, Unihan has no definition
	"穐秋",
	"剱劔劒劍", // sem for 劒
	"舩船",
	"寳宝", // sem
	"篭籠",
	"埜野", // sem
	"逹達",
	"薗園",
	"槗橋",  // the same readings, Unihan has no definition
	"昻昂",  // sem
	"曻昇",  // the same readings, Unihan has no definition
	"㐂喜",  // Unihan: a Japanese variant of 喜
	"靏靍鶴", // the same readings, Unihan has no definition
	"鴬鶯",
	"壷壺",
	"頚頸",
	"頬頰",
	"娯娛", // z
	"鐡鐵",
	"煕熈熙", // sem for 熈

	// The older shapes, which names in Japan and all of Korea's hanja have.
	"淸清", "靑青", "尙尚", "愼慎", "裵裴",
	"郞郎", "硏研", "飮飲", // z
	"兪俞", // sem

	// 牠 is 它 for an animal, in Taiwan. sem
	"牠它",
	// 甚麼 is how Hong Kong writes 什麼. Of the words in the dictionaries of
	// jieba and IK, only 不甚 and the 不什 of 不什么 become one by mistake.
	"甚什",
}

// hanClasses makes the Han characters one that are written for one another,
// with two tables of OpenCC. It returns, for each that is not written as
// itself in the index, the one it is written as.
//
// ts is from traditional to simplified. Every traditional character becomes one
// with all the simplified ones it may stand for: 鍾 is 钟 or 锺, 覆 is 覆 or 复.
// Taking only the first of them would make 錢鍾書 miss 钱锺书. Two characters
// made one can only find more, never less.
//
// jp is from the new forms of Japanese to the old: 広 is 廣. A new form that
// Chinese writes too, for something else, stays apart: 芸 is not 藝, 欠 is not
// 缺. These are the ones in GB 2312.
//
// Each class is written as the member most often given first by ts, so that it
// is the simplified one, and the lowest of them. One of variants is never it.
func hanClasses(ts, jp []byte, gb map[rune]int) map[rune]rune {
	parent := map[rune]rune{}
	var find func(r rune) rune
	find = func(r rune) rune {
		if p, ok := parent[r]; ok && p != r {
			parent[r] = find(p)
			return parent[r]
		}
		parent[r] = r
		return r
	}
	join := func(a, b rune) {
		if !apart[[2]rune{a, b}] {
			parent[find(a)] = find(b)
		}
	}
	votes := map[rune]int{}
	for key, vals := range hanTable(ts) {
		if vals[0] != key {
			votes[vals[0]]++
		}
		for _, v := range vals {
			join(key, v)
		}
	}
	// 看著 of Taiwan is 看着. OpenCC does this one in its table of phrases,
	// since 著作 keeps it.
	join('著', '着')
	for key, vals := range hanTable(jp) {
		if _, chinese := gb[key]; chinese {
			continue
		}
		for _, v := range vals {
			join(key, v)
		}
	}
	variant := map[rune]bool{}
	for _, line := range variants {
		rs := []rune(line)
		to := rs[len(rs)-1]
		for _, r := range rs[:len(rs)-1] {
			if find(r) == find(to) {
				panic(fmt.Sprintf("%c is %c without its line", r, to))
			}
			join(r, to)
			variant[r] = true
		}
	}
	best := map[rune]rune{}
	for r := range parent {
		if variant[r] {
			continue
		}
		root := find(r)
		b, ok := best[root]
		if !ok || votes[r] > votes[b] || votes[r] == votes[b] && r < b {
			best[root] = r
		}
	}
	out := map[rune]rune{}
	for r := range parent {
		if b := best[find(r)]; b != r {
			out[r] = b
		}
	}
	return out
}

// hanTable yields the lines of a table of OpenCC.
func hanTable(b []byte) func(func(key rune, vals []rune) bool) {
	return func(yield func(rune, []rune) bool) {
		for line := range strings.Lines(string(b)) {
			key, rest, ok := strings.Cut(line, "\t")
			if strings.HasPrefix(line, "#") || !ok {
				continue
			}
			var vals []rune
			for _, v := range strings.Fields(rest) {
				vals = append(vals, []rune(v)...)
			}
			if !yield([]rune(key)[0], vals) {
				return
			}
		}
	}
}

// canon is the canonical decompositions and combining classes, for the tests:
// they hold the tokenizer to a normalization of their own.
func (d *data) canon() []byte {
	var b bytes.Buffer
	fmt.Fprintf(&b, "# Unicode %s, made by internal/multilingual/gen: code point, combining class, canonical decomposition in one step\n", unicodeVersion)
	for c := range rune(maxRune + 1) {
		var seq []rune
		if d.tag[c] == "" {
			seq = d.decomp[c]
		}
		if d.ccc[c] == 0 && len(seq) == 0 {
			continue
		}
		fmt.Fprintf(&b, "%X %d", c, d.ccc[c])
		for _, r := range seq {
			fmt.Fprintf(&b, " %X", r)
		}
		b.WriteByte('\n')
	}
	return b.Bytes()
}

// nfd is the full canonical decomposition of one character.
func (d *data) nfd(c rune) []rune {
	if c >= 0xAC00 && c <= 0xD7A3 {
		s := c - 0xAC00
		out := []rune{0x1100 + s/588, 0x1161 + s%588/28}
		if s%28 != 0 {
			out = append(out, 0x11A7+s%28)
		}
		return out
	}
	if d.tag[c] != "" || len(d.decomp[c]) == 0 {
		return []rune{c}
	}
	var out []rune
	for _, r := range d.decomp[c] {
		out = append(out, d.nfd(r)...)
	}
	return out
}

func in(c rune, ranges ...rune) bool {
	for i := 0; i < len(ranges); i += 2 {
		if c >= ranges[i] && c <= ranges[i+1] {
			return true
		}
	}
	return false
}

func sorted[K ~int32 | ~uint32, V any](m map[K]V) []K {
	keys := make([]K, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
