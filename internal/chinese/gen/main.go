// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Gen writes the data of the tokenizer chinese1 from files at versions pinned
// by their SHA-256:
//
//	go run ./internal/chinese/gen <dir>
//
// downloads into dir what is not there yet, checks it, and writes
// internal/chinese/han.go from Unicode and internal/chinese/jieba/jieba.dict
// from the dictionary of jieba. Run it from the root of the repository.
//
// Both are frozen: an index of a user was cut with them, and its rows are
// taken out by cutting their text again. A change of what any text gives needs
// a tokenizer of another name.
package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"go/format"
	"io"
	"maps"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/liustack/sqlite/internal/chinese"
	"github.com/liustack/sqlite/internal/words"
)

const (
	unicodeVersion = "18.0.0"                                   // as internal/multilingual/gen
	jieba          = "67fa2e36e72f69d9134b8a1037b83fbb070b9775" // 2020-02-15
)

var (
	scripts = source{"https://www.unicode.org/Public/" + unicodeVersion + "/ucd/Scripts.txt", "0071fd81b6aeae25f6e8bce8efec3066a6476a91b49bdb2f52dc76e817862a6a"}
	dict    = source{"https://raw.githubusercontent.com/fxsjy/jieba/" + jieba + "/jieba/dict.txt", "7197c3211ddd98962b036cdf40324d1ea2bfaa12bd028e68faa70111a88e12a8"}
)

type source struct{ url, sum string }

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: go run ./internal/chinese/gen <dir>")
		os.Exit(2)
	}
	if err := run(os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, "gen:", err)
		os.Exit(1)
	}
}

func run(dir string) error {
	pkg := filepath.Join("internal", "chinese")
	if _, err := os.Stat(filepath.Join(pkg, "gen", "main.go")); err != nil {
		return fmt.Errorf("%v (run it from the root of the repository)", err)
	}
	b, err := scripts.get(dir)
	if err != nil {
		return err
	}
	src, err := hanTable(b)
	if err != nil {
		return err
	}
	file := filepath.Join(pkg, "han.go")
	if old, err := os.ReadFile(file); err != nil || !bytes.Equal(old, src) {
		if err := os.WriteFile(file, src, 0o644); err != nil {
			return err
		}
		return fmt.Errorf("%s has changed: run gen again, so that the dictionary is made with it", file)
	}

	if b, err = dict.get(dir); err != nil {
		return err
	}
	list, out, err := fold(b)
	if err != nil {
		return err
	}
	data, err := words.Pack(list)
	if err != nil {
		return err
	}
	d, err := words.Open(string(data))
	if err != nil {
		return err
	}
	want := map[string]uint32{}
	for _, w := range list {
		want[w.Text] += w.Count
	}
	if !maps.Equal(maps.Collect(d.All()), want) {
		return fmt.Errorf("the packed dictionary does not hold the list")
	}
	fmt.Printf("%d words from %d, %d bytes, left out %d: %s\n", d.Len(), len(list), len(data), len(out), strings.Join(out, " "))
	return os.WriteFile(filepath.Join(pkg, "jieba", "jieba.dict"), data, 0o644)
}

// fold reads the dictionary of jieba, a word, its count and its kind a line,
// and gives its words as they are in the index, and those left out because
// they are not of Han characters alone.
func fold(b []byte) (list []words.Word, out []string, err error) {
	sc := bufio.NewScanner(bytes.NewReader(b))
	for n := 1; sc.Scan(); n++ {
		f := strings.Fields(sc.Text())
		if len(f) < 2 {
			return nil, nil, fmt.Errorf("line %d of the dictionary: %q", n, sc.Text())
		}
		count, err := strconv.ParseUint(f[1], 10, 32)
		if err != nil {
			return nil, nil, fmt.Errorf("line %d of the dictionary: %w", n, err)
		}
		if folded, ok := chinese.Fold(f[0]); ok {
			list = append(list, words.Word{Text: folded, Count: uint32(count)})
		} else {
			out = append(out, f[0])
		}
	}
	return list, out, sc.Err()
}

// hanTable writes the ranges of the characters of the script Han, with the two
// planes set aside for Han that is yet to come.
func hanTable(b []byte) ([]byte, error) {
	type span struct{ lo, hi rune }
	spans := []span{{0x20000, 0x2FFFD}, {0x30000, 0x3FFFD}}
	for line := range strings.Lines(string(b)) {
		line, _, _ = strings.Cut(line, "#")
		at, script, ok := strings.Cut(line, ";")
		if !ok || strings.TrimSpace(script) != "Han" {
			continue
		}
		lo, hi, ok := strings.Cut(strings.TrimSpace(at), "..")
		if !ok {
			hi = lo
		}
		a, err := strconv.ParseUint(lo, 16, 32)
		if err != nil {
			return nil, err
		}
		z, err := strconv.ParseUint(hi, 16, 32)
		if err != nil {
			return nil, err
		}
		spans = append(spans, span{rune(a), rune(z)})
	}
	slices.SortFunc(spans, func(a, b span) int { return int(a.lo - b.lo) })
	merged := spans[:1]
	for _, s := range spans[1:] {
		if last := &merged[len(merged)-1]; s.lo <= last.hi+1 {
			last.hi = max(last.hi, s.hi)
		} else {
			merged = append(merged, s)
		}
	}
	var w bytes.Buffer
	fmt.Fprintf(&w, `// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Code generated by go run ./internal/chinese/gen from Unicode %s. DO NOT EDIT.

package chinese

// han is the ranges of the Han characters, the first and the last of each.
var han = [...][2]rune{
`, unicodeVersion)
	for _, s := range merged {
		fmt.Fprintf(&w, "{%#x, %#x},\n", s.lo, s.hi)
	}
	w.WriteString("}\n")
	return format.Source(w.Bytes())
}

// get returns the file, from dir when it is there.
func (s source) get(dir string) ([]byte, error) {
	name := filepath.Join(dir, path.Base(s.url))
	b, err := os.ReadFile(name)
	if os.IsNotExist(err) {
		if b, err = download(s.url); err != nil {
			return nil, err
		}
		if err = os.MkdirAll(dir, 0o755); err == nil {
			err = os.WriteFile(name, b, 0o644)
		}
	}
	if err != nil {
		return nil, err
	}
	if got := sha256.Sum256(b); hex.EncodeToString(got[:]) != s.sum {
		return nil, fmt.Errorf("%s: SHA-256 is %x, want %s", name, got, s.sum)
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
