// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package multilingual

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"
	"testing"
)

func TestCaseParts(t *testing.T) {
	for _, c := range []struct {
		word string
		want string // the parts, with | between them
	}{
		{"NewDetectorConfig", "New|Detector|Config"},
		{"parseURL", "parse|URL"},
		{"HTTPServer", "HTTP|Server"},
		{"SimpleXMLParser", "Simple|XML|Parser"},
		{"utf8Decode", "utf8|Decode"},
		{"GL11Version", "GL11|Version"},
		{"V2Ray", "V2|Ray"},
		{"IPv4", "I|Pv4"},
		{"iPhone", "i|Phone"},
		{"macOS", "mac|OS"},
		{"MyC", "My|C"},
		{"AString", "A|String"},
		{"ABc", "A|Bc"},
		{"aB", "a|B"},
		{"sqlite3", "sqlite3"},
		{"md5sum", "md5sum"},
		{"HTML", "HTML"},
		{"Class", "Class"},
		{"lowercase", "lowercase"},
		{"A", "A"},
		{"42", "42"},
		{"3D", "3|D"},
		{"", ""},
		{"CaféBar", "CaféBar"}, // a byte that is not ASCII: no parts
		{"new_detector", "new_detector"},
		{"URLs", "URLs"},
		{"getIDsByName", "get|IDs|By|Name"},
		{"APIsTest", "APIs|Test"},
		{"HTTPSserver", "HTTP|Sserver"},
		{"IDsx", "I|Dsx"},
	} {
		var parts []string
		at := 0
		for _, i := range CaseParts([]byte(c.word)) {
			parts = append(parts, c.word[at:i])
			at = i
		}
		parts = append(parts, c.word[at:])
		if got := strings.Join(parts, "|"); got != c.want {
			t.Errorf("CaseParts(%q) gives %q, want %q", c.word, got, c.want)
		}
	}
}

func TestCasePartsAreInOrder(t *testing.T) {
	for _, w := range []string{"aBcDeF", "ABCDefGHIjk", "x1Y2z3", strings.Repeat("aB", 100)} {
		p := CaseParts([]byte(w))
		if !slices.IsSorted(p) || (len(p) > 0 && (p[0] <= 0 || p[len(p)-1] >= len(w))) {
			t.Errorf("CaseParts(%q) = %v: not inside the word in order", w, p)
		}
	}
}

// What a tokenizer gives for words written in camelCase: each word, its
// place (+ for the place of the word before) and where it stands.
func TestSplit(t *testing.T) {
	for _, c := range []struct {
		text         string
		index, query string
	}{
		{"NewDetectorConfig", "new 0-3, +newdetectorconfig 0-17, detector 3-11, config 11-17", "new 0-3, detector 3-11, config 11-17"},
		{"a parseURL b", "a 0-1, parse 2-7, +parseurl 2-10, url 7-10, b 11-12", "a 0-1, parse 2-7, url 7-10, b 11-12"},
		{"sqlite3 URLs", "sqlite3 0-7, urls 8-12", "sqlite3 0-7, urls 8-12"},
		{"CaféBar", "cafebar 0-8", "cafebar 0-8"},
		{"北京NewCity", "北京 0-6, 京 3-6, new 6-9, +newcity 6-13, city 9-13", "北京 0-6, 京 3-6, new 6-9, city 9-13"},
		{"get_userName", "get 0-3, user 4-8, +username 4-12, name 8-12", "get 0-3, user 4-8, name 8-12"},
	} {
		for _, s := range []struct {
			split Split
			want  string
		}{{SplitIndex, c.index}, {SplitQuery, c.query}} {
			tok := Tokenizer{Split: s.split}
			var got []string
			for tok.Reset([]byte(c.text), s.split == SplitQuery); tok.Next(); {
				w, start, end := tok.Token()
				at := ""
				if tok.Colocated() {
					at = "+"
				}
				got = append(got, fmt.Sprintf("%s%s %d-%d", at, w, start, end))
			}
			if g := strings.Join(got, ", "); g != s.want {
				t.Errorf("%q with Split %d gives %s, want %s", c.text, s.split, g, s.want)
			}
		}
	}
}

// With Split, a text gives the words it gives without, and the parts of its
// words in camelCase besides.
func TestSplitKeepsTheWords(t *testing.T) {
	for _, s := range samples {
		var plain []string
		var tok Tokenizer
		for tok.Reset([]byte(s.text), false); tok.Next(); {
			w, start, end := tok.Token()
			plain = append(plain, fmt.Sprintf("%s %d-%d", w, start, end))
		}
		split := Tokenizer{Split: SplitIndex}
		var got []string
		for split.Reset([]byte(s.text), false); split.Next(); {
			if i, _ := split.Part(); i > 0 {
				continue
			}
			w, start, end := split.Token()
			got = append(got, fmt.Sprintf("%s %d-%d", w, start, end))
		}
		if !slices.Equal(got, plain) {
			t.Errorf("%s: the words without their parts are not those without Split", s.lang)
		}
	}
}

// code is a text of identifiers for the frozen sums of camelcase.
var code = "func NewDetectorConfig(parseURL string) *HTTPServer { getIDsByName(userID, APIsTest); " +
	"utf8Decode(IPv4Addr, iOS17Beta, XMLHttpRequest, OAuth2Token, MySQLConn, 3DModel, a1B2c3D4) } " +
	"get_userName __init__ snake_case_ok ABCdef AbcDEF aB Ab AB ab ÄpfelBaum naïveCase CaféBar " +
	"北京NewCity 東京のiPhoneケース " + strings.Repeat("Ab", 140) + " x"

// TestFrozenCamelCase holds still what multilingual1 camelcase gives, as
// TestFrozen does for multilingual1.
func TestFrozenCamelCase(t *testing.T) {
	h := sha256.New()
	texts := []string{code}
	for _, s := range samples {
		texts = append(texts, s.text)
	}
	for _, text := range texts {
		for _, split := range []Split{SplitIndex, SplitQuery} {
			tok := Tokenizer{Split: split}
			for tok.Reset([]byte(text), split == SplitQuery); tok.Next(); {
				w, start, end := tok.Token()
				i, of := tok.Part()
				fmt.Fprintf(h, "%x %d %d %t %d %d\n", w, start, end, tok.Colocated(), i, of)
			}
		}
	}
	const sum = "c2691f5696910eb3"
	if got := hex8(h.Sum(nil)); got != sum {
		t.Errorf("the sum of the words is %s, want %s", got, sum)
	}
}

func TestSplitAllocatesNothing(t *testing.T) {
	text := []byte(strings.Repeat(code, 50))
	tok := Tokenizer{Split: SplitIndex}
	tok.Reset(text, false)
	for tok.Next() {
	}
	if n := testing.AllocsPerRun(10, func() {
		for _, split := range []Split{SplitIndex, SplitQuery} {
			tok.Split = split
			for tok.Reset(text, split == SplitQuery); tok.Next(); {
			}
		}
	}); n != 0 {
		t.Errorf("%v allocations", n)
	}
}
