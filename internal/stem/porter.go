// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package stem

// stem gives what the porter tokenizer of FTS5 makes of token, for a table
// made with tokenize='porter ...': Snippet compares the words of a row with
// those looked for as FTS5 does. It is fts5PorterCb of engine/sqlite3.c, a
// byte for each byte: TestPorterIsFTS5s holds it to that.
func Porter(token string) string {
	if len(token) > 64 || len(token) < 3 {
		return token
	}
	b := []byte(token)
	n := len(b)

	// Step 1a.
	if b[n-1] == 's' {
		if b[n-2] == 'e' {
			if n > 4 && b[n-4] == 's' && b[n-3] == 's' || n > 3 && b[n-3] == 'i' {
				n -= 2
			} else {
				n--
			}
		} else if b[n-2] != 's' {
			n--
		}
	}
	// Step 1b.
	if porterStep1B(b, &n) {
		if !porterStep1B2(b, &n) {
			c := b[n-1]
			if !isVowel(c, false) && c != 'l' && c != 's' && c != 'z' && c == before(b, n) {
				n--
			} else if mEq1(b[:n]) && oStar(b[:n]) {
				b = append(b[:n], 'e')
				n++
			}
		}
	}
	// Step 1c.
	if b[n-1] == 'y' && hasVowel(b[:n-1]) {
		b[n-1] = 'i'
	}
	// Steps 2 to 4.
	porterStep2(b, &n)
	porterStep3(b, &n)
	porterStep4(b, &n)
	// Step 5a.
	if b[n-1] == 'e' {
		if mGt1(b[:n-1]) || mEq1(b[:n-1]) && !oStar(b[:n-1]) {
			n--
		}
	}
	// Step 5b.
	if n > 1 && b[n-1] == 'l' && b[n-2] == 'l' && mGt1(b[:n-1]) {
		n--
	}
	return string(b[:n])
}

func isVowel(c byte, yIsVowel bool) bool {
	return c == 'a' || c == 'e' || c == 'i' || c == 'o' || c == 'u' || yIsVowel && c == 'y'
}

// gobbleVC gives the length of the first vowels and consonants of s, or 0.
func gobbleVC(s []byte, prevCons bool) int {
	cons := prevCons
	i := 0
	for ; i < len(s); i++ {
		if cons = !isVowel(s[i], cons); !cons {
			break
		}
	}
	for i++; i < len(s); i++ {
		if cons = !isVowel(s[i], cons); cons {
			return i + 1
		}
	}
	return 0
}

// mGt0, mGt1 and mEq1 are the conditions m > 0, m > 1 and m = 1 of Porter.
func mGt0(s []byte) bool { return gobbleVC(s, false) != 0 }

func mGt1(s []byte) bool {
	n := gobbleVC(s, false)
	return n != 0 && gobbleVC(s[n:], true) != 0
}

func mEq1(s []byte) bool {
	n := gobbleVC(s, false)
	return n != 0 && gobbleVC(s[n:], true) == 0
}

// oStar is *o: s ends consonant, vowel, consonant, the last not w, x or y.
func oStar(s []byte) bool {
	if c := s[len(s)-1]; c == 'w' || c == 'x' || c == 'y' {
		return false
	}
	mask, cons := 0, false
	for _, c := range s {
		cons = !isVowel(c, cons)
		bit := 0
		if cons {
			bit = 1
		}
		mask = (mask<<1 + bit) & 7
	}
	return mask == 5
}

// hasVowel is *v*.
func hasVowel(s []byte) bool {
	for i, c := range s {
		if isVowel(c, i > 0) {
			return true
		}
	}
	return false
}

// before gives the letter before the last of b[:n]. With one letter, the C
// reads the byte before its buffer, the last of a pointer, which is no
// letter: 0 here.
func before(b []byte, n int) byte {
	if n < 2 {
		return 0
	}
	return b[n-2]
}

// A rule replaces suffix with out when cond holds for the stem before it.
// goOn is what the step returns when it does, for step 1b.
type rule struct {
	suffix, out string
	cond        func([]byte) bool
	goOn        bool
}

// apply runs the first rule whose suffix b[:*n] ends with, of those the
// letter before the last selects, as the generated steps of FTS5 do, and
// gives its goOn, false when none matched or held.
func apply(b []byte, n *int, rules map[byte][]rule) bool {
	for _, r := range rules[before(b, *n)] {
		k := len(r.suffix)
		if *n > k && string(b[*n-k:*n]) == r.suffix {
			if r.cond == nil || r.cond(b[:*n-k]) {
				copy(b[*n-k:], r.out)
				*n += len(r.out) - k
				return r.goOn
			}
			return false
		}
	}
	return false
}

var step1B = map[byte][]rule{
	'e': {{"eed", "ee", mGt0, false}, {"ed", "", hasVowel, true}},
	'n': {{"ing", "", hasVowel, true}},
}

// porterStep1B says whether ed or ing was taken off.
func porterStep1B(b []byte, n *int) bool { return apply(b, n, step1B) }

var step1B2 = map[byte][]rule{
	'a': {{"at", "ate", nil, true}},
	'b': {{"bl", "ble", nil, true}},
	'i': {{"iz", "ize", nil, true}},
}

func porterStep1B2(b []byte, n *int) bool { return apply(b, n, step1B2) }

var step2 = map[byte][]rule{
	'a': {{"ational", "ate", mGt0, false}, {"tional", "tion", mGt0, false}},
	'c': {{"enci", "ence", mGt0, false}, {"anci", "ance", mGt0, false}},
	'e': {{"izer", "ize", mGt0, false}},
	'g': {{"logi", "log", mGt0, false}},
	'l': {{"bli", "ble", mGt0, false}, {"alli", "al", mGt0, false}, {"entli", "ent", mGt0, false}, {"eli", "e", mGt0, false}, {"ousli", "ous", mGt0, false}},
	'o': {{"ization", "ize", mGt0, false}, {"ation", "ate", mGt0, false}, {"ator", "ate", mGt0, false}},
	's': {{"alism", "al", mGt0, false}, {"iveness", "ive", mGt0, false}, {"fulness", "ful", mGt0, false}, {"ousness", "ous", mGt0, false}},
	't': {{"aliti", "al", mGt0, false}, {"iviti", "ive", mGt0, false}, {"biliti", "ble", mGt0, false}},
}

func porterStep2(b []byte, n *int) { apply(b, n, step2) }

var step3 = map[byte][]rule{
	'a': {{"ical", "ic", mGt0, false}},
	's': {{"ness", "", mGt0, false}},
	't': {{"icate", "ic", mGt0, false}, {"iciti", "ic", mGt0, false}},
	'u': {{"ful", "", mGt0, false}},
	'v': {{"ative", "", mGt0, false}},
	'z': {{"alize", "al", mGt0, false}},
}

func porterStep3(b []byte, n *int) { apply(b, n, step3) }

func mGt1sOrT(s []byte) bool {
	c := s[len(s)-1]
	return (c == 's' || c == 't') && mGt1(s)
}

var step4 = map[byte][]rule{
	'a': {{"al", "", mGt1, false}},
	'c': {{"ance", "", mGt1, false}, {"ence", "", mGt1, false}},
	'e': {{"er", "", mGt1, false}},
	'i': {{"ic", "", mGt1, false}},
	'l': {{"able", "", mGt1, false}, {"ible", "", mGt1, false}},
	'n': {{"ant", "", mGt1, false}, {"ement", "", mGt1, false}, {"ment", "", mGt1, false}, {"ent", "", mGt1, false}},
	'o': {{"ion", "", mGt1sOrT, false}, {"ou", "", mGt1, false}},
	's': {{"ism", "", mGt1, false}},
	't': {{"ate", "", mGt1, false}, {"iti", "", mGt1, false}},
	'u': {{"ous", "", mGt1, false}},
	'v': {{"ive", "", mGt1, false}},
	'z': {{"ize", "", mGt1, false}},
}

func porterStep4(b []byte, n *int) { apply(b, n, step4) }
