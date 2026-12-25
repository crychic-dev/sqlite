// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package stem holds the rules of the argument stem of the tokenizers
// multilingual1 and chinese1: after each word of English letters and digits
// that Porter changes, the index has its stem at the same place, marked, so
// that a search can ask for the word as it was written or for its stem.
//
// The rules are frozen, as those of the tokenizers: FTS5 takes a row out of
// an index by cutting its text again. Porter is a copy of the porter
// tokenizer of FTS5 as SQLite 3.54.1 has it, and stays so whatever later
// versions of SQLite do (TestFrozen).
package stem

// Name is the argument, after the name of the tokenizer and its set of words.
const Name = "stem"

// Marker starts a stem in the index, where a word cannot start: both
// tokenizers take it for a separator, so no text can make a marked token.
const Marker = '\x02'

// Stems says whether the index has the stem of token beside it: a token of 3
// to 64 bytes of a to z and 0 to 9 with a letter, whose stem is not itself.
func Stems(token []byte) (stem string, ok bool) {
	if len(token) < 3 || len(token) > 64 || !word(token) {
		return "", false
	}
	s := Porter(string(token))
	return s, s != string(token)
}

// word says whether token is made of a to z and 0 to 9, with a letter.
func word(token []byte) bool {
	letter := false
	for _, c := range token {
		switch {
		case c >= 'a' && c <= 'z':
			letter = true
		case c >= '0' && c <= '9':
		default:
			return false
		}
	}
	return letter
}

// Asked says whether token, of the text of a query, is a stem asked for: the
// byte before it in text is Marker, and it is made of a to z and 0 to 9. A
// query gives Marker and the token for it, and the token itself too when its
// stem is itself, since the index has then no marked token for it.
func Asked(text []byte, token []byte, start int) bool {
	return start > 0 && text[start-1] == Marker && Plain(token)
}

// Plain says token is made of a to z and 0 to 9, and is not empty: a word a
// stem can be asked for.
func Plain(token []byte) bool {
	for _, c := range token {
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9') {
			return false
		}
	}
	return len(token) > 0
}

// Bare says whether a stem asked for is also found as a word of its own: when
// Porter leaves it as it is, a row with that word has no marked token for it.
func Bare(stem []byte) bool {
	_, changes := Stems(stem)
	return !changes
}
