// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package words

import "unicode/utf8"

// fold gives the character a text and a word are compared by: ASCII letters
// in lower case, and the full width forms of ASCII (U+FF01 to U+FF5E, and the
// space U+3000) as ASCII, as the IK analyzer does. Pieces keep the offsets of
// the text as it was given.
//
// Every character of a dictionary, of the words a program adds and of a text
// passes through here and nowhere else, so this is the place for more folding
// of one character to one character, such as traditional to simplified
// Chinese. A change here changes the packed dictionaries (make them again)
// and what an index holds (raise rulesVersion).
func fold(r rune) rune {
	switch {
	case 'A' <= r && r <= 'Z':
		return r + 'a' - 'A'
	case r < 0x3000:
		return r
	case r == 0x3000:
		return ' '
	case 0xff01 <= r && r <= 0xff5e:
		return foldASCII(r - 0xff01 + '!')
	}
	return r
}

func foldASCII(r rune) rune {
	if 'A' <= r && r <= 'Z' {
		return r + 'a' - 'A'
	}
	return r
}

// AppendFolded appends s to dst with each character folded as the cutter
// folds it to look words up. Two pieces are the same word when this gives the
// same bytes for both. Bytes that are not UTF-8 are appended as they are.
func AppendFolded(dst []byte, s string) []byte {
	for i := 0; i < len(s); {
		if c := s[i]; c < utf8.RuneSelf {
			dst = append(dst, byte(foldASCII(rune(c))))
			i++
			continue
		}
		r, n := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && n == 1 {
			dst = append(dst, s[i])
		} else {
			dst = utf8.AppendRune(dst, fold(r))
		}
		i += n
	}
	return dst
}
