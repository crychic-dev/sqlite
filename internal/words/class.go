// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package words

import "sort"

// The kinds of characters outside the script of a dictionary. A sequence of
// letters and digits is a run, which is cut as one piece, and marks go with
// what they follow.
const (
	separator = iota // space, punctuation, symbols, controls: never a piece
	letter
	digit
	mark
	script // cut by a dictionary: a word may start and end at any of them
)

// classRange is a range of characters of one kind.
type classRange struct {
	lo, hi rune
	kind   uint8
}

// classOf gives the kind of a folded character that no dictionary covers.
// The table is checked in, not taken from package unicode, whose version
// changes with the Go release: an index written by a program must be read the
// same by the next one, built with another Go.
func classOf(r rune) uint8 {
	if r < 0x80 {
		switch {
		case 'a' <= r && r <= 'z':
			return letter
		case '0' <= r && r <= '9':
			return digit
		}
		return separator
	}
	i := sort.Search(len(classTable), func(i int) bool { return classTable[i].hi >= r })
	if i < len(classTable) && classTable[i].lo <= r {
		return classTable[i].kind
	}
	return separator
}
