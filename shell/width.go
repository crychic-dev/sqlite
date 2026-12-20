// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package shell

import (
	"strings"
	"unicode"
)

// runeWidth is how many columns of a terminal r takes: 0 for a mark that
// joins the character before it, 2 for a wide East Asian character or an
// emoji, 1 for the rest.
func runeWidth(r rune) int {
	switch {
	case r < 0x300:
		return 1
	case unicode.In(r, unicode.Mn, unicode.Me, unicode.Cf):
		return 0
	case r >= 0x1100 && r <= 0x115f, // Hangul Jamo
		r >= 0x2e80 && r <= 0x303e, // CJK radicals to symbols
		r >= 0x3041 && r <= 0x33ff, // kana to CJK compatibility
		r >= 0x3400 && r <= 0x4dbf, // CJK extension A
		r >= 0x4e00 && r <= 0x9fff, // CJK unified ideographs
		r >= 0xa000 && r <= 0xa4cf, // Yi
		r >= 0xac00 && r <= 0xd7a3, // Hangul syllables
		r >= 0xf900 && r <= 0xfaff, // CJK compatibility ideographs
		r >= 0xfe30 && r <= 0xfe4f, // CJK compatibility forms
		r >= 0xff00 && r <= 0xff60, // fullwidth forms
		r >= 0xffe0 && r <= 0xffe6,
		r >= 0x1f300 && r <= 0x1f64f, // emoji
		r >= 0x1f900 && r <= 0x1f9ff,
		r >= 0x20000 && r <= 0x2fffd,
		r >= 0x30000 && r <= 0x3fffd:
		return 2
	}
	return 1
}

// lineWidth is the width of one line of text, with tabs to the next stop
// of 8 from start and control characters as nothing.
func lineWidth(s string, start int) int {
	n := start
	for _, r := range s {
		switch {
		case r == '\t':
			n = (n + 8) &^ 7
		case r < ' ':
		default:
			n += runeWidth(r)
		}
	}
	return n - start
}

// textWidth is the width of the widest line of s, and the number of line
// ends in it.
func textWidth(s string) (int, int) {
	w, nl := 0, 0
	for {
		i := strings.IndexAny(s, "\n\r")
		if i < 0 {
			return max(w, lineWidth(s, 0)), nl
		}
		w = max(w, lineWidth(s[:i], 0))
		nl++
		s = s[i+1:]
	}
}

// expandTabs is the line with each tab as spaces to the next stop of 8.
func expandTabs(s string) string {
	if !strings.Contains(s, "\t") {
		return s
	}
	var b strings.Builder
	col := 0
	for _, r := range s {
		if r == '\t' {
			k := 8 - col&7
			b.WriteString(strings.Repeat(" ", k))
			col += k
			continue
		}
		b.WriteRune(r)
		if r >= ' ' {
			col += runeWidth(r)
		}
	}
	return b.String()
}

// cutWidth is the start of s that is at most w wide, as the sqlite3 shell
// cuts a value at its limit of characters, and whether it cut.
func cutWidth(s string, w int) (string, bool) {
	n := 0
	for i, r := range s {
		if r < ' ' {
			continue
		}
		n += runeWidth(r)
		if n > w {
			return s[:i], true
		}
	}
	return s, false
}
