// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package shell

import (
	"strings"

	"github.com/liustack/sqlite/internal/lineedit"
)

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
			n += lineedit.RuneWidth(r)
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
			col += lineedit.RuneWidth(r)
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
		n += lineedit.RuneWidth(r)
		if n > w {
			return s[:i], true
		}
	}
	return s, false
}
