// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package lineedit

import (
	"bytes"
	"strings"
	"unicode/utf8"
)

// A key is what decode reads: text, or a key that edits the line.
type key int

const (
	keyNone key = iota // more bytes are needed to tell
	keyText
	keyIgnored // a key the editor has no use for, such as F5
	keyEnter
	keyCtrlC
	keyCtrlD
	keyUp
	keyDown
	keyLeft
	keyRight
	keyWordLeft
	keyWordRight
	keyHome
	keyEnd
	keyBackspace
	keyDelete
	keyDeleteWord
	keyDeleteBefore
	keyDeleteAfter
	keyTranspose
	keyClearScreen
	keyPasteStart
	keyPasteEnd
)

// What a terminal in bracketed paste mode writes around what is pasted, and
// what turns that mode on and off.
const (
	pasteStart = "\x1b[200~"
	pasteEnd   = "\x1b[201~"
	pasteOn    = "\x1b[?2004h"
	PasteOff   = "\x1b[?2004l"
)

const (
	ctrlC  = 3
	escape = 0x1b
)

// controls are the control characters that are keys. The others, and all of
// them in a paste, are text.
var controls = map[byte]key{
	'\r': keyEnter,
	'\n': keyEnter,
	1:    keyHome,
	2:    keyLeft,
	3:    keyCtrlC,
	4:    keyCtrlD,
	5:    keyEnd,
	6:    keyRight,
	8:    keyBackspace,
	11:   keyDeleteAfter,
	12:   keyClearScreen,
	14:   keyDown,
	16:   keyUp,
	20:   keyTranspose,
	21:   keyDeleteBefore,
	23:   keyDeleteWord,
	0x7f: keyBackspace,
}

// sequences are the keys that come as an escape sequence, by what follows
// the escape.
var sequences = map[string]key{
	"[A": keyUp, "[B": keyDown, "[C": keyRight, "[D": keyLeft,
	"OA": keyUp, "OB": keyDown, "OC": keyRight, "OD": keyLeft,
	"[H": keyHome, "[F": keyEnd, "OH": keyHome, "OF": keyEnd,
	"[1~": keyHome, "[4~": keyEnd, "[7~": keyHome, "[8~": keyEnd,
	"[3~":   keyDelete,
	"[1;3C": keyWordRight, "[1;3D": keyWordLeft,
	"[1;5C": keyWordRight, "[1;5D": keyWordLeft,
	"f": keyWordRight, "b": keyWordLeft, // Option and an arrow in Terminal.app
	"\x7f":  keyDeleteWord,
	"[200~": keyPasteStart,
}

// badByte is the rune of the byte 0 where the text is not UTF-8: a line
// keeps such a byte as a rune past the last of Unicode, so that the text it
// gives has the same byte.
const badByte = utf8.MaxRune + 1

// decode reads what comes first in b, and how many bytes it takes: a run of
// text, or one key. paste says b is inside a paste, where all but the line
// ends and the end of the paste is text, also the control characters. It
// never drops a byte: outside a paste, a control character that is no key
// is text, which the line shows, and so is an escape that begins no key.
func decode(b []byte, paste bool) (text []rune, k key, n int) {
	for n < len(b) {
		r, k, m := decodeOne(b[n:], paste)
		if k != keyText {
			if len(text) > 0 {
				break
			}
			return nil, k, m
		}
		text = append(text, r)
		n += m
	}
	if len(text) == 0 {
		return nil, keyNone, 0
	}
	return text, keyText, n
}

func decodeOne(b []byte, paste bool) (rune, key, int) {
	c := b[0]
	switch {
	case c == escape && paste:
		if bytes.HasPrefix(b, []byte(pasteEnd)) {
			return 0, keyPasteEnd, len(pasteEnd)
		}
		if strings.HasPrefix(pasteEnd, string(b)) {
			return 0, keyNone, 0
		}
		return escape, keyText, 1
	case c == escape:
		k, n := decodeEscape(b)
		return escape, k, n
	case c < ' ' || c == 0x7f:
		if k, ok := controls[c]; ok && (!paste || k == keyEnter) {
			return 0, k, 1
		}
	}
	if !utf8.FullRune(b) {
		return 0, keyNone, 0
	}
	r, n := utf8.DecodeRune(b)
	if r == utf8.RuneError && n == 1 {
		r = badByte + rune(c)
	}
	return r, keyText, n
}

// maxSequence is the longest sequence that is a key, well past those that
// terminals send. A longer one is text, so that the editor does not wait for
// the end of what has none.
const maxSequence = 32

// decodeEscape reads the escape at the start of b, outside a paste. Colors
// (ESC [ ... m) are no key: they come with text that is pasted into a
// terminal that does not mark a paste.
func decodeEscape(b []byte) (key, int) {
	if len(b) == 1 {
		return keyNone, 0
	}
	n := 2
	switch b[1] {
	case 'O':
		n = 3
	case '[':
		for n < len(b) && 0x20 <= b[n] && b[n] <= 0x3f {
			n++
		}
		if n < len(b) && b[n] == '[' && n == 2 {
			n++ // F1 to F5 of the Linux console: ESC [ [ A
		}
		n++
	}
	if n > maxSequence {
		return keyText, 1
	}
	if n > len(b) {
		return keyNone, 0
	}
	if k, ok := sequences[string(b[1:n])]; ok {
		return k, n
	}
	last := b[n-1]
	if n > 2 && (last >= '@' && last <= '~') && !(b[1] == '[' && last == 'm') {
		return keyIgnored, n
	}
	return keyText, 1
}

// runes is text as the runes of a line, and textOf the text of runes: the
// same bytes, also where they are not UTF-8.
func runes(s string) []rune {
	rs := make([]rune, 0, len(s))
	for i := 0; i < len(s); {
		r, n := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && n == 1 {
			r = badByte + rune(s[i])
		}
		rs = append(rs, r)
		i += n
	}
	return rs
}

func textOf(line []rune) string {
	b := make([]byte, 0, len(line))
	for _, r := range line {
		if r >= badByte {
			b = append(b, byte(r-badByte))
		} else {
			b = utf8.AppendRune(b, r)
		}
	}
	return string(b)
}

// glyph appends to b what the terminal shows for r, and cells is how many
// columns that takes. A tab is four spaces, a control character is ^ and a
// letter, and a byte that is not UTF-8 is U+FFFD.
func glyph(b []byte, r rune) []byte {
	switch {
	case r == '\t':
		return append(b, "    "...)
	case r < ' ' || r == 0x7f:
		return append(b, '^', byte(r)^0x40)
	case r >= 0x80 && r < 0xa0 || r >= badByte:
		return append(b, "\ufffd"...)
	}
	return utf8.AppendRune(b, r)
}

func cells(r rune) int {
	switch {
	case r == '\t':
		return 4
	case r < ' ' || r == 0x7f:
		return 2
	case r >= badByte:
		return 1
	}
	return RuneWidth(r)
}
