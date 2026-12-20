// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package main

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

// The history of the lines typed, in the file the sqlite3 shell keeps it
// in, so that both shells share it. sqlite3 keeps it as its line editor
// writes it: one line an entry, as GNU readline and linenoise do, or after
// a first line _HiStOrY_V2_ with spaces, tabs, line ends and backslashes
// encoded, as libedit does (the sqlite3 of macOS). The file is read as
// either, and a line is added to it in the encoding the file has.
//
// sqlite3 keeps the last 2000 lines and writes the whole file as it ends.
// Here each line is added to the file as it is typed, so that a session
// that is killed keeps it, and the file is cut to the last 2000 at the end.
const (
	historyMax    = 2000
	libeditHeader = "_HiStOrY_V2_"
)

// historyPath is the file of the history, as sqlite3 finds it: the
// variable SQLITE_HISTORY, else sqlite_history in the folder of state of
// XDG when it is there, else .sqlite_history in the home folder. "" when
// there is no home folder.
func historyPath() string {
	if p := os.Getenv("SQLITE_HISTORY"); p != "" {
		return p
	}
	home, err := os.UserHomeDir()
	if runtime.GOOS != "windows" {
		state := os.Getenv("XDG_STATE_HOME")
		if state == "" && err == nil {
			state = filepath.Join(home, ".local", "state")
		}
		if state != "" {
			p := filepath.Join(state, "sqlite_history")
			if _, err := os.Stat(p); err == nil {
				return p
			}
		}
	}
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".sqlite_history")
}

// A history is the lines of the file, the most recent last, and what was
// typed since. It is the term.History of the editor.
type history struct {
	path    string
	lines   []string
	libedit bool
	inFile  int // the entries in the file, which may be more than lines
}

// loadHistory reads the history of path. A file that cannot be read is an
// empty history, as sqlite3 takes it.
func loadHistory(path string) *history {
	h := &history{path: path}
	if path == "" {
		return h
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return h
	}
	text := strings.TrimSuffix(string(b), "\n")
	if text == "" {
		return h
	}
	entries := strings.Split(text, "\n")
	if entries[0] == libeditHeader {
		h.libedit = true
		entries = entries[1:]
		for i, e := range entries {
			entries[i] = unvis(e)
		}
	}
	for i, e := range entries {
		entries[i] = strings.TrimSuffix(e, "\r")
	}
	h.inFile = len(entries)
	h.lines = entries[max(0, len(entries)-historyMax):]
	return h
}

// Add keeps a line, and adds it to the file. An empty line is not kept,
// as sqlite3 keeps none.
func (h *history) Add(line string) {
	if line == "" {
		return
	}
	h.lines = append(h.lines, line)
	if len(h.lines) > 2*historyMax {
		h.lines = append([]string(nil), h.lines[len(h.lines)-historyMax:]...)
	}
	if h.path == "" {
		return
	}
	f, err := os.OpenFile(h.path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		return
	}
	defer f.Close()
	if st, err := f.Stat(); err == nil && st.Size() == 0 {
		h.inFile, h.libedit = 0, false
	}
	f.WriteString(h.encode(line) + "\n")
	h.inFile++
}

func (h *history) Len() int { return min(len(h.lines), historyMax) }

// At is the entry i from the most recent.
func (h *history) At(i int) string { return h.lines[len(h.lines)-1-i] }

// close cuts the file to the last historyMax entries, as sqlite3 does as
// it ends. It reads the file again, so that what other sessions added since
// stays, and writes it through a file of its own beside it, so that a
// failure leaves the old one. When the path is a link, the file it names is
// cut and the link stays.
func (h *history) close() {
	if h.path == "" || h.inFile <= historyMax {
		return
	}
	path, err := filepath.EvalSymlinks(h.path)
	if err != nil {
		return
	}
	now := loadHistory(path)
	if now.inFile <= historyMax {
		return
	}
	fi, err := os.Stat(path)
	if err != nil {
		return
	}
	var b strings.Builder
	if now.libedit {
		b.WriteString(libeditHeader + "\n")
	}
	for _, l := range now.lines {
		b.WriteString(now.encode(l) + "\n")
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*")
	if err != nil {
		return
	}
	_, err = tmp.WriteString(b.String())
	if err == nil {
		err = tmp.Chmod(fi.Mode().Perm())
	}
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp.Name(), path)
	}
	if err != nil {
		os.Remove(tmp.Name())
	}
}

func (h *history) encode(line string) string {
	if !h.libedit {
		return line
	}
	return vis(line)
}

// vis encodes a line as libedit writes it in a history: space, tab, line
// end and the other control characters in octal, backslash doubled.
func vis(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '\\':
			b.WriteString(`\\`)
		case c <= ' ' || c == 0x7f:
			b.WriteByte('\\')
			b.WriteByte('0' + c>>6)
			b.WriteByte('0' + c>>3&7)
			b.WriteByte('0' + c&7)
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

// unvis decodes a line of a libedit history: octal, \\, \s, the C escapes,
// \^X for a control character and \M- for a byte with the high bit. What
// is not one of them stays as it is.
func unvis(s string) string {
	if !strings.Contains(s, `\`) {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] != '\\' || i+1 == len(s) {
			b.WriteByte(s[i])
			continue
		}
		rest := s[i+1:]
		switch c := rest[0]; {
		case len(rest) >= 3 && isOctal(c) && isOctal(rest[1]) && isOctal(rest[2]):
			b.WriteByte((c-'0')<<6 | (rest[1]-'0')<<3 | (rest[2] - '0'))
			i += 3
		case strings.HasPrefix(rest, "M-") && len(rest) >= 3:
			b.WriteByte(rest[2] | 0x80)
			i += 3
		case strings.HasPrefix(rest, "M^") && len(rest) >= 3:
			b.WriteByte(ctrl(rest[2]) | 0x80)
			i += 3
		case c == '^' && len(rest) >= 2:
			b.WriteByte(ctrl(rest[1]))
			i += 2
		default:
			if r, ok := cEscapes[c]; ok {
				b.WriteByte(r)
			} else {
				b.WriteByte('\\')
				b.WriteByte(c)
			}
			i++
		}
	}
	return b.String()
}

var cEscapes = map[byte]byte{'\\': '\\', 's': ' ', 'n': '\n', 't': '\t', 'r': '\r', 'b': '\b', 'a': '\a', 'v': '\v', 'f': '\f', 'E': 0x1b}

func isOctal(c byte) bool { return '0' <= c && c <= '7' }

// ctrl is the control character of ^c: ^? is DEL.
func ctrl(c byte) byte {
	if c == '?' {
		return 0x7f
	}
	return c & 0x1f
}
