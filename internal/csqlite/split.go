// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package csqlite

import "strings"

// Split cuts sql into the statements it ends, as the sqlite3 shell reads
// its input: a statement ends at a ';' after which the text from the end of
// the one before is complete for sqlite3_complete. So a ';' in a string, a
// quoted name, a comment or the body of a CREATE TRIGGER ends nothing. rest
// is the text after the last statement, and complete says it holds nothing
// but white space and comments that end: sqlite3_complete of the whole
// text and a line end, so that a "--" comment at the end ends too, as the
// sqlite3 shell takes it. sql holds no NUL, where sqlite3_complete would stop reading.
func Split(sql string) (stmts []string, rest string, complete bool, err error) {
	if strings.IndexByte(sql, ';') < 0 {
		return nil, sql, false, nil
	}
	if err := start(); err != nil {
		return nil, "", false, err
	}
	s, err := newStack()
	if err != nil {
		return nil, "", false, err
	}
	defer s.free()
	a := args{s.sp()}
	text := sql + "\n"
	var buf uintptr
	if len(text) > big {
		buf = stageAlloc(uintptr(len(text) + 1))
		if buf == 0 {
			return nil, "", false, errNoMem()
		}
		defer release(buf)
		copy(bytesAt(buf, len(text)), text)
		*(*byte)(at(buf + uintptr(len(text)))) = 0
	} else {
		buf = a.str(text)
	}
	from := 0
	for i := 0; i < len(sql); i++ {
		if sql[i] != ';' {
			continue
		}
		// sqlite3_complete reads up to a NUL: put one after the ';', and
		// the byte back after.
		next := (*byte)(at(buf + uintptr(i+1)))
		saved := *next
		*next = 0
		done := sqlite3_complete(a.top, buf+uintptr(from)) != 0
		*next = saved
		if done {
			stmts = append(stmts, sql[from:i+1])
			from = i + 1
		}
	}
	complete = sqlite3_complete(a.top, buf) != 0
	return stmts, sql[from:], complete, nil
}

// Message is the message of e, without the code the text of Error adds.
func Message(e *Error) string { return e.msg }

// Keywords are the keywords of SQLite (sqlite3_keyword_name), in upper
// case: a name that is one must be quoted.
func Keywords() ([]string, error) {
	if err := start(); err != nil {
		return nil, err
	}
	s, err := newStack()
	if err != nil {
		return nil, err
	}
	defer s.free()
	a := args{s.sp()}
	pz, pn := a.word(), a.word()
	n := int(int32(sqlite3_keyword_count(a.top)))
	words := make([]string, 0, n)
	for i := range n {
		if int32(sqlite3_keyword_name(a.top, uintptr(i), pz, pn)) != OK {
			return nil, &Error{code: 1, msg: "sqlite3_keyword_name failed"}
		}
		words = append(words, string(bytesAt(*(*uintptr)(at(pz)), int(*(*int32)(at(pn))))))
	}
	return words, nil
}
