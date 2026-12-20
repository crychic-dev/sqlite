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
// is the text after the last statement, which is not complete. sql holds
// no NUL, where sqlite3_complete would stop reading.
func Split(sql string) (stmts []string, rest string, err error) {
	if strings.IndexByte(sql, ';') < 0 {
		return nil, sql, nil
	}
	if err := start(); err != nil {
		return nil, "", err
	}
	s, err := newStack()
	if err != nil {
		return nil, "", err
	}
	defer s.free()
	a := args{s.sp()}
	var buf uintptr
	if len(sql) > big {
		buf = stageAlloc(uintptr(len(sql) + 1))
		if buf == 0 {
			return nil, "", errNoMem()
		}
		defer release(buf)
		copy(bytesAt(buf, len(sql)), sql)
		*(*byte)(at(buf + uintptr(len(sql)))) = 0
	} else {
		buf = a.str(sql)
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
	return stmts, sql[from:], nil
}

// Message is the message of e, without the code the text of Error adds.
func Message(e *Error) string { return e.msg }
