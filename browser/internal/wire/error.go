// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package wire

import (
	"database/sql/driver"
	"errors"
	"fmt"
)

// ErrMultiple is a prepared statement of more than one.
var ErrMultiple = errors.New("sqlite: a statement with arguments, or one that gives rows, holds one statement")

// An Error is a failure SQLite reported.
type Error struct {
	code int // the extended result code
	msg  string
}

// NewError is an error of the extended result code code with the message
// msg.
func NewError(code int, msg string) *Error { return &Error{code: code, msg: msg} }

func (e *Error) Error() string { return fmt.Sprintf("sqlite: %s (%d)", e.msg, e.code) }

// Code is the primary result code, as SQLITE_CONSTRAINT.
func (e *Error) Code() int { return e.code & 0xff }

// ExtendedCode is the extended result code, as SQLITE_CONSTRAINT_UNIQUE.
func (e *Error) ExtendedCode() int { return e.code }

// Result is the driver.Result of an exec.
type Result struct{ ID, Changes int64 }

func (r Result) LastInsertId() (int64, error) { return r.ID, nil }
func (r Result) RowsAffected() (int64, error) { return r.Changes, nil }

// Named numbers args as database/sql numbers the arguments of a call.
func Named(args []driver.Value) []driver.NamedValue {
	out := make([]driver.NamedValue, len(args))
	for i, v := range args {
		out[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return out
}
