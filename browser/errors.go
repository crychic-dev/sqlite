// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package browser

import (
	"errors"
	"fmt"
)

// ErrBusy is what Install returns while another tab or worker of the origin
// holds the pool.
var ErrBusy = errors.New("sqlite: another tab or worker holds the pool")

// errMultiple is a prepared statement of more than one.
var errMultiple = errors.New("sqlite: a statement with arguments, or one that gives rows, holds one statement")

// An Error is a failure SQLite reported.
type Error struct {
	code int // the extended result code
	msg  string
}

func (e *Error) Error() string { return fmt.Sprintf("sqlite: %s (%d)", e.msg, e.code) }

// Code is the primary result code, as SQLITE_CONSTRAINT.
func (e *Error) Code() int { return e.code & 0xff }

// ExtendedCode is the extended result code, as SQLITE_CONSTRAINT_UNIQUE.
func (e *Error) ExtendedCode() int { return e.code }
