// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package wire

import (
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"time"
)

// A Port carries messages between a page and the worker that serves its
// databases, each a byte slice, in the order they were posted. nsgo's
// web.Port is one.
type Port interface {
	Post(msg []byte) error
	Messages() <-chan []byte
}

// The requests of the page, each a message of an id, 4 bytes, an op and the
// op's fields. The worker answers each with the same id, a status and the
// answer's fields.
const (
	OpOpen        = iota + 1 // dsn, key → conn
	OpClose                  // conn
	OpExec                   // conn, sql, args → rowid, changes
	OpQuery                  // conn, sql, args → columns, rows
	OpBegin                  // conn, read only
	OpPrepare                // conn, sql → stmt, parameters
	OpStmtExec               // stmt, args → rowid, changes
	OpStmtQuery              // stmt, args → columns, rows
	OpStmtClose              // stmt
	OpNext                   // cursor → rows
	OpCursorClose            // cursor
	OpFiles                  // → names
	OpRemove                 // name
	OpReserve                // count
)

// The status of an answer: an Error follows StatusSQLite (AppendError), a
// message StatusError and StatusNotExist, and the answer's fields StatusOK.
const (
	StatusOK = iota
	StatusSQLite
	StatusError
	StatusMultiple
	StatusNotExist
)

// Rows go to the page in batches of at most BatchRows rows, and past
// BatchBytes no more rows join a batch.
const (
	BatchRows  = 256
	BatchBytes = 1 << 20
)

// ErrShortMessage is a message that ends before its fields do.
var ErrShortMessage = errors.New("sqlite: a message between the page and the worker ends early")

// AppendString appends s with its length, 4 bytes, before it.
func AppendString(b []byte, s string) []byte {
	return append(binary.LittleEndian.AppendUint32(b, uint32(len(s))), s...)
}

// A Reader reads the fields of a message. Its first short read sets Err,
// and what it reads then is zero.
type Reader struct {
	b   []byte
	err error
}

// NewReader reads b.
func NewReader(b []byte) *Reader { return &Reader{b: b} }

// Err is why a read failed, or nil.
func (r *Reader) Err() error { return r.err }

// Take reads n bytes.
func (r *Reader) Take(n int) []byte {
	if r.err != nil || n < 0 || len(r.b) < n {
		r.err = ErrShortMessage
		return nil
	}
	v := r.b[:n]
	r.b = r.b[n:]
	return v
}

func (r *Reader) U8() byte {
	if v := r.Take(1); v != nil {
		return v[0]
	}
	return 0
}

func (r *Reader) U16() uint16 {
	if v := r.Take(2); v != nil {
		return binary.LittleEndian.Uint16(v)
	}
	return 0
}

func (r *Reader) U32() uint32 {
	if v := r.Take(4); v != nil {
		return binary.LittleEndian.Uint32(v)
	}
	return 0
}

func (r *Reader) U64() uint64 {
	if v := r.Take(8); v != nil {
		return binary.LittleEndian.Uint64(v)
	}
	return 0
}

// Bytes reads what AppendString wrote, as bytes of the message.
func (r *Reader) Bytes() []byte { return r.Take(int(r.U32())) }

// String reads what AppendString wrote.
func (r *Reader) String() string { return string(r.Bytes()) }

// AppendNamedArgs appends args as the worker takes them: their count, 2
// bytes, then each one's parameter number, 2 bytes, its name, 1 byte of
// length and the bytes, and its value in the layout of codec.go.
func AppendNamedArgs(b []byte, args []driver.NamedValue) ([]byte, error) {
	if len(args) > math.MaxUint16 {
		return nil, fmt.Errorf("sqlite: %d arguments, more than a statement takes", len(args))
	}
	b = binary.LittleEndian.AppendUint16(b, uint16(len(args)))
	for _, a := range args {
		if a.Ordinal < 0 || a.Ordinal > math.MaxUint16 || len(a.Name) > math.MaxUint8 {
			return nil, fmt.Errorf("sqlite: no parameter %d %q", a.Ordinal, a.Name)
		}
		b = binary.LittleEndian.AppendUint16(b, uint16(a.Ordinal))
		b = append(append(b, byte(len(a.Name))), a.Name...)
		switch v := a.Value.(type) {
		case nil:
			b = append(b, TagNull)
		case int64:
			b = binary.LittleEndian.AppendUint64(append(b, TagInt), uint64(v))
		case bool:
			var n uint64
			if v {
				n = 1
			}
			b = binary.LittleEndian.AppendUint64(append(b, TagInt), n)
		case float64:
			b = binary.LittleEndian.AppendUint64(append(b, TagFloat), math.Float64bits(v))
		case string:
			b = appendBytes(append(b, TagText), v)
		case []byte:
			if v == nil {
				b = append(b, TagNull)
			} else {
				b = appendBytes(append(b, TagBlob), string(v))
			}
		case time.Time:
			b = appendBytes(append(b, TagText), v.Format(TimeFormat))
		default:
			return nil, fmt.Errorf("sqlite: cannot bind %T", v)
		}
	}
	return b, nil
}

// NamedArgs reads what AppendNamedArgs wrote.
func (r *Reader) NamedArgs() []driver.NamedValue {
	n := int(r.U16())
	if r.err != nil {
		return nil
	}
	args := make([]driver.NamedValue, n)
	for i := range args {
		a := &args[i]
		a.Ordinal = int(r.U16())
		a.Name = string(r.Take(int(r.U8())))
		switch r.U8() {
		case TagNull:
		case TagInt:
			a.Value = int64(r.U64())
		case TagFloat:
			a.Value = math.Float64frombits(r.U64())
		case TagText:
			a.Value = r.String()
		case TagBlob:
			a.Value = append([]byte{}, r.Bytes()...)
		default:
			r.err = ErrShortMessage
		}
		if r.err != nil {
			return nil
		}
	}
	return args
}

// AppendError appends e: its extended code, 4 bytes, and its message.
func AppendError(b []byte, e *Error) []byte {
	return AppendString(binary.LittleEndian.AppendUint32(b, uint32(int32(e.code))), e.msg)
}

// Error reads what AppendError wrote.
func (r *Reader) Error() *Error {
	code := int(int32(r.U32()))
	return &Error{code: code, msg: r.String()}
}
