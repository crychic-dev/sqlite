// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package browser

import (
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"time"
)

// A Port carries messages between a page and the worker that serves its
// databases (Serve, Dial), each a byte slice, in the order they were posted.
// nsgo's web.Port is one.
type Port interface {
	Post(msg []byte) error
	Messages() <-chan []byte
}

// The requests of Dial's side, each a message of an id, 4 bytes, an op and
// the op's fields. The worker answers each with the same id, a status and
// the answer's fields.
const (
	opOpen        = iota + 1 // dsn, key → conn
	opClose                  // conn
	opExec                   // conn, sql, args → rowid, changes
	opQuery                  // conn, sql, args → columns, rows
	opBegin                  // conn, read only
	opPrepare                // conn, sql → stmt, parameters
	opStmtExec               // stmt, args → rowid, changes
	opStmtQuery              // stmt, args → columns, rows
	opStmtClose              // stmt
	opNext                   // cursor → rows
	opCursorClose            // cursor
	opFiles                  // → names
	opRemove                 // name
	opReserve                // count
)

// The status of an answer: its fields follow statusOK, the code and message
// of an Error statusSQLite, and a message the others.
const (
	statusOK = iota
	statusSQLite
	statusError
	statusMultiple
	statusNotExist
)

// Rows go back in batches of at most batchRows rows, and past batchBytes no
// more rows join a batch.
const (
	batchRows  = 256
	batchBytes = 1 << 20
)

// errShortMessage is a message that ends before its fields do.
var errShortMessage = errors.New("sqlite: a message between the page and the worker ends early")

func appendString(b []byte, s string) []byte {
	return append(binary.LittleEndian.AppendUint32(b, uint32(len(s))), s...)
}

// reader reads the fields of a message. Its first short read sets err, and
// what it reads then is zero.
type reader struct {
	b   []byte
	err error
}

func (r *reader) take(n int) []byte {
	if r.err != nil || len(r.b) < n {
		r.err = errShortMessage
		return nil
	}
	v := r.b[:n]
	r.b = r.b[n:]
	return v
}

func (r *reader) u8() byte {
	if v := r.take(1); v != nil {
		return v[0]
	}
	return 0
}

func (r *reader) u16() uint16 {
	if v := r.take(2); v != nil {
		return binary.LittleEndian.Uint16(v)
	}
	return 0
}

func (r *reader) u32() uint32 {
	if v := r.take(4); v != nil {
		return binary.LittleEndian.Uint32(v)
	}
	return 0
}

func (r *reader) u64() uint64 {
	if v := r.take(8); v != nil {
		return binary.LittleEndian.Uint64(v)
	}
	return 0
}

func (r *reader) bytes() []byte { return r.take(int(r.u32())) }

func (r *reader) str() string { return string(r.bytes()) }

// appendNamedArgs appends args as the worker takes them: their count, 2
// bytes, then each one's parameter number, 2 bytes, its name, 1 byte of
// length and the bytes, and its value in the layout of codec.go.
func appendNamedArgs(b []byte, args []driver.NamedValue) ([]byte, error) {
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
			b = append(b, tagNull)
		case int64:
			b = binary.LittleEndian.AppendUint64(append(b, tagInt), uint64(v))
		case bool:
			var n uint64
			if v {
				n = 1
			}
			b = binary.LittleEndian.AppendUint64(append(b, tagInt), n)
		case float64:
			b = binary.LittleEndian.AppendUint64(append(b, tagFloat), math.Float64bits(v))
		case string:
			b = appendBytes(append(b, tagText), v)
		case []byte:
			if v == nil {
				b = append(b, tagNull)
			} else {
				b = appendBytes(append(b, tagBlob), string(v))
			}
		case time.Time:
			b = appendBytes(append(b, tagText), v.Format(timeFormat))
		default:
			return nil, fmt.Errorf("sqlite: cannot bind %T", v)
		}
	}
	return b, nil
}

// namedArgs reads what appendNamedArgs wrote.
func (r *reader) namedArgs() []driver.NamedValue {
	n := int(r.u16())
	if r.err != nil {
		return nil
	}
	args := make([]driver.NamedValue, n)
	for i := range args {
		a := &args[i]
		a.Ordinal = int(r.u16())
		a.Name = string(r.take(int(r.u8())))
		switch r.u8() {
		case tagNull:
		case tagInt:
			a.Value = int64(r.u64())
		case tagFloat:
			a.Value = math.Float64frombits(r.u64())
		case tagText:
			a.Value = r.str()
		case tagBlob:
			a.Value = append([]byte{}, r.bytes()...)
		default:
			r.err = errShortMessage
		}
		if r.err != nil {
			return nil
		}
	}
	return args
}
