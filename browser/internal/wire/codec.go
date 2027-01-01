// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package wire is what packages browser and browser/remote share: how
// arguments and rows cross between Go and the engine's JavaScript, and the
// messages between a page and the worker that serves its databases.
package wire

import (
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

// Arguments and rows cross between Go and the engine's JavaScript as one
// buffer each, not a call per value: with a call per value, reading rows of
// 27 columns took about 6 times as long. A value is a tag and its bytes,
// little endian: nothing for TagNull, 8 for TagInt and TagFloat, and a 4-byte
// length and the bytes for TagText and TagBlob. The arguments of a statement
// start with their count, 2 bytes, and give each its parameter number, 2
// bytes, before its value. browser/bridge.js reads and writes the same.
const (
	TagNull = iota
	TagInt
	TagFloat
	TagText
	TagBlob
)

// TimeFormat is how a time.Time is written, as package sqlite writes it.
const TimeFormat = "2006-01-02 15:04:05.999999999-07:00"

// timeFormats are the forms of a time that a DATE, DATETIME or TIMESTAMP
// column is read in, as package sqlite reads them.
var timeFormats = []string{
	TimeFormat,
	"2006-01-02T15:04:05.999999999-07:00",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04",
	"2006-01-02T15:04",
	"2006-01-02",
}

func ParseTime(s string) (time.Time, bool) {
	s = strings.TrimSuffix(s, "Z")
	for _, f := range timeFormats {
		if t, err := time.ParseInLocation(f, s, time.UTC); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

// IsTimeType reports whether a column declared as decl gives its text as a
// time.Time.
func IsTimeType(decl string) bool {
	switch strings.ToUpper(decl) {
	case "DATE", "DATETIME", "TIMESTAMP":
		return true
	}
	return false
}

// AppendArgs appends args to b. index gives the parameter number of a named
// argument.
func AppendArgs(b []byte, args []driver.NamedValue, index func(name string) int) ([]byte, error) {
	if len(args) > math.MaxUint16 {
		return nil, fmt.Errorf("sqlite: %d arguments, more than a statement takes", len(args))
	}
	b = binary.LittleEndian.AppendUint16(b, uint16(len(args)))
	for _, a := range args {
		i := a.Ordinal
		if a.Name != "" {
			if i = index(a.Name); i == 0 {
				return nil, fmt.Errorf("sqlite: no parameter %q", a.Name)
			}
		}
		if i <= 0 || i > math.MaxUint16 {
			return nil, fmt.Errorf("sqlite: no parameter %d", i)
		}
		b = binary.LittleEndian.AppendUint16(b, uint16(i))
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
				b = append(b, TagNull) // as package sqlite and mattn/go-sqlite3 do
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

func appendBytes(b []byte, s string) []byte {
	return append(binary.LittleEndian.AppendUint32(b, uint32(len(s))), s...)
}

var ErrShortRow = errors.New("sqlite: the engine gave a row shorter than its columns")

// DecodeRow reads a row from b into dest. A column of isTime gives its text
// as a time.Time when the text is one.
func DecodeRow(b []byte, dest []driver.Value, isTime []bool) error {
	for i := range dest {
		if len(b) < 1 {
			return ErrShortRow
		}
		tag := b[0]
		b = b[1:]
		switch tag {
		case TagNull:
			dest[i] = nil
		case TagInt, TagFloat:
			if len(b) < 8 {
				return ErrShortRow
			}
			n := binary.LittleEndian.Uint64(b)
			b = b[8:]
			if tag == TagInt {
				dest[i] = int64(n)
			} else {
				dest[i] = math.Float64frombits(n)
			}
		case TagText, TagBlob:
			if len(b) < 4 {
				return ErrShortRow
			}
			n := binary.LittleEndian.Uint32(b)
			b = b[4:]
			if uint64(len(b)) < uint64(n) {
				return ErrShortRow
			}
			if tag == TagBlob {
				dest[i] = append([]byte{}, b[:n]...)
			} else {
				s := string(b[:n])
				dest[i] = s
				if isTime[i] {
					if t, ok := ParseTime(s); ok {
						dest[i] = t
					}
				}
			}
			b = b[n:]
		default:
			return fmt.Errorf("sqlite: the engine gave a value of tag %d", tag)
		}
	}
	return nil
}
