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
	"strings"
	"time"
)

// Arguments and rows cross between Go and the engine's JavaScript as one
// buffer each, not a call per value: with a call per value, reading rows of
// 27 columns took about 6 times as long. A value is a tag and its bytes,
// little endian: nothing for tagNull, 8 for tagInt and tagFloat, and a 4-byte
// length and the bytes for tagText and tagBlob. The arguments of a statement
// start with their count, 2 bytes, and give each its parameter number, 2
// bytes, before its value. bridge.js reads and writes the same.
const (
	tagNull = iota
	tagInt
	tagFloat
	tagText
	tagBlob
)

// timeFormat is how a time.Time is written, as package sqlite writes it.
const timeFormat = "2006-01-02 15:04:05.999999999-07:00"

// timeFormats are the forms of a time that a DATE, DATETIME or TIMESTAMP
// column is read in, as package sqlite reads them.
var timeFormats = []string{
	timeFormat,
	"2006-01-02T15:04:05.999999999-07:00",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04",
	"2006-01-02T15:04",
	"2006-01-02",
}

func parseTime(s string) (time.Time, bool) {
	s = strings.TrimSuffix(s, "Z")
	for _, f := range timeFormats {
		if t, err := time.ParseInLocation(f, s, time.UTC); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

// isTimeType reports whether a column declared as decl gives its text as a
// time.Time.
func isTimeType(decl string) bool {
	switch strings.ToUpper(decl) {
	case "DATE", "DATETIME", "TIMESTAMP":
		return true
	}
	return false
}

// appendArgs appends args to b. index gives the parameter number of a named
// argument.
func appendArgs(b []byte, args []driver.NamedValue, index func(name string) int) ([]byte, error) {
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
				b = append(b, tagNull) // as package sqlite and mattn/go-sqlite3 do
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

func appendBytes(b []byte, s string) []byte {
	return append(binary.LittleEndian.AppendUint32(b, uint32(len(s))), s...)
}

var errShortRow = errors.New("sqlite: the engine gave a row shorter than its columns")

// decodeRow reads a row from b into dest. A column of isTime gives its text
// as a time.Time when the text is one.
func decodeRow(b []byte, dest []driver.Value, isTime []bool) error {
	for i := range dest {
		if len(b) < 1 {
			return errShortRow
		}
		tag := b[0]
		b = b[1:]
		switch tag {
		case tagNull:
			dest[i] = nil
		case tagInt, tagFloat:
			if len(b) < 8 {
				return errShortRow
			}
			n := binary.LittleEndian.Uint64(b)
			b = b[8:]
			if tag == tagInt {
				dest[i] = int64(n)
			} else {
				dest[i] = math.Float64frombits(n)
			}
		case tagText, tagBlob:
			if len(b) < 4 {
				return errShortRow
			}
			n := binary.LittleEndian.Uint32(b)
			b = b[4:]
			if uint64(len(b)) < uint64(n) {
				return errShortRow
			}
			if tag == tagBlob {
				dest[i] = append([]byte{}, b[:n]...)
			} else {
				s := string(b[:n])
				dest[i] = s
				if isTime[i] {
					if t, ok := parseTime(s); ok {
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
