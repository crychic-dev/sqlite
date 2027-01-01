// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package browser

import (
	"bytes"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"math"
	"testing"
	"time"
)

func TestAppendArgs(t *testing.T) {
	at := time.Date(2026, 12, 31, 23, 59, 58, 5, time.FixedZone("", 8*3600))
	args := []driver.NamedValue{
		{Ordinal: 1, Value: nil},
		{Ordinal: 2, Value: int64(math.MinInt64)},
		{Ordinal: 3, Value: true},
		{Ordinal: 4, Value: 2.5},
		{Ordinal: 5, Value: "é"},
		{Ordinal: 6, Value: []byte{0, 255}},
		{Ordinal: 7, Value: []byte(nil)},
		{Ordinal: 8, Value: at},
		{Name: "n", Value: int64(1)},
	}
	got, err := appendArgs(nil, args, func(name string) int {
		if name == "n" {
			return 9
		}
		return 0
	})
	if err != nil {
		t.Fatal(err)
	}
	le := binary.LittleEndian
	want := le.AppendUint16(nil, 9)
	want = append(le.AppendUint16(want, 1), tagNull)
	want = le.AppendUint64(append(le.AppendUint16(want, 2), tagInt), 1<<63)
	want = le.AppendUint64(append(le.AppendUint16(want, 3), tagInt), 1)
	want = le.AppendUint64(append(le.AppendUint16(want, 4), tagFloat), math.Float64bits(2.5))
	want = append(le.AppendUint32(append(le.AppendUint16(want, 5), tagText), 2), "é"...)
	want = append(le.AppendUint32(append(le.AppendUint16(want, 6), tagBlob), 2), 0, 255)
	want = append(le.AppendUint16(want, 7), tagNull)
	when := "2026-12-31 23:59:58.000000005+08:00"
	want = append(le.AppendUint32(append(le.AppendUint16(want, 8), tagText), uint32(len(when))), when...)
	want = le.AppendUint64(append(le.AppendUint16(want, 9), tagInt), 1)
	if !bytes.Equal(got, want) {
		t.Fatalf("appendArgs =\n%x\nwant\n%x", got, want)
	}
}

func TestAppendArgsRefusesUnknownNames(t *testing.T) {
	_, err := appendArgs(nil, []driver.NamedValue{{Name: "x", Value: int64(1)}}, func(string) int { return 0 })
	if err == nil {
		t.Fatal("appendArgs took a name no parameter has")
	}
}

func TestDecodeRow(t *testing.T) {
	le := binary.LittleEndian
	row := []byte{tagNull}
	row = le.AppendUint64(append(row, tagInt), uint64(1<<63-1))
	row = le.AppendUint64(append(row, tagFloat), math.Float64bits(-0.5))
	row = append(le.AppendUint32(append(row, tagText), 3), "abc"...)
	row = append(le.AppendUint32(append(row, tagBlob), 2), 1, 2)
	when := "2026-01-02 03:04:05+00:00"
	row = append(le.AppendUint32(append(row, tagText), uint32(len(when))), when...)
	row = append(le.AppendUint32(append(row, tagText), uint32(len(when))), when...)
	dest := make([]driver.Value, 7)
	if err := decodeRow(row, dest, []bool{false, false, false, false, false, true, false}); err != nil {
		t.Fatal(err)
	}
	wantTime := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	if dest[0] != nil || dest[1] != int64(1<<63-1) || dest[2] != -0.5 || dest[3] != "abc" ||
		!bytes.Equal(dest[4].([]byte), []byte{1, 2}) || !dest[5].(time.Time).Equal(wantTime) || dest[6] != when {
		t.Fatalf("decodeRow = %#v", dest)
	}
	// A blob is the row's own, not a view of the buffer the next row reuses.
	row[len(row)-len(when)-4-len(when)-4-1] = 9
	if !bytes.Equal(dest[4].([]byte), []byte{1, 2}) {
		t.Fatal("the blob shares the row buffer")
	}
}

func TestDecodeRowRefusesShortRows(t *testing.T) {
	le := binary.LittleEndian
	for _, row := range [][]byte{
		nil,
		{tagInt, 1, 2},
		le.AppendUint32([]byte{tagText}, 5),
	} {
		if err := decodeRow(row, make([]driver.Value, 1), []bool{false}); !errors.Is(err, errShortRow) {
			t.Errorf("decodeRow(%x) = %v, want errShortRow", row, err)
		}
	}
}
