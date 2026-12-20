// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package shell

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/liustack/sqlite"
)

// realText and realJSON give the text SQLite gives: CAST(x AS TEXT) and
// printf('%0.16g', x), on numbers people type and on random bits.
func TestRealText(t *testing.T) {
	db, err := sqlite.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	stmt, err := db.Prepare(`SELECT CAST(?1 AS TEXT), printf('%0.16g', ?1)`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	vals := []float64{1.5, -2, 1e100, 0.1 + 0.2, 1.0 / 3, 1e15, 1e16, 1e17, 1e-5, 1e-4, 100, 123456789012345678,
		2.5e-300, 49.47, 0.30000000000000004, 1e21, 5e-324, math.MaxFloat64, 9007199254740993, 0.1, 1234.5678,
		math.Inf(1), math.Inf(-1), 99.99999999999999, 9.999999999999999e22}
	r := rand.New(rand.NewPCG(1, 2))
	for range 200000 {
		v := math.Float64frombits(r.Uint64())
		if math.IsNaN(v) {
			continue
		}
		vals = append(vals, v)
	}
	for range 50000 {
		// Numbers with few digits, as people type them.
		vals = append(vals, float64(r.IntN(1000000))/math.Pow10(r.IntN(12)))
	}
	bad := 0
	for _, v := range vals {
		var text, json string
		if err := stmt.QueryRow(v).Scan(&text, &json); err != nil {
			t.Fatal(err)
		}
		if got := realText(v); got != text {
			t.Errorf("realText(%v) = %s, SQLite gives %s", v, got, text)
			bad++
		}
		if got := realJSON(v); got != json {
			t.Errorf("realJSON(%v) = %s, SQLite gives %s", v, got, json)
			bad++
		}
		if bad > 20 {
			t.FailNow()
		}
	}
}
