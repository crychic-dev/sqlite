// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package shell

import (
	"math"
	"math/rand/v2"
	"path/filepath"
	"testing"

	"github.com/liustack/sqlite"
)

// realText gives the text SQLite gives, CAST(x AS TEXT), and realValue
// the same but for an infinity, on numbers people type and on random bits.
func TestRealText(t *testing.T) {
	db, err := sqlite.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	stmt, err := db.Prepare(`SELECT CAST(?1 AS TEXT), CAST(?2 AS REAL)`)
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
		var text string
		var back float64
		value := realValue(v)
		if err := stmt.QueryRow(v, value).Scan(&text, &back); err != nil {
			t.Fatal(err)
		}
		if got := realText(v); got != text {
			t.Errorf("realText(%v) = %s, SQLite gives %s", v, got, text)
			bad++
		}
		if back != v && !(v == 0 && back == 0) || !math.IsInf(v, 0) && len(value) > len(text) {
			t.Errorf("realValue(%v) = %s, which SQLite reads as %v, beside %s", v, value, back, text)
			bad++
		}
		if bad > 20 {
			t.FailNow()
		}
	}
}

// The json and insert modes write a real so that it reads back as the same
// value, as .dump does.
func TestRealsReadBack(t *testing.T) {
	db := openDB(t, filepath.Join(t.TempDir(), "test.db"))
	q := "SELECT 0.1+0.2 AS a, 100.0 AS b, 1e100 AS c, 9e999 AS d, -9e999 AS e, 1.0/3 AS f;\n"
	out, errOut, err := runShell(t, db, []string{"-json"}, q)
	if err != nil || errOut != "" {
		t.Fatalf("Run %v %q", err, errOut)
	}
	if want := `[{"a":0.30000000000000004,"b":100.0,"c":1.0e+100,"d":9e+999,"e":-9e+999,"f":0.3333333333333333}]` + "\n"; out != want {
		t.Errorf("json %q, want %q", out, want)
	}
	out, _, _ = runShell(t, db, []string{"-cmd", ".mode insert t"}, q)
	if want := "INSERT INTO t VALUES(0.30000000000000004,100.0,1.0e+100,9e+999,-9e+999,0.3333333333333333);\n"; out != want {
		t.Errorf("insert %q, want %q", out, want)
	}
}
