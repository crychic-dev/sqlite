// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package positions

import (
	"fmt"
	"strings"
	"testing"
)

// TestProtocolTables checks what docs/internals/measuring.md says of the 16 layouts.
func TestProtocolTables(t *testing.T) {
	ps := Protocol()
	if len(ps) != 16 || ps[0] != Formal {
		t.Fatalf("%d layouts, the first %s", len(ps), ps[0])
	}
	// The five factors: the front, then the place modulo 128 of each section.
	factor := func(p Position) [1 + NumShifts]int {
		var f [1 + NumShifts]int
		f[0] = p.Front / 16
		for k, m := range p.Moves() {
			f[k+1] = m % 128 / 32
		}
		return f
	}
	seen := map[string]bool{}
	for i, p := range ps {
		if err := p.Check(); err != nil {
			t.Errorf("layout %d: %v", i, err)
		}
		if seen[p.String()] {
			t.Errorf("layout %d: %s twice", i, p)
		}
		seen[p.String()] = true
		if i > 0 && p.Moves() == [NumShifts]int{} {
			t.Errorf("layout %d moves no section", i)
		}
		if p.Front != 16*(i/4) {
			t.Errorf("layout %d: front %d, want %d", i, p.Front, 16*(i/4))
		}
		for k, m := range p.Moves() {
			if m%32 != 0 {
				t.Errorf("layout %d: section %s moves by %d, not a multiple of 32", i, SectionNames[k], m)
			}
		}
	}
	for a := range 1 + NumShifts {
		count := map[int]int{}
		for _, p := range ps {
			count[factor(p)[a]]++
		}
		for v := range 4 {
			if count[v] != 4 {
				t.Errorf("factor %d takes level %d %d times, want 4", a, v, count[v])
			}
		}
		for b := a + 1; b < 1+NumShifts; b++ {
			pairs := map[[2]int]int{}
			for _, p := range ps {
				f := factor(p)
				pairs[[2]int{f[a], f[b]}]++
			}
			if len(pairs) != 16 {
				t.Errorf("factors %d and %d take %d of their 16 pairs", a, b, len(pairs))
			}
		}
	}
	// The body of the loop of the virtual machine takes each 16-byte place
	// of a 128-byte block twice.
	body := map[int]int{}
	for _, p := range ps {
		body[(p.Moves()[1]+p.Front)%128]++
	}
	for v := 0; v < 128; v += 16 {
		if body[v] != 2 {
			t.Errorf("the body of %s is %d bytes into a 128-byte block in %d layouts, want 2", VMFunc, v, body[v])
		}
	}
	// Each section moves to another 256 bytes of the page in each layout.
	for k := range NumShifts {
		bins := map[int]bool{}
		for _, p := range ps {
			bins[p.Moves()[k]%4096/256] = true
		}
		if len(bins) != 16 {
			t.Errorf("section %s lands in %d of the 16 parts of 256 bytes of a page", SectionNames[k], len(bins))
		}
	}
	for _, p := range Quick() {
		if !seen[p.String()] {
			t.Errorf("quick layout %s is not one of the protocol", p)
		}
	}
}

func TestParsePositions(t *testing.T) {
	ps, err := ParsePositions("protocol")
	if err != nil || len(ps) != 16 {
		t.Fatalf("%d %v", len(ps), err)
	}
	for _, p := range ps {
		q, err := ParsePosition(p.String())
		if err != nil || q != p {
			t.Errorf("%s gives %s %v", p, q, err)
		}
	}
	if Formal.String() != "0.0.0.0.0" {
		t.Errorf("formal is %s", Formal)
	}
	got, err := ParsePositions("0.0.0.0.0, 16.32.64.16.0")
	if err != nil || len(got) != 2 || got[1] != (Position{16, [NumShifts]int{32, 64, 16, 0}}) {
		t.Errorf("%v %v", got, err)
	}
	for _, bad := range []string{
		"8.0.0.0.0",    // a front off 16
		"64.0.0.0.0",   // a front past 48
		"0.16.0.0.0",   // a shift off 32
		"0.0.0.16.0",   // front + shift 2 off 32
		"16.0.0.0.0",   // front + shift 2 off 32
		"0.0.0.0.8192", // past MaxShift
		"0.0.0.0",      // too few
		"0.0.0.0.x",
		"0.0.0.0.0,0.0.0.0.0", // twice
	} {
		if _, err := ParsePositions(bad); err == nil {
			t.Errorf("%s is taken", bad)
		}
	}
}

func TestOpsGoWhereTheSectionsStart(t *testing.T) {
	pads := Pads{"first", "before_step", VMFunc, "last"}
	got := fmt.Sprint(Position{16, [NumShifts]int{32, 0, 16, 64}}.Ops(pads))
	want := "[shift:first:32 shift:sqlite3VdbeExec:16 shift:last:64 front:sqlite3VdbeExec:16]"
	if got != want {
		t.Errorf("ops %s, want %s", got, want)
	}
	if ops := Formal.Ops(pads); len(ops) != 0 {
		t.Errorf("the formal layout has ops %v", ops)
	}
}

func TestMoves(t *testing.T) {
	p := Position{16, [NumShifts]int{32, 64, 48, 128}}
	if got := p.Moves(); got != [NumShifts]int{32, 96, 160, 288} {
		t.Errorf("moves %v", got)
	}
	if !strings.Contains(BinName("base", p), "@16.32.64.48.128") {
		t.Errorf("name %s", BinName("base", p))
	}
}
