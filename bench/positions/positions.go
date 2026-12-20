// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package positions builds the benchmarks of bench/ with the code of the
// engine moved to other places (layouts), times them in turn, and reads the
// result by the protocol of docs/internals/measuring.md.
package positions

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// The engine is cut into sections that move apart. Each shift is bytes of NOP
// after the last instruction of one function, where they never run, so
// every function after it moves by the shift. Go starts a function on 32
// bytes, so a section moves by a multiple of 32, and its place modulo 128
// takes 4 values: the formal one, 32, 64 and 96 bytes later.
//
//   - Shift[0] goes after the first engine function of the binary: the engine
//     up to sqlite3_step (libc, the page cache, the parser's helpers) moves
//     by Shift[0].
//   - Shift[1] goes in front of sqlite3_step: the virtual machine, from
//     sqlite3_step to sqlite3VdbeExec (sqlite3_column_type and
//     sqlite3_reset among them), moves by Shift[0]+Shift[1].
//   - Front is NOP at the start of the body of sqlite3VdbeExec, which runs
//     once per call: the body moves by Front more within its function.
//   - Shift[2] goes after sqlite3VdbeExec: the rest of the engine (the btree,
//     the record compare, the column readers, the pager, the WAL) moves by
//     Shift[0]+Shift[1]+Front+Shift[2]. Front+Shift[2] is a multiple of 32,
//     so it lands there exactly, whatever the length of sqlite3VdbeExec.
//   - Shift[3] goes after the last engine function: the Go code after the
//     engine (the driver, database/sql) moves by the sum of all.
//
// The code before the first engine function (the runtime) never moves.
// What each section holds comes from the formal binary, so a change that
// reorders the engine changes the sections with it.

// NumShifts is the number of shifts of a position.
const NumShifts = 4

// The functions that bound the sections.
const (
	// StepFunc starts the section of the virtual machine: Shift[1] goes after
	// the function in front of it in the formal binary.
	StepFunc = "sqlite3_step"
	// VMFunc is the loop of the virtual machine: Front goes at the start of its
	// body and Shift[2] after it.
	VMFunc = "sqlite3VdbeExec"
)

// SectionNames name the sections that the shifts move, in order.
var SectionNames = [NumShifts]string{"engine", "vm", "btree", "go"}

// Position is where the code sits in a binary: a layout.
type Position struct {
	// Front is bytes of NOP at the start of the body of VMFunc, a multiple of
	// 16 from 0 to 48, so the body takes each 16-byte place of a 64-byte
	// block. A multiple of 16 keeps any data the body holds after its code on
	// the 16 bytes the generator put it on.
	Front int
	// Shift is bytes of NOP in front of each section, beyond what the
	// sections before it moved: multiples of 32 below MaxShift, except
	// Shift[2], a multiple of 16 that makes Front+Shift[2] a multiple of 32.
	Shift [NumShifts]int
}

// MaxShift is the limit of one shift.
const MaxShift = 8192

// Formal is the layout of the binary as it is built, with nothing moved.
var Formal = Position{}

// String is the name of the position in file names and records:
// "FRONT.S0.S1.S2.S3", such as "16.1024.2080.4080.2048". The formal one is
// "0.0.0.0.0".
func (p Position) String() string {
	return fmt.Sprintf("%d.%d.%d.%d.%d", p.Front, p.Shift[0], p.Shift[1], p.Shift[2], p.Shift[3])
}

// Moves returns how far each section moves from its formal place: section k
// by the shifts up to k, and the sections after VMFunc by Front too.
func (p Position) Moves() [NumShifts]int {
	var d [NumShifts]int
	sum := 0
	for k := range NumShifts {
		if k == 2 {
			sum += p.Front
		}
		sum += p.Shift[k]
		d[k] = sum
	}
	return d
}

// The tables of the 16 layouts of Protocol, in its order. Layout i has the
// front 16*(i/4), and the place modulo 128 of each section and of the body
// of VMFunc follows from where i sits in an orthogonal array of strength 2
// (x = i/4 and y = i%4 over GF(4): the front is x, the sections take y,
// x+y, x+2y and x+3y). So each section takes each of its 4 places modulo
// 128 four times, the front each of its 4 values four times, and any two of
// the five take each of their 16 pairs once: no place follows another. The
// body of VMFunc takes each 16-byte place of a 128-byte block twice. Each
// section's move also sits in another 256 bytes of the 4 KiB page in each
// layout. Layout 0 is the formal one. TestProtocolTables checks all of it.
var (
	protocolFront = []int{0, 0, 0, 0, 16, 16, 16, 16, 32, 32, 32, 32, 48, 48, 48, 48}
	protocolShift = [NumShifts][]int{
		{0, 1312, 2624, 3936, 1024, 2336, 3648, 864, 2048, 3360, 576, 1888, 3072, 288, 1600, 2912},
		{0, 512, 1024, 1536, 2080, 2528, 3104, 3552, 64, 576, 960, 1472, 2144, 2592, 3040, 3488},
		{0, 1056, 2080, 3008, 4080, 1104, 2000, 2992, 4064, 896, 2048, 3104, 4048, 944, 1968, 3088},
		{0, 544, 960, 1568, 2048, 2528, 3008, 3680, 0, 544, 1088, 1440, 2048, 2528, 3136, 3552},
	}
)

// Protocol is the set of 16 layouts of docs/internals/measuring.md. The first is the
// formal layout.
func Protocol() []Position {
	ps := make([]Position, len(protocolFront))
	for i := range ps {
		ps[i].Front = protocolFront[i]
		for k := range NumShifts {
			ps[i].Shift[k] = protocolShift[k][i]
		}
	}
	return ps
}

// Quick is a set of 4 for a first look: the formal layout and three of the
// protocol, one at each other front.
func Quick() []Position {
	p := Protocol()
	return []Position{p[0], p[5], p[10], p[15]}
}

// Check reports why p cannot be built.
func (p Position) Check() error {
	if p.Front < 0 || p.Front > 48 || p.Front%16 != 0 {
		return fmt.Errorf("position %s: the front is a multiple of 16 from 0 to 48 (data after the code of %s moves with it and must stay on 16 bytes)", p, VMFunc)
	}
	for k, s := range p.Shift {
		if s < 0 || s >= MaxShift {
			return fmt.Errorf("position %s: shift %d is %d, want 0 to %d", p, k, s, MaxShift-1)
		}
		step := 32
		if k == 2 {
			step = 16
		}
		if s%step != 0 {
			return fmt.Errorf("position %s: shift %d is %d, not a multiple of %d (Go starts a function on 32 bytes)", p, k, s, step)
		}
	}
	if (p.Front+p.Shift[2])%32 != 0 {
		return fmt.Errorf("position %s: the front %d plus shift 2 (%d) is not a multiple of 32, so the code after %s would not land where the position says", p, p.Front, p.Shift[2], VMFunc)
	}
	return nil
}

// ParsePosition parses "FRONT.S0.S1.S2.S3".
func ParsePosition(s string) (Position, error) {
	f := strings.Split(s, ".")
	if len(f) != 1+NumShifts {
		return Position{}, fmt.Errorf("position %q: want FRONT.S0.S1.S2.S3, such as 16.1024.2080.4080.2048", s)
	}
	n := make([]int, len(f))
	for i, x := range f {
		var err error
		if n[i], err = strconv.Atoi(x); err != nil {
			return Position{}, fmt.Errorf("position %q: want FRONT.S0.S1.S2.S3, such as 16.1024.2080.4080.2048", s)
		}
	}
	p := Position{Front: n[0]}
	copy(p.Shift[:], n[1:])
	return p, p.Check()
}

// ParsePositions parses "protocol", "quick" or a comma list of positions.
func ParsePositions(s string) ([]Position, error) {
	switch s {
	case "", "protocol":
		return Protocol(), nil
	case "quick":
		return Quick(), nil
	}
	var ps []Position
	for _, f := range strings.Split(s, ",") {
		p, err := ParsePosition(strings.TrimSpace(f))
		if err != nil {
			return nil, err
		}
		if slices.Contains(ps, p) {
			return nil, fmt.Errorf("position %s is repeated", p)
		}
		ps = append(ps, p)
	}
	return ps, nil
}

// Pads are the functions the shifts of a position go after, in the order of
// Shift, read from the formal binary.
type Pads [NumShifts]string

// Ops returns the operations of Transform that make the position.
func (p Position) Ops(pads Pads) []Op {
	var ops []Op
	for k, s := range p.Shift {
		if s > 0 {
			ops = append(ops, Op{Kind: OpShift, Func: pads[k], N: s})
		}
	}
	if p.Front > 0 {
		ops = append(ops, Op{Kind: OpFront, Func: VMFunc, N: p.Front})
	}
	return ops
}

// BinName is the file name of the binary of a side at a position.
func BinName(side string, p Position) string { return side + "@" + p.String() }
