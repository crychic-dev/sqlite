// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package queue

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"strconv"
	"strings"
)

// ErrGap is under the error of Follow when it cannot hand over every
// message after the position it was given: messages after it were deleted
// (the reader fell behind by more than the Retain of a queue, or a program
// deleted them), the database went back to an earlier state (a copy or a
// backup restored, a power loss with synchronous=NORMAL), or
// ResetPositions ran. The messages the position saw are no longer known to
// be those of the database. A reader then reads what it keeps in step
// again from the start: Last first, then the state, then Follow from the
// position Last gave.
var ErrGap = errors.New("queue: the messages after the position are not all there")

// Pos is a position in the messages of a queue, or of queues read
// together, as Last, Follow and Message.Pos give it: Follow from it hands
// over the messages after it. It also knows the last message it saw, or
// the last time the queues dropped messages when that came after (a
// cleanup, Retain turned on, ResetPositions), so that Follow tells a
// database that went back to an earlier state from the one it was read
// from (ErrGap). A position is good for the queues it was read from, in
// any order, and only them.
//
// The zero Pos is no position: Last gives the first. String and ParsePos
// let a program keep a position or hand it to another process.
type Pos struct {
	// w is the watermark: every message of the queues up to it was read.
	w int64
	// id and nonce are of the last message of the queues up to w, the one
	// the position saw last, 0 when it saw none. When a queue dropped
	// messages after it, they are the trimmed_to and trim_nonce of that
	// queue instead, the last drop.
	id, nonce int64
	// group is a hash of the queues the position is of, never 0.
	group uint64
}

// String gives the position as a string of ASCII digits, dots and a minus
// sign, which ParsePos reads back: "" for the zero Pos.
func (p Pos) String() string {
	if p == (Pos{}) {
		return ""
	}
	return strconv.FormatInt(p.w, 10) + "." + strconv.FormatInt(p.id, 10) + "." +
		strconv.FormatInt(p.nonce, 10) + "." + strconv.FormatUint(p.group, 16)
}

// ParsePos gives the position s says, as Pos.String gave it.
func ParsePos(s string) (Pos, error) {
	bad := fmt.Errorf("queue: %q is not a position", s)
	parts := strings.Split(s, ".")
	if len(parts) != 4 {
		return Pos{}, bad
	}
	var n [3]int64
	for i, part := range parts[:3] {
		v, err := strconv.ParseInt(part, 10, 64)
		if err != nil || strconv.FormatInt(v, 10) != part {
			return Pos{}, bad
		}
		n[i] = v
	}
	g, err := strconv.ParseUint(parts[3], 16, 64)
	if err != nil || strconv.FormatUint(g, 16) != parts[3] {
		return Pos{}, bad
	}
	p := Pos{w: n[0], id: n[1], nonce: n[2], group: g}
	if !p.valid() {
		return Pos{}, bad
	}
	return p, nil
}

// valid says whether p is a position Last or Follow could have given.
func (p Pos) valid() bool {
	return p.group != 0 && p.w >= 0 && p.id >= 0 && p.id <= p.w && (p.id > 0 || p.nonce == 0)
}

// groupOf gives the hash of the queues names of the table of messages
// table, the group of their positions: the same for the names in any
// order, never 0. table is in lower case.
func groupOf(table string, names []string) uint64 {
	names = slices.Clone(names)
	slices.Sort(names)
	h := fnv.New64a()
	// Each name after its length, so that no two lists of names run
	// together the same.
	for _, n := range append([]string{table}, names...) {
		h.Write(binary.BigEndian.AppendUint64(nil, uint64(len(n))))
		h.Write([]byte(n))
	}
	if g := h.Sum64(); g != 0 {
		return g
	}
	return 1
}
