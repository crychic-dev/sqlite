// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package lsr

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"math/big"
	"testing"
)

func TestPageHash(t *testing.T) {
	data := bytes.Repeat([]byte{7}, 4096)
	var in [4 + 4096]byte
	binary.BigEndian.PutUint32(in[:], 3)
	copy(in[4:], data)
	d := sha256.Sum256(in[:])
	want := Hash{Hi: binary.BigEndian.Uint64(d[0:]), Lo: binary.BigEndian.Uint64(d[8:])}
	if got := PageHash(3, data); got != want {
		t.Fatalf("PageHash = %v, want %v", got, want)
	}
	if PageHash(4, data) == want {
		t.Fatal("the page number does not change the hash")
	}
}

// toBig is h as an integer.
func toBig(h Hash) *big.Int {
	var b [16]byte
	binary.BigEndian.PutUint64(b[0:], h.Hi)
	binary.BigEndian.PutUint64(b[8:], h.Lo)
	return new(big.Int).SetBytes(b[:])
}

func TestHashAddSub(t *testing.T) {
	mod := new(big.Int).Lsh(big.NewInt(1), 128)
	cases := []Hash{
		{}, {Lo: 1}, {Lo: ^uint64(0)}, {Hi: ^uint64(0), Lo: ^uint64(0)}, {Hi: 1 << 63},
		PageHash(1, []byte("a")), PageHash(2, []byte("b")),
	}
	for _, a := range cases {
		for _, b := range cases {
			sum := new(big.Int).Add(toBig(a), toBig(b))
			sum.Mod(sum, mod)
			if got := toBig(a.Add(b)); got.Cmp(sum) != 0 {
				t.Errorf("%v + %v = %v, want %v", a, b, got, sum)
			}
			diff := new(big.Int).Sub(toBig(a), toBig(b))
			diff.Mod(diff, mod)
			if got := toBig(a.Sub(b)); got.Cmp(diff) != 0 {
				t.Errorf("%v - %v = %v, want %v", a, b, got, diff)
			}
			if a.Add(b).Sub(b) != a {
				t.Errorf("%v + %v - %v is not %v", a, b, b, a)
			}
		}
	}
}

func TestLockPage(t *testing.T) {
	for size, want := range map[uint32]uint32{512: 2097153, 1024: 1048577, 4096: 262145, 65536: 16385} {
		if got := LockPage(size); got != want {
			t.Errorf("LockPage(%d) = %d, want %d", size, got, want)
		}
	}
}

func TestValidPageSize(t *testing.T) {
	for _, n := range []uint32{512, 1024, 2048, 4096, 8192, 16384, 32768, 65536} {
		if !ValidPageSize(n) {
			t.Errorf("ValidPageSize(%d) = false", n)
		}
	}
	for _, n := range []uint32{0, 1, 256, 511, 513, 1000, 4095, 131072, 1 << 31} {
		if ValidPageSize(n) {
			t.Errorf("ValidPageSize(%d) = true", n)
		}
	}
}

func TestEmpty(t *testing.T) {
	if got, want := Empty(4096), (State{PageSize: 4096}); got != want {
		t.Fatalf("Empty(4096) = %v, want %v", got, want)
	}
}

// stateOf is the state of a database of the pages given, page i+1 being
// pages[i].
func stateOf(pageSize uint32, pages [][]byte) State {
	s := Empty(pageSize)
	for i, p := range pages {
		pgno := uint32(i + 1)
		if pgno != LockPage(pageSize) {
			s.Sum = s.Sum.Add(PageHash(pgno, p))
		}
	}
	s.Pages = uint32(len(pages))
	return s
}

// A state changes when two pages change places: the reason the replica
// left LTX, whose checksum is the XOR of the CRC64 of each page (with its
// number), which a swap leaves as it is.
func TestSwappedPagesChangeState(t *testing.T) {
	a := bytes.Repeat([]byte{1}, 512)
	b := bytes.Repeat([]byte{2}, 512)
	if stateOf(512, [][]byte{a, b}) == stateOf(512, [][]byte{b, a}) {
		t.Fatal("two pages that changed places leave the state as it was")
	}
}

// Changing a page is subtracting its old hash and adding the new one.
func TestStateChangeOfAPage(t *testing.T) {
	a := bytes.Repeat([]byte{1}, 512)
	b := bytes.Repeat([]byte{2}, 512)
	c := bytes.Repeat([]byte{3}, 512)
	s := stateOf(512, [][]byte{a, b})
	s.Sum = s.Sum.Sub(PageHash(2, b)).Add(PageHash(2, c))
	if want := stateOf(512, [][]byte{a, c}); s != want {
		t.Fatalf("state %v, want %v", s, want)
	}
}

func BenchmarkPageHash4K(b *testing.B) {
	data := bytes.Repeat([]byte("0123456789abcdef"), 4096/16)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		PageHash(1, data)
	}
}

func TestHasher(t *testing.T) {
	h := NewHasher()
	for i, data := range [][]byte{make([]byte, 512), []byte("page"), make([]byte, 4096)} {
		data[0] = byte(i)
		if got, want := h.Page(uint32(i+1), data), PageHash(uint32(i+1), data); got != want {
			t.Errorf("page %d: %v, want %v", i+1, got, want)
		}
	}
}
