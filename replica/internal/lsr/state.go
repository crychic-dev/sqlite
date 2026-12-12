// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package lsr reads, writes and merges the data files of the replica (.lsr),
// and computes the state of a database they are checked against.
//
// The state of a database is (sum, page count, page size), where the sum is
// the sum modulo 2^128 of the hash of every page but the lock page, and the
// hash of a page is the first 16 bytes of the SHA-256 of its number (4
// bytes, big endian) and its bytes, read as a big endian integer. Two states
// are the same state when all three are equal. Unlike a XOR of checksums, a
// sum of hashes that include the page number changes when two pages change
// places. The state is there to find accidents and bugs: it does not stand
// against someone who builds pages on purpose, and nothing is deleted or
// written over on its word alone.
package lsr

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"math/bits"
)

// Hash is an unsigned 128 bit integer: the hash of a page or a sum of them.
type Hash struct{ Hi, Lo uint64 }

// Add is h + x modulo 2^128.
func (h Hash) Add(x Hash) Hash {
	lo, carry := bits.Add64(h.Lo, x.Lo, 0)
	hi, _ := bits.Add64(h.Hi, x.Hi, carry)
	return Hash{Hi: hi, Lo: lo}
}

// Sub is h - x modulo 2^128.
func (h Hash) Sub(x Hash) Hash {
	lo, borrow := bits.Sub64(h.Lo, x.Lo, 0)
	hi, _ := bits.Sub64(h.Hi, x.Hi, borrow)
	return Hash{Hi: hi, Lo: lo}
}

func (h Hash) String() string { return fmt.Sprintf("%016x%016x", h.Hi, h.Lo) }

// put writes h into b[:16], big endian.
func (h Hash) put(b []byte) {
	binary.BigEndian.PutUint64(b[0:], h.Hi)
	binary.BigEndian.PutUint64(b[8:], h.Lo)
}

// hashAt reads a Hash from b[:16], big endian.
func hashAt(b []byte) Hash {
	return Hash{Hi: binary.BigEndian.Uint64(b[0:]), Lo: binary.BigEndian.Uint64(b[8:])}
}

// PageHash is the hash of page pgno holding data.
func PageHash(pgno uint32, data []byte) Hash {
	var num [4]byte
	binary.BigEndian.PutUint32(num[:], pgno)
	h := sha256.New()
	h.Write(num[:])
	h.Write(data)
	var d [sha256.Size]byte
	return hashAt(h.Sum(d[:0]))
}

// LockPage is the page that holds the locks of a database of pages of
// pageSize bytes: the page at byte 2^30. SQLite never writes it, it counts
// in no state and is in no file.
func LockPage(pageSize uint32) uint32 { return (1<<30)/pageSize + 1 }

// ValidPageSize says whether n is a page size of SQLite: a power of 2 from
// 512 to 65536.
func ValidPageSize(n uint32) bool { return n >= 512 && n <= 65536 && n&(n-1) == 0 }

// State is the state of a database.
type State struct {
	Sum      Hash
	Pages    uint32 // the page count, the lock page included
	PageSize uint32
}

// Empty is the state of a database with no page.
func Empty(pageSize uint32) State { return State{PageSize: pageSize} }

// valid says the sum of s can be the sum of its pages: a database of no
// page sums to 0.
func (s State) valid() bool { return s.Pages > 0 || s.Sum == (Hash{}) }

func (s State) String() string {
	return fmt.Sprintf("%v/%d/%d", s.Sum, s.Pages, s.PageSize)
}

// Hasher computes PageHash with no allocation for each page. It is not
// safe for concurrent use.
type Hasher struct {
	h   hash.Hash
	num [4]byte
	out [sha256.Size]byte
}

// NewHasher is a Hasher.
func NewHasher() *Hasher { return &Hasher{h: sha256.New()} }

// Page is PageHash(pgno, data).
func (s *Hasher) Page(pgno uint32, data []byte) Hash {
	s.h.Reset()
	binary.BigEndian.PutUint32(s.num[:], pgno)
	s.h.Write(s.num[:])
	s.h.Write(data)
	return hashAt(s.h.Sum(s.out[:0]))
}
