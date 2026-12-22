// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package words

import (
	"errors"
	"fmt"
)

// A Dict is a dictionary in its packed form: read only bytes that are
// searched as they lie, such as a string embedded in the program. Opening one
// reads its header and nothing else. A Dict never changes, and any number of
// goroutines may use it.
//
// # The packed form
//
// All numbers are little endian.
//
//	offset size
//	0      8    "WORDS\x00\x00\x01", the last byte is the version of the form
//	8      4    edges: the number of entries of the table of edges
//	12     4    words: the number of words
//	16     2    blocks: the number of entries of the block table
//	18     2    pages: the number of pages, page 0 being all zero
//	20     2    ranges: the number of ranges of the script
//	22     2    cost: what a character no word covers costs, in 1/8 of a bit
//	24     1    width of an edge: 5 bytes, or 6 with weights
//	25     1    the longest word, in characters
//	26     6    zero
//	32     8    the first 8 bytes of the SHA-256 of all that follows and of
//	            bytes 0 to 31
//	40          ranges, 8 bytes each: the first and the last character of a
//	            range of the script the dictionary covers
//	            blocks, 2 bytes each: the page of the characters r with
//	            r>>8 equal to the index
//	            pages, 512 bytes each: the code of the character at r&0xff,
//	            2 bytes, 0 for one that is in no word
//	            edges, 5 or 6 bytes each
//
// The words are a minimal automaton: a tree of characters in which equal
// branches, the common ends of words, are kept once. A state is the place of
// its first edge. An edge is:
//
//	0  2  the code of its character
//	2  3  bits 0 to 21: the state it leads to, or 0 when no word goes on from
//	      here. Bit 22: a word ends here. Bit 23: the last edge of its state
//	5  1  with weights: the weight of that word, 8*log2(its count), rounded
//
// The start state is 0, and its edge for code c is at place c, with code 0
// when there is none. The edges of any other state are sorted by their codes.
// A state with more than 8 has an entry before them with code 0 and their
// number in the 3 bytes, for a binary search. So all the words that start at a
// character are found in one walk, with one state looked through for each
// character.
//
// The form holds up to 65,534 different characters of all of Unicode, 4
// million edges and words of up to 128 characters. Pack refuses what does not
// fit. A character is a code point, with no meaning to the form: combining
// marks, Latin letters and digits are characters like any other. The script
// is what tells the cutter where words may start and end.
type Dict struct {
	ranges []Range
	blocks string
	pages  string
	edges  string
	n      uint32 // entries in edges
	width  uint32
	words  int
	cost   int32
	print  uint64
}

// A Range is a range of characters, Lo and Hi being in it.
type Range struct{ Lo, Hi rune }

const (
	magic      = "WORDS\x00\x00\x01"
	headerSize = 40
	pageSize   = 512

	targetMask = 1<<22 - 1
	wordEnds   = 1 << 22
	lastEdge   = 1 << 23

	// scanned is the most edges of a state without an entry with their
	// number, which are looked through one by one.
	scanned = 8

	// maxWord is the longest word in characters.
	maxWord = 128
)

var errForm = errors.New("words: not a packed dictionary, or one cut short")

func u16(s string, i int) uint32 {
	return uint32(s[i]) | uint32(s[i+1])<<8
}

func u32(s string, i int) uint32 {
	return u16(s, i) | u16(s, i+2)<<16
}

// Open gives the dictionary in data, which Pack made. It checks the header
// and the length, not every byte. Data damaged elsewhere gives wrong words,
// never a panic.
func Open(data string) (*Dict, error) {
	if len(data) < headerSize || data[:len(magic)] != magic {
		return nil, errForm
	}
	d := &Dict{
		n:     u32(data, 8),
		words: int(u32(data, 12)),
		cost:  int32(u16(data, 22)),
		width: uint32(data[24]),
		print: uint64(u32(data, 32)) | uint64(u32(data, 36))<<32,
	}
	if d.width != 5 && d.width != 6 {
		return nil, errForm
	}
	blocks, pages, ranges := int(u16(data, 16)), int(u16(data, 18)), int(u16(data, 20))
	at := headerSize
	next := func(size int64) string {
		if int64(len(data)-at) < size {
			return ""
		}
		s := data[at : at+int(size)]
		at += int(size)
		return s
	}
	rs := next(int64(ranges) * 8)
	d.blocks = next(int64(blocks) * 2)
	d.pages = next(int64(pages) * pageSize)
	d.edges = next(int64(d.n) * int64(d.width))
	if want := headerSize + int64(ranges)*8 + int64(blocks)*2 + int64(pages)*pageSize + int64(d.n)*int64(d.width); int64(len(data)) != want {
		return nil, fmt.Errorf("%w: %d bytes, want %d", errForm, len(data), want)
	}
	for i := 0; i < len(rs); i += 8 {
		d.ranges = append(d.ranges, Range{rune(u32(rs, i)), rune(u32(rs, i+4))})
	}
	return d, nil
}

// Len is the number of words.
func (d *Dict) Len() int { return d.words }

// Script is the ranges of characters the dictionary covers.
func (d *Dict) Script() []Range { return append([]Range(nil), d.ranges...) }

// weighted tells whether the words have weights.
func (d *Dict) weighted() bool { return d.width == 6 }

// code gives the code of a folded character, 0 when no word has it.
func (d *Dict) code(r rune) uint16 {
	b := int(uint32(r)>>8) * 2
	if b+1 >= len(d.blocks) {
		return 0
	}
	i := int(u16(d.blocks, b))*pageSize + int(r&0xff)*2
	if i+1 >= len(d.pages) {
		return 0
	}
	return uint16(u16(d.pages, i))
}

// step follows the edge of a code out of a state. It gives the 3 bytes of the
// edge (the next state and the flags) and the weight, and false when there is
// no such edge.
func (d *Dict) step(state uint32, code uint16) (edge uint32, weight uint8, ok bool) {
	i := state
	if state == 0 {
		i = uint32(code)
	}
	c, e, ok := d.edge(i)
	if !ok || code == 0 {
		return 0, 0, false
	}
	switch {
	case c == code:
	case state == 0:
		return 0, 0, false
	case c == 0:
		lo, hi := i+1, i+1+e
		for {
			if lo >= hi {
				return 0, 0, false
			}
			i = (lo + hi) / 2
			if c, e, ok = d.edge(i); !ok {
				return 0, 0, false
			}
			if c == code {
				break
			}
			if c < code {
				lo = i + 1
			} else {
				hi = i
			}
		}
	default:
		for c != code {
			if c > code || e&lastEdge != 0 {
				return 0, 0, false
			}
			i++
			if c, e, ok = d.edge(i); !ok {
				return 0, 0, false
			}
		}
	}
	if d.width == 6 {
		weight = d.edges[i*6+5]
	}
	return e, weight, true
}

// edge reads the code and the 3 bytes of the edge at place i.
func (d *Dict) edge(i uint32) (code uint16, e uint32, ok bool) {
	at := int(i) * int(d.width)
	if i >= d.n || at+5 > len(d.edges) {
		return 0, 0, false
	}
	s := d.edges[at : at+5]
	return uint16(s[0]) | uint16(s[1])<<8, uint32(s[2]) | uint32(s[3])<<8 | uint32(s[4])<<16, true
}
