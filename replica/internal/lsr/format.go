// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package lsr

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

// An .lsr file, all numbers big endian:
//
//	header, 128 bytes:
//	  0  magic "LSQLREP1"
//	  8  flags: bit 0 says the file is full, the others are 0
//	 12  replica id, 16 bytes
//	 28  min TXID, 8 bytes, 1 <= min <= max
//	 36  max TXID, 8 bytes
//	 44  state before: sum (16), page count (4), page size (4)
//	 68  page count after (4), page size after (4)
//	 76  time, milliseconds, signed (8)
//	 84  WAL salt (8), frame from (4), frame to (4)
//	100  reserved, 24 bytes of 0
//	124  CRC32C of bytes 0 to 123
//	page records, page numbers ascending, none past the page count after,
//	not the lock page, and every page past the page count before (past 0
//	in a full file) up to the page count after but the lock page:
//	  page number (4), stored length (4), the bytes
//	trailer, 56 bytes:
//	  0 in place of a page number (4), record count (4), sum after (16),
//	  SHA-256 of every byte before it (32)
//
// The top bit of the stored length says the page is stored as it is, and
// the length is then the page size. Without it the bytes are an LZ4 block
// that holds the page.

// MaxPages is the largest page count of a database of SQLite
// (SQLITE_MAX_PAGE_COUNT).
const MaxPages = 0xfffffffe

// Sizes of the parts of a file.
const (
	HeaderSize  = 128
	TrailerSize = 56
	recordSize  = 8
)

const (
	magic        = "LSQLREP1"
	flagFull     = 1
	uncompressed = 1 << 31
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt is the error of a file that breaks a rule of the format.
var ErrCorrupt = errors.New("lsr: corrupt file")

// corrupt is an error that wraps ErrCorrupt.
func corrupt(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrCorrupt, fmt.Sprintf(format, args...))
}

// Header is the header of a file.
type Header struct {
	// Full says the file holds every page of the database after it, and
	// replaces the whole database. A snapshot is a full file of MinTXID 1.
	Full    bool
	Replica [16]byte
	MinTXID uint64
	MaxTXID uint64
	// Pre is the state the file applies to. A snapshot applies to the empty
	// database of its own page size.
	Pre State
	// Pages and PageSize are those of the database after the file. The page
	// size changes only in a full file.
	Pages    uint32
	PageSize uint32
	// Time is the wall time of the last commit, in milliseconds.
	Time int64
	// WALSalt, FrameFrom and FrameTo say which frames of which WAL the file
	// holds, frames FrameFrom+1 to FrameTo: for staging to go on after a
	// restart. They are 0 in a merged file.
	WALSalt   [8]byte
	FrameFrom uint32
	FrameTo   uint32
}

// Post is the state after the file, whose sum is sum.
func (h Header) Post(sum Hash) State { return State{Sum: sum, Pages: h.Pages, PageSize: h.PageSize} }

// check reports the first rule of the format h breaks.
func (h Header) check() error {
	if h.MinTXID < 1 || h.MinTXID > h.MaxTXID {
		return corrupt("TXIDs %d to %d", h.MinTXID, h.MaxTXID)
	}
	if !ValidPageSize(h.PageSize) {
		return corrupt("page size %d", h.PageSize)
	}
	if h.Pages > MaxPages || h.Pre.Pages > MaxPages {
		return corrupt("page count %d before and %d after, past %d", h.Pre.Pages, h.Pages, MaxPages)
	}
	if !ValidPageSize(h.Pre.PageSize) {
		return corrupt("page size %d before", h.Pre.PageSize)
	}
	if !h.Full && h.Pre.PageSize != h.PageSize {
		return corrupt("page size %d before and %d after in a file that is not full", h.Pre.PageSize, h.PageSize)
	}
	if !h.Full && h.MinTXID == 1 {
		return corrupt("file from TXID 1 not full: TXID 1 is the snapshot a replica begins with")
	}
	if h.Full && h.MinTXID == 1 && h.Pre != Empty(h.PageSize) {
		return corrupt("snapshot applies to %v, not the empty database", h.Pre)
	}
	if !h.Pre.valid() {
		return corrupt("state before %v: an empty database sums to 0", h.Pre)
	}
	if h.FrameFrom > h.FrameTo {
		return corrupt("WAL frames %d to %d", h.FrameFrom, h.FrameTo)
	}
	return nil
}

// marshal is h as the first HeaderSize bytes of a file.
func (h Header) marshal() []byte {
	b := make([]byte, HeaderSize)
	be := binary.BigEndian
	copy(b[0:], magic)
	if h.Full {
		be.PutUint32(b[8:], flagFull)
	}
	copy(b[12:], h.Replica[:])
	be.PutUint64(b[28:], h.MinTXID)
	be.PutUint64(b[36:], h.MaxTXID)
	h.Pre.Sum.put(b[44:])
	be.PutUint32(b[60:], h.Pre.Pages)
	be.PutUint32(b[64:], h.Pre.PageSize)
	be.PutUint32(b[68:], h.Pages)
	be.PutUint32(b[72:], h.PageSize)
	be.PutUint64(b[76:], uint64(h.Time))
	copy(b[84:], h.WALSalt[:])
	be.PutUint32(b[92:], h.FrameFrom)
	be.PutUint32(b[96:], h.FrameTo)
	be.PutUint32(b[124:], crc32.Checksum(b[:124], castagnoli))
	return b
}

// parseHeader reads and checks the first HeaderSize bytes of a file.
func parseHeader(b []byte) (Header, error) {
	var h Header
	be := binary.BigEndian
	if string(b[0:8]) != magic {
		return h, corrupt("magic %q", b[0:8])
	}
	if got, want := be.Uint32(b[124:]), crc32.Checksum(b[:124], castagnoli); got != want {
		return h, corrupt("header CRC %08x, the header has %08x", got, want)
	}
	flags := be.Uint32(b[8:])
	if flags&^flagFull != 0 {
		return h, corrupt("flags %08x", flags)
	}
	for _, c := range b[100:124] {
		if c != 0 {
			return h, corrupt("reserved bytes %x", b[100:124])
		}
	}
	h.Full = flags&flagFull != 0
	copy(h.Replica[:], b[12:])
	h.MinTXID = be.Uint64(b[28:])
	h.MaxTXID = be.Uint64(b[36:])
	h.Pre = State{Sum: hashAt(b[44:]), Pages: be.Uint32(b[60:]), PageSize: be.Uint32(b[64:])}
	h.Pages = be.Uint32(b[68:])
	h.PageSize = be.Uint32(b[72:])
	h.Time = int64(be.Uint64(b[76:]))
	copy(h.WALSalt[:], b[84:])
	h.FrameFrom = be.Uint32(b[92:])
	h.FrameTo = be.Uint32(b[96:])
	return h, h.check()
}

// Summary is what is known of a file once it was read or written whole.
type Summary struct {
	Records uint32   // the page records
	Post    State    // the state after the file
	SHA256  [32]byte // of the whole file, the trailer included
	Size    int64    // of the whole file
}

// pageRules checks the page numbers of a file as they come: ascending, not
// the lock page, within the page count after, and each page past the base
// up to the page count after but the lock page. The base is 0 in a full
// file, which so holds every page, and the page count before in a file
// that is not full: a file that grows the database holds every page it
// adds. SQLite writes each page it adds (allocateBtreePage, and in WAL mode
// pagerWalFrames writes every dirty page up to the new count), so a page
// past the old end is never left to what an older file had there, and
// applying files one after the other never meets a page past the old end
// that no file wrote.
type pageRules struct {
	h    Header
	lock uint32
	last uint32 // the last page number, 0 before the first
	n    uint32 // the pages so far
	base uint32
	need uint64 // the next page past the base the file must hold
}

func newPageRules(h Header) pageRules {
	r := pageRules{h: h, lock: LockPage(h.PageSize)}
	if !h.Full {
		r.base = h.Pre.Pages
	}
	r.need = r.after(r.base)
	return r
}

// next checks page pgno, the next page of the file.
func (r *pageRules) next(pgno uint32) error {
	switch {
	case pgno == 0:
		return corrupt("page 0")
	case pgno <= r.last:
		return corrupt("page %d after page %d: pages out of order", pgno, r.last)
	case pgno == r.lock:
		return corrupt("the lock page %d", pgno)
	case pgno > r.h.Pages:
		return corrupt("page %d past the page count %d", pgno, r.h.Pages)
	case pgno > r.base && uint64(pgno) != r.need:
		return r.missing()
	}
	if pgno > r.base {
		r.need = r.after(pgno)
	}
	r.last = pgno
	r.n++
	return nil
}

// after is the page that follows pgno, past the lock page, in 64 bits so
// that the page after the last possible one does not wrap to 0.
func (r *pageRules) after(pgno uint32) uint64 {
	if pgno+1 == r.lock {
		return uint64(pgno) + 2
	}
	return uint64(pgno) + 1
}

// end checks that no page the file adds is missing at its end.
func (r *pageRules) end() error {
	if r.need <= uint64(r.h.Pages) {
		return r.missing()
	}
	return nil
}

func (r *pageRules) missing() error {
	if r.h.Full {
		return corrupt("full file without page %d", r.need)
	}
	return corrupt("file without page %d, which it adds to the database", r.need)
}
