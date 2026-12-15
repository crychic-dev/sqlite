// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package lsr

import (
	"encoding/binary"
	"hash/crc32"
)

// A fence object, FenceSize bytes, all numbers big endian:
//
//	  0  magic "LSQLFNC1"
//	  8  replica id, 16 bytes
//	 24  epoch, 8 bytes
//	 32  the point it follows: TXID (8), sum (16), page count (4),
//	     page size (4)
//	 64  lineage id, 16 bytes
//	 80  process id, 16 bytes
//	 96  nonce, 16 random bytes
//	112  reserved, 24 bytes of 0
//	136  CRC32C of bytes 0 to 135

// FenceSize is the size of a fence object.
const FenceSize = 140

const fenceMagic = "LSQLFNC1"

// Fence is a fence object: the writer of an epoch of the replica begins
// in the log after the TXID and state it follows.
type Fence struct {
	Replica [16]byte
	Epoch   uint64
	// TXID and State are the point the fence follows.
	TXID  uint64
	State State
	// Lineage and Process say which disk and process wrote it, and Nonce
	// makes any two fences differ in their bytes.
	Lineage [16]byte
	Process [16]byte
	Nonce   [16]byte
}

// check reports the first rule of the format f breaks.
func (f Fence) check() error {
	switch {
	case f.Epoch == 0:
		return corrupt("fence of epoch 0")
	case f.TXID == 0:
		return corrupt("fence after TXID 0")
	case !ValidPageSize(f.State.PageSize):
		return corrupt("fence after page size %d", f.State.PageSize)
	case f.State.Pages > MaxPages:
		return corrupt("fence after page count %d, past %d", f.State.Pages, MaxPages)
	case !f.State.valid():
		return corrupt("fence after state %v: an empty database sums to 0", f.State)
	}
	return nil
}

// EncodeFence is the bytes of the fence object f. A fence that breaks a
// rule of the format is an error.
func EncodeFence(f Fence) ([]byte, error) {
	if err := f.check(); err != nil {
		return nil, err
	}
	b := make([]byte, FenceSize)
	be := binary.BigEndian
	copy(b[0:], fenceMagic)
	copy(b[8:], f.Replica[:])
	be.PutUint64(b[24:], f.Epoch)
	be.PutUint64(b[32:], f.TXID)
	f.State.Sum.put(b[40:])
	be.PutUint32(b[56:], f.State.Pages)
	be.PutUint32(b[60:], f.State.PageSize)
	copy(b[64:], f.Lineage[:])
	copy(b[80:], f.Process[:])
	copy(b[96:], f.Nonce[:])
	be.PutUint32(b[136:], crc32.Checksum(b[:136], castagnoli))
	return b, nil
}

// DecodeFence reads and checks a fence object. Bytes that are not one are
// an error that wraps ErrCorrupt.
func DecodeFence(b []byte) (Fence, error) {
	var f Fence
	if len(b) != FenceSize {
		return f, corrupt("fence of %d bytes, not %d", len(b), FenceSize)
	}
	be := binary.BigEndian
	if string(b[0:8]) != fenceMagic {
		return f, corrupt("fence magic %q", b[0:8])
	}
	if got, want := be.Uint32(b[136:]), crc32.Checksum(b[:136], castagnoli); got != want {
		return f, corrupt("fence CRC %08x, the fence has %08x", got, want)
	}
	for _, c := range b[112:136] {
		if c != 0 {
			return f, corrupt("fence reserved bytes %x", b[112:136])
		}
	}
	copy(f.Replica[:], b[8:])
	f.Epoch = be.Uint64(b[24:])
	f.TXID = be.Uint64(b[32:])
	f.State = State{Sum: hashAt(b[40:]), Pages: be.Uint32(b[56:]), PageSize: be.Uint32(b[60:])}
	copy(f.Lineage[:], b[64:])
	copy(f.Process[:], b[80:])
	copy(f.Nonce[:], b[96:])
	return f, f.check()
}
