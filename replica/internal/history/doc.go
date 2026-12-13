// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package history holds what the replica says its history is, apart from
// the data: the keys of the objects in the bucket, the head object (the one
// object that is written over, by compare and swap), the manifest of merged
// files and snapshots, the planner that finds which files restore a TXID,
// and the checks a new version of the head must pass against the version
// before it.
//
// Everything here is pure: no store, no file, no clock. Times are given in.
//
// A version of the history is a head and the manifest it names (Meta). It
// names these objects: the manifest, the files of the manifest, and
// the level 0 files of each run {epoch, lo, hi}, one per TXID from lo to hi.
// A TXID has a known state when the metadata says it: the end, the pre and
// post of a run, a mark, the pre and post of a file of the manifest.
package history

import (
	"encoding/hex"
	"fmt"
)

// ID is a random 128 bit number: of a replica, a lineage, a process, an
// attempt or a probe. Its text is 32 lower case hex digits.
type ID [16]byte

func (id ID) String() string { return hex.EncodeToString(id[:]) }

// MarshalText is the text of id.
func (id ID) MarshalText() ([]byte, error) { return []byte(id.String()), nil }

// UnmarshalText reads exactly 32 lower case hex digits.
func (id *ID) UnmarshalText(b []byte) error { return lowerHex(id[:], b) }

// Digest is a SHA-256. Its text is 64 lower case hex digits.
type Digest [32]byte

func (d Digest) String() string { return hex.EncodeToString(d[:]) }

// MarshalText is the text of d.
func (d Digest) MarshalText() ([]byte, error) { return []byte(d.String()), nil }

// UnmarshalText reads exactly 64 lower case hex digits.
func (d *Digest) UnmarshalText(b []byte) error { return lowerHex(d[:], b) }

// lowerHex reads b, exactly 2*len(dst) lower case hex digits, into dst.
// Upper case is refused so that a value has one text only.
func lowerHex(dst, b []byte) error {
	if len(b) != 2*len(dst) {
		return fmt.Errorf("history: %d hex digits, want %d", len(b), 2*len(dst))
	}
	for _, c := range b {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return fmt.Errorf("history: %q is not a lower case hex digit", c)
		}
	}
	_, err := hex.Decode(dst, b)
	return err
}
