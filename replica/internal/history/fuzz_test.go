// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"bytes"
	"crypto/sha256"
	"testing"
)

// FuzzDecodeHead feeds DecodeHead any bytes: it never panics, and a head it
// takes is valid and encodes again into the same bytes.
func FuzzDecodeHead(f *testing.F) {
	seq := example()
	seq.Head.End.Seq, seq.Head.Floor = 7, 3
	delta := example()
	delta.Head.Recent = []File{file(1, L2, 2, 160, 5), file(1, L1, 121, 160, 4)}
	delta.Head.Gone = []Key{delta.Manifest.Files[1].Key()}
	for _, m := range []Meta{example(), epochs(), seq, delta} {
		b, err := EncodeHead(m.Head)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Add([]byte(`{}`))
	f.Add([]byte(`{"format":1}`))
	f.Fuzz(func(t *testing.T, b []byte) {
		check := func(b []byte) {
			h, err := DecodeHead(b)
			if err != nil {
				return
			}
			if err := h.Validate(); err != nil {
				t.Fatalf("took an invalid head: %v", err)
			}
			again, err := EncodeHead(h)
			if err != nil || !bytes.Equal(again, b) {
				t.Fatalf("took\n%s\nwhich encodes as\n%s (%v)", b, again, err)
			}
		}
		check(b)
		// The same bytes with the right sum, so that the rules behind it
		// are reached.
		check(resum(b))
	})
}

// FuzzDecodeManifest is FuzzDecodeHead for the manifest.
func FuzzDecodeManifest(f *testing.F) {
	for _, m := range []Meta{example(), epochs()} {
		b, _, err := EncodeManifest(m.Manifest)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Add([]byte(`{"format":1,"replica":"0123456789abcdeffedcba9876543210","files":[]}`))
	f.Fuzz(func(t *testing.T, b []byte) {
		m, err := DecodeManifest(b, sha256.Sum256(b))
		if err != nil {
			return
		}
		if err := m.Validate(); err != nil {
			t.Fatalf("took an invalid manifest: %v", err)
		}
		again, sum, err := EncodeManifest(m)
		if err != nil || !bytes.Equal(again, b) || sum != sha256.Sum256(b) {
			t.Fatalf("took\n%s\nwhich encodes as\n%s (%v)", b, again, err)
		}
	})
}
