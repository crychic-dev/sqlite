// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package lsr

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"testing"
)

// FuzzDecode feeds the decoder any bytes: it never panics, and a file it
// takes encodes again into a file that decodes to the same header, pages
// and state.
func FuzzDecode(f *testing.F) {
	full := fullDB(512, 3)
	b, _ := encode(f, snapshotHeader(512, 3), full, sumOf(512, full))
	f.Add(b)
	mid := Header{Full: true, Replica: testReplica, MinTXID: 4, MaxTXID: 9, Pre: State{Sum: Hash{Lo: 3}, Pages: 7, PageSize: 4096}, Pages: 3, PageSize: 512}
	b, _ = encode(f, mid, full, sumOf(512, full))
	f.Add(b)
	partial := Header{Replica: testReplica, MinTXID: 5, MaxTXID: 6, Pre: State{Pages: 4, PageSize: 512}, Pages: 6, PageSize: 512, FrameFrom: 1, FrameTo: 3}
	b, _ = encode(f, partial, []tpage{{2, compressible(512, 2)}, {5, compressible(512, 5)}, {6, random(512, 6)}}, Hash{Lo: 5})
	f.Add(b)
	f.Add(b[:HeaderSize])
	f.Add([]byte(magic))

	f.Fuzz(func(t *testing.T, data []byte) {
		checkDecode(t, data)
		// The same bytes with a right CRC and SHA-256, so that the rules
		// behind them are reached.
		checkDecode(t, reseal(data))
	})
}

// reseal sets the header CRC and the SHA-256 at the end of data, when it is
// long enough to have them.
func reseal(data []byte) []byte {
	b := bytes.Clone(data)
	if len(b) >= HeaderSize {
		recrc(b)
	}
	if len(b) >= HeaderSize+TrailerSize {
		d := sha256.Sum256(b[:len(b)-32])
		copy(b[len(b)-32:], d[:])
	}
	return b
}

// checkDecode decodes data: no panic, and a file taken encodes again into a
// file of the same header, pages and state.
func checkDecode(t *testing.T, data []byte) {
	h, pages, s, err := decode(data)
	if hh, herr := ReadHeader(bytes.NewReader(data)); herr == nil && err == nil && hh != h {
		t.Fatalf("ReadHeader %+v, the decoder %+v", hh, h)
	}
	if err != nil {
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("error %v from bytes in memory is not ErrCorrupt", err)
		}
		return
	}
	var buf bytes.Buffer
	enc, err := NewEncoder(&buf, h)
	if err != nil {
		t.Fatalf("a header the decoder took: %v", err)
	}
	for _, p := range pages {
		if err := enc.WritePage(p.pgno, p.data); err != nil {
			t.Fatalf("a page the decoder took: %v", err)
		}
	}
	s2, err := enc.Finish(s.Post.Sum)
	if err != nil {
		t.Fatalf("a file the decoder took: %v", err)
	}
	h3, pages3, s3, err := decode(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if h3 != h || s3 != s2 || s3.Post != s.Post || s3.Records != s.Records || len(pages3) != len(pages) {
		t.Fatalf("encoded again: %+v %+v, was %+v %+v", h3, s3, h, s)
	}
	for i := range pages {
		if pages3[i].pgno != pages[i].pgno || !bytes.Equal(pages3[i].data, pages[i].data) {
			t.Fatalf("page %d changed", pages[i].pgno)
		}
	}
	if _, _, err := Verify(bytes.NewReader(data)); err != nil {
		t.Fatalf("Verify: %v", err)
	}
}
