// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package lsr

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"testing"
)

func testFence() Fence {
	return Fence{
		Replica: testReplica,
		Epoch:   0x0102030405060708,
		TXID:    0x1112131415161718,
		State:   State{Sum: Hash{Hi: 0x2122232425262728, Lo: 0x292a2b2c2d2e2f30}, Pages: 0x31323334, PageSize: 4096},
		Lineage: [16]byte{0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, 0x49, 0x4a, 0x4b, 0x4c, 0x4d, 0x4e, 0x4f, 0x50},
		Process: [16]byte{0x51, 0x52, 0x53, 0x54, 0x55, 0x56, 0x57, 0x58, 0x59, 0x5a, 0x5b, 0x5c, 0x5d, 0x5e, 0x5f, 0x60},
		Nonce:   [16]byte{0x61, 0x62, 0x63, 0x64, 0x65, 0x66, 0x67, 0x68, 0x69, 0x6a, 0x6b, 0x6c, 0x6d, 0x6e, 0x6f, 0x70},
	}
}

// resealFence sets the CRC of a fence object of FenceSize bytes.
func resealFence(b []byte) {
	binary.BigEndian.PutUint32(b[136:], crc32.Checksum(b[:136], crc32.MakeTable(crc32.Castagnoli)))
}

// A fence object is 140 bytes, each field where the format puts it, and
// decodes to the fence it was made of. Bytes that break a rule of the
// format are refused.
func TestFenceRoundTrip(t *testing.T) {
	f := testFence()
	b, err := EncodeFence(f)
	if err != nil {
		t.Fatal(err)
	}
	if len(b) != FenceSize || FenceSize != 140 {
		t.Fatalf("%d bytes, FenceSize %d, want 140", len(b), FenceSize)
	}
	be := binary.BigEndian
	for _, c := range []struct {
		name      string
		got, want []byte
	}{
		{"magic", b[0:8], []byte("LSQLFNC1")},
		{"replica", b[8:24], f.Replica[:]},
		{"epoch", b[24:32], be.AppendUint64(nil, f.Epoch)},
		{"txid", b[32:40], be.AppendUint64(nil, f.TXID)},
		{"sum", b[40:56], be.AppendUint64(be.AppendUint64(nil, f.State.Sum.Hi), f.State.Sum.Lo)},
		{"pages", b[56:60], be.AppendUint32(nil, f.State.Pages)},
		{"page size", b[60:64], be.AppendUint32(nil, f.State.PageSize)},
		{"lineage", b[64:80], f.Lineage[:]},
		{"process", b[80:96], f.Process[:]},
		{"nonce", b[96:112], f.Nonce[:]},
		{"reserved", b[112:136], make([]byte, 24)},
		{"crc", b[136:140], be.AppendUint32(nil, crc32.Checksum(b[:136], crc32.MakeTable(crc32.Castagnoli)))},
	} {
		if !bytes.Equal(c.got, c.want) {
			t.Errorf("%s: %x, want %x", c.name, c.got, c.want)
		}
	}
	got, err := DecodeFence(b)
	if err != nil || got != f {
		t.Fatalf("DecodeFence: %+v, %v, want %+v", got, err, f)
	}

	// A fence of nothing to follow, or of no epoch, is not made.
	for _, bad := range []func(*Fence){
		func(f *Fence) { f.Epoch = 0 },
		func(f *Fence) { f.TXID = 0 },
		func(f *Fence) { f.State.PageSize = 1000 },
		func(f *Fence) { f.State.Pages = 0 },
		func(f *Fence) { f.State.Pages = MaxPages + 1 },
	} {
		g := testFence()
		bad(&g)
		if _, err := EncodeFence(g); err == nil {
			t.Errorf("EncodeFence(%+v): no error", g)
		}
	}

	for _, tc := range []struct {
		name   string
		change func([]byte) []byte
		reseal bool
	}{
		{"short", func(b []byte) []byte { return b[:FenceSize-1] }, false},
		{"long", func(b []byte) []byte { return append(b, 0) }, false},
		{"magic", func(b []byte) []byte { b[7] = '2'; return b }, true},
		{"a data file", func(b []byte) []byte { copy(b, "LSQLREP1"); return b }, true},
		{"crc", func(b []byte) []byte { b[139] ^= 1; return b }, false},
		{"a byte under the crc", func(b []byte) []byte { b[100] ^= 1; return b }, false},
		{"reserved", func(b []byte) []byte { b[120] = 1; return b }, true},
		{"epoch 0", func(b []byte) []byte { clear(b[24:32]); return b }, true},
		{"txid 0", func(b []byte) []byte { clear(b[32:40]); return b }, true},
		{"page size", func(b []byte) []byte { be.PutUint32(b[60:], 1000); return b }, true},
		{"no page, a sum", func(b []byte) []byte { clear(b[56:60]); return b }, true},
		{"page count", func(b []byte) []byte { be.PutUint32(b[56:], MaxPages+1); return b }, true},
	} {
		c := tc.change(bytes.Clone(b))
		if tc.reseal && len(c) == FenceSize {
			resealFence(c)
		}
		if _, err := DecodeFence(c); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v, want ErrCorrupt", tc.name, err)
		}
	}

	// Two fences of one writer at one point differ in their nonce, and so
	// in their bytes.
	g := f
	g.Nonce[15] ^= 1
	b2, err := EncodeFence(g)
	if err != nil || bytes.Equal(b, b2) {
		t.Errorf("fences of two nonces: the same bytes (%v)", err)
	}
}

// FuzzDecodeFence feeds the decoder any bytes: it never panics, and the
// bytes of a fence it takes are those EncodeFence makes of it.
func FuzzDecodeFence(f *testing.F) {
	b, err := EncodeFence(testFence())
	if err != nil {
		f.Fatal(err)
	}
	f.Add(b)
	f.Add(b[:8])
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		for _, d := range [][]byte{data, resealed(data)} {
			fence, err := DecodeFence(d)
			if err != nil {
				if !errors.Is(err, ErrCorrupt) {
					t.Fatalf("an error that is not ErrCorrupt: %v", err)
				}
				continue
			}
			again, err := EncodeFence(fence)
			if err != nil || !bytes.Equal(again, d) {
				t.Fatalf("decoded %+v, encoded again %x (%v), was %x", fence, again, err, d)
			}
		}
	})
}

// resealed is data with the magic and the CRC of a fence, when it is as
// long as one, so that the rules behind them are reached.
func resealed(data []byte) []byte {
	b := bytes.Clone(data)
	if len(b) == FenceSize {
		copy(b, "LSQLFNC1")
		resealFence(b)
	}
	return b
}
