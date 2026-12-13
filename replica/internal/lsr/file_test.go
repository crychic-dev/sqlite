// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package lsr

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/pierrec/lz4/v4"
)

// tpage is a page of a test file.
type tpage struct {
	pgno uint32
	data []byte
}

var testReplica = [16]byte{0xa1, 0xa2, 0xa3, 0xa4, 0xa5, 0xa6, 0xa7, 0xa8, 0xa9, 0xaa, 0xab, 0xac, 0xad, 0xae, 0xaf, 0xb0}

// compressible is a page of size n that LZ4 makes smaller.
func compressible(n int, seed byte) []byte {
	return bytes.Repeat([]byte{seed, seed + 1, seed + 2, 0}, n/4)
}

// random is a page of size n that LZ4 cannot make smaller.
func random(n int, seed uint64) []byte {
	r := rand.New(rand.NewPCG(seed, 1))
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(r.Uint32())
	}
	return b
}

// sumOf is the sum of the hashes of pages, the lock page left out.
func sumOf(pageSize uint32, pages []tpage) Hash {
	var s Hash
	for _, p := range pages {
		if p.pgno != LockPage(pageSize) {
			s = s.Add(PageHash(p.pgno, p.data))
		}
	}
	return s
}

// fullDB is every page of a database of n pages of size pageSize, the lock
// page left out, every other page compressible.
func fullDB(pageSize, n uint32) []tpage {
	var pages []tpage
	for pgno := uint32(1); pgno <= n; pgno++ {
		if pgno == LockPage(pageSize) {
			continue
		}
		data := compressible(int(pageSize), byte(pgno))
		if pgno%2 == 0 {
			data = random(int(pageSize), uint64(pgno))
		}
		pages = append(pages, tpage{pgno, data})
	}
	return pages
}

func snapshotHeader(pageSize, n uint32) Header {
	return Header{
		Full: true, Replica: testReplica, MinTXID: 1, MaxTXID: 1,
		Pre: Empty(pageSize), Pages: n, PageSize: pageSize, Time: 1700000000123,
	}
}

func encode(t testing.TB, h Header, pages []tpage, sum Hash) ([]byte, Summary) {
	t.Helper()
	var buf bytes.Buffer
	enc, err := NewEncoder(&buf, h)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range pages {
		if err := enc.WritePage(p.pgno, p.data); err != nil {
			t.Fatal(err)
		}
	}
	s, err := enc.Finish(sum)
	if err != nil {
		t.Fatal(err)
	}
	return buf.Bytes(), s
}

// decode reads a whole file, its pages copied.
func decode(b []byte) (Header, []tpage, Summary, error) {
	d, err := NewDecoder(bytes.NewReader(b))
	if err != nil {
		return Header{}, nil, Summary{}, err
	}
	var pages []tpage
	for {
		p, err := d.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return d.Header(), pages, Summary{}, err
		}
		if p.Hash != PageHash(p.Pgno, p.Data) {
			return d.Header(), pages, Summary{}, errors.New("the hash of a page is not its hash")
		}
		pages = append(pages, tpage{p.Pgno, bytes.Clone(p.Data)})
	}
	s, err := d.Summary()
	return d.Header(), pages, s, err
}

// records counts the records of a file stored compressed and not.
func records(t *testing.T, b []byte) (compressed, plain int) {
	t.Helper()
	off := HeaderSize
	for {
		pgno := binary.BigEndian.Uint32(b[off:])
		if pgno == 0 {
			return compressed, plain
		}
		n := binary.BigEndian.Uint32(b[off+4:])
		if n&uncompressed != 0 {
			plain++
		} else {
			compressed++
		}
		off += 8 + int(n&^uncompressed)
	}
}

func checkRoundTrip(t *testing.T, h Header, pages []tpage, sum Hash) []byte {
	t.Helper()
	b, s := encode(t, h, pages, sum)
	gh, gp, gs, err := decode(b)
	if err != nil {
		t.Fatal(err)
	}
	if gh != h {
		t.Fatalf("header %+v, want %+v", gh, h)
	}
	if len(gp) != len(pages) {
		t.Fatalf("%d pages, want %d", len(gp), len(pages))
	}
	for i := range gp {
		if gp[i].pgno != pages[i].pgno || !bytes.Equal(gp[i].data, pages[i].data) {
			t.Fatalf("page %d is not the page written", gp[i].pgno)
		}
	}
	want := Summary{Records: uint32(len(pages)), Post: h.Post(sum), SHA256: sha256.Sum256(b), Size: int64(len(b))}
	if s != want || gs != want {
		t.Fatalf("summary %+v, decoded %+v, want %+v", s, gs, want)
	}
	return b
}

func TestRoundTripFull(t *testing.T) {
	for _, size := range []uint32{512, 4096, 65536} {
		pages := fullDB(size, 9)
		b := checkRoundTrip(t, snapshotHeader(size, 9), pages, sumOf(size, pages))
		c, p := records(t, b)
		if c == 0 || p == 0 {
			t.Fatalf("page size %d: %d records compressed, %d not, want both", size, c, p)
		}
	}
}

func TestRoundTripPartial(t *testing.T) {
	for _, size := range []uint32{512, 65536} {
		pre := State{Sum: Hash{Hi: 5, Lo: 6}, Pages: 49, PageSize: size}
		h := Header{
			Replica: testReplica, MinTXID: 7, MaxTXID: 9, Pre: pre, Pages: 50, PageSize: size,
			Time: -3, WALSalt: [8]byte{1, 2, 3, 4, 5, 6, 7, 8}, FrameFrom: 10, FrameTo: 22,
		}
		pages := []tpage{{2, compressible(int(size), 1)}, {3, random(int(size), 3)}, {50, compressible(int(size), 9)}}
		checkRoundTrip(t, h, pages, Hash{Hi: 77, Lo: 88})
	}
}

// A file that changes no page, as a commit that only grew a count.
func TestRoundTripNoPages(t *testing.T) {
	h := Header{Replica: testReplica, MinTXID: 3, MaxTXID: 3, Pre: State{Pages: 2, PageSize: 4096}, Pages: 2, PageSize: 4096}
	checkRoundTrip(t, h, nil, Hash{Lo: 1})
}

// A full file in the middle of the history may change the page size.
func TestRoundTripFullChangesPageSize(t *testing.T) {
	pages := fullDB(1024, 3)
	h := Header{Full: true, Replica: testReplica, MinTXID: 12, MaxTXID: 12, Pre: State{Sum: Hash{Lo: 9}, Pages: 5, PageSize: 4096}, Pages: 3, PageSize: 1024}
	checkRoundTrip(t, h, pages, sumOf(1024, pages))
}

// The lock page is in no file, and a full file across it has every page
// but it.
func TestLockPageSkipped(t *testing.T) {
	const size = 65536
	lock := LockPage(size)
	h := Header{Replica: testReplica, MinTXID: 2, MaxTXID: 2, Pre: State{Pages: lock + 1, PageSize: size}, Pages: lock + 1, PageSize: size}
	checkRoundTrip(t, h, []tpage{{lock - 1, compressible(size, 1)}, {lock + 1, compressible(size, 2)}}, Hash{})

	var buf bytes.Buffer
	enc, err := NewEncoder(&buf, h)
	if err != nil {
		t.Fatal(err)
	}
	if err := enc.WritePage(lock, compressible(size, 1)); err == nil {
		t.Fatal("the encoder wrote the lock page")
	}

	if testing.Short() {
		t.Skip("a full file of 1 GiB")
	}
	// A full file of lock+1 pages of 64 KiB, streamed from the encoder to
	// the decoder, never held whole.
	zero := make([]byte, size)
	n := lock + 1
	var sum Hash
	for pgno := uint32(1); pgno <= n; pgno++ {
		if pgno != lock {
			sum = sum.Add(PageHash(pgno, zero))
		}
	}
	fh := Header{Full: true, Replica: testReplica, MinTXID: 1, MaxTXID: 1, Pre: Empty(size), Pages: n, PageSize: size}
	pr, pw := io.Pipe()
	go func() {
		enc, err := NewEncoder(pw, fh)
		for pgno := uint32(1); err == nil && pgno <= n; pgno++ {
			if pgno != lock {
				err = enc.WritePage(pgno, zero)
			}
		}
		if err == nil {
			_, err = enc.Finish(sum)
		}
		pw.CloseWithError(err)
	}()
	d, err := NewDecoder(pr)
	if err != nil {
		t.Fatal(err)
	}
	var count uint32
	for {
		p, err := d.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if p.Pgno == lock {
			t.Fatal("the lock page is in the file")
		}
		count++
	}
	s, err := d.Summary()
	if err != nil {
		t.Fatal(err)
	}
	if count != n-1 || s.Records != n-1 || s.Post != fh.Post(sum) {
		t.Fatalf("%d pages, summary %+v", count, s)
	}
}

// The header is laid out as the design says, big endian.
func TestHeaderLayout(t *testing.T) {
	h := Header{
		Full: true, Replica: testReplica, MinTXID: 0x0102030405060708, MaxTXID: 0x1112131415161718,
		Pre:   State{Sum: Hash{Hi: 0x2122232425262728, Lo: 0x292a2b2c2d2e2f30}, Pages: 0x31323334, PageSize: 8192},
		Pages: 3, PageSize: 4096, Time: -2, WALSalt: [8]byte{9, 8, 7, 6, 5, 4, 3, 2}, FrameFrom: 0x41424344, FrameTo: 0x51525354,
	}
	b := h.marshal()
	be := binary.BigEndian
	checks := []struct {
		name      string
		got, want uint64
	}{
		{"flags", uint64(be.Uint32(b[8:])), 1},
		{"min", be.Uint64(b[28:]), h.MinTXID},
		{"max", be.Uint64(b[36:]), h.MaxTXID},
		{"pre sum hi", be.Uint64(b[44:]), h.Pre.Sum.Hi},
		{"pre sum lo", be.Uint64(b[52:]), h.Pre.Sum.Lo},
		{"pre pages", uint64(be.Uint32(b[60:])), uint64(h.Pre.Pages)},
		{"pre page size", uint64(be.Uint32(b[64:])), 8192},
		{"pages", uint64(be.Uint32(b[68:])), 3},
		{"page size", uint64(be.Uint32(b[72:])), 4096},
		{"time", be.Uint64(b[76:]), uint64(h.Time)},
		{"frame from", uint64(be.Uint32(b[92:])), uint64(h.FrameFrom)},
		{"frame to", uint64(be.Uint32(b[96:])), uint64(h.FrameTo)},
		{"crc", uint64(be.Uint32(b[124:])), uint64(crc32.Checksum(b[:124], crc32.MakeTable(crc32.Castagnoli)))},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s = %#x, want %#x", c.name, c.got, c.want)
		}
	}
	if string(b[0:8]) != "LSQLREP1" || !bytes.Equal(b[12:28], testReplica[:]) || !bytes.Equal(b[84:92], h.WALSalt[:]) || !bytes.Equal(b[100:124], make([]byte, 24)) {
		t.Errorf("header %x", b)
	}
	if len(b) != HeaderSize || HeaderSize != 128 || TrailerSize != 56 {
		t.Fatalf("header %d bytes, trailer %d", len(b), TrailerSize)
	}
}

// rec is a raw page record: pgno, the stored length word, the bytes.
type rec struct {
	pgno   uint32
	length uint32
	data   []byte
}

func plain(pgno uint32, data []byte) rec { return rec{pgno, uncompressed | uint32(len(data)), data} }

func packed(t *testing.T, pgno uint32, data []byte) rec {
	t.Helper()
	dst := make([]byte, lz4.CompressBlockBound(len(data)))
	var c lz4.Compressor
	n, err := c.CompressBlock(data, dst)
	if err != nil || n == 0 {
		t.Fatalf("compress: %d, %v", n, err)
	}
	return rec{pgno, uint32(n), dst[:n]}
}

// raw builds a file byte by byte, its CRC and SHA-256 right, so that a test
// can break one rule alone. count < 0 is the number of records.
func raw(hdr []byte, recs []rec, count int, sum Hash) []byte {
	b := bytes.Clone(hdr)
	for _, r := range recs {
		b = binary.BigEndian.AppendUint32(b, r.pgno)
		b = binary.BigEndian.AppendUint32(b, r.length)
		b = append(b, r.data...)
	}
	if count < 0 {
		count = len(recs)
	}
	b = binary.BigEndian.AppendUint32(b, 0)
	b = binary.BigEndian.AppendUint32(b, uint32(count))
	b = append(b, make([]byte, 16)...)
	sum.put(b[len(b)-16:])
	d := sha256.Sum256(b)
	return append(b, d[:]...)
}

// recrc sets the CRC of a header changed by hand.
func recrc(hdr []byte) []byte {
	binary.BigEndian.PutUint32(hdr[124:], crc32.Checksum(hdr[:124], crc32.MakeTable(crc32.Castagnoli)))
	return hdr
}

func TestDecodeRejects(t *testing.T) {
	const size = 512
	pg := func(seed byte) []byte { return compressible(size, seed) }
	partial := Header{Replica: testReplica, MinTXID: 5, MaxTXID: 6, Pre: State{Pages: 4, PageSize: size}, Pages: 6, PageSize: size}
	ph := partial.marshal()
	full := snapshotHeader(size, 3)
	fh := full.marshal()
	fullRecs := func() []rec { return []rec{plain(1, pg(1)), plain(2, pg(2)), plain(3, pg(3))} }
	fullSum := sumOf(size, []tpage{{1, pg(1)}, {2, pg(2)}, {3, pg(3)}})
	good := raw(ph, []rec{plain(2, pg(2)), plain(5, pg(5)), plain(6, pg(6))}, -1, Hash{})
	lockHdr := (Header{Replica: testReplica, MinTXID: 5, MaxTXID: 5, Pre: State{Pages: LockPage(size) + 1, PageSize: size}, Pages: LockPage(size) + 1, PageSize: size}).marshal()

	// with changes a copy of a header and sets its CRC.
	with := func(hdr []byte, f func(b []byte)) []byte {
		b := bytes.Clone(hdr)
		f(b)
		return recrc(b)
	}
	put32 := func(off int, v uint32) func([]byte) {
		return func(b []byte) { binary.BigEndian.PutUint32(b[off:], v) }
	}
	put64 := func(off int, v uint64) func([]byte) {
		return func(b []byte) { binary.BigEndian.PutUint64(b[off:], v) }
	}
	badLZ4 := rec{2, 3, []byte{0xf0, 0xff, 0xff}}
	short := packed(t, 2, make([]byte, size/2))

	cases := []struct {
		name string
		file []byte
		want string
	}{
		{"magic", raw(with(ph, func(b []byte) { b[7] = '2' }), nil, -1, Hash{}), "magic"},
		{"flags", raw(with(ph, put32(8, 2)), nil, -1, Hash{}), "flags"},
		{"flags high bit", raw(with(ph, put32(8, 1<<31|1)), nil, -1, Hash{}), "flags"},
		{"min 0", raw(with(ph, put64(28, 0)), nil, -1, Hash{}), "TXID"},
		{"min after max", raw(with(ph, put64(28, 7)), nil, -1, Hash{}), "TXID"},
		{"page size not a power of 2", raw(with(ph, put32(72, 1000)), nil, -1, Hash{}), "page size"},
		{"page size 256", raw(with(ph, put32(72, 256)), nil, -1, Hash{}), "page size"},
		{"page size 131072", raw(with(ph, put32(72, 131072)), nil, -1, Hash{}), "page size"},
		{"page size 0", raw(with(ph, put32(72, 0)), nil, -1, Hash{}), "page size"},
		{"pre page size", raw(with(fh, func(b []byte) { put64(28, 2)(b); put64(36, 2)(b); put32(64, 3000)(b) }), fullRecs(), -1, fullSum), "page size"},
		{"page size changes in a partial file", raw(with(ph, put32(64, 1024)), nil, -1, Hash{}), "page size"},
		{"snapshot with pages before", raw(with(fh, put32(60, 1)), fullRecs(), -1, fullSum), "snapshot"},
		{"snapshot with a sum before", raw(with(fh, put64(52, 1)), fullRecs(), -1, fullSum), "snapshot"},
		{"snapshot of another page size before", raw(with(fh, put32(64, 1024)), fullRecs(), -1, fullSum), "snapshot"},
		{"TXID 1 not full", raw(with(ph, put64(28, 1)), nil, -1, Hash{}), "TXID 1"},
		{"empty before with a sum", raw(with(ph, func(b []byte) { put32(60, 0)(b); put32(68, 0)(b); put64(52, 1)(b) }), nil, -1, Hash{}), "empty"},
		{"frames backwards", raw(with(ph, func(b []byte) { put32(92, 5)(b); put32(96, 4)(b) }), nil, -1, Hash{}), "frame"},
		{"reserved first byte", raw(with(ph, func(b []byte) { b[100] = 1 }), nil, -1, Hash{}), "reserved"},
		{"reserved last byte", raw(with(ph, func(b []byte) { b[123] = 0x80 }), nil, -1, Hash{}), "reserved"},
		{"header crc", raw(func() []byte { b := bytes.Clone(ph); b[30] ^= 1; return b }(), nil, -1, Hash{}), "CRC"},
		{"short header", ph[:100], "header"},
		{"empty", nil, "header"},

		{"pages backwards", raw(ph, []rec{plain(3, pg(3)), plain(2, pg(2))}, -1, Hash{}), "order"},
		{"page twice", raw(ph, []rec{plain(2, pg(2)), plain(2, pg(2))}, -1, Hash{}), "order"},
		{"page past the count", raw(ph, []rec{plain(7, pg(7))}, -1, Hash{}), "page count"},
		{"lock page", raw(lockHdr, []rec{plain(LockPage(size), pg(9))}, -1, Hash{}), "lock page"},
		{"plain page too short", raw(ph, []rec{{2, uncompressed | (size - 1), pg(2)[:size-1]}}, -1, Hash{}), "length"},
		{"plain page too long", raw(ph, []rec{{2, uncompressed | (size + 1), append(pg(2), 0)}}, -1, Hash{}), "length"},
		{"compressed length 0", raw(ph, []rec{{2, 0, nil}}, -1, Hash{}), "length"},
		{"compressed length huge", raw(ph, []rec{{2, 1<<31 - 1, nil}}, -1, Hash{}), "length"},
		{"compressed bytes broken", raw(ph, []rec{badLZ4}, -1, Hash{}), "LZ4"},
		{"compressed page too short", raw(ph, []rec{short}, -1, Hash{}), "LZ4"},
		{"cut in a record", good[:HeaderSize+20], "unexpected EOF"},

		{"growth without a new page", raw(ph, []rec{plain(2, pg(2)), plain(6, pg(6))}, -1, Hash{}), "without page 5"},
		{"growth without the last new page", raw(ph, []rec{plain(5, pg(5))}, -1, Hash{}), "without page 6"},
		{"full missing a page", raw(fh, []rec{plain(1, pg(1)), plain(3, pg(3))}, -1, fullSum), "full"},
		{"full missing the last page", raw(fh, []rec{plain(1, pg(1)), plain(2, pg(2))}, -1, fullSum), "full"},
		{"full with another sum", raw(fh, fullRecs(), -1, fullSum.Add(Hash{Lo: 1})), "sum"},

		{"empty after with a sum", raw(with(ph, put32(68, 0)), nil, -1, Hash{Lo: 1}), "empty"},
		{"count too low", raw(ph, []rec{plain(2, pg(2))}, 0, Hash{}), "count"},
		{"count too high", raw(ph, []rec{plain(2, pg(2))}, 2, Hash{}), "count"},
		{"sha256", func() []byte { b := bytes.Clone(good); b[HeaderSize+20] ^= 1; return b }(), "SHA-256"},
		{"bytes after the trailer", append(bytes.Clone(good), 0), "after"},
		{"cut in the trailer", good[:len(good)-1], "unexpected EOF"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, _, _, err := decode(c.file)
			if err == nil {
				t.Fatal("decoded")
			}
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("error %v is not ErrCorrupt", err)
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Fatalf("error %q does not say %q", err, c.want)
			}
		})
	}
	if _, _, _, err := decode(good); err != nil {
		t.Fatalf("the file the cases change: %v", err)
	}
	if _, _, _, err := decode(raw(fh, fullRecs(), -1, fullSum)); err != nil {
		t.Fatalf("the full file the cases change: %v", err)
	}
}

// Until the trailer checked out, the decoder tells nothing of the end of
// the file, and every page read before a failed check is only good once it
// passed.
func TestDecodeReportsOnlyAfterTrailer(t *testing.T) {
	pages := fullDB(512, 4)
	b, _ := encode(t, snapshotHeader(512, 4), pages, sumOf(512, pages))
	b[len(b)-1] ^= 1
	d, err := NewDecoder(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Summary(); err == nil {
		t.Fatal("a summary before any page was read")
	}
	n := 0
	for {
		_, err = d.Next()
		if err != nil {
			break
		}
		n++
		if _, err := d.Summary(); err == nil {
			t.Fatal("a summary before the trailer")
		}
	}
	if n != 4 || err == io.EOF || !errors.Is(err, ErrCorrupt) {
		t.Fatalf("%d pages, then %v", n, err)
	}
	if _, err2 := d.Next(); err2 == io.EOF || err2 == nil {
		t.Fatalf("Next after a failed check: %v", err2)
	}
	if _, err := d.Summary(); err == nil {
		t.Fatal("a summary of a file that failed its check")
	}
}

// failAfter returns an error past n bytes, so that a read beyond them shows.
type failAfter struct {
	r io.Reader
	n int
}

func (f *failAfter) Read(p []byte) (int, error) {
	if f.n <= 0 {
		return 0, errors.New("read past the header")
	}
	p = p[:min(len(p), f.n)]
	n, err := f.r.Read(p)
	f.n -= n
	return n, err
}

func TestReadHeader(t *testing.T) {
	pages := fullDB(4096, 2)
	h := snapshotHeader(4096, 2)
	b, _ := encode(t, h, pages, sumOf(4096, pages))
	got, err := ReadHeader(&failAfter{bytes.NewReader(b), HeaderSize})
	if err != nil || got != h {
		t.Fatalf("ReadHeader = %+v, %v", got, err)
	}
	b[40] ^= 1
	if _, err := ReadHeader(bytes.NewReader(b)); !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "CRC") {
		t.Fatalf("ReadHeader of a changed header: %v", err)
	}
	if _, err := ReadHeader(bytes.NewReader(b[:50])); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("ReadHeader of a short header: %v", err)
	}
}

func TestVerify(t *testing.T) {
	pages := fullDB(4096, 3)
	h := snapshotHeader(4096, 3)
	b, want := encode(t, h, pages, sumOf(4096, pages))
	gh, s, err := Verify(bytes.NewReader(b))
	if err != nil || gh != h || s != want {
		t.Fatalf("Verify = %+v, %+v, %v", gh, s, err)
	}
	b[HeaderSize+100] ^= 1
	if _, _, err := Verify(bytes.NewReader(b)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Verify of a changed file: %v", err)
	}
}

func TestEncodeRejects(t *testing.T) {
	const size = 512
	pg := compressible(size, 1)
	partial := Header{Replica: testReplica, MinTXID: 5, MaxTXID: 6, Pre: State{Pages: 4, PageSize: size}, Pages: 6, PageSize: size}

	bad := map[string]Header{
		"min 0":             func() Header { h := partial; h.MinTXID = 0; return h }(),
		"min after max":     func() Header { h := partial; h.MinTXID = 7; return h }(),
		"page size":         func() Header { h := partial; h.PageSize = 1000; h.Pre.PageSize = 1000; return h }(),
		"page size changes": func() Header { h := partial; h.Pre.PageSize = 1024; return h }(),
		"snapshot pre":      func() Header { h := snapshotHeader(size, 1); h.Pre.Pages = 1; return h }(),
		"frames":            func() Header { h := partial; h.FrameFrom = 3; return h }(),
		"TXID 1 not full":   func() Header { h := partial; h.MinTXID = 1; return h }(),
		"empty with a sum":  func() Header { h := partial; h.Pre = State{Sum: Hash{Lo: 1}, PageSize: size}; return h }(),
	}
	for name, h := range bad {
		if _, err := NewEncoder(io.Discard, h); err == nil {
			t.Errorf("%s: NewEncoder took the header", name)
		}
	}

	pageCases := map[string][]tpage{
		"backwards":                 {{3, pg}, {2, pg}},
		"twice":                     {{2, pg}, {2, pg}},
		"page 0":                    {{0, pg}},
		"past the count":            {{7, pg}},
		"short page":                {{2, pg[:100]}},
		"growth without a new page": {{2, pg}, {6, pg}},
	}
	for name, pages := range pageCases {
		enc, err := NewEncoder(io.Discard, partial)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range pages {
			err = enc.WritePage(p.pgno, p.data)
		}
		if err == nil {
			t.Errorf("%s: WritePage took it", name)
		}
		// An encoder that failed stays failed.
		if err := enc.WritePage(6, pg); err == nil {
			t.Errorf("%s: WritePage after a failure", name)
		}
		if _, err := enc.Finish(Hash{}); err == nil {
			t.Errorf("%s: Finish after a failure", name)
		}
	}

	full := fullDB(size, 3)
	for name, c := range map[string]struct {
		pages []tpage
		sum   Hash
	}{
		"missing a page":      {[]tpage{full[0], full[2]}, sumOf(size, full)},
		"missing a last page": {full[:2], sumOf(size, full[:2])},
		"another sum":         {full, sumOf(size, full).Add(Hash{Lo: 1})},
	} {
		enc, err := NewEncoder(io.Discard, snapshotHeader(size, 3))
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range c.pages {
			err = enc.WritePage(p.pgno, p.data)
		}
		if err == nil {
			_, err = enc.Finish(c.sum)
		}
		if err == nil {
			t.Errorf("full file %s: encoded", name)
		}
	}
}

// A write that fails fails the encoder.
func TestEncodeWriteError(t *testing.T) {
	pages := fullDB(512, 3)
	enc, err := NewEncoder(&failAfter{r: nil, n: 0}, snapshotHeader(512, 3))
	if err == nil {
		err = enc.WritePage(1, pages[0].data)
	}
	if err == nil {
		t.Fatal("no error from a writer that fails")
	}
}

func (f *failAfter) Write(p []byte) (int, error) {
	if len(p) > f.n {
		return 0, errors.New("write failed")
	}
	f.n -= len(p)
	return len(p), nil
}

// A file that grows the database holds every page past the count it applies
// to, up to its own count, but the lock page: SQLite writes each page it
// adds to a database. So no page past the old end is left to the bytes an
// older file had there.
func TestGrowthHoldsEveryNewPage(t *testing.T) {
	const size = 512
	h := Header{Replica: testReplica, MinTXID: 5, MaxTXID: 5, Pre: State{Pages: 4, PageSize: size}, Pages: 6, PageSize: size}
	enc, err := NewEncoder(io.Discard, h)
	if err != nil {
		t.Fatal(err)
	}
	if err := enc.WritePage(5, compressible(size, 5)); err != nil {
		t.Fatal(err)
	}
	if _, err := enc.Finish(Hash{}); err == nil || !strings.Contains(err.Error(), "without page 6") {
		t.Fatalf("Finish of a growth without its last page: %v", err)
	}
	// Across the lock page, which no file holds.
	const big = 65536
	lock := LockPage(big)
	across := Header{Replica: testReplica, MinTXID: 5, MaxTXID: 5, Pre: State{Pages: lock - 1, PageSize: big}, Pages: lock + 1, PageSize: big}
	checkRoundTrip(t, across, []tpage{{lock + 1, compressible(big, 1)}}, Hash{})
	// A shrink holds no page past its count.
	shrink := Header{Replica: testReplica, MinTXID: 5, MaxTXID: 5, Pre: State{Pages: 6, PageSize: size}, Pages: 2, PageSize: size}
	checkRoundTrip(t, shrink, []tpage{{1, compressible(size, 1)}}, Hash{Lo: 3})
}

// A database of no page is in the state (0, 0, page size): a file that ends
// with no page ends with the sum 0.
func TestEmptyAfterSumsToZero(t *testing.T) {
	h := Header{Replica: testReplica, MinTXID: 5, MaxTXID: 5, Pre: State{Sum: Hash{Lo: 4}, Pages: 3, PageSize: 512}, Pages: 0, PageSize: 512}
	enc, err := NewEncoder(io.Discard, h)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := enc.Finish(Hash{Lo: 1}); err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("Finish of an empty database with a sum: %v", err)
	}
	checkRoundTrip(t, h, nil, Hash{})
}

// A page count past SQLite's largest, before or after, is refused as the
// header is read, before anything is made for that many pages.
func TestReadHeaderPageCount(t *testing.T) {
	for _, tc := range []struct {
		name string
		h    Header
	}{
		{"after", Header{Full: true, Replica: testReplica, MinTXID: 1, MaxTXID: 1, Pre: Empty(512), Pages: MaxPages + 1, PageSize: 512}},
		{"before", Header{Replica: testReplica, MinTXID: 5, MaxTXID: 5, Pre: State{Sum: Hash{Lo: 1}, Pages: MaxPages + 1, PageSize: 512}, Pages: 3, PageSize: 512}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ReadHeader(bytes.NewReader(tc.h.marshal())); !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "page count") {
				t.Fatalf("ReadHeader of %d pages: %v", MaxPages+1, err)
			}
			ok := tc.h
			ok.Pages, ok.Pre.Pages = min(ok.Pages, MaxPages), min(ok.Pre.Pages, MaxPages)
			if _, err := ReadHeader(bytes.NewReader(ok.marshal())); err != nil {
				t.Fatalf("ReadHeader of %d pages: %v", MaxPages, err)
			}
		})
	}
}
