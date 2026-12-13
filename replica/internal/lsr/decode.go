// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package lsr

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"

	"github.com/pierrec/lz4/v4"
)

// Page is a page of a file.
type Page struct {
	Pgno uint32
	Data []byte // valid until the next call of Next
	Hash Hash   // PageHash(Pgno, Data)
}

// Decoder reads a file page by page, never holding more than one page. It
// takes what it reads as hostile: every length is checked before it is
// used, and no allocation depends on a field beyond the page size.
//
// The file is good only once Next returned io.EOF: that is after the
// trailer checked out, its record count, sum, SHA-256 and that nothing
// follows it. Any other error means the file, or the reading of it, failed,
// and the pages read before are worth nothing: a caller that applied them
// throws the result away. Summary fails until then.
type Decoder struct {
	r       *bufio.Reader
	h       Header
	rules   pageRules
	sha     hash.Hash
	size    int64
	sum     Hash // of the pages so far, of a full file
	page    []byte
	stored  []byte
	err     error // io.EOF once the file checked out
	summary Summary
}

// errNotRead is the error of Summary before the end of the file.
var errNotRead = errors.New("lsr: the file was not read to its end")

// NewDecoder reads and checks the header of the file r holds.
func NewDecoder(r io.Reader) (*Decoder, error) {
	d := &Decoder{r: bufio.NewReaderSize(r, 64<<10), sha: sha256.New()}
	b := make([]byte, HeaderSize)
	if err := d.read(b, "header"); err != nil {
		return nil, err
	}
	h, err := parseHeader(b)
	if err != nil {
		return nil, err
	}
	d.h = h
	d.rules = newPageRules(h)
	d.page = make([]byte, h.PageSize)
	d.stored = make([]byte, lz4.CompressBlockBound(int(h.PageSize)))
	return d, nil
}

// ReadHeader reads and checks the header of the file r holds, and nothing
// past it: for a ranged read of the start of a file.
func ReadHeader(r io.Reader) (Header, error) {
	b := make([]byte, HeaderSize)
	if _, err := io.ReadFull(r, b); err != nil {
		return Header{}, cut(err, "header")
	}
	return parseHeader(b)
}

// Verify reads the file r holds to its end and checks it.
func Verify(r io.Reader) (Header, Summary, error) {
	d, err := NewDecoder(r)
	if err != nil {
		return Header{}, Summary{}, err
	}
	for {
		if _, err := d.Next(); err == io.EOF {
			break
		} else if err != nil {
			return d.h, Summary{}, err
		}
	}
	s, err := d.Summary()
	return d.h, s, err
}

// cut is the error of a read that stopped at err: a file cut short is
// corrupt, other errors are the reader's.
func cut(err error, what string) error {
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return fmt.Errorf("%w: %s: %w", ErrCorrupt, what, io.ErrUnexpectedEOF)
	}
	return err
}

// read fills b and adds it to the hash of the file.
func (d *Decoder) read(b []byte, what string) error {
	if _, err := io.ReadFull(d.r, b); err != nil {
		return cut(err, what)
	}
	d.sha.Write(b)
	d.size += int64(len(b))
	return nil
}

// Header is the header of the file.
func (d *Decoder) Header() Header { return d.h }

// Next reads the next page. It returns io.EOF after the last page, and only
// once the whole file checked out.
func (d *Decoder) Next() (Page, error) {
	if d.err != nil {
		return Page{}, d.err
	}
	p, err := d.next()
	if err != nil {
		d.err = err
	}
	return p, err
}

func (d *Decoder) next() (Page, error) {
	var rh [recordSize]byte
	if err := d.read(rh[:], "record"); err != nil {
		return Page{}, err
	}
	pgno := binary.BigEndian.Uint32(rh[0:])
	length := binary.BigEndian.Uint32(rh[4:])
	if pgno == 0 {
		return Page{}, d.trailer(length)
	}
	if err := d.rules.next(pgno); err != nil {
		return Page{}, err
	}
	if length&uncompressed != 0 {
		if n := length &^ uncompressed; n != d.h.PageSize {
			return Page{}, corrupt("page %d of stored length %d, the page size is %d", pgno, n, d.h.PageSize)
		}
		if err := d.read(d.page, "page"); err != nil {
			return Page{}, err
		}
	} else {
		if length == 0 || length > uint32(len(d.stored)) {
			return Page{}, corrupt("page %d compressed to a length of %d", pgno, length)
		}
		src := d.stored[:length]
		if err := d.read(src, "page"); err != nil {
			return Page{}, err
		}
		n, err := lz4.UncompressBlock(src, d.page)
		if err != nil {
			return Page{}, corrupt("LZ4 block of page %d: %v", pgno, err)
		}
		if n != len(d.page) {
			return Page{}, corrupt("LZ4 block of page %d holds %d bytes, the page size is %d", pgno, n, len(d.page))
		}
	}
	p := Page{Pgno: pgno, Data: d.page, Hash: PageHash(pgno, d.page)}
	if d.h.Full {
		d.sum = d.sum.Add(p.Hash)
	}
	return p, nil
}

// trailer reads and checks the rest of the trailer, whose record count is
// count, and that the file ends there. It returns io.EOF when all is good.
func (d *Decoder) trailer(count uint32) error {
	var b [TrailerSize - recordSize]byte
	if err := d.read(b[:16], "trailer"); err != nil {
		return err
	}
	sum := hashAt(b[:16])
	var want [sha256.Size]byte
	d.sha.Sum(want[:0])
	if err := d.read(b[16:], "trailer"); err != nil {
		return err
	}
	if !bytes.Equal(b[16:], want[:]) {
		return corrupt("SHA-256 %x, the file has %x", b[16:], want)
	}
	if count != d.rules.n {
		return corrupt("record count %d, the file has %d", count, d.rules.n)
	}
	if err := d.rules.end(); err != nil {
		return err
	}
	if !d.h.Post(sum).valid() {
		return corrupt("state after %v: an empty database sums to 0", d.h.Post(sum))
	}
	if d.h.Full && sum != d.sum {
		return corrupt("full file whose pages sum to %v, the trailer says %v", d.sum, sum)
	}
	if _, err := d.r.ReadByte(); err == nil {
		return corrupt("bytes after the trailer")
	} else if err != io.EOF {
		return err
	}
	d.summary = Summary{Records: count, Post: d.h.Post(sum), Size: d.size}
	d.sha.Sum(d.summary.SHA256[:0])
	return io.EOF
}

// Summary is the summary of the file, once Next returned io.EOF.
func (d *Decoder) Summary() (Summary, error) {
	switch d.err {
	case io.EOF:
		return d.summary, nil
	case nil:
		return Summary{}, errNotRead
	}
	return Summary{}, d.err
}

// ReadEnds reads the header and the trailer of the file r holds, of size
// bytes, and nothing between: the state after the file, unchecked against
// its pages, for a file this process wrote and synced itself.
func ReadEnds(r io.ReaderAt, size int64) (Header, State, error) {
	if size < HeaderSize+TrailerSize {
		return Header{}, State{}, corrupt("%d bytes", size)
	}
	b := make([]byte, HeaderSize)
	if _, err := r.ReadAt(b, 0); err != nil {
		return Header{}, State{}, cut(err, "header")
	}
	h, err := parseHeader(b)
	if err != nil {
		return Header{}, State{}, err
	}
	t := make([]byte, TrailerSize)
	if _, err := r.ReadAt(t, size-TrailerSize); err != nil {
		return Header{}, State{}, cut(err, "trailer")
	}
	return h, h.Post(hashAt(t[8:24])), nil
}
