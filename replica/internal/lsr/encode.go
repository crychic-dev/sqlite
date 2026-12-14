// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package lsr

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"sync"

	"github.com/pierrec/lz4/v4"
)

var errFinished = errors.New("lsr: the encoder is finished")

// Encoder writes a file as it is given its pages, never holding more than
// one page, and computes the SHA-256 of the file as it writes it. Once a
// call failed, every later call fails: the bytes written so far are not a
// file and must be thrown away.
type Encoder struct {
	w     io.Writer
	h     Header
	rules pageRules
	sha   hash.Hash
	size  int64
	sum   Hash // of the pages so far, of a full file
	buf   []byte
	lz    *lz4.Compressor // from compressors, given back by Finish
	err   error
}

// compressors are the LZ4 compressors of encoders, about 136 KB each, so
// that each small file does not make and clear one of its own. A
// compressor clears its table at each block: it gives the same bytes
// whatever it compressed before.
var compressors = sync.Pool{New: func() any { return new(lz4.Compressor) }}

// NewEncoder checks h and writes it to w.
func NewEncoder(w io.Writer, h Header) (*Encoder, error) {
	if err := h.check(); err != nil {
		return nil, err
	}
	e := &Encoder{
		w: w, h: h, rules: newPageRules(h), sha: sha256.New(),
		buf: make([]byte, recordSize+lz4.CompressBlockBound(int(h.PageSize))),
		lz:  compressors.Get().(*lz4.Compressor),
	}
	if err := e.write(h.marshal()); err != nil {
		return nil, err
	}
	return e, nil
}

func (e *Encoder) write(b []byte) error {
	n, err := e.w.Write(b)
	e.sha.Write(b[:n])
	e.size += int64(n)
	if err == nil && n < len(b) {
		err = io.ErrShortWrite
	}
	if err != nil {
		e.err = err
	}
	return err
}

// WritePage writes page pgno, which holds data. Pages come in ascending
// order, without the lock page, none past the page count of the header, and
// in a full file every page from 1 to the count but the lock page. A page is
// stored LZ4 compressed when that makes it smaller.
func (e *Encoder) WritePage(pgno uint32, data []byte) error {
	if e.err != nil {
		return e.err
	}
	if len(data) != int(e.h.PageSize) {
		e.err = fmt.Errorf("lsr: page %d of %d bytes, the page size is %d", pgno, len(data), e.h.PageSize)
		return e.err
	}
	if err := e.rules.next(pgno); err != nil {
		e.err = err
		return err
	}
	if e.h.Full {
		e.sum = e.sum.Add(PageHash(pgno, data))
	}
	n, err := e.lz.CompressBlock(data, e.buf[recordSize:])
	if err != nil {
		e.err = err
		return err
	}
	length := uint32(n)
	if n == 0 || n >= len(data) {
		n = copy(e.buf[recordSize:], data)
		length = uncompressed | uint32(n)
	}
	binary.BigEndian.PutUint32(e.buf[0:], pgno)
	binary.BigEndian.PutUint32(e.buf[4:], length)
	return e.write(e.buf[:recordSize+n])
}

// Finish writes the trailer, whose sum after is sum, and returns the
// summary of the file.
//
// The caller gives the sum after because the encoder cannot compute it for
// a file that is not full: it sees the pages the file changes, not the ones
// they replace nor the ones a smaller page count drops, which the caller,
// which keeps the hash of every page, has. For a full file the encoder sees
// every page, and checks that sum is theirs.
func (e *Encoder) Finish(sum Hash) (Summary, error) {
	if e.err != nil {
		return Summary{}, e.err
	}
	e.err = errFinished
	compressors.Put(e.lz)
	e.lz = nil
	if err := e.rules.end(); err != nil {
		return Summary{}, err
	}
	if !e.h.Post(sum).valid() {
		return Summary{}, fmt.Errorf("lsr: state after %v: an empty database sums to 0", e.h.Post(sum))
	}
	if e.h.Full && sum != e.sum {
		return Summary{}, fmt.Errorf("lsr: full file whose pages sum to %v, not %v", e.sum, sum)
	}
	var t [TrailerSize]byte
	binary.BigEndian.PutUint32(t[4:], e.rules.n)
	sum.put(t[8:])
	e.sha.Write(t[:24])
	e.sha.Sum(t[24:24])
	// From here the hash is of the whole file.
	e.sha.Write(t[24:])
	n, err := e.w.Write(t[:])
	e.size += int64(n)
	if err == nil && n < len(t) {
		err = io.ErrShortWrite
	}
	if err != nil {
		return Summary{}, err
	}
	s := Summary{Records: e.rules.n, Post: e.h.Post(sum), Size: e.size}
	e.sha.Sum(s.SHA256[:0])
	return s, nil
}
