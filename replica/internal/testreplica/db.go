// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package testreplica builds replicas of the new layout for tests: a
// sequence of database states goes in, and a store holds a replica of them
// that every version of the head of passed the checks a writer runs
// (history.CheckNext). The builder keeps each state, so that a test can
// hold what a restore gives to the state it says it is.
//
// Only tests import it.
package testreplica

import (
	"bytes"
	"fmt"
	"os"
	"slices"

	"github.com/liustack/sqlite/replica/internal/lsr"
)

// DB is a database: its page size and its pages, Pages[i] being page i+1.
// The lock page, past 1 GiB, is nil.
type DB struct {
	PageSize uint32
	Pages    [][]byte
}

// N is the page count.
func (d DB) N() uint32 { return uint32(len(d.Pages)) }

// State is the state of d.
func (d DB) State() lsr.State {
	s := lsr.State{Pages: d.N(), PageSize: d.PageSize}
	lock := lsr.LockPage(d.PageSize)
	for i, p := range d.Pages {
		if pgno := uint32(i + 1); pgno != lock {
			s.Sum = s.Sum.Add(lsr.PageHash(pgno, p))
		}
	}
	return s
}

// Bytes is d as a database file.
func (d DB) Bytes() []byte {
	b := make([]byte, 0, int(d.N())*int(d.PageSize))
	for _, p := range d.Pages {
		if p == nil {
			p = make([]byte, d.PageSize)
		}
		b = append(b, p...)
	}
	return b
}

// Clone is a copy of d that shares no page with it.
func (d DB) Clone() DB {
	c := DB{PageSize: d.PageSize, Pages: make([][]byte, len(d.Pages))}
	for i, p := range d.Pages {
		c.Pages[i] = slices.Clone(p)
	}
	return c
}

// Equal says a and b hold the same pages.
func (d DB) Equal(b DB) bool {
	return d.PageSize == b.PageSize && bytes.Equal(d.Bytes(), b.Bytes())
}

// Read reads a database file of SQLite, whose page size its header says.
func Read(b []byte) (DB, error) {
	if len(b) < 100 {
		return DB{}, fmt.Errorf("testreplica: a database of %d bytes", len(b))
	}
	size := uint32(b[16])<<8 | uint32(b[17])
	if size == 1 {
		size = 65536
	}
	if !lsr.ValidPageSize(size) || len(b)%int(size) != 0 {
		return DB{}, fmt.Errorf("testreplica: a database of %d bytes in pages of %d", len(b), size)
	}
	return FromBytes(b, size), nil
}

// ReadFile reads the database file name.
func ReadFile(name string) (DB, error) {
	b, err := os.ReadFile(name)
	if err != nil {
		return DB{}, err
	}
	return Read(b)
}

// FromBytes is the database b holds in pages of size bytes.
func FromBytes(b []byte, size uint32) DB {
	d := DB{PageSize: size}
	lock := lsr.LockPage(size)
	for off := 0; off+int(size) <= len(b); off += int(size) {
		var p []byte
		if uint32(len(d.Pages)+1) != lock {
			p = slices.Clone(b[off : off+int(size)])
		}
		d.Pages = append(d.Pages, p)
	}
	return d
}

// Diff is the pages a file from a to b holds: each page of b that is not
// the page of a, and every page past the page count of a, but the lock
// page.
func Diff(a, b DB) []uint32 {
	var out []uint32
	lock := lsr.LockPage(b.PageSize)
	for i, p := range b.Pages {
		pgno := uint32(i + 1)
		if pgno == lock {
			continue
		}
		if pgno > a.N() || !bytes.Equal(a.Pages[i], p) {
			out = append(out, pgno)
		}
	}
	return out
}

// All is every page of d but the lock page.
func All(d DB) []uint32 { return Diff(DB{PageSize: d.PageSize}, d) }

// Encode is a file of header h that holds the pages of d that pages
// names, in order, whose sum after is sum, and its summary.
func Encode(h lsr.Header, d DB, pages []uint32, sum lsr.Hash) ([]byte, lsr.Summary, error) {
	var buf bytes.Buffer
	e, err := lsr.NewEncoder(&buf, h)
	if err != nil {
		return nil, lsr.Summary{}, err
	}
	for _, pgno := range pages {
		if err := e.WritePage(pgno, d.Pages[pgno-1]); err != nil {
			return nil, lsr.Summary{}, err
		}
	}
	s, err := e.Finish(sum)
	if err != nil {
		return nil, lsr.Summary{}, err
	}
	return buf.Bytes(), s, nil
}
