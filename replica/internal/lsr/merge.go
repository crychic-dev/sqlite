// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package lsr

import (
	"errors"
	"fmt"
	"io"
)

// ErrMerge is the error of files that do not merge: they do not follow one
// another, or the merged file would cross a mark.
var ErrMerge = errors.New("lsr: files do not merge")

// Input is a file Merge reads. Merge reads each input twice, so Open opens
// it again each time it is called. SHA256 is the SHA-256 of the whole file,
// as staging computed it and the manifest lists it: both reads must give
// those bytes.
type Input struct {
	Open   func() (io.ReadCloser, error)
	SHA256 [32]byte
}

// Merge merges files that follow one another into one file written to w:
// the same replica, each TXID range right after the one before, each file
// applying to the state after the one before, a full file only as the
// first. The merged file applies to the state the first applies to, ends in
// the state, page count, page size and time of the last, is full when the
// first is, and has no WAL salt or frames.
//
// It fails with ErrMerge when the merged file would hold a mark: a TXID m of
// marks with min <= m < max, where min and max are the TXIDs of the merged
// file.
//
// Merge reads every input once on its own, checking it, and builds from
// those reads a table of the page numbers the merged file must hold and the
// hash of each, the last version of the page, without the pages past the
// page count of an input after it. It then reads the inputs again, all at
// once, and writes the merged file. It decodes the bytes it writes as it
// writes them, and fails unless the pages are those of the table one to
// one, and a full file holds every page and its sum. What Merge wrote to w
// is the file only when it returns no error. The SHA-256 of the summary is
// of the bytes it wrote and checked: a caller that stores them checks the
// stored copy against it.
func Merge(w io.Writer, in []Input, marks []uint64) (Header, Summary, error) {
	return merge(w, in, marks, nil)
}

// mangle writes a page of the merged file with write, so that a test can
// make a merge that is wrong. nil writes the page as it is.
type mangle func(pgno uint32, data []byte, write func(pgno uint32, data []byte) error) error

func merge(w io.Writer, in []Input, marks []uint64, mangle mangle) (Header, Summary, error) {
	if len(in) == 0 {
		return Header{}, Summary{}, fmt.Errorf("%w: no input", ErrMerge)
	}
	// The first read: each input checked whole, the table of the pages, and
	// the chain of the inputs.
	heads := make([]Header, len(in))
	var post State
	want := map[uint32]Hash{}
	var top uint32 // no page in want is past it
	for i, x := range in {
		h, s, err := readInput(x, i, func(p Page) {
			want[p.Pgno] = p.Hash
			top = max(top, p.Pgno)
		})
		if err != nil {
			return Header{}, Summary{}, err
		}
		if i > 0 {
			if err := follows(i, heads[i-1], post, h); err != nil {
				return Header{}, Summary{}, err
			}
		}
		if h.Pages < top {
			for pgno := range want {
				if pgno > h.Pages {
					delete(want, pgno)
				}
			}
			top = h.Pages
		}
		heads[i] = h
		post = s.Post
	}
	first, last := heads[0], heads[len(heads)-1]
	// The merged file holds every page past the smallest page count the
	// chain went down to, up to its own count: applied after a shrink and a
	// growth, it must leave no page of before the shrink. The inputs hold
	// every page they add (pageRules), so the table has them. A table
	// without one is a bug here, not a file to write.
	low := uint32(0)
	if !first.Full {
		low = first.Pre.Pages
	}
	for _, h := range heads {
		low = min(low, h.Pages)
	}
	lock := LockPage(last.PageSize)
	for pgno := uint64(low) + 1; pgno <= uint64(last.Pages); pgno++ {
		if _, ok := want[uint32(pgno)]; !ok && uint32(pgno) != lock {
			return Header{}, Summary{}, fmt.Errorf("lsr: the merged file would not hold page %d, past the page count %d the inputs went down to", pgno, low)
		}
	}
	out := Header{
		Full: first.Full, Replica: first.Replica, MinTXID: first.MinTXID, MaxTXID: last.MaxTXID,
		Pre: first.Pre, Pages: last.Pages, PageSize: last.PageSize, Time: last.Time,
	}
	for _, m := range marks {
		if out.MinTXID <= m && m < out.MaxTXID {
			return Header{}, Summary{}, fmt.Errorf("%w: TXIDs %d to %d hold the mark %d", ErrMerge, out.MinTXID, out.MaxTXID, m)
		}
	}

	// The second read writes the merged file, and a decoder reads what it
	// writes and holds it to the table.
	pr, pw := io.Pipe()
	checked := make(chan error, 1)
	go func() {
		err := checkMerged(pr, out, post, want)
		pr.CloseWithError(err)
		checked <- err
	}()
	s, err := writeMerged(io.MultiWriter(w, pw), in, heads, out, post.Sum, mangle)
	if err != nil {
		pw.CloseWithError(err)
		<-checked
		return Header{}, Summary{}, err
	}
	pw.Close()
	if err := <-checked; err != nil {
		return Header{}, Summary{}, err
	}
	return out, s, nil
}

// readInput reads input i whole, checks it and calls page for each page.
func readInput(x Input, i int, page func(Page)) (Header, Summary, error) {
	rc, err := x.Open()
	if err != nil {
		return Header{}, Summary{}, fmt.Errorf("lsr: input %d: %w", i, err)
	}
	defer rc.Close()
	d, err := NewDecoder(rc)
	if err != nil {
		return Header{}, Summary{}, fmt.Errorf("input %d: %w", i, err)
	}
	for {
		p, err := d.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return Header{}, Summary{}, fmt.Errorf("input %d: %w", i, err)
		}
		page(p)
	}
	s, err := d.Summary()
	if err != nil {
		return Header{}, Summary{}, fmt.Errorf("input %d: %w", i, err)
	}
	if s.SHA256 != x.SHA256 {
		return Header{}, Summary{}, fmt.Errorf("%w: input %d has SHA-256 %x, not %x", ErrCorrupt, i, s.SHA256, x.SHA256)
	}
	return d.h, s, nil
}

// follows checks that input i of header h follows the input before it, of
// header prev and state after post.
func follows(i int, prev Header, post State, h Header) error {
	switch {
	case h.Replica != prev.Replica:
		return fmt.Errorf("%w: input %d is of replica %x, input %d of %x", ErrMerge, i, h.Replica, i-1, prev.Replica)
	case h.Full:
		return fmt.Errorf("%w: input %d is full, only the first input may be", ErrMerge, i)
	case h.MinTXID != prev.MaxTXID+1:
		return fmt.Errorf("%w: input %d holds TXIDs %d to %d after TXID %d", ErrMerge, i, h.MinTXID, h.MaxTXID, prev.MaxTXID)
	case h.Pre != post:
		return fmt.Errorf("%w: input %d applies to %v, input %d ends in %v", ErrMerge, i, h.Pre, i-1, post)
	}
	return nil
}

// writeMerged reads the inputs again, all at once, and writes the merged
// file of header out and sum after sum to w. heads are the headers of the
// first read.
func writeMerged(w io.Writer, in []Input, heads []Header, out Header, sum Hash, mangle mangle) (Summary, error) {
	type cursor struct {
		d    *Decoder
		p    Page
		done bool
	}
	cs := make([]cursor, len(in))
	for i, x := range in {
		rc, err := x.Open()
		if err != nil {
			return Summary{}, fmt.Errorf("lsr: input %d: %w", i, err)
		}
		defer rc.Close()
		d, err := NewDecoder(rc)
		if err != nil {
			return Summary{}, fmt.Errorf("input %d: %w", i, err)
		}
		if d.h != heads[i] {
			return Summary{}, fmt.Errorf("lsr: input %d changed between its reads", i)
		}
		cs[i].d = d
	}
	next := func(i int) error {
		p, err := cs[i].d.Next()
		if err == io.EOF {
			cs[i].done = true
			s, _ := cs[i].d.Summary()
			if s.SHA256 != in[i].SHA256 {
				return fmt.Errorf("%w: input %d has SHA-256 %x, not %x", ErrCorrupt, i, s.SHA256, in[i].SHA256)
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("input %d: %w", i, err)
		}
		cs[i].p = p
		return nil
	}
	for i := range cs {
		if err := next(i); err != nil {
			return Summary{}, err
		}
	}
	// keep[i] is the smallest page count of input i and the inputs after it:
	// a page of input i past it was cut off.
	keep := make([]uint32, len(heads))
	for i := len(heads) - 1; i >= 0; i-- {
		keep[i] = heads[i].Pages
		if i+1 < len(heads) {
			keep[i] = min(keep[i], keep[i+1])
		}
	}

	enc, err := NewEncoder(w, out)
	if err != nil {
		return Summary{}, err
	}
	for {
		// The smallest page number any input is at, and the last input
		// that holds it.
		src := -1
		for i := range cs {
			if !cs[i].done && (src < 0 || cs[i].p.Pgno <= cs[src].p.Pgno) {
				src = i
			}
		}
		if src < 0 {
			break
		}
		pgno := cs[src].p.Pgno
		if pgno <= keep[src] {
			if mangle != nil {
				err = mangle(pgno, cs[src].p.Data, enc.WritePage)
			} else {
				err = enc.WritePage(pgno, cs[src].p.Data)
			}
			if err != nil {
				return Summary{}, err
			}
		}
		for i := range cs {
			if !cs[i].done && cs[i].p.Pgno == pgno {
				if err := next(i); err != nil {
					return Summary{}, err
				}
			}
		}
	}
	return enc.Finish(sum)
}

// checkMerged decodes the merged file r holds and checks that it has the
// header out, ends in the state post, and holds the pages of want one to
// one.
func checkMerged(r io.Reader, out Header, post State, want map[uint32]Hash) error {
	mismatch := func(format string, args ...any) error {
		return fmt.Errorf("lsr: the merged file does not match its inputs: %s", fmt.Sprintf(format, args...))
	}
	d, err := NewDecoder(r)
	if err != nil {
		return err
	}
	if d.h != out {
		return mismatch("header %+v, not %+v", d.h, out)
	}
	n := 0
	for {
		p, err := d.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		h, ok := want[p.Pgno]
		if !ok {
			return mismatch("page %d is in no input", p.Pgno)
		}
		if p.Hash != h {
			return mismatch("page %d is not its last version", p.Pgno)
		}
		n++
	}
	if n != len(want) {
		return mismatch("%d pages, the inputs have %d", n, len(want))
	}
	s, err := d.Summary()
	if err != nil {
		return err
	}
	if s.Post != post {
		return mismatch("state after %v, not %v", s.Post, post)
	}
	return nil
}
