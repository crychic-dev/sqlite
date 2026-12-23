// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package restore

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"

	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
)

// applier applies files to the database it restores, one after the
// other, and keeps the hash of each page so that it knows the state of
// the database after each file without reading it again.
//
// A file applies by writing its pages, then dropping the pages past its
// page count after. A page up to that count that no file wrote means the
// file is bad: a file holds every page it adds to the database.
type applier struct {
	f       *os.File
	size    uint32     // the page size, 0 before the first file
	hashes  []lsr.Hash // of each page, by its number less 1
	written []bool     // the page was written
	unset   int        // pages up to the count not written, but the lock page
	sum     lsr.Hash
	state   lsr.State  // after the last file
	last    lsr.Header // of the last file
	started bool
}

// applyJob applies the file of j: the snapshot as it streams from the
// store when first, else the file downloaded.
func (a *applier) applyJob(ctx context.Context, cfg Config, replica history.ID, j *job, first bool) error {
	var r io.Reader
	if first {
		body, err := cfg.Store.Get(ctx, j.key, 0, -1)
		if err != nil {
			return fmt.Errorf("restore: %s: %w", j.key, err)
		}
		defer body.Close()
		r = body
	} else {
		f, err := j.dir.Open(j.name)
		if err != nil {
			return err
		}
		defer f.Close()
		r = bufio.NewReaderSize(f, 1<<20)
	}
	d, err := lsr.NewDecoder(r)
	if err != nil {
		return damaged(j.key, err)
	}
	h := d.Header()
	if err := j.checkHeader(h, replica); err != nil {
		return err
	}
	switch {
	case !a.started && (!h.Full || h.MinTXID != 1):
		return bad(j.key, "a restore begins with a snapshot, not a file of TXIDs %d to %d", h.MinTXID, h.MaxTXID)
	case a.started && h.MinTXID != a.last.MaxTXID+1:
		return bad(j.key, "a file of TXIDs %d to %d after TXID %d", h.MinTXID, h.MaxTXID, a.last.MaxTXID)
	case a.started && h.Pre != a.state:
		return bad(j.key, "the file applies to %v, the database is in %v", h.Pre, a.state)
	}
	if err := a.apply(d); err != nil {
		return damaged(j.key, err)
	}
	s, err := d.Summary()
	if err != nil {
		return damaged(j.key, err)
	}
	if err := j.checkSummary(s); err != nil {
		return err
	}
	if a.state != s.Post {
		return bad(j.key, "the pages make the state %v, the file says %v", a.state, s.Post)
	}
	return nil
}

// apply writes the pages d gives, then drops the pages past the page
// count of its header. A full file first empties the database, which then
// takes its page size.
func (a *applier) apply(d *lsr.Decoder) error {
	h := d.Header()
	if h.Full {
		if err := a.f.Truncate(0); err != nil {
			return err
		}
		a.size, a.hashes, a.written, a.unset, a.sum = h.PageSize, a.hashes[:0], a.written[:0], 0, lsr.Hash{}
	}
	a.resize(max(h.Pages, uint32(len(a.hashes))))
	for {
		p, err := d.Next()
		if err == io.EOF {
			break
		} else if err != nil {
			return err
		}
		if _, err := a.f.WriteAt(p.Data, int64(p.Pgno-1)*int64(a.size)); err != nil {
			return err
		}
		i := p.Pgno - 1
		if a.written[i] {
			a.sum = a.sum.Sub(a.hashes[i])
		} else {
			a.written[i] = true
			a.unset--
		}
		a.hashes[i] = p.Hash
		a.sum = a.sum.Add(p.Hash)
	}
	a.resize(h.Pages)
	if err := a.f.Truncate(int64(h.Pages) * int64(a.size)); err != nil {
		return err
	}
	if a.unset > 0 {
		for i, w := range a.written {
			if !w && uint32(i+1) != lsr.LockPage(a.size) {
				return fmt.Errorf("%w: page %d of the database after the file, which no file wrote", lsr.ErrCorrupt, i+1)
			}
		}
	}
	a.state = lsr.State{Sum: a.sum, Pages: h.Pages, PageSize: a.size}
	a.last, a.started = h, true
	return nil
}

// resize makes the database n pages long in the hashes: the pages past n
// leave the sum, and the pages added are not written yet.
func (a *applier) resize(n uint32) {
	lock := lsr.LockPage(a.size)
	for p := uint32(len(a.hashes)); p > n; p-- {
		switch {
		case a.written[p-1]:
			a.sum = a.sum.Sub(a.hashes[p-1])
		case p != lock:
			a.unset--
		}
	}
	for p := uint32(len(a.hashes)) + 1; p <= n; p++ {
		if p != lock {
			a.unset++
		}
	}
	if int(n) <= len(a.hashes) {
		a.hashes, a.written = a.hashes[:n], a.written[:n]
		return
	}
	a.hashes = append(a.hashes, make([]lsr.Hash, int(n)-len(a.hashes))...)
	a.written = append(a.written, make([]bool, int(n)-len(a.written))...)
}

// integrityCheck runs PRAGMA integrity_check on the database in f, on a
// connection that schema gives the functions and collations of the
// program. It is opened in rollback journal mode, so that SQLite makes no
// WAL or shared memory file beside it, and given its journal mode back
// after.
func integrityCheck(f *os.File, schema func(*csqlite.Conn) error) error {
	var mode [2]byte
	if _, err := f.ReadAt(mode[:], 18); err != nil {
		return err
	}
	if _, err := f.WriteAt([]byte{1, 1}, 18); err != nil {
		return err
	}
	err := func() error {
		conn, err := csqlite.Open(f.Name(), csqlite.OpenReadOnly|csqlite.OpenNoMutex, "")
		if err != nil {
			return fmt.Errorf("%w: %w", ErrIntegrity, err)
		}
		defer conn.Close()
		if schema != nil {
			if err := schema(conn); err != nil {
				return err
			}
		}
		s, _, err := conn.Prepare("PRAGMA integrity_check")
		if err != nil {
			return fmt.Errorf("%w: %w (a collation or a function of the program that its indexes use, or a tokenizer of its search tables, is given with replica.DriverOptions)", ErrIntegrity, err)
		}
		defer s.Finalize()
		row, err := s.Step()
		if err != nil {
			return fmt.Errorf("%w: %w (a collation or a function of the program that its indexes use, or a tokenizer of its search tables, is given with replica.DriverOptions)", ErrIntegrity, err)
		}
		said, err := s.ColumnText(0)
		if err != nil {
			return err
		}
		if !row || said != "ok" {
			return fmt.Errorf("%w: %s", ErrIntegrity, said)
		}
		return nil
	}()
	if _, werr := f.WriteAt(mode[:], 18); err == nil {
		err = werr
	}
	if err == nil {
		err = f.Sync()
	}
	return err
}
