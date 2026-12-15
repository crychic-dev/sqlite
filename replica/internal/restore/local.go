// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package restore

import (
	"bytes"
	"context"
	"fmt"
	"os"

	"github.com/liustack/sqlite/replica/internal/headcas"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
)

// Pages is a database read in one read transaction, such as a connection
// of csqlite that holds the database locked.
type Pages interface {
	PageCount() (uint32, error)
	ReadPage(pgno uint32, buf []byte) error
}

// Local is the local database RemoveLocal looks at.
type Local struct {
	// DB is the database, read in one transaction, nil when there is no
	// database file. PageSize is its page size.
	DB       Pages
	PageSize uint32
	// Staged is the files of the staging folder, each read whole.
	Staged []Staged
	// State is the state file of the staging folder, nil when there is
	// none.
	State *headcas.State
}

// A Staged is a file of the staging folder.
type Staged struct {
	Name string
	// Header is its header, when Err is nil: the file read whole and
	// checked.
	Header lsr.Header
	// Err says why the file is not a staged file that checks.
	Err error
}

// Removal is what CheckLocal found.
type Removal struct {
	// Remove says the database may go (design 6.3, the RemoveLocal table):
	// it is the latest state of the replica, page for page, and every
	// staged file checks, is of the replica, and is not after its end.
	Remove bool
	// Same says the database is the latest state of the replica.
	Same bool
	// Unsent is the TXIDs of the staged files of the replica after its
	// end: writes of this machine the replica does not hold. Zero when
	// there are none.
	Unsent struct{ From, To uint64 }
	// Foreign names the staged files of another replica, and Unreadable
	// the staged files that do not check, with why.
	Foreign, Unreadable []string
	// End is the end of the head read.
	End history.Point
	// Fork, when the database does not go and this disk wrote the
	// replica, is where its history leaves the replica.
	Fork *headcas.Fork
	// RestoreErr says why the replica could not be compared, when it
	// could not.
	RestoreErr error
}

// CheckLocal restores the latest state of the replica and compares it
// with the local database, page by page (design 6.11), and with the files
// of the staging folder, which the caller listed. It fails only when
// it cannot read a head: then nothing says what the replica holds. A
// restore that fails after a head was read says the database is not the
// replica's (RestoreErr), and the fork comes from that head.
//
// It never writes to the store. Moving the database aside or removing it
// is for the caller, which holds it locked.
func CheckLocal(ctx context.Context, cfg Config, local Local) (*Removal, error) {
	res, m, err := restoreAgain(ctx, cfg, Latest())
	if m.Head.Version == 0 {
		return nil, err
	}
	h := m.Head
	r := &Removal{End: h.End, RestoreErr: err}
	if err == nil {
		defer res.Remove()
		same, err := samePages(local, res.Name, h.End.State)
		if err != nil {
			return nil, err
		}
		r.Same = same
	}
	// A staged file of this replica up to its end is in the replica. Its
	// content is not compared: a database that is the latest state makes
	// it of no use (design 6.3).
	for _, f := range local.Staged {
		s := f.Header
		switch {
		case f.Err != nil:
			r.Unreadable = append(r.Unreadable, fmt.Sprintf("%s (%v)", f.Name, f.Err))
		case history.ID(s.Replica) != h.Replica:
			r.Foreign = append(r.Foreign, f.Name)
		case s.MaxTXID > h.End.TXID:
			from := max(s.MinTXID, h.End.TXID+1)
			if r.Unsent.From == 0 || from < r.Unsent.From {
				r.Unsent.From = from
			}
			r.Unsent.To = max(r.Unsent.To, s.MaxTXID)
		}
	}
	verdict, derr := history.Decide(history.RemoveIn{
		Listed:  true,
		History: err == nil,
		Equal:   r.Same,
		Clean:   r.Unsent.To == 0 && len(r.Foreign) == 0 && len(r.Unreadable) == 0,
	})
	if derr != nil {
		return nil, derr
	}
	r.Remove = verdict == history.RemovalDelete
	if st := local.State; !r.Remove && st != nil && st.Replica == h.Replica && st.Epoch > 0 {
		f, err := st.Fork(h)
		if err != nil {
			return nil, err
		}
		r.Fork = &f
	}
	return r, nil
}

// samePages says the local database holds the pages of the file restored
// in the state s, and no more.
func samePages(local Local, restored string, s lsr.State) (bool, error) {
	if local.DB == nil || local.PageSize != s.PageSize {
		return false, nil
	}
	n, err := local.DB.PageCount()
	if err != nil {
		return false, err
	}
	if n != s.Pages {
		return false, nil
	}
	f, err := os.Open(restored)
	if err != nil {
		return false, err
	}
	defer f.Close()
	lock := lsr.LockPage(s.PageSize)
	mine, theirs := make([]byte, s.PageSize), make([]byte, s.PageSize)
	for p := uint32(1); p <= n; p++ {
		if p == lock {
			continue
		}
		if err := local.DB.ReadPage(p, mine); err != nil {
			return false, err
		}
		if _, err := f.ReadAt(theirs, int64(p-1)*int64(s.PageSize)); err != nil {
			return false, err
		}
		if !bytes.Equal(mine, theirs) {
			return false, nil
		}
	}
	return true, nil
}
