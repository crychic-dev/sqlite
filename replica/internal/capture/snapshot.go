// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package capture

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/internal/replhook"
	"github.com/liustack/sqlite/replica/internal/lsr"
)

// SnapshotDir is the folder of the snapshots of the database path.
func SnapshotDir(path string) string { return filepath.Join(path+"-replica", "snapshot") }

// A Snap is a snapshot Snapshot wrote: its file, its TXID, and the
// numbering of the TXIDs (Numbering) it was read in.
type Snap struct {
	Name      string
	TXID      uint64
	Numbering int
}

// Snapshot writes a snapshot of the database, the full file of TXIDs 1 to
// the last staged, of the replica of the staged files, into SnapshotDir.
// Its time is when that TXID was
// staged, as for a staged file: a restore by time takes it for the time
// of its last TXID.
// Under the driver's write lock it stages the WAL to its end and opens a
// read transaction on a connection of its own. The pages are read after
// the lock, so that writers do not wait for them, and their state must be
// the one of the staged files. Checkpoints cannot reset the WAL while
// the pages are read. ctx bounds the waits, and so does Close.
func (c *Capturer) Snapshot(ctx context.Context) (Snap, error) {
	name, txid, numbering, err := c.snapshot(ctx)
	return Snap{Name: name, TXID: txid, Numbering: numbering}, err
}

func (c *Capturer) snapshot(ctx context.Context) (snap string, _ uint64, numbering int, err error) {
	ctx, cancel := c.bind(ctx)
	defer cancel()
	if err := c.snapMu.LockCtx(ctx); err != nil {
		return "", 0, 0, err
	}
	defer c.snapMu.Unlock()
	at, numbering, err := c.pin(ctx)
	if err != nil {
		return "", 0, 0, err
	}
	txid, state := at.TXID, at.State
	defer func() {
		// A read transaction left open would keep checkpoints from
		// resetting the WAL: the connection goes instead, and the snapshot.
		if rerr := c.snap.Exec("ROLLBACK"); rerr != nil {
			c.snap.Close()
			c.snap = nil
			if snap != "" {
				os.Remove(snap)
				snap = ""
			}
			err = errors.Join(err, rerr)
		}
	}()
	size, err := c.snap.PageCount()
	if err != nil {
		return "", 0, 0, err
	}
	dir := SnapshotDir(c.path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", 0, 0, err
	}
	h := lsr.Header{
		Full: true, Replica: c.replica, MinTXID: 1, MaxTXID: txid, Pre: lsr.Empty(uint32(c.pageSize)),
		Pages: size, PageSize: uint32(c.pageSize), Time: at.Time,
	}
	lock := lsr.LockPage(h.PageSize)
	page := make([]byte, c.pageSize)
	hasher := lsr.NewHasher()
	// Not synced: it is uploaded and removed, and a start removes the
	// folder. The upload checks it against its trailer.
	placed, _, err := stageFile(dir, c.mode, false, h, nil, func(put func(uint32, []byte) error) (lsr.Hash, error) {
		var sum lsr.Hash
		for p := uint32(1); p <= size; p++ {
			if p == lock {
				continue
			}
			if err := ctx.Err(); err != nil {
				return lsr.Hash{}, err
			}
			if err := c.snap.ReadPage(p, page); err != nil {
				return lsr.Hash{}, err
			}
			sum = sum.Add(hasher.Page(p, page))
			if err := put(p, page); err != nil {
				return lsr.Hash{}, err
			}
		}
		if got := h.Post(sum); got != state {
			return lsr.Hash{}, fmt.Errorf("capture: the snapshot of TXID %d is in state %v, the staged files %v", txid, got, state)
		}
		return sum, nil
	})
	name := filepath.Join(dir, FileName(1, txid))
	if err != nil {
		if placed {
			os.Remove(name)
		}
		return "", 0, 0, err
	}
	return name, txid, numbering, nil
}

// prepare opens c.snap and, after a stop at the limit, stages the full copy
// that goes first, outside the driver's write lock. Should staging stop
// again before pin takes the lock, pin finds the WAL lost and fails.
func (c *Capturer) prepare(ctx context.Context) error {
	if err := c.mu.LockCtx(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	if c.closed {
		return errors.New("capture: closed")
	}
	if c.snap == nil {
		conn, err := openConn(c.path, csqlite.OpenReadOnly|csqlite.OpenNoMutex)
		if err != nil {
			return err
		}
		c.snap = conn
	}
	return c.goOn()
}

// pin stages the WAL to its end under the driver's write lock and opens a
// read transaction there on c.snap. It returns the TXID staged, the state
// of the database there and when that TXID was staged, and the numbering
// of the TXIDs.
func (c *Capturer) pin(ctx context.Context) (Point, int, error) {
	// The write lock comes before mu (Capturer.mu). Holding it, pin does
	// not wait for mu, which a full copy may hold: the writers would wait
	// as long. It gives the lock back and waits for mu without it.
	var unlock func()
	for {
		if err := c.prepare(ctx); err != nil {
			return Point{}, 0, err
		}
		var err error
		if unlock, err = replhook.Lock(ctx, c.path); err != nil {
			return Point{}, 0, err
		}
		if c.mu.TryLock() {
			break
		}
		unlock()
	}
	defer unlock()
	defer c.mu.Unlock()
	if c.closed {
		return Point{}, 0, errors.New("capture: closed")
	}
	if _, err := c.capture(); err != nil {
		return Point{}, 0, err
	}
	if c.lost != nil {
		return Point{}, 0, fmt.Errorf("capture: no snapshot until the WAL is followed again: %w", c.lost)
	}
	// The snapshot waits for the staged files up to it: their names are
	// kept first.
	if err := syncDir(c.dir); err != nil {
		return Point{}, 0, err
	}
	c.setDurable(c.txid)
	if err := beginRead(c.snap); err != nil {
		return Point{}, 0, err
	}
	return Point{TXID: c.txid, State: c.state, Time: c.time}, c.numbering, nil
}
