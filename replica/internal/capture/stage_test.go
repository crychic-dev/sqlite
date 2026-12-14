// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package capture

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/liustack/sqlite/replica/internal/lsr"
)

// The staging of a small commit, which most are: its frames read from the
// WAL and checked, and a file of three pages written.
func BenchmarkStageSmall(b *testing.B) {
	dir := b.TempDir()
	name := filepath.Join(dir, "x.db")
	db := openApp(b, name)
	run(b, db, "PRAGMA journal_mode=WAL", "PRAGMA wal_autocheckpoint=0", "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	wal, err := os.ReadFile(name + "-wal")
	if err != nil {
		b.Fatal(err)
	}
	wh, err := readWALHeader(bytes.NewReader(wal))
	if err != nil {
		b.Fatal(err)
	}
	frames := uint32((int64(len(wal)) - walHeaderSize) / frameSize(wh.pageSize))
	b.Run("scan", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := scanFrames(bytes.NewReader(wal), wh, 0, frames, wh.cksum, func(*frame) error { return nil }); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(frames), "frames")
	})
	page := make([]byte, 4096)
	pre := lsr.State{Sum: lsr.Hash{Lo: 1}, Pages: 3, PageSize: 4096}
	h := lsr.Header{MinTXID: 2, MaxTXID: 2, Pre: pre, Pages: 3, PageSize: 4096}
	stage := filepath.Join(dir, "stage")
	if err := os.Mkdir(stage, 0o700); err != nil {
		b.Fatal(err)
	}
	b.Run("write", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _, err := stageFile(stage, 0o600, true, h, func(put func(uint32, []byte) error) (lsr.Hash, error) {
				for pgno := uint32(1); pgno <= 3; pgno++ {
					page[0] = byte(pgno)
					if err := put(pgno, page); err != nil {
						return lsr.Hash{}, err
					}
				}
				return lsr.Hash{Lo: 2}, nil
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

// A snapshot is uploaded and removed, and a start removes the folder of
// the snapshots: it is not synced, nor its folder.
func TestSnapshotNotSynced(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	c := open(t, name, testOptions(t))
	db := openApp(t, name)
	run(t, db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (randomblob(30000))")
	var mu sync.Mutex
	var syncs []string
	SetTrace(func(e Change) {
		if e.Kind == ChangeSync || e.Kind == ChangeDirSync {
			mu.Lock()
			syncs = append(syncs, e.Path)
			mu.Unlock()
		}
	})
	t.Cleanup(func() { SetTrace(nil) })
	snap, _, err := c.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	SetTrace(nil)
	if err := lsrVerify(snap); err != nil {
		t.Fatal(err)
	}
	for _, p := range syncs {
		if strings.HasPrefix(p, SnapshotDir(c.path)) {
			t.Errorf("synced %s", p)
		}
	}
}

func lsrVerify(name string) error {
	f, err := os.Open(name)
	if err != nil {
		return err
	}
	defer f.Close()
	_, _, err = lsr.Verify(f)
	return err
}
