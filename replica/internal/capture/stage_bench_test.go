// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package capture

import (
	"bytes"
	"os"
	"path/filepath"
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
			_, _, err := stageFile(stage, 0o600, h, func(put func(uint32, []byte) error) (lsr.Hash, error) {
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
