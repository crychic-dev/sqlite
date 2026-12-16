// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package capture

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/liustack/sqlite/internal/csqlite"
)

// While another process holds the lock of the staging of a database, the
// driver of a process that did not start replication writes as a follower:
// no checkpoint, and the PRAGMAs that checkpoint refused, so that the
// holder stages every frame. Once the lock is free, it still runs none
// while the staging folder is there, for the next Start, and checkpoints
// again once a connection that opens finds the folder gone.
func TestFollowsHeldLock(t *testing.T) {
	name := filepath.Join(t.TempDir(), "x.db")
	runOutside(t, name, "CREATE TABLE t(x)")
	unlock, _, err := lockStaging(name)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	db := openApp(t, name)
	wal := func() (salt string, frames int64) {
		t.Helper()
		b, err := os.ReadFile(name + "-wal")
		if err != nil {
			t.Fatal(err)
		}
		return string(b[16:24]), int64(len(b)-32) / (4096 + 24)
	}
	// About 300 frames a time, past the 1000 frames of the automatic
	// checkpoints several times over.
	const fill = "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 300) INSERT INTO t SELECT randomblob(3000) FROM s"
	run(t, db, "INSERT INTO t VALUES (1)")
	before, _ := wal()
	for range 12 {
		run(t, db, fill)
	}
	if salt, frames := wal(); salt != before || frames < 3000 {
		t.Fatalf("the WAL started over or was not written: %d frames, same salt %v", frames, salt == before)
	}
	if _, err := db.Exec("PRAGMA wal_checkpoint"); !errors.Is(err, csqlite.ErrGuarded) {
		t.Fatalf("PRAGMA wal_checkpoint while another process replicates: %v", err)
	}
	unlock()
	for range 12 {
		run(t, db, fill)
	}
	// The staging folder is still there: the WAL stays for the next Start.
	if salt, _ := wal(); salt != before {
		t.Fatal("the WAL started over once the lock was free, with the staging folder there")
	}
	if _, err := db.Exec("PRAGMA wal_checkpoint"); !errors.Is(err, csqlite.ErrGuarded) {
		t.Fatalf("PRAGMA wal_checkpoint with the staging folder there: %v", err)
	}
	// Gone, as a connection that opens finds.
	if err := os.RemoveAll(name + "-replica"); err != nil {
		t.Fatal(err)
	}
	if err := openApp(t, name).Ping(); err != nil {
		t.Fatal(err)
	}
	for range 12 {
		run(t, db, fill)
	}
	if salt, _ := wal(); salt == before {
		t.Fatal("the WAL did not start over once the staging folder was gone")
	}
	if _, err := db.Exec("PRAGMA wal_checkpoint"); err != nil {
		t.Fatalf("PRAGMA wal_checkpoint once the staging folder is gone: %v", err)
	}
}
