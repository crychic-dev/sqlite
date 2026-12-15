// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build (((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))) && sqlite_testhooks

// The tests that need the hooks of a build with the tag sqlite_testhooks,
// named TestHook so that make check and CI find them.

package sqlite

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/vfs"
)

// With peerShmDelayEnv set to a duration, the helper sleeps that long before
// each shared lock of a read slot of the wal-index, as a busy machine may
// hold a process between the two reads of the header of the index that start
// a read of the WAL.
const peerShmDelayEnv = "SQLITE_TEST_PEER_SHM_DELAY"

func init() {
	peerHooks = func() {
		if d, err := time.ParseDuration(os.Getenv(peerShmDelayEnv)); err == nil {
			vfs.SetShmLockHook(func(offset, n, flags int) {
				if offset >= 3 && flags == vfs.ShmLock|vfs.ShmShared {
					time.Sleep(d)
				}
			})
		}
	}
}

// A short transaction of another process gets the write lock within a short
// wait while this process writes with no pause, also when the other process
// is slow to start a read of the WAL. SQLite starts one by reading the
// header of the WAL index, taking a read slot and reading the header again,
// and tries again when a commit came in between: after a few tries it
// sleeps longer each time, up to a third of a second, and does not ask the
// busy handler. This process commits every few microseconds, and a try of a
// process that a busy machine holds that long between the two reads fails
// each time: the read starts only once a sleep happens to end while this
// process checkpoints. On the darwin/amd64 runner a write of the other
// process took 1.002s while this process checkpointed six times, as those
// sleeps add up to 0.998s after 42 of them. Here the other process sleeps
// 1ms before each lock of a read slot, as a machine that busy would hold
// it: before, a write of it took 0.6s to 5.4s, in 5 runs of 5 on an Apple
// M4. Now a writer that SQLite sends to sleep there tries for the write lock
// of the WAL each millisecond, as it does for the lock of a write, and the
// read starts once it has it.
//
// A write past its bound fails the test with what happened while it ran in
// both processes (record, startPeerRecorded).
func TestHookOtherProcessSlowToStartARead(t *testing.T) {
	path := mPath(t)
	db, err := Open("file:" + path + "?" + normalSync)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mExec(t, db, `CREATE TABLE s(x INTEGER)`)
	mExec(t, db, `CREATE TABLE c(x INTEGER)`)
	rec := &record{}
	p := startPeerRecorded(t, path, "file:"+path+"?"+normalSync, rec, peerShmDelayEnv+"=1ms")
	p.want(`SELECT count(*) FROM c`, "0")
	p.want(peerCheckpoints, "0|0")
	here := watchCheckpoints(fileReport(t, path).Path)
	defer here.stop()
	disk := watchDisk(t, filepath.Dir(path))
	rec.Beat(t)
	rec.IO(t, filepath.Dir(path))
	here.recordTo(rec)
	busy := recordBusy(t, db, 64, rec)

	w := startWriters(db, 64)
	time.Sleep(300 * time.Millisecond)
	start := time.Now()
	type write struct{ from, to time.Time }
	var writes []write
	for i := range 30 {
		s := time.Now()
		out := p.do(`INSERT INTO c VALUES (1)`)
		e := time.Now()
		rec.Add(s, e, "write %d of the other process", i)
		writes = append(writes, write{s, e})
		if out != "" {
			t.Errorf("write %d of the other process: %s", i, out)
		}
		time.Sleep(20 * time.Millisecond)
	}
	w.end(t)
	busy.end()
	rec.Pauses(start)
	var theirs checkpointCount
	if _, err := fmt.Sscanf(p.do(peerCheckpoints), "%d|%d", &theirs.n, &theirs.longest); err != nil {
		t.Fatalf("the checkpoints of the other process: %v", err)
	}
	p.endRecord()
	ours := here.now()
	stall := disk.stop()
	// As in TestOtherProcessMigratesInSteps: the write gets in while this
	// process checkpoints, or between two of its commits.
	limit := 200*time.Millisecond + 2*max(ours.longest, theirs.longest) + 2*stall
	slowest := 0
	for i, e := range writes {
		if e.to.Sub(e.from) > writes[slowest].to.Sub(writes[slowest].from) {
			slowest = i
		}
	}
	e := writes[slowest]
	t.Logf("the longest write of the other process took %v (limit %v). This process wrote %d rows, got database is locked %d times, and ran %d checkpoints, the longest %v. The other process ran %d, the longest %v. The probe of the disk waited %v at most",
		e.to.Sub(e.from), limit, w.writes.Load(), w.locked.Load(), ours.n, ours.longest, theirs.n, theirs.longest, stall)
	if n := w.locked.Load(); n > 0 {
		t.Errorf("this process got database is locked %d times", n)
	}
	if d := e.to.Sub(e.from); d > limit {
		t.Errorf("write %d of the other process took %v, begun %v after the first. What happened while it ran:\n%s",
			slowest, d, e.from.Sub(start), rec.During(e.from, e.to))
	}
}
