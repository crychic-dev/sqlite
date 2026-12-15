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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/vfs"
)

// With peerShmDelayEnv set to a duration, the helper sleeps that long before
// each shared lock of a read slot of the wal-index, as a busy machine may
// hold a process between the two reads of the header of the index that start
// a read of the WAL.
const peerShmDelayEnv = "SQLITE_TEST_PEER_SHM_DELAY"

// With peerFirstReadDelayEnv set to a duration, a recorded helper sleeps
// that long before its first read of the WAL after it takes a read slot of
// the wal-index: the read of page 1 that each try to start a transaction
// makes once its read of the WAL started, as on macOS that read waits while
// another process writes its commit to the WAL.
const peerFirstReadDelayEnv = "SQLITE_TEST_PEER_FIRST_READ_DELAY"

func init() {
	peerHooks = func() {
		slot, _ := time.ParseDuration(os.Getenv(peerShmDelayEnv))
		first, _ := time.ParseDuration(os.Getenv(peerFirstReadDelayEnv))
		var read atomic.Bool // a read slot was taken, and the WAL not read since
		if slot > 0 || first > 0 {
			vfs.SetShmLockHook(func(offset, n, flags int) {
				if offset >= 3 && flags == vfs.ShmLock|vfs.ShmShared {
					time.Sleep(slot)
					read.Store(true)
				}
			})
		}
		if first > 0 {
			peerBeforeIO = func(path string, op vfs.Op) {
				if op == vfs.OpRead && strings.HasSuffix(path, "-wal") && read.CompareAndSwap(true, false) {
					time.Sleep(first)
				}
			}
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
func TestHookOtherProcessSlowToStartARead(t *testing.T) {
	shortWritesOfSlowPeer(t, peerShmDelayEnv+"=1ms")
}

// A short transaction of another process gets the write lock within a short
// wait while this process writes with no pause, also when the other process
// is slow to read the WAL. On macOS a read of a file waits while another
// process writes it: under load this process took 5 to 6 ms to write each
// commit to the WAL, and each try of the other process read page 1 from the
// WAL while it did, so its read ended as that commit did. Its read had
// begun before the commit, so as the write lock came free it held an old
// snapshot and got SQLITE_BUSY_SNAPSHOT, slept 1 ms in the busy handler,
// and found the next commit of this process under way. A write of 2000
// rows of TestOtherProcessMigratesInSteps waited 517 ms so, on an Apple M4
// with every package of the module tested at once. Here the other process
// sleeps 5 ms before the read of the WAL that follows each read slot it
// takes.
func TestHookOtherProcessSlowToReadTheWAL(t *testing.T) {
	shortWritesOfSlowPeer(t, peerFirstReadDelayEnv+"=5ms")
}

// shortWritesOfSlowPeer has a process started with env, slowed by it, write
// 30 short transactions while this process writes with no pause, and fails
// t when one of them waits longer than the commits and checkpoints of both
// processes explain. A write past its bound fails the test with what
// happened while it ran in both processes (record, startPeerRecorded).
func shortWritesOfSlowPeer(t *testing.T, env string) {
	path := mPath(t)
	db, err := Open("file:" + path + "?" + normalSync)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mExec(t, db, `CREATE TABLE s(x INTEGER)`)
	mExec(t, db, `CREATE TABLE c(x INTEGER)`)
	rec := &record{}
	p := startPeerRecorded(t, path, "file:"+path+"?"+normalSync, rec, env)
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
