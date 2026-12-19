// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build windows && (amd64 || arm64)

package vfs

import (
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/windows"
)

// failUnlock makes UnlockFileEx of the range from slot fail while fail
// says so, as on a network drive whose connection is down: the range stays
// locked.
func failUnlock(t *testing.T, slot int, fail func() bool) {
	t.Helper()
	unlockFileEx = func(h windows.Handle, reserved, low, high uint32, ov *windows.Overlapped) error {
		if ov.Offset == uint32(shmBase+slot) && fail() {
			return windows.ERROR_NETNAME_DELETED
		}
		return windows.UnlockFileEx(h, reserved, low, high, ov)
	}
	t.Cleanup(func() { unlockFileEx = windows.UnlockFileEx })
}

// leftDelay sets how long a range whose unlock failed waits for the timer,
// so that a test that looks at the range before its retry is not raced by
// the timer.
func leftDelay(t *testing.T, d time.Duration) {
	old := shmLeftDelay
	shmLeftDelay = d
	t.Cleanup(func() { shmLeftDelay = old })
}

func once() func() bool {
	done := false
	return func() bool {
		if done {
			return false
		}
		done = true
		return true
	}
}

// A File whose unlock fails lets go of the slot as SQLite takes it to, and
// its next lock of the slot unlocks the range again first.
func TestShmUnlockFailureRetried(t *testing.T) {
	leftDelay(t, time.Hour)
	a, _, name := twoFiles(t)
	shmMapT(t, a, 0, true)
	t.Cleanup(func() { a.ShmUnmap(false) })
	lockT(t, "a excl 0", a.ShmLock(0, 1, ShmLock|ShmExclusive), OK)
	failUnlock(t, 0, once())
	lockT(t, "a unlock 0", a.ShmLock(0, 1, ShmUnlock|ShmExclusive), IOErrUnlock)
	if s, e := held(t, name+"-shm", shmBase, 1); s || e {
		t.Fatalf("slot 0 after the failed unlock: can lock shared %v, exclusive %v, want neither", s, e)
	}
	lockT(t, "a excl 0 again", a.ShmLock(0, 1, ShmLock|ShmExclusive), OK)
	lockT(t, "a unlock 0", a.ShmLock(0, 1, ShmUnlock|ShmExclusive), OK)
	if s, e := held(t, name+"-shm", shmBase, 1); !s || !e {
		t.Fatalf("slot 0 after the unlock: can lock shared %v, exclusive %v, want both", s, e)
	}
}

// On a network drive the slot locks are on the node's handle: a File that
// goes while its unlock fails leaves the range to the node, and the next
// File to lock the slot unlocks it first, or is told busy while it cannot.
func TestShmSharedUnlockFailure(t *testing.T) {
	leftDelay(t, time.Hour)
	sharedShmForTest = true
	t.Cleanup(func() { sharedShmForTest = false })
	a, b, name := twoFiles(t)
	shmMapT(t, a, 0, true)
	shmMapT(t, b, 0, true)
	t.Cleanup(func() { b.ShmUnmap(false) })
	lockT(t, "a excl 0", a.ShmLock(0, 1, ShmLock|ShmExclusive), OK)
	failing := true
	failUnlock(t, 0, func() bool { return failing })
	lockT(t, "a close", a.ShmUnmap(false), OK)
	if s, e := held(t, name+"-shm", shmBase, 1); s || e {
		t.Fatalf("slot 0 while its unlock fails: can lock shared %v, exclusive %v, want neither", s, e)
	}
	lockT(t, "b excl 0 while it fails", b.ShmLock(0, 1, ShmLock|ShmExclusive), Busy)
	lockT(t, "b excl 1", b.ShmLock(1, 1, ShmLock|ShmExclusive), OK)
	lockT(t, "b unlock 1", b.ShmLock(1, 1, ShmUnlock|ShmExclusive), OK)
	failing = false
	lockT(t, "b excl 0", b.ShmLock(0, 1, ShmLock|ShmExclusive), OK)
	lockT(t, "b unlock 0", b.ShmLock(0, 1, ShmUnlock|ShmExclusive), OK)
	if s, e := held(t, name+"-shm", shmBase, 1); !s || !e {
		t.Fatalf("slot 0 at the end: can lock shared %v, exclusive %v, want both", s, e)
	}
}

// A File whose unlock failed then sits idle: another File of the process
// that wants the slot unlocks the range again for it, and is not told busy
// until the first File locks again.
func TestShmUnlockFailureOtherFile(t *testing.T) {
	leftDelay(t, time.Hour)
	a, b, name := twoFiles(t)
	shmMapT(t, a, 0, true)
	shmMapT(t, b, 0, true)
	t.Cleanup(func() { a.ShmUnmap(false); b.ShmUnmap(false) })
	lockT(t, "a excl 0", a.ShmLock(0, 1, ShmLock|ShmExclusive), OK)
	failUnlock(t, 0, once())
	lockT(t, "a unlock 0", a.ShmLock(0, 1, ShmUnlock|ShmExclusive), IOErrUnlock)
	lockT(t, "b excl 0", b.ShmLock(0, 1, ShmLock|ShmExclusive), OK)
	lockT(t, "b unlock 0", b.ShmLock(0, 1, ShmUnlock|ShmExclusive), OK)
	if s, e := held(t, name+"-shm", shmBase, 1); !s || !e {
		t.Fatalf("slot 0 at the end: can lock shared %v, exclusive %v, want both", s, e)
	}
}

// A range of several slots is unlocked again as it was locked, before a
// lock of one of its slots.
func TestShmUnlockFailureRange(t *testing.T) {
	leftDelay(t, time.Hour)
	a, b, name := twoFiles(t)
	shmMapT(t, a, 0, true)
	shmMapT(t, b, 0, true)
	t.Cleanup(func() { a.ShmUnmap(false); b.ShmUnmap(false) })
	lockT(t, "a excl 3-7", a.ShmLock(3, 5, ShmLock|ShmExclusive), OK)
	failUnlock(t, 3, once())
	lockT(t, "a unlock 3-7", a.ShmLock(3, 5, ShmUnlock|ShmExclusive), IOErrUnlock)
	lockT(t, "a shared 5", a.ShmLock(5, 1, ShmLock|ShmShared), OK)
	lockT(t, "b shared 5", b.ShmLock(5, 1, ShmLock|ShmShared), OK)
	lockT(t, "b excl 3", b.ShmLock(3, 1, ShmLock|ShmExclusive), OK)
	lockT(t, "b unlock 3", b.ShmLock(3, 1, ShmUnlock|ShmExclusive), OK)
	lockT(t, "a unlock 5", a.ShmLock(5, 1, ShmUnlock|ShmShared), OK)
	lockT(t, "b unlock 5", b.ShmLock(5, 1, ShmUnlock|ShmShared), OK)
	if s, e := held(t, name+"-shm", shmBase+3, 5); !s || !e {
		t.Fatalf("slots 3-7 at the end: can lock shared %v, exclusive %v, want both", s, e)
	}
}

// A shared lock whose unlock failed would stack under the next one on the
// same handle: it is unlocked first, so that one unlock frees the slot.
func TestShmSharedUnlockFailureRetried(t *testing.T) {
	leftDelay(t, time.Hour)
	a, _, name := twoFiles(t)
	shmMapT(t, a, 0, true)
	t.Cleanup(func() { a.ShmUnmap(false) })
	lockT(t, "a shared 3", a.ShmLock(3, 1, ShmLock|ShmShared), OK)
	failUnlock(t, 3, once())
	lockT(t, "a unlock 3", a.ShmLock(3, 1, ShmUnlock|ShmShared), IOErrUnlock)
	lockT(t, "a shared 3 again", a.ShmLock(3, 1, ShmLock|ShmShared), OK)
	lockT(t, "a unlock 3", a.ShmLock(3, 1, ShmUnlock|ShmShared), OK)
	if s, e := held(t, name+"-shm", shmBase+3, 1); !s || !e {
		t.Fatalf("slot 3 at the end: can lock shared %v, exclusive %v, want both", s, e)
	}
}

// A File that closes while its unlock still fails leaves nothing behind: its
// handle's close drops the lock, and no one unlocks on that handle later.
func TestShmUnmapForgetsLeft(t *testing.T) {
	a, b, _ := twoFiles(t)
	shmMapT(t, a, 0, true)
	shmMapT(t, b, 0, true)
	t.Cleanup(func() { b.ShmUnmap(false) })
	lockT(t, "a excl 0", a.ShmLock(0, 1, ShmLock|ShmExclusive), OK)
	failUnlock(t, 0, func() bool { return true })
	lockT(t, "a close", a.ShmUnmap(false), OK)
	node := b.shm.node
	node.mu.Lock()
	n := len(node.left)
	node.mu.Unlock()
	if n != 0 || node.leftN.Load() != 0 {
		t.Fatalf("ranges kept after the close: %d (count %d), want none", n, node.leftN.Load())
	}
}

// waitFree waits until another handle can lock the n slots from slot
// exclusive, as another process that wants them would, for 5 seconds at
// most.
func waitFree(t *testing.T, name string, slot int, n uint32) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, e := held(t, name+"-shm", int64(shmBase+slot), n); e {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("slot %d still locked 5s after its failed unlock, with no call on the File", slot)
		}
		time.Sleep(time.Millisecond)
	}
}

// leftAfter is the number of ranges node keeps to unlock again, read under
// its mutex, so that what the timer did is seen by the test.
func leftAfter(node *shmNode) int {
	node.mu.Lock()
	defer node.mu.Unlock()
	return len(node.left)
}

// A File whose unlock fails, here three times, and then sits idle: the
// range is unlocked again on its own, so that another process that wants
// the slot gets it.
func TestShmUnlockFailureRetriedIdle(t *testing.T) {
	a, _, name := twoFiles(t)
	shmMapT(t, a, 0, true)
	t.Cleanup(func() { a.ShmUnmap(false) })
	lockT(t, "a excl 0", a.ShmLock(0, 1, ShmLock|ShmExclusive), OK)
	fails := 3
	failUnlock(t, 0, func() bool { fails--; return fails >= 0 })
	lockT(t, "a unlock 0", a.ShmLock(0, 1, ShmUnlock|ShmExclusive), IOErrUnlock)
	waitFree(t, name, 0, 1)
	if n := leftAfter(a.shm.node); n != 0 {
		t.Fatalf("ranges kept once the slot is free: %d, want none", n)
	}
}

// The same on a network drive, where the range is on the node's handle.
func TestShmSharedUnlockFailureRetriedIdle(t *testing.T) {
	sharedShmForTest = true
	t.Cleanup(func() { sharedShmForTest = false })
	a, b, name := twoFiles(t)
	shmMapT(t, a, 0, true)
	shmMapT(t, b, 0, true)
	t.Cleanup(func() { a.ShmUnmap(false); b.ShmUnmap(false) })
	lockT(t, "a excl 0", a.ShmLock(0, 1, ShmLock|ShmExclusive), OK)
	failUnlock(t, 0, once())
	lockT(t, "a unlock 0", a.ShmLock(0, 1, ShmUnlock|ShmExclusive), IOErrUnlock)
	waitFree(t, name, 0, 1)
	if n := leftAfter(a.shm.node); n != 0 {
		t.Fatalf("ranges kept once the slot is free: %d, want none", n)
	}
}

// The last File of the process goes while the unlock of a range on the
// node's handle still fails: the handle's close drops the lock, and nothing
// unlocks on that handle after it is closed.
func TestShmUnlockRetryStopsAtClose(t *testing.T) {
	sharedShmForTest = true
	t.Cleanup(func() { sharedShmForTest = false })
	a, _, _ := twoFiles(t)
	shmMapT(t, a, 0, true)
	lockT(t, "a excl 0", a.ShmLock(0, 1, ShmLock|ShmExclusive), OK)
	var closed atomic.Bool
	failUnlock(t, 0, func() bool {
		if closed.Load() {
			t.Error("unlock on the node's handle after it was closed")
		}
		return true
	})
	node := a.shm.node
	lockT(t, "a close", a.ShmUnmap(false), OK)
	closed.Store(true)
	time.Sleep(50 * time.Millisecond)
	if n := leftAfter(node); n != 0 {
		t.Fatalf("ranges kept after the node closed: %d, want none", n)
	}
}

// The unlock went through but its answer was lost, as on a network drive
// whose connection broke: the next try is told the range is not locked, and
// the range is done with, not kept for good.
func TestShmUnlockFailureAlreadyUnlocked(t *testing.T) {
	leftDelay(t, time.Hour)
	a, _, name := twoFiles(t)
	shmMapT(t, a, 0, true)
	t.Cleanup(func() { a.ShmUnmap(false) })
	lockT(t, "a excl 0", a.ShmLock(0, 1, ShmLock|ShmExclusive), OK)
	lost := once()
	unlockFileEx = func(h windows.Handle, reserved, low, high uint32, ov *windows.Overlapped) error {
		off := ov.Offset
		err := windows.UnlockFileEx(h, reserved, low, high, ov)
		if off == uint32(shmBase) && err == nil && lost() {
			return windows.ERROR_NETNAME_DELETED
		}
		return err
	}
	t.Cleanup(func() { unlockFileEx = windows.UnlockFileEx })
	lockT(t, "a unlock 0", a.ShmLock(0, 1, ShmUnlock|ShmExclusive), IOErrUnlock)
	lockT(t, "a excl 0 again", a.ShmLock(0, 1, ShmLock|ShmExclusive), OK)
	if n := leftAfter(a.shm.node); n != 0 {
		t.Fatalf("ranges kept after the try told not locked: %d, want none", n)
	}
	lockT(t, "a unlock 0", a.ShmLock(0, 1, ShmUnlock|ShmExclusive), OK)
	if s, e := held(t, name+"-shm", shmBase, 1); !s || !e {
		t.Fatalf("slot 0 at the end: can lock shared %v, exclusive %v, want both", s, e)
	}
}
