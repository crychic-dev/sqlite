// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replhook_test

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
	"weak"

	"github.com/liustack/sqlite/internal/replhook"
)

// A lock file stays readable to other handles while its lock is held,
// exclusive or shared, so that a copy of the staging folder, by a backup or
// a test, never fails on it. On Windows a locked byte cannot be read
// through another handle, so the lock lies past the end of the file.
func TestLockFileReadable(t *testing.T) {
	name := filepath.Join(t.TempDir(), "lock")
	f, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if ok, err := replhook.LockExclusive(f); !ok || err != nil {
		t.Fatalf("LockExclusive = %v, %v", ok, err)
	}
	if !replhook.HeldFile(name) {
		t.Fatal("a lock file locked by another handle is not held")
	}
	g, err := os.OpenFile(name, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	if ok, err := replhook.LockExclusive(g); ok || err != nil {
		t.Fatalf("LockExclusive of a held lock = %v, %v", ok, err)
	}
	if _, ok := replhook.LockShared(g); ok {
		t.Fatal("LockShared of a held lock succeeded")
	}
	if _, err := os.ReadFile(name); err != nil {
		t.Fatalf("read while the lock is held: %v", err)
	}

	shared := filepath.Join(t.TempDir(), "start")
	h, err := os.OpenFile(shared, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	unlock, ok := replhook.LockShared(h)
	if !ok {
		t.Fatal("LockShared of a free lock failed")
	}
	defer unlock()
	if _, err := os.ReadFile(shared); err != nil {
		t.Fatalf("read while the lock is held shared: %v", err)
	}
}

// The lock of a staging folder this process notes it holds (HoldStaging)
// stays held while noted, also when nothing else keeps its open file from
// the collector: the note is what this process really holds, for
// CheckpointGuard. Once let go, the file is closed as the holder closes it
// (lockStaging of replica/internal/capture): windows removes no open file,
// so the folder of the test could not go while it is open.
func TestHoldStagingKeepsFile(t *testing.T) {
	name := filepath.Join(t.TempDir(), "lock")
	letGo, weakF := holdDropped(t, name)
	for range 3 {
		runtime.GC()
		time.Sleep(10 * time.Millisecond)
	}
	if !replhook.HeldFile(name) {
		t.Fatal("the lock went while noted as held")
	}
	f := weakF.Value()
	if f == nil {
		t.Fatal("the open lock file was collected while noted as held")
	}
	letGo()
	f.Close()
	if replhook.HeldFile(name) {
		t.Fatal("the lock stays once let go")
	}
}

// holdDropped takes the lock of the lock file name, notes it held, and
// keeps no reference to its open file: only a weak pointer, which gives it
// while the note keeps it.
func holdDropped(t *testing.T, name string) (func(), weak.Pointer[os.File]) {
	f, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := replhook.LockExclusive(f); !ok || err != nil {
		t.Fatalf("LockExclusive = %v, %v", ok, err)
	}
	letGo, err := replhook.HoldStaging(f)
	if err != nil {
		t.Fatal(err)
	}
	return letGo, weak.Make(f)
}
