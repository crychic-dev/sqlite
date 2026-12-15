// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build (((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))) && sqlite_testhooks

package vfs

import (
	"slices"
	"testing"
)

// SetShmLockHook is told of each lock of the wal-index, and of no unlock.
func TestHookShmLock(t *testing.T) {
	a, _, _ := twoFiles(t)
	shmMapT(t, a, 0, true)
	t.Cleanup(func() { a.ShmUnmap(false) })
	type call struct{ offset, n, flags int }
	var got []call
	SetShmLockHook(func(offset, n, flags int) { got = append(got, call{offset, n, flags}) })
	t.Cleanup(func() { SetShmLockHook(nil) })
	lockT(t, "READ(0)", a.ShmLock(3, 1, ShmLock|ShmShared), OK)
	lockT(t, "READ(0) unlock", a.ShmLock(3, 1, ShmUnlock|ShmShared), OK)
	lockT(t, "WRITE", a.ShmLock(0, 1, ShmLock|ShmExclusive), OK)
	lockT(t, "WRITE unlock", a.ShmLock(0, 1, ShmUnlock|ShmExclusive), OK)
	want := []call{{3, 1, ShmLock | ShmShared}, {0, 1, ShmLock | ShmExclusive}}
	if !slices.Equal(got, want) {
		t.Errorf("the hook was told %v, want %v", got, want)
	}
}
