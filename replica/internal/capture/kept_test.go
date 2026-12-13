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

	"github.com/liustack/sqlite/internal/replhook"
)

// The locks of the staging Keep kept stay after Unlock, until LetKeptGo
// lets them go as the end of the process does: then a process may stage
// the database again, and the staging folder can be removed, also on
// windows, which removes no open file.
func TestLetKeptGo(t *testing.T) {
	name := filepath.Join(t.TempDir(), "app.db")
	lk, err := TryLockStaging(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := lk.Ready(); err != nil {
		t.Fatal(err)
	}
	lk.Keep()
	lk.Unlock()
	if _, err := TryLockStaging(name); !errors.Is(err, ErrStagedElsewhere) {
		t.Fatalf("TryLockStaging of a kept lock: %v, want ErrStagedElsewhere", err)
	}
	if !replhook.HeldFile(ReadyFile(name)) {
		t.Fatal("the ready lock went with Unlock of a kept lock")
	}
	LetKeptGo()
	if replhook.HeldFile(ReadyFile(name)) {
		t.Fatal("the ready lock stays after LetKeptGo")
	}
	again, err := TryLockStaging(name)
	if err != nil {
		t.Fatalf("TryLockStaging after LetKeptGo: %v", err)
	}
	again.Unlock()
	lk.Unlock()
	if err := os.RemoveAll(name + "-replica"); err != nil {
		t.Fatal(err)
	}
}
