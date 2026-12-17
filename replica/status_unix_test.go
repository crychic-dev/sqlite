// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build !windows

package replica

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// A step that cannot stage, such as when the staging folder cannot be
// written, shows in Status.Err, though no upload failed, and goes once it
// stages again.
func TestStatusStagingFails(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root writes any folder")
	}
	cfg := testConfig(t)
	cfg.SyncInterval = 10 * time.Millisecond
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	db := openApp(t, name)
	r := startOn(t, db, cfg)
	if _, err := syncDB(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	dir := r.c.Dir()
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(dir, 0o755)
	run(t, db, "INSERT INTO t VALUES (1)")
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if s, _ := Status(db); s.Err != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Status.Err is nil while no step can stage")
		}
	}
	os.Chmod(dir, 0o755)
	if _, err := syncDB(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		s, _ := Status(db)
		if s.Err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Status.Err once steps stage again: %v", s.Err)
		}
	}
}
