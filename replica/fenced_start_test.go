// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/replica/internal/headcas"
	"github.com/liustack/sqlite/replica/internal/history"
)

// A Start that fails before it reads the head reads the state file first:
// a write of the head a start before left, of unknown outcome, or a state
// file it cannot read, says the disk may have written (table five, row 3).
func TestStartFencedBeforeS2(t *testing.T) {
	cfg := testConfig(t)
	for _, c := range []struct {
		name  string
		state func(path string) error
		want  Fenced
	}{
		{"no state file", func(string) error { return nil }, HeadNotWritten},
		{"a state file with nothing pending", func(path string) error {
			return headcas.SaveState(path, headcas.State{Lineage: history.ID{1}, URL: cfg.store().URL})
		}, HeadNotWritten},
		{"a write pending", func(path string) error {
			return headcas.SaveState(path, headcas.State{Lineage: history.ID{1}, URL: cfg.store().URL, Attempts: [][]byte{[]byte("a write of the head")}})
		}, HeadMaybeWritten},
		{"a state file that does not read", func(path string) error {
			return os.WriteFile(path, []byte("{"), 0o600)
		}, HeadMaybeWritten},
	} {
		t.Run(c.name, func(t *testing.T) {
			name := filepath.Join(t.TempDir(), "x.db")
			db := openDB(t, name)
			if err := os.MkdirAll(filepath.Dir(headState(name)), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := c.state(headState(name)); err != nil {
				t.Fatal(err)
			}
			// No store: Start fails before it finds the database.
			_, err := start(context.Background(), db, Store{}, nil)
			if f := fencedOf(t, err); f != c.want {
				t.Fatalf("Fenced %v, want %v (%v)", f, c.want, err)
			}
		})
	}
}

// A Start whose copy into the empty database fails, after its head two,
// says it wrote the head: the writer before is fenced.
func TestStartFencedCaptureError(t *testing.T) {
	cfg := testConfig(t)
	history0(t, cfg)
	cfg = cfg.with(RestoreIfEmpty())
	name := filepath.Join(t.TempDir(), "app.db")
	db := openApp(t, name)
	hook := func(o *options) {
		o.restoredHook = func() {
			raw, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
			if err != nil {
				t.Error(err)
				return
			}
			defer raw.Close()
			if err := raw.Exec("CREATE TABLE z(x)"); err != nil {
				t.Error(err)
			}
		}
	}
	_, err := start(context.Background(), db, cfg.store(), append(cfg.options(), hook))
	if err == nil || !strings.Contains(err.Error(), "another program wrote to") {
		t.Fatalf("Start: %v, want the error of a database written to as it was filled", err)
	}
	if f := fencedOf(t, err); f != HeadWritten {
		t.Fatalf("Fenced %v, want %v", f, HeadWritten)
	}
}
