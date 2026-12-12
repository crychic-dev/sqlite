// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package powerloss

import (
	"bytes"
	"math/rand/v2"
	"testing"
)

// write makes the file name hold b: made or emptied, then written. With
// sync, its bytes are synced.
func write(t *testing.T, d *Disk, seq int, name string, b []byte, sync bool) {
	t.Helper()
	d.Create(name)
	if err := d.Truncate(seq, name, 0); err != nil {
		t.Fatal(err)
	}
	if err := d.Write(seq, name, 0, b); err != nil {
		t.Fatal(err)
	}
	if sync {
		if err := d.Sync(name); err != nil {
			t.Fatal(err)
		}
	}
}

// TestRenameOver: a file renamed over another, with its bytes synced, is
// after a power loss the one before or the new one, whole, never none,
// whether or not the directory was synced after.
func TestRenameOver(t *testing.T) {
	old, new := bytes.Repeat([]byte("o"), 1500), bytes.Repeat([]byte("n"), 1500)
	for _, dirSync := range []bool{false, true} {
		d := Empty()
		write(t, d, 0, "state", old, true)
		if err := d.Rename("state", "f"); err != nil {
			t.Fatal(err)
		}
		d.SyncDir()
		write(t, d, 1, "state.tmp", new, true)
		if err := d.Rename("state.tmp", "f"); err != nil {
			t.Fatal(err)
		}
		if dirSync {
			d.SyncDir()
		}
		rng := rand.New(rand.NewPCG(1, 2))
		for range 200 {
			for kind := range Kinds {
				got, ok := d.Crash(kind, true, rng)["f"]
				switch {
				case !ok:
					t.Fatalf("directory synced %v, %s: f is not there", dirSync, KindNames[kind])
				case bytes.Equal(got, new), !dirSync && bytes.Equal(got, old):
				default:
					t.Fatalf("directory synced %v, %s: f holds %q", dirSync, KindNames[kind], got[:min(len(got), 20)])
				}
			}
		}
	}
}

// TestRenameUnsynced: a file renamed over another before its bytes are
// synced can be, after a power loss, empty, cut short or hold other bytes,
// even with the directory synced after.
func TestRenameUnsynced(t *testing.T) {
	old, new := bytes.Repeat([]byte("o"), 1500), bytes.Repeat([]byte("n"), 1500)
	d := Empty()
	write(t, d, 0, "f", old, true)
	d.SyncDir()
	write(t, d, 1, "f.tmp", new, false)
	if err := d.Rename("f.tmp", "f"); err != nil {
		t.Fatal(err)
	}
	d.SyncDir()
	rng := rand.New(rand.NewPCG(1, 2))
	var empty, short, other bool
	for range 200 {
		for kind := range Kinds {
			got := d.Crash(kind, true, rng)["f"]
			switch {
			case len(got) == 0:
				empty = true
			case len(got) < len(new) && bytes.HasPrefix(new, got):
				short = true
			case !bytes.Equal(got, new):
				other = true
			}
		}
	}
	if !empty || !short || !other {
		t.Fatalf("empty %v, cut short %v, other bytes %v: want each", empty, short, other)
	}
}
