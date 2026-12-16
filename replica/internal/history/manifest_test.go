// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"slices"
	"testing"
)

// TestManifestDelta: a head names the files of its base manifest less Gone,
// and the files of Recent. Rebase writes them into a new base manifest.
func TestManifestDelta(t *testing.T) {
	base := example() // the snapshot at 1, an L1 of 2 to 120, a run of 2 to 200
	snap, l1 := base.Manifest.Files[0], base.Manifest.Files[1]
	next := file(1, L1, 121, 160, 4)
	l2 := file(1, L2, 2, 160, 5)

	m := base.clone()
	if got := m.Files(); !slices.Equal(got, base.Manifest.Files) {
		t.Fatalf("no delta: %v", got)
	}
	m.Head.Recent = []File{next}
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	if got, want := m.Files(), []File{snap, l1, next}; !slices.Equal(got, want) {
		t.Fatalf("recent: got %v, want %v", got, want)
	}
	m.Head.Recent = []File{l2, next}
	m.Head.Gone = []Key{l1.Key()}
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	if got, want := m.Files(), []File{snap, l2, next}; !slices.Equal(got, want) {
		t.Fatalf("recent and gone: got %v, want %v", got, want)
	}
	if !slices.Equal(m.Manifest.Files, base.Manifest.Files) {
		t.Fatal("Files changed the base")
	}

	// The bytes of the head hold the delta, and only one form of it.
	b, err := EncodeHead(m.Head)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(b, []byte(`"recent":[{"epoch":1,"level":2,"min":2,"max":160,"n":5,"full":false,`)) ||
		!bytes.Contains(b, []byte(`"gone":[{"epoch":1,"level":1,"min":2,"max":120,"n":2}],"prev":`)) {
		t.Fatalf("delta: %s", b)
	}
	got, err := DecodeHead(b)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got.Recent, m.Head.Recent) || !slices.Equal(got.Gone, m.Head.Gone) {
		t.Fatalf("decoded recent %v, gone %v", got.Recent, got.Gone)
	}
	none, err := EncodeHead(base.Head)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(none, []byte(`"recent"`)) || bytes.Contains(none, []byte(`"gone"`)) {
		t.Fatalf("an empty delta is left out: %s", none)
	}
	for _, b := range [][]byte{
		bytes.Replace(none, []byte(`,"prev":`), []byte(`,"recent":[],"prev":`), 1),
		bytes.Replace(none, []byte(`,"prev":`), []byte(`,"gone":[],"prev":`), 1),
	} {
		if _, err := DecodeHead(resum(b)); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v, want ErrCorrupt", b, err)
		}
	}

	// A delta that does not fit its base.
	l0 := file(1, L1, 121, 160, 4)
	l0.Level = L0
	late := file(2, L1, 121, 160, 4)
	past := file(1, L1, 121, 201, 4)
	snap2 := file(1, Snapshot, 1, 150, 6)
	bad := map[string]func(*Meta){
		"gone not in the base":    func(m *Meta) { m.Head.Gone = []Key{next.Key()} },
		"recent in the base":      func(m *Meta) { m.Head.Recent = []File{l1} },
		"recent and gone":         func(m *Meta) { m.Head.Recent, m.Head.Gone = []File{l1}, []Key{l1.Key()} },
		"recent out of order":     func(m *Meta) { m.Head.Recent = []File{next, l2} },
		"recent twice":            func(m *Meta) { m.Head.Recent = []File{next, next} },
		"gone out of order":       func(m *Meta) { m.Head.Gone = []Key{l1.Key(), snap.Key()} },
		"gone twice":              func(m *Meta) { m.Head.Gone = []Key{l1.Key(), l1.Key()} },
		"gone a log key":          func(m *Meta) { m.Head.Gone = []Key{{Kind: KeyLog, Seq: 3}} },
		"gone a manifest":         func(m *Meta) { m.Head.Gone = []Key{{Kind: KeyManifest, Epoch: 1, N: 3}} },
		"recent level 0":          func(m *Meta) { m.Head.Recent = []File{l0} },
		"recent of a later epoch": func(m *Meta) { m.Head.Recent = []File{late} },
		"recent past the end":     func(m *Meta) { m.Head.Recent = []File{past} },
		"snapshot with no mark":   func(m *Meta) { m.Head.Recent = []File{snap2} },
		"gone the snapshot":       func(m *Meta) { m.Head.Gone = []Key{snap.Key()} },
		"delta with no manifest": func(m *Meta) {
			m.Head.Manifest, m.Manifest = nil, Manifest{}
			m.Head.Recent = []File{next}
		},
		"gone with no manifest": func(m *Meta) {
			m.Head.Manifest, m.Manifest = nil, Manifest{}
			m.Head.Gone = []Key{l1.Key()}
		},
	}
	for name, change := range bad {
		m := base.clone()
		change(&m)
		if err := m.Validate(); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v, want ErrInvalid", name, err)
		}
	}

	// The rules a head breaks on its own, with no manifest to look at.
	for name, change := range map[string]func(*Head){
		"recent and gone":   func(h *Head) { h.Recent, h.Gone = []File{next}, []Key{next.Key()} },
		"no manifest":       func(h *Head) { h.Manifest, h.Recent = nil, []File{next} },
		"gone, no manifest": func(h *Head) { h.Manifest, h.Gone = nil, []Key{l1.Key()} },
	} {
		h := base.clone().Head
		change(&h)
		if _, err := EncodeHead(h); !errors.Is(err, ErrInvalid) {
			t.Errorf("head with %s: %v, want ErrInvalid", name, err)
		}
	}

	// Rebase: a new base manifest of the files named, and no delta.
	m = base.clone()
	m.Head.Recent = []File{l2, next}
	m.Head.Gone = []Key{l1.Key()}
	r, raw, err := m.Rebase(1, 9)
	if err != nil {
		t.Fatal(err)
	}
	sum := Digest(sha256.Sum256(raw))
	if r.Head.Recent != nil || r.Head.Gone != nil || *r.Head.Manifest != (ManifestRef{Epoch: 1, N: 9, SHA256: sum}) {
		t.Fatalf("rebased head: recent %v, gone %v, manifest %+v", r.Head.Recent, r.Head.Gone, r.Head.Manifest)
	}
	if want := []File{snap, l2, next}; !slices.Equal(r.Manifest.Files, want) || !slices.Equal(r.Files(), want) {
		t.Fatalf("rebased files %v", r.Manifest.Files)
	}
	if dm, err := DecodeManifest(raw, sum); err != nil || !slices.Equal(dm.Files, r.Manifest.Files) || dm.Replica != testReplica {
		t.Fatalf("rebased manifest bytes: %v %v", dm, err)
	}
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
	if len(m.Head.Recent) != 2 || len(m.Head.Gone) != 1 || m.Head.Manifest.N != 3 {
		t.Fatal("Rebase changed its input")
	}
	broken := m.clone()
	broken.Head.Gone = []Key{next.Key()}
	if _, _, err := broken.Rebase(1, 9); !errors.Is(err, ErrInvalid) {
		t.Fatalf("rebase of an invalid version: %v", err)
	}
	if _, _, err := m.Rebase(2, 9); !errors.Is(err, ErrInvalid) {
		t.Fatalf("rebase to an epoch past the head's: %v", err)
	}
}

// WithFiles names a list of files by the delta over the manifest, which
// Files gives back, and a list with the files of the manifest has none.
func TestWithFiles(t *testing.T) {
	base := example()
	snap, l1 := base.Manifest.Files[0], base.Manifest.Files[1]
	next := file(1, L1, 121, 160, 4)
	l2 := file(1, L2, 2, 160, 5)
	for _, c := range []struct {
		name         string
		files        []File
		recent, gone int
	}{
		{"the manifest", []File{l1, snap}, 0, 0},
		{"one more", []File{next, snap, l1}, 1, 0},
		{"an L2 for an L1", []File{snap, l2, next}, 2, 1},
	} {
		m := base.WithFiles(slices.Clone(c.files))
		if err := m.Validate(); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		want := slices.Clone(c.files)
		slices.SortFunc(want, compareFiles)
		if got := m.Files(); !slices.Equal(got, want) {
			t.Errorf("%s: files %v, want %v", c.name, got, want)
		}
		if len(m.Head.Recent) != c.recent || len(m.Head.Gone) != c.gone {
			t.Errorf("%s: recent %v, gone %v", c.name, m.Head.Recent, m.Head.Gone)
		}
	}
}
