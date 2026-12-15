// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"crypto/sha256"
	"errors"
	"slices"
	"testing"

	"github.com/liustack/sqlite/replica/internal/lsr"
)

// clone is a deep copy of m, so that a case can change it.
func (m Meta) clone() Meta {
	c := m
	c.Head.Runs = slices.Clone(m.Head.Runs)
	c.Head.Marks = slices.Clone(m.Head.Marks)
	c.Head.Recent = slices.Clone(m.Head.Recent)
	c.Head.Gone = slices.Clone(m.Head.Gone)
	if m.Head.Manifest != nil {
		r := *m.Head.Manifest
		c.Head.Manifest = &r
	}
	c.Manifest.Files = slices.Clone(m.Manifest.Files)
	return c
}

// epochs is a valid Meta over three epochs: epoch 1 from the snapshot at
// 1 to 50, epoch 2 from 51 to 90 with a full file at 60, epoch 3 from 91
// to 140, a snapshot at 100, merged files that stop at the marks.
func epochs() Meta {
	full := file(2, L1, 60, 70, 4)
	full.Full = true
	full.Pre = st(59)
	m := Manifest{Format: Format, Replica: testReplica, Files: []File{
		file(1, Snapshot, 1, 1, 0),
		file(3, Snapshot, 1, 100, 5),
		file(1, L1, 2, 30, 1),
		file(2, L1, 51, 59, 2),
		full,
	}}
	h := Head{
		Format: Format, Replica: testReplica, Version: 9, Epoch: 3, Writer: testWriter,
		Runs: []Run{
			{Epoch: 1, Lo: 2, Hi: 50, Pre: st(1), Post: st(50)},
			{Epoch: 2, Lo: 51, Hi: 90, Pre: st(50), Post: st(90)},
			{Epoch: 3, Lo: 91, Hi: 140, Pre: st(90), Post: st(140)},
		},
		Marks: []Mark{
			{TXID: 1, State: st(1), Snapshot: true},
			{TXID: 50, State: st(50), Start: Span{From: 1, To: 2}},
			{TXID: 59, State: st(59), Full: true},
			{TXID: 90, State: st(90), Start: Span{From: 2, To: 3}},
			{TXID: 100, State: st(100), Snapshot: true},
		},
		End:      Point{TXID: 140, State: st(140), Time: 140_000},
		Manifest: &ManifestRef{Epoch: 3, N: 6, SHA256: Digest{6}},
		Prev:     Digest{1},
	}
	meta := Meta{Head: h, Manifest: m}
	seal(&meta)
	return meta
}

func TestValidateGood(t *testing.T) {
	for name, m := range map[string]Meta{"example": example(), "epochs": epochs()} {
		if err := m.Validate(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	// An empty run of the epoch, as an epoch begins.
	m := epochs()
	m.Head.Runs[2] = Run{Epoch: 3, Lo: 141, Hi: 140, Pre: st(140), Post: st(140)}
	if err := m.Validate(); err != nil {
		t.Errorf("empty run: %v", err)
	}
}

func TestValidateRefuses(t *testing.T) {
	cases := []struct {
		name   string
		change func(m *Meta)
	}{
		{"format", func(m *Meta) { m.Head.Format = 2 }},
		{"zero replica", func(m *Meta) { m.Head.Replica = ID{}; m.Manifest.Replica = ID{} }},
		{"version 0", func(m *Meta) { m.Head.Version = 0 }},
		{"epoch 0", func(m *Meta) { m.Head.Epoch = 0 }},
		{"no lineage", func(m *Meta) { m.Head.Writer.Lineage = ID{} }},
		{"no process", func(m *Meta) { m.Head.Writer.Process = ID{} }},
		{"no attempt", func(m *Meta) { m.Head.Writer.Attempt = ID{} }},
		{"host not UTF-8", func(m *Meta) { m.Head.Writer.Host = "a\xffb" }},
		{"end 0", func(m *Meta) { m.Head.End.TXID = 0 }},
		{"end page size", func(m *Meta) { m.Head.End.State.PageSize = 1000; m.Head.Runs[2].Post.PageSize = 1000 }},
		{"empty end with a sum", func(m *Meta) {
			m.Head.End.State = lsr.State{Sum: lsr.Hash{Lo: 5}, PageSize: 4096}
			m.Head.Runs[2].Post = m.Head.End.State
		}},
		{"run of epoch 0", func(m *Meta) { m.Head.Runs[0].Epoch = 0 }},
		{"no run", func(m *Meta) { m.Head.Runs = nil }},
		{"runs out of order", func(m *Meta) { m.Head.Runs[0], m.Head.Runs[1] = m.Head.Runs[1], m.Head.Runs[0] }},
		{"runs overlap", func(m *Meta) { m.Head.Runs[1].Lo = 50; m.Head.Runs[1].Pre = st(49) }},
		{"run lo 0", func(m *Meta) { m.Head.Runs[0].Lo = 0 }},
		{"run lo past hi", func(m *Meta) { m.Head.Runs[0].Lo = 52 }},
		{"past run empty", func(m *Meta) { m.Head.Runs[0].Lo = 51; m.Head.Runs[0].Pre = st(50) }},
		{"run of a later epoch", func(m *Meta) { m.Head.Runs[2].Epoch = 4 }},
		{"no run of the epoch", func(m *Meta) { m.Head.Runs[2].Epoch = 2; m.Head.Runs[1].Epoch = 1; m.Head.Runs[0].Epoch = 0 }},
		{"run of the epoch stops before the end", func(m *Meta) { m.Head.Runs[2].Hi = 139; m.Head.Runs[2].Post = st(139) }},
		{"run of the epoch ends in another state", func(m *Meta) { m.Head.Runs[2].Post = st(7) }},
		{"empty run changes the state", func(m *Meta) { m.Head.Runs[2] = Run{Epoch: 3, Lo: 141, Hi: 140, Pre: st(139), Post: st(140)} }},
		{"marks out of order", func(m *Meta) { m.Head.Marks[0], m.Head.Marks[1] = m.Head.Marks[1], m.Head.Marks[0] }},
		{"marks twice", func(m *Meta) { m.Head.Marks[2] = m.Head.Marks[1] }},
		{"mark 0", func(m *Meta) { m.Head.Marks = append([]Mark{{TXID: 0, State: st(0), Full: true}}, m.Head.Marks...) }},
		{"mark past the end", func(m *Meta) { m.Head.Marks = append(m.Head.Marks, Mark{TXID: 141, State: st(141), Full: true}) }},
		{"mark of no kind", func(m *Meta) { m.Head.Marks[2].Full = false }},
		{"full mark at the end", func(m *Meta) { m.Head.Marks = append(m.Head.Marks, Mark{TXID: 140, State: st(140), Full: true}) }},
		{"start to with no from", func(m *Meta) { m.Head.Marks[1].Start = Span{To: 2} }},
		{"start backwards", func(m *Meta) { m.Head.Marks[1].Start = Span{From: 2, To: 2} }},
		{"start past the epoch", func(m *Meta) { m.Head.Marks[3].Start = Span{From: 2, To: 4} }},
		{"manifest of epoch 0", func(m *Meta) { m.Head.Manifest.Epoch = 0 }},
		{"manifest of a later epoch", func(m *Meta) { m.Head.Manifest.Epoch = 4 }},
		{"manifest of another replica", func(m *Meta) { m.Manifest.Replica = ID{5} }},
		{"manifest of another format", func(m *Meta) { m.Manifest.Format = 2 }},
		{"files and no manifest", func(m *Meta) { m.Head.Manifest = nil }},
		{"level 3", func(m *Meta) { m.Manifest.Files[2].Level = 3 }},
		{"level 0", func(m *Meta) { m.Manifest.Files[2].Level = 0 }},
		{"file of a later epoch", func(m *Meta) { m.Manifest.Files[2].Epoch = 4 }},
		{"file of epoch 0", func(m *Meta) { m.Manifest.Files[2].Epoch = 0 }},
		{"file past the end", func(m *Meta) { m.Manifest.Files = append(m.Manifest.Files, file(3, L1, 141, 150, 9)) }},
		{"file min over max", func(m *Meta) { m.Manifest.Files[2].Min = 31 }},
		{"file size 0", func(m *Meta) { m.Manifest.Files[2].Size = 0 }},
		{"file page size", func(m *Meta) { m.Manifest.Files[2].Post.PageSize = 1000 }},
		{"page size changes in a file not full", func(m *Meta) { m.Manifest.Files[2].Post.PageSize = 1024 }},
		{"snapshot not full", func(m *Meta) { m.Manifest.Files[0].Full = false }},
		{"snapshot not from 1", func(m *Meta) { m.Manifest.Files[1].Min = 91; m.Manifest.Files[1].Pre = st(90) }},
		{"snapshot not from empty", func(m *Meta) { m.Manifest.Files[1].Pre = lsr.Empty(1024) }},
		{"merged file from 1 full from empty", func(m *Meta) {
			f := file(1, L1, 1, 1, 9)
			f.Full, f.Pre = true, lsr.Empty(4096)
			m.Manifest.Files = append(m.Manifest.Files, f)
		}},
		{"merged file from 1", func(m *Meta) { m.Manifest.Files[2].Min = 1; m.Manifest.Files[2].Pre = st(0) }},
		{"file twice", func(m *Meta) {
			m.Manifest.Files = append(m.Manifest.Files, m.Manifest.Files[2])
		}},
		{"snapshot with no mark", func(m *Meta) { m.Head.Marks[4].Snapshot = false; m.Head.Marks[4].Full = true }},
		{"mark with no snapshot", func(m *Meta) { m.Manifest.Files = slices.Delete(m.Manifest.Files, 1, 2) }},
		{"snapshot mark in another state", func(m *Meta) { m.Manifest.Files[1].Post = st(7) }},
		{"two states at a TXID", func(m *Meta) { m.Manifest.Files[3].Post = st(7) }},
		{"run pre against a mark", func(m *Meta) { m.Head.Runs[1].Pre = st(7) }},
		{"run post against a mark", func(m *Meta) { m.Head.Runs[0].Post = st(7) }},
		{"file pre against a mark", func(m *Meta) { m.Manifest.Files[4].Pre = st(7) }},
		{"merged file across a mark", func(m *Meta) {
			f := file(1, L2, 40, 55, 11)
			m.Manifest.Files = append(m.Manifest.Files, f)
		}},
		{"full mark before a file not full", func(m *Meta) { m.Manifest.Files[4].Full = false; m.Manifest.Files[4].Pre = st(59) }},
	}
	for _, c := range cases {
		m := epochs().clone()
		c.change(&m)
		seal(&m)
		// The files stay in their order, so that each case breaks one rule.
		slices.SortFunc(m.Manifest.Files, compareFiles)
		if err := m.Validate(); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v, want ErrInvalid", c.name, err)
		}
	}
}

// A run may end at the largest TXID.
func TestValidateLargestTXID(t *testing.T) {
	m := example()
	const top = ^uint64(0)
	m.Head.Runs[0].Hi, m.Head.Runs[0].Post = top, st(top)
	m.Head.End = Point{TXID: top, State: st(top), Time: 1}
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
}

// The head gives the SHA-256 of its manifest: a version whose manifest is
// not that one would not restore, since a restore reads the manifest and
// checks it.
func TestValidateManifestDigest(t *testing.T) {
	m := epochs()
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	m.Head.Manifest.SHA256[0] ^= 1
	if err := m.Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a head with the SHA-256 of another manifest: %v", err)
	}
}

// A manifest whose SHA-256 was computed is not encoded again, but only
// when its files are those that were hashed: other files under the same
// SHA-256, also the same slice changed in place since, fail as they did.
func TestValidateManifestDigestKept(t *testing.T) {
	m := epochs()
	// Files no other call hashed, so that Validate hashes these.
	m.Manifest.Files[0].Made++
	b, err := encodeManifest(m.Manifest)
	if err != nil {
		t.Fatal(err)
	}
	m.Head.Manifest.SHA256 = sha256.Sum256(b)
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	other := m.clone()
	other.Manifest.Files[len(other.Manifest.Files)-1].Made++
	if err := other.Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("other files under the SHA-256 of the manifest: %v", err)
	}
	m.Manifest.Files[0].Size++
	if err := m.Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("the files changed in place since they were hashed: %v", err)
	}
	m.Manifest.Files[0].Size--
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	m.Manifest.Replica[0] ^= 1
	m.Head.Replica = m.Manifest.Replica
	if err := m.Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("another replica under the SHA-256 of the manifest: %v", err)
	}
}
