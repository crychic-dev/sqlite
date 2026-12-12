// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/liustack/sqlite/replica/internal/lsr"
)

// Manifest is an object written once that names the merged files and the
// snapshots of a version of the history.
type Manifest struct {
	Format  int
	Replica ID
	Files   []File // in the order of compareFiles
}

// File is a merged file (level 1 or 2) or a snapshot (level 9).
type File struct {
	// Epoch, Level, Min, Max and N make its key (Layout.File).
	Epoch    uint64
	Level    int
	Min, Max uint64
	N        uint64
	Full     bool
	Pre      lsr.State // the state at Min-1
	Post     lsr.State // the state at Max
	Time     int64     // of its last commit, Unix milliseconds
	Made     int64     // when the writer put it in the store, Unix milliseconds
	Size     int64
	SHA256   Digest // of the whole object
}

// Key is what the key of f is made of.
func (f File) Key() Key {
	return Key{Kind: KeyFile, Epoch: f.Epoch, Level: f.Level, Min: f.Min, Max: f.Max, N: f.N}
}

// compareFiles is the order of the files of a manifest: by Min, Max,
// level, epoch and n. Two files of one key compare equal.
func compareFiles(a, b File) int {
	return cmp.Or(cmp.Compare(a.Min, b.Min), cmp.Compare(a.Max, b.Max), cmp.Compare(a.Level, b.Level),
		cmp.Compare(a.Epoch, b.Epoch), cmp.Compare(a.N, b.N))
}

type jsonFile struct {
	Epoch  uint64    `json:"epoch"`
	Level  int       `json:"level"`
	Min    uint64    `json:"min"`
	Max    uint64    `json:"max"`
	N      uint64    `json:"n"`
	Full   bool      `json:"full"`
	Pre    jsonState `json:"pre"`
	Post   jsonState `json:"post"`
	Time   int64     `json:"time"`
	Made   int64     `json:"made"`
	Size   int64     `json:"size"`
	SHA256 Digest    `json:"sha256"`
}

type jsonManifest struct {
	Format  int        `json:"format"`
	Replica ID         `json:"replica"`
	Files   []jsonFile `json:"files"`
}

// EncodeManifest is m in its one byte form, with the files in their order,
// and its SHA-256. It refuses a manifest that breaks a rule of
// Manifest.Validate.
func EncodeManifest(m Manifest) ([]byte, Digest, error) {
	m.Files = slices.Clone(m.Files)
	slices.SortFunc(m.Files, compareFiles)
	if err := m.Validate(); err != nil {
		return nil, Digest{}, err
	}
	b, err := encodeManifest(m)
	if err != nil {
		return nil, Digest{}, err
	}
	return b, sha256.Sum256(b), nil
}

func encodeManifest(m Manifest) ([]byte, error) {
	j := jsonManifest{Format: m.Format, Replica: m.Replica, Files: make([]jsonFile, 0, len(m.Files))}
	for _, f := range m.Files {
		j.Files = append(j.Files, jsonFile{Epoch: f.Epoch, Level: f.Level, Min: f.Min, Max: f.Max, N: f.N, Full: f.Full,
			Pre: toJSONState(f.Pre), Post: toJSONState(f.Post), Time: f.Time, Made: f.Made, Size: f.Size, SHA256: f.SHA256})
	}
	return json.Marshal(j)
}

// DecodeManifest reads a manifest whose SHA-256 must be sum. As DecodeHead,
// it takes only the bytes EncodeManifest gives.
func DecodeManifest(b []byte, sum Digest) (Manifest, error) {
	if got := Digest(sha256.Sum256(b)); got != sum {
		return Manifest{}, fmt.Errorf("%w: %w: SHA-256 %v, want %v", ErrCorrupt, ErrOtherManifest, got, sum)
	}
	var j jsonManifest
	if err := strictJSON(b, &j); err != nil {
		return Manifest{}, err
	}
	m := Manifest{Format: j.Format, Replica: j.Replica}
	for _, f := range j.Files {
		m.Files = append(m.Files, File{Epoch: f.Epoch, Level: f.Level, Min: f.Min, Max: f.Max, N: f.N, Full: f.Full,
			Pre: f.Pre.state(), Post: f.Post.state(), Time: f.Time, Made: f.Made, Size: f.Size, SHA256: f.SHA256})
	}
	if err := m.Validate(); err != nil {
		return Manifest{}, fmt.Errorf("%w: manifest: %w", ErrCorrupt, err)
	}
	again, err := encodeManifest(m)
	if err != nil || !bytes.Equal(again, b) {
		return Manifest{}, fmt.Errorf("%w: manifest: not in its byte form", ErrCorrupt)
	}
	return m, nil
}
