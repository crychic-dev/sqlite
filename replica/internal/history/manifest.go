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
	"sync"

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

func toJSONFile(f File) jsonFile {
	return jsonFile{Epoch: f.Epoch, Level: f.Level, Min: f.Min, Max: f.Max, N: f.N, Full: f.Full,
		Pre: toJSONState(f.Pre), Post: toJSONState(f.Post), Time: f.Time, Made: f.Made, Size: f.Size, SHA256: f.SHA256}
}

func (f jsonFile) file() File {
	return File{Epoch: f.Epoch, Level: f.Level, Min: f.Min, Max: f.Max, N: f.N, Full: f.Full,
		Pre: f.Pre.state(), Post: f.Post.state(), Time: f.Time, Made: f.Made, Size: f.Size, SHA256: f.SHA256}
}

// jsonKey is the key of a file, as Gone holds it.
type jsonKey struct {
	Epoch uint64 `json:"epoch"`
	Level int    `json:"level"`
	Min   uint64 `json:"min"`
	Max   uint64 `json:"max"`
	N     uint64 `json:"n"`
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
	sum := Digest(sha256.Sum256(b))
	sums.add(m, sum)
	return b, sum, nil
}

func encodeManifest(m Manifest) ([]byte, error) {
	j := jsonManifest{Format: m.Format, Replica: m.Replica, Files: make([]jsonFile, 0, len(m.Files))}
	for _, f := range m.Files {
		j.Files = append(j.Files, toJSONFile(f))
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
		m.Files = append(m.Files, f.file())
	}
	if err := m.Validate(); err != nil {
		return Manifest{}, fmt.Errorf("%w: manifest: %w", ErrCorrupt, err)
	}
	again, err := encodeManifest(m)
	if err != nil || !bytes.Equal(again, b) {
		return Manifest{}, fmt.Errorf("%w: manifest: not in its byte form", ErrCorrupt)
	}
	sums.add(m, sum)
	return m, nil
}

// compareKeys is the order of the keys of files in Gone: that of
// compareFiles.
func compareKeys(a, b Key) int {
	return cmp.Or(cmp.Compare(a.Min, b.Min), cmp.Compare(a.Max, b.Max), cmp.Compare(a.Level, b.Level),
		cmp.Compare(a.Epoch, b.Epoch), cmp.Compare(a.N, b.N))
}

// Files are the files m names, in the order of compareFiles: those of its
// manifest but the keys of Gone, and those of Recent. The caller does not
// change the list, which is the manifest's own when there is no delta.
func (m Meta) Files() []File {
	h := m.Head
	if len(h.Recent) == 0 && len(h.Gone) == 0 {
		return m.Manifest.Files
	}
	out := make([]File, 0, len(m.Manifest.Files)-len(h.Gone)+len(h.Recent))
	for _, f := range m.Manifest.Files {
		if _, gone := slices.BinarySearchFunc(h.Gone, f.Key(), compareKeys); !gone {
			out = append(out, f)
		}
	}
	out = append(out, h.Recent...)
	slices.SortFunc(out, compareFiles)
	return out
}

// WithFiles is m naming files, which it takes as its own, by a delta
// over the manifest m names: Recent the files the manifest does not hold,
// Gone the keys of those of the manifest files does not hold. A file of
// the manifest is named as it is there.
func (m Meta) WithFiles(files []File) Meta {
	slices.SortFunc(files, compareFiles)
	n := m
	n.Head.Recent, n.Head.Gone = nil, nil
	in := map[Key]bool{}
	for _, f := range files {
		in[f.Key()] = true
		if _, ok := slices.BinarySearchFunc(m.Manifest.Files, f, compareFiles); !ok {
			n.Head.Recent = append(n.Head.Recent, f)
		}
	}
	for _, f := range m.Manifest.Files {
		if !in[f.Key()] {
			n.Head.Gone = append(n.Head.Gone, f.Key())
		}
	}
	return n
}

// Rebase is m with a new manifest, number n of epoch, that holds the files
// m names, and no delta, and the bytes of that manifest. Both m and the
// version it gives must be valid.
func (m Meta) Rebase(epoch, n uint64) (Meta, []byte, error) {
	if err := m.Validate(); err != nil {
		return Meta{}, nil, err
	}
	man := Manifest{Format: Format, Replica: m.Head.Replica, Files: slices.Clone(m.Files())}
	raw, sum, err := EncodeManifest(man)
	if err != nil {
		return Meta{}, nil, err
	}
	next := m.copyLists()
	next.Manifest = man
	next.Head.Manifest = &ManifestRef{Epoch: epoch, N: n, SHA256: sum}
	next.Head.Recent, next.Head.Gone = nil, nil
	if err := next.Validate(); err != nil {
		return Meta{}, nil, err
	}
	return next, raw, nil
}

// sums is the manifests whose SHA-256 the package computed last, each
// with a copy of its files of its own. The byte form is a function of the
// manifest, so a manifest equal to one here has its SHA-256: a version of
// the head that names the manifest of the version before, as most do, is
// not encoded and hashed again (Meta.Validate). It keeps a few, for the
// replicas of one process.
var sums = sumCache{m: map[Digest]Manifest{}}

const sumsKept = 8

type sumCache struct {
	mu sync.Mutex
	m  map[Digest]Manifest // never changed once in
}

// add notes that sum is the SHA-256 of the byte form of m.
func (c *sumCache) add(m Manifest, sum Digest) {
	m.Files = slices.Clone(m.Files)
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.m[sum]; ok {
		return
	}
	for k := range c.m {
		if len(c.m) < sumsKept {
			break
		}
		delete(c.m, k)
	}
	c.m[sum] = m
}

// has says sum is the SHA-256 of the byte form of m, as computed before.
// False says nothing.
func (c *sumCache) has(m Manifest, sum Digest) bool {
	c.mu.Lock()
	k, ok := c.m[sum]
	c.mu.Unlock()
	return ok && k.Format == m.Format && k.Replica == m.Replica && slices.Equal(k.Files, m.Files)
}

// sumOf is the SHA-256 of the byte form of m. It encodes m unless m is
// a manifest computed before whose SHA-256 is want.
func sumOf(m Manifest, want Digest) (Digest, error) {
	if sums.has(m, want) {
		return want, nil
	}
	b, err := encodeManifest(m)
	if err != nil {
		return Digest{}, err
	}
	sum := Digest(sha256.Sum256(b))
	sums.add(m, sum)
	return sum, nil
}
