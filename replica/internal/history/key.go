// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// The keys of a replica at <path> are
//
//	<path>/head                                              the head
//	<path>/<replica>/e/<epoch>/0/<TXID>.lsr                  a level 0 file
//	<path>/<replica>/e/<epoch>/<level>/<min>-<max>.<n>.lsr   a merged file (level 1, 2) or a snapshot (9)
//	<path>/<replica>/e/<epoch>/m/<n>.json                    a manifest
//	<path>/<replica>/log/<seq>                               a log object (data or fence), of every epoch
//	<path>/probe/<lineage>.<random>/<step>                   an object of the probe of the store
//
// Numbers are 16 lower case hex digits, IDs 32. n counts the objects a
// process makes. seq is the sequence number of a log object, from 1: one
// object a number, made with If-None-Match, so that the first writer to
// make it owns it.

// ErrKey is the error of a key that is not, in full, a key of this replica.
// Only keys that parse are ever deleted.
var ErrKey = errors.New("history: not a key of this replica")

// Levels of the files.
const (
	L0       = 0
	L1       = 1
	L2       = 2
	Snapshot = 9
)

// The steps of the probe of the store, each with its own key.
const (
	ProbePut          = "put"           // a new key with If-None-Match twice, one PUT
	ProbeMultipart    = "multipart"     // the same with multipart uploads
	ProbeMatchMissing = "match-missing" // If-Match on a key that is not there
	ProbeMatchRight   = "match-right"   // If-Match with the right ETag
	ProbeMatchWrong   = "match-wrong"   // If-Match with a wrong ETag
	ProbeGetChanged   = "get-changed"   // a conditional GET after a write sees it (P5)
	ProbeHashPart     = "hash-part"     // a part of a wrong SHA-256 is refused (P3)
	ProbeHashPut      = "hash-put"      // a PUT of a wrong SHA-256 is refused (P3)
)

// ProbeSteps are the steps of the probe.
var ProbeSteps = []string{ProbePut, ProbeMultipart, ProbeMatchMissing, ProbeMatchRight, ProbeMatchWrong,
	ProbeGetChanged, ProbeHashPart, ProbeHashPut}

// Layout gives the keys of one replica.
type Layout struct {
	// Path is where the replica is in the bucket, with no slash at either
	// end, as the replica URL gives it.
	Path    string
	Replica ID
}

// KeyKind says what an object of the replica is.
type KeyKind uint8

// Kinds of keys.
const (
	KeyL0       KeyKind = iota + 1 // a level 0 file
	KeyFile                        // a merged file or a snapshot
	KeyManifest                    // a manifest
	KeyLog                         // a log object
)

// Key is what a key of a replica says.
type Key struct {
	Kind  KeyKind
	Epoch uint64
	Level int    // 0 for a level 0 file, 1, 2 or 9 for a file, 0 for a manifest
	Min   uint64 // the TXIDs of a file, both the TXID of a level 0 file
	Max   uint64
	N     uint64 // of a file of level 1 and up, or of a manifest
	Seq   uint64 // of a log object, the only field of its key
}

func hex16(v uint64) string { return fmt.Sprintf("%016x", v) }

// Head is the key of the head.
func (l Layout) Head() string { return l.Path + "/head" }

// Epochs is the prefix of every data file and manifest of the replica.
func (l Layout) Epochs() string { return l.Path + "/" + l.Replica.String() + "/e/" }

func (l Layout) epoch(e uint64) string { return l.Epochs() + hex16(e) + "/" }

// Logs is the prefix of every log object of the replica.
func (l Layout) Logs() string { return l.Path + "/" + l.Replica.String() + "/log/" }

// Log is the key of the log object of sequence number seq.
func (l Layout) Log(seq uint64) string { return l.Logs() + hex16(seq) }

// L0 is the key of the level 0 file of TXID txid of epoch e.
func (l Layout) L0(e, txid uint64) string { return l.epoch(e) + "0/" + hex16(txid) + ".lsr" }

// File is the key of a merged file or a snapshot.
func (l Layout) File(e uint64, level int, min, max, n uint64) string {
	return fmt.Sprintf("%s%d/%s-%s.%s.lsr", l.epoch(e), level, hex16(min), hex16(max), hex16(n))
}

// Manifest is the key of the manifest n of epoch e.
func (l Layout) Manifest(e, n uint64) string { return l.epoch(e) + "m/" + hex16(n) + ".json" }

// Key is the key k says.
func (l Layout) Key(k Key) string {
	switch k.Kind {
	case KeyL0:
		return l.L0(k.Epoch, k.Min)
	case KeyFile:
		return l.File(k.Epoch, k.Level, k.Min, k.Max, k.N)
	case KeyManifest:
		return l.Manifest(k.Epoch, k.N)
	case KeyLog:
		return l.Log(k.Seq)
	}
	panic(fmt.Sprintf("history: key of kind %d", k.Kind))
}

// Parse reads a key of a data file, a manifest or a log object of this
// replica. A key that does not parse in full, or is of another replica, is
// ErrKey.
func (l Layout) Parse(key string) (Key, error) {
	bad := func(why string) (Key, error) { return Key{}, fmt.Errorf("%w: %q: %s", ErrKey, key, why) }
	if v, ok := strings.CutPrefix(key, l.Logs()); ok {
		seq, ok := parseHex16(v)
		if !ok || seq == 0 {
			return bad("log name")
		}
		return Key{Kind: KeyLog, Seq: seq}, nil
	}
	rest, ok := strings.CutPrefix(key, l.Epochs())
	if !ok {
		return bad("not under " + l.Epochs() + " or " + l.Logs())
	}
	parts := strings.Split(rest, "/")
	if len(parts) != 3 {
		return bad("not <epoch>/<level>/<name>")
	}
	e, ok := parseHex16(parts[0])
	if !ok || e == 0 {
		return bad("epoch")
	}
	name := parts[2]
	switch parts[1] {
	case "0":
		v, ok := strings.CutSuffix(name, ".lsr")
		txid, okn := parseHex16(v)
		if !ok || !okn || txid == 0 {
			return bad("level 0 name")
		}
		return Key{Kind: KeyL0, Epoch: e, Min: txid, Max: txid}, nil
	case "1", "2", "9":
		v, ok := strings.CutSuffix(name, ".lsr")
		// <min>-<max>.<n>: 16+1+16+1+16
		if !ok || len(v) != 50 || v[16] != '-' || v[33] != '.' {
			return bad("file name")
		}
		min, ok1 := parseHex16(v[:16])
		max, ok2 := parseHex16(v[17:33])
		n, ok3 := parseHex16(v[34:])
		if !ok1 || !ok2 || !ok3 || min == 0 || min > max {
			return bad("file name")
		}
		return Key{Kind: KeyFile, Epoch: e, Level: int(parts[1][0] - '0'), Min: min, Max: max, N: n}, nil
	case "m":
		v, ok := strings.CutSuffix(name, ".json")
		n, okn := parseHex16(v)
		if !ok || !okn {
			return bad("manifest name")
		}
		return Key{Kind: KeyManifest, Epoch: e, N: n}, nil
	}
	return bad("level")
}

// parseHex16 reads exactly 16 lower case hex digits.
func parseHex16(s string) (uint64, bool) {
	if len(s) != 16 {
		return 0, false
	}
	for i := 0; i < len(s); i++ {
		if c := s[i]; !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return 0, false
		}
	}
	v, err := strconv.ParseUint(s, 16, 64)
	return v, err == nil
}

// ProbeKey is the key of a step of a probe by the lineage lineage.
func ProbeKey(path string, lineage, random ID, step string) string {
	return path + "/probe/" + lineage.String() + "." + random.String() + "/" + step
}

// ParseProbe reads the key of a step of a probe by the lineage lineage,
// with one of ProbeSteps. Any other key is ErrKey, so that a probe deletes
// only its own lineage's objects, never another replica set under probe/.
func ParseProbe(path string, lineage ID, key string) (random ID, step string, err error) {
	rest, ok := strings.CutPrefix(key, path+"/probe/"+lineage.String()+".")
	if !ok {
		return ID{}, "", fmt.Errorf("%w: %q: not a probe of lineage %v", ErrKey, key, lineage)
	}
	r, step, ok := strings.Cut(rest, "/")
	if !ok || random.UnmarshalText([]byte(r)) != nil {
		return ID{}, "", fmt.Errorf("%w: %q: probe name", ErrKey, key)
	}
	for _, s := range ProbeSteps {
		if s == step {
			return random, step, nil
		}
	}
	return ID{}, "", fmt.Errorf("%w: %q: probe step", ErrKey, key)
}

// String is k for messages: epoch/level/min-max.n, log/seq.
func (k Key) String() string {
	switch k.Kind {
	case KeyLog:
		return fmt.Sprintf("log/%d", k.Seq)
	case KeyL0:
		return fmt.Sprintf("e%d/0/%d", k.Epoch, k.Min)
	case KeyManifest:
		return fmt.Sprintf("e%d/m/%d", k.Epoch, k.N)
	}
	return fmt.Sprintf("e%d/%d/%d-%d.%d", k.Epoch, k.Level, k.Min, k.Max, k.N)
}
