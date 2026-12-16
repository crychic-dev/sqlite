// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/liustack/sqlite/replica/internal/lsr"
)

// Format is the format of the head and of the manifest.
const Format = 2

var (
	// ErrCorrupt is the error of a head or a manifest that does not decode:
	// not JSON of the format, not in the one byte form Encode gives, a sum
	// or a SHA-256 that does not match, or a rule of Validate broken.
	ErrCorrupt = errors.New("history: corrupt")
	// ErrOtherManifest is under ErrCorrupt when a manifest is not the one the
	// head names: its SHA-256 is another.
	ErrOtherManifest = errors.New("history: not the manifest the head names")
	// ErrInvalid is the error of a version that breaks a rule of Validate.
	ErrInvalid = errors.New("history: invalid")
)

// Head is the head object, <path>/head: the one object of the replica that
// is written over, and only by compare and swap. The versions of the head
// are the history of the replica.
type Head struct {
	Format  int
	Replica ID
	Version uint64 // one more in each version, from 1
	Epoch   uint64 // of the writer of this version, the largest so far
	Writer  Writer
	Runs    []Run  // in order of epoch and of TXID, the last is of Epoch
	Marks   []Mark // in order of TXID, one at most at a TXID
	// Floor is a sequence number of the log: a log key at or before it
	// may be deleted, or made again by a late write, and nobody reads it.
	// It only grows, and is at most End.Seq.
	Floor uint64
	End   Point // where the committed history ends
	// Manifest names the manifest. Every valid version has one, since it
	// names a snapshot and only a manifest names snapshots.
	Manifest *ManifestRef
	// Recent and Gone are the delta of the files named after the manifest:
	// the files named since (in the order of compareFiles), and the keys
	// of files of the manifest no longer named (in the order of
	// compareKeys). The version names the files Meta.Files gives.
	Recent []File
	Gone   []Key
	// Prev is the SHA-256 of the version before, zero in version 1. It is
	// there to look into what happened, not to decide anything.
	Prev Digest
}

// Writer says who wrote a version.
type Writer struct {
	Lineage ID // of the staging folder
	Process ID // random, of the process
	// Attempt is new in each attempt to write the head, so that no two
	// attempts are the same bytes, not even those of two clones of one
	// machine.
	Attempt ID
	Host    string
	PID     int64
	Started int64 // when the process started, Unix milliseconds
}

// Run is the log objects of an epoch the head names, by sequence number:
// the fences FLo to FHi, of epochs that grow, the last of them of Epoch,
// then the data objects Lo = FHi+1 to Hi, one for each TXID from TXID on
// (the TXID at sequence number x is TXID+x-Lo). Pre is the state at
// TXID-1, which the fences follow, Post the state of the last TXID. A run
// with Lo = Hi+1 holds no data object (it is empty), with FLo = Lo no
// fence: a new replica's epoch 1 has none, and the floor passes them.
//
// The open run, all of whose numbers are 0, is the last run of the
// version a start writes first (head one), which the second (head two)
// closes.
type Run struct {
	Epoch    uint64
	FLo, FHi uint64
	Lo, Hi   uint64
	TXID     uint64
	Pre      lsr.State
	Post     lsr.State
}

// Open says r is the open run.
func (r Run) Open() bool { return r.FLo == 0 }

// Empty says the run names no data object.
func (r Run) Empty() bool { return r.Open() || r.Lo > r.Hi }

// First is the TXID of the first data object of the run: the one after its
// Pre.
func (r Run) First() uint64 { return r.TXID }

// Last is the TXID of the last data object of the run, the one of its
// Post: First-1 in an empty run.
func (r Run) Last() uint64 { return r.TXID + r.Hi - r.Lo }

// Has says the run names the data object of txid.
func (r Run) Has(txid uint64) bool { return !r.Open() && r.First() <= txid && txid <= r.Last() }

// NewRun is the empty run of epoch after end, with no fence: the run of
// the first version (epoch 1 after the snapshot of TXID 1, from sequence
// number 1). Every later epoch begins with its fence (HeadTwo).
func NewRun(epoch uint64, end Point) Run {
	s := end.Seq + 1
	return Run{Epoch: epoch, FLo: s, FHi: s - 1, Lo: s, Hi: s - 1, TXID: end.TXID + 1, Pre: end.State, Post: end.State}
}

// To is r ending at txid, in state post.
func (r Run) To(txid uint64, post lsr.State) Run {
	r.Hi, r.Post = r.Lo+txid-r.TXID, post
	return r
}

// From is r starting at txid, after the state pre: the data objects before
// it are no longer named, nor the fences, which come before them. From the
// TXID it starts at, r stays as it is.
func (r Run) From(txid uint64, pre lsr.State) Run {
	if txid != r.TXID {
		r.Lo += txid - r.TXID
		r.FLo, r.FHi, r.TXID = r.Lo, r.Lo-1, txid
	}
	r.Pre = pre
	return r
}

// Append moves the end of h on by one TXID, a data object of the run of
// its epoch, the last, to the state post, whose last commit was at time.
func (h *Head) Append(post lsr.State, time int64) {
	i := len(h.Runs) - 1
	t := h.End.TXID + 1
	h.Runs[i] = h.Runs[i].To(t, post)
	h.End = Point{Seq: h.Runs[i].Hi, TXID: t, State: post, Time: time}
}

// SetFloor puts the floor of h where its runs begin: the runs cover the
// sequence numbers after the floor up to the end. With no run but the open
// one, the floor is at the end.
func (h *Head) SetFloor() {
	h.Floor = h.End.Seq
	if len(h.Runs) > 0 && !h.Runs[0].Open() {
		h.Floor = h.Runs[0].FLo - 1
	}
}

// TXIDAt is the TXID of the history at sequence number seq, from the floor
// to the end: that of the data object at seq, or, at a fence and at the
// floor, the one before the first data object of its run. h is valid.
func (h Head) TXIDAt(seq uint64) (uint64, bool) {
	if seq < h.Floor || seq > h.End.Seq {
		return 0, false
	}
	for _, r := range h.Runs {
		if r.Open() || seq > r.Hi {
			continue
		}
		if seq < r.Lo {
			return r.TXID - 1, true
		}
		return r.TXID + seq - r.Lo, true
	}
	return h.End.TXID, true // no closed run: the floor is the end
}

// SeqOf is the last sequence number at which the history is at txid: its
// data object, or the last fence after it. h is valid.
func (h Head) SeqOf(txid uint64) (uint64, bool) {
	for i := len(h.Runs) - 1; i >= 0; i-- {
		r := h.Runs[i]
		switch {
		case r.Open():
		case r.Has(txid):
			return r.Lo + txid - r.TXID, true
		case txid == r.TXID-1:
			return r.FHi, true
		}
	}
	if txid == h.End.TXID {
		return h.End.Seq, true // no closed run
	}
	return 0, false
}

// Span is the epochs From to To-1 that ended at the TXID of a start mark,
// To being the epoch that began after it. The zero Span is no start.
type Span struct{ From, To uint64 }

// Mark is a TXID of the history and its state that merging never crosses.
// Kinds:
//   - Snapshot: a snapshot named by the manifest ends at TXID.
//   - Full: the file after TXID (min TXID+1) is a full file.
//   - Start: epochs ended and began at TXID.
type Mark struct {
	TXID     uint64
	State    lsr.State
	Snapshot bool
	Full     bool
	Start    Span
}

// Point is a TXID, its state and the wall time of its last commit (Unix
// milliseconds). Seq is the sequence number of the log object it is at,
// 0 before the first: at a fence, TXID and State are those the fence
// follows.
type Point struct {
	Seq   uint64
	TXID  uint64
	State lsr.State
	Time  int64
}

// ManifestRef names a manifest. It holds what the key is made of, not the
// key (Layout.Manifest(Epoch, N)), as the manifest does for its files, so
// that the head does not hold the path of the replica.
type ManifestRef struct {
	Epoch, N uint64
	SHA256   Digest // of the whole object
}

// Meta is one version of the history: a head and the manifest it names, or
// the zero Manifest when it names none. A reader's metadata (WithTail)
// also holds the times of the data objects of the tail, which no head has.
type Meta struct {
	Head     Head
	Manifest Manifest

	times map[uint64]int64 // of the tail's data objects, by TXID
}

// The JSON of the head and the manifest. Fields go out in the order they
// are declared, with no space, so that one value has one byte form.

type jsonState struct {
	Sum      jsonHash `json:"sum"`
	Pages    uint32   `json:"pages"`
	PageSize uint32   `json:"page_size"`
}

// jsonHash is an lsr.Hash as 32 lower case hex digits.
type jsonHash lsr.Hash

func (h jsonHash) MarshalText() ([]byte, error) { return []byte(lsr.Hash(h).String()), nil }

func (h *jsonHash) UnmarshalText(b []byte) error {
	var id ID
	if err := id.UnmarshalText(b); err != nil {
		return err
	}
	for i := 0; i < 8; i++ {
		h.Hi = h.Hi<<8 | uint64(id[i])
		h.Lo = h.Lo<<8 | uint64(id[8+i])
	}
	return nil
}

func toJSONState(s lsr.State) jsonState {
	return jsonState{Sum: jsonHash(s.Sum), Pages: s.Pages, PageSize: s.PageSize}
}

func (s jsonState) state() lsr.State {
	return lsr.State{Sum: lsr.Hash(s.Sum), Pages: s.Pages, PageSize: s.PageSize}
}

type jsonWriter struct {
	Lineage ID     `json:"lineage"`
	Process ID     `json:"process"`
	Attempt ID     `json:"attempt"`
	Host    string `json:"host"`
	PID     int64  `json:"pid"`
	Started int64  `json:"started"`
}

type jsonRun struct {
	Epoch uint64    `json:"epoch"`
	FLo   uint64    `json:"flo"`
	FHi   uint64    `json:"fhi"`
	Lo    uint64    `json:"lo"`
	Hi    uint64    `json:"hi"`
	TXID  uint64    `json:"txid"`
	Pre   jsonState `json:"pre"`
	Post  jsonState `json:"post"`
}

type jsonSpan struct {
	From uint64 `json:"from"`
	To   uint64 `json:"to"`
}

type jsonKinds struct {
	Snapshot bool      `json:"snapshot,omitempty"`
	Full     bool      `json:"full,omitempty"`
	Start    *jsonSpan `json:"start,omitempty"`
}

type jsonMark struct {
	TXID  uint64    `json:"txid"`
	State jsonState `json:"state"`
	Kinds jsonKinds `json:"kinds"`
}

type jsonPoint struct {
	Seq   uint64    `json:"seq,omitempty"`
	TXID  uint64    `json:"txid"`
	State jsonState `json:"state"`
	Time  int64     `json:"time"`
}

type jsonRef struct {
	Epoch  uint64 `json:"epoch"`
	N      uint64 `json:"n"`
	SHA256 Digest `json:"sha256"`
}

type jsonHead struct {
	Format   int        `json:"format"`
	Replica  ID         `json:"replica"`
	Version  uint64     `json:"version"`
	Epoch    uint64     `json:"epoch"`
	Writer   jsonWriter `json:"writer"`
	Runs     []jsonRun  `json:"runs"`
	Marks    []jsonMark `json:"marks"`
	Floor    uint64     `json:"floor,omitempty"`
	End      jsonPoint  `json:"end"`
	Manifest *jsonRef   `json:"manifest,omitempty"`
	Recent   []jsonFile `json:"recent,omitempty"`
	Gone     []jsonKey  `json:"gone,omitempty"`
	Prev     *Digest    `json:"prev,omitempty"`
	// Sum is the SHA-256 of the same JSON without the field sum.
	Sum *Digest `json:"sum,omitempty"`
}

func (h Head) toJSON() jsonHead {
	w := h.Writer
	j := jsonHead{
		Format: h.Format, Replica: h.Replica, Version: h.Version, Epoch: h.Epoch,
		Writer: jsonWriter{Lineage: w.Lineage, Process: w.Process, Attempt: w.Attempt, Host: w.Host, PID: w.PID, Started: w.Started},
		Runs:   make([]jsonRun, 0, len(h.Runs)),
		Marks:  make([]jsonMark, 0, len(h.Marks)),
		Floor:  h.Floor,
		End:    jsonPoint{Seq: h.End.Seq, TXID: h.End.TXID, State: toJSONState(h.End.State), Time: h.End.Time},
	}
	for _, r := range h.Runs {
		j.Runs = append(j.Runs, jsonRun{Epoch: r.Epoch, FLo: r.FLo, FHi: r.FHi, Lo: r.Lo, Hi: r.Hi, TXID: r.TXID,
			Pre: toJSONState(r.Pre), Post: toJSONState(r.Post)})
	}
	for _, m := range h.Marks {
		k := jsonKinds{Snapshot: m.Snapshot, Full: m.Full}
		if m.Start != (Span{}) {
			k.Start = &jsonSpan{From: m.Start.From, To: m.Start.To}
		}
		j.Marks = append(j.Marks, jsonMark{TXID: m.TXID, State: toJSONState(m.State), Kinds: k})
	}
	if r := h.Manifest; r != nil {
		j.Manifest = &jsonRef{Epoch: r.Epoch, N: r.N, SHA256: r.SHA256}
	}
	for _, f := range h.Recent {
		j.Recent = append(j.Recent, toJSONFile(f))
	}
	for _, k := range h.Gone {
		j.Gone = append(j.Gone, jsonKey{Epoch: k.Epoch, Level: k.Level, Min: k.Min, Max: k.Max, N: k.N})
	}
	if h.Prev != (Digest{}) {
		p := h.Prev
		j.Prev = &p
	}
	return j
}

func (j jsonHead) head() Head {
	w := j.Writer
	h := Head{
		Format: j.Format, Replica: j.Replica, Version: j.Version, Epoch: j.Epoch,
		Writer: Writer{Lineage: w.Lineage, Process: w.Process, Attempt: w.Attempt, Host: w.Host, PID: w.PID, Started: w.Started},
		Floor:  j.Floor,
		End:    Point{Seq: j.End.Seq, TXID: j.End.TXID, State: j.End.State.state(), Time: j.End.Time},
	}
	for _, r := range j.Runs {
		h.Runs = append(h.Runs, Run{Epoch: r.Epoch, FLo: r.FLo, FHi: r.FHi, Lo: r.Lo, Hi: r.Hi, TXID: r.TXID,
			Pre: r.Pre.state(), Post: r.Post.state()})
	}
	for _, m := range j.Marks {
		k := Mark{TXID: m.TXID, State: m.State.state(), Snapshot: m.Kinds.Snapshot, Full: m.Kinds.Full}
		if s := m.Kinds.Start; s != nil {
			k.Start = Span{From: s.From, To: s.To}
		}
		h.Marks = append(h.Marks, k)
	}
	if r := j.Manifest; r != nil {
		h.Manifest = &ManifestRef{Epoch: r.Epoch, N: r.N, SHA256: r.SHA256}
	}
	// An empty list read is nil, and DecodeHead refuses the bytes, which
	// are not those of the head it reads.
	for _, f := range j.Recent {
		h.Recent = append(h.Recent, f.file())
	}
	for _, k := range j.Gone {
		h.Gone = append(h.Gone, Key{Kind: KeyFile, Epoch: k.Epoch, Level: k.Level, Min: k.Min, Max: k.Max, N: k.N})
	}
	if j.Prev != nil {
		h.Prev = *j.Prev
	}
	return h
}

// EncodeHead is h in its one byte form, with its sum. It refuses a head
// that breaks a rule of Head.Validate.
func EncodeHead(h Head) ([]byte, error) {
	if err := h.Validate(); err != nil {
		return nil, err
	}
	return encodeHead(h)
}

func encodeHead(h Head) ([]byte, error) {
	j := h.toJSON()
	body, err := json.Marshal(j)
	if err != nil {
		return nil, err
	}
	sum := Digest(sha256.Sum256(body))
	j.Sum = &sum
	return json.Marshal(j)
}

// DecodeHead reads a head. It takes only the bytes EncodeHead gives for
// some head: every field, in order, no other field, no space, the one way
// to write each value, the right sum. So a head is checked as it is, and
// two heads are the same exactly when their bytes are.
func DecodeHead(b []byte) (Head, error) {
	var j jsonHead
	if err := strictJSON(b, &j); err != nil {
		return Head{}, err
	}
	if j.Sum == nil {
		return Head{}, fmt.Errorf("%w: head: no sum", ErrCorrupt)
	}
	h := j.head()
	if err := h.Validate(); err != nil {
		return Head{}, fmt.Errorf("%w: head: %w", ErrCorrupt, err)
	}
	again, err := encodeHead(h)
	if err != nil {
		return Head{}, fmt.Errorf("%w: head: %w", ErrCorrupt, err)
	}
	if !bytes.Equal(again, b) {
		// The sum is checked here too: the bytes again carry the sum of
		// the head that was read.
		return Head{}, fmt.Errorf("%w: head: not in its byte form, or its sum does not match", ErrCorrupt)
	}
	return h, nil
}

// HeadDigest is the SHA-256 of the bytes of h, which the next version holds
// as its Prev.
func HeadDigest(h Head) (Digest, error) {
	b, err := EncodeHead(h)
	if err != nil {
		return Digest{}, err
	}
	return sha256.Sum256(b), nil
}

// strictJSON decodes one JSON value from b into v, with no unknown field
// and nothing after it.
func strictJSON(b []byte, v any) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return fmt.Errorf("%w: %w", ErrCorrupt, err)
	}
	if _, err := d.Token(); err != io.EOF {
		return fmt.Errorf("%w: data after the JSON value", ErrCorrupt)
	}
	return nil
}

// AddMark adds m to marks, in order of TXID, and gives a new list. A mark
// at the same TXID takes the kinds of m: they must be in the same state,
// and a start joins one that ends where it begins ({a, b} and {b, c} make
// {a, c}), so that a restart with nothing written moves To of the one mark
// on, and the marks do not grow with restarts.
func AddMark(marks []Mark, m Mark) ([]Mark, error) {
	if !m.Snapshot && !m.Full && m.Start == (Span{}) {
		return nil, fmt.Errorf("%w: mark at %d of no kind", ErrInvalid, m.TXID)
	}
	i, found := slices.BinarySearchFunc(marks, m.TXID, func(x Mark, t uint64) int {
		switch {
		case x.TXID < t:
			return -1
		case x.TXID > t:
			return 1
		}
		return 0
	})
	if !found {
		return slices.Insert(slices.Clone(marks), i, m), nil
	}
	old := marks[i]
	if old.State != m.State {
		return nil, fmt.Errorf("%w: mark at %d in state %v, not %v", ErrInvalid, m.TXID, m.State, old.State)
	}
	joined := old
	joined.Snapshot = old.Snapshot || m.Snapshot
	joined.Full = old.Full || m.Full
	switch {
	case m.Start == (Span{}):
	case old.Start == (Span{}):
		joined.Start = m.Start
	case old.Start.To == m.Start.From:
		joined.Start = Span{From: old.Start.From, To: m.Start.To}
	default:
		return nil, fmt.Errorf("%w: start %v at %d does not follow start %v", ErrInvalid, m.Start, m.TXID, old.Start)
	}
	out := slices.Clone(marks)
	out[i] = joined
	return out, nil
}
