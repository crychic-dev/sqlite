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
	"strings"
	"testing"

	"github.com/liustack/sqlite/replica/internal/lsr"
)

// st is a made up state of TXID t.
func st(t uint64) lsr.State {
	return lsr.State{Sum: lsr.Hash{Hi: 7, Lo: t}, Pages: uint32(t%50) + 1, PageSize: 4096}
}

var testWriter = Writer{Lineage: ID{1}, Process: ID{2}, Attempt: ID{3}, Host: "db-1", PID: 42, Started: 1_700_000_000_000}

// file is a file of the manifest from min to max, with made up states.
func file(epoch uint64, level int, min, max, n uint64) File {
	f := File{Epoch: epoch, Level: level, Min: min, Max: max, N: n, Pre: st(min - 1), Post: st(max),
		Time: int64(max) * 1000, Made: int64(max)*1000 + 500, Size: 100, SHA256: Digest{byte(n), byte(max)}}
	if level == Snapshot {
		f.Full = true
		f.Pre = lsr.Empty(4096)
	}
	return f
}

// example is a snapshot at 1, a run of 2 to 200 and an L1 of 2 to 120:
// a restore of 200 takes the L1 to 120, then the run from 120.
func example() Meta {
	m := Manifest{Format: Format, Replica: testReplica, Files: []File{
		file(1, Snapshot, 1, 1, 0),
		file(1, L1, 2, 120, 2),
	}}
	h := Head{
		Format: Format, Replica: testReplica, Version: 5, Epoch: 1, Writer: testWriter,
		Runs:     []Run{txRun(1, 2, 200, st(1), st(200))},
		Marks:    []Mark{{TXID: 1, State: st(1), Snapshot: true}},
		End:      Point{Seq: 200 - 1, TXID: 200, State: st(200), Time: 200_000},
		Manifest: &ManifestRef{Epoch: 1, N: 3, SHA256: Digest{9}},
		Prev:     Digest{8},
	}
	meta := Meta{Head: h, Manifest: m}
	seal(&meta)
	return meta
}

func TestHeadRoundTrip(t *testing.T) {
	h := example().Head
	h.Manifest.SHA256 = Digest{9}
	b, err := EncodeHead(h)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeHead(b)
	if err != nil {
		t.Fatal(err)
	}
	b2, err := EncodeHead(got)
	if err != nil || !bytes.Equal(b, b2) {
		t.Fatalf("encodes again as\n%s\nnot\n%s (%v)", b2, b, err)
	}
	// The byte form is fixed: field order, no space.
	want := `{"format":2,"replica":"0123456789abcdeffedcba9876543210","version":5,"epoch":1,` +
		`"writer":{"lineage":"01000000000000000000000000000000","process":"02000000000000000000000000000000","attempt":"03000000000000000000000000000000","host":"db-1","pid":42,"started":1700000000000},` +
		`"runs":[{"epoch":1,"flo":1,"fhi":0,"lo":1,"hi":199,"txid":2,"pre":{"sum":"00000000000000070000000000000001","pages":2,"page_size":4096},"post":{"sum":"000000000000000700000000000000c8","pages":1,"page_size":4096}}],` +
		`"marks":[{"txid":1,"state":{"sum":"00000000000000070000000000000001","pages":2,"page_size":4096},"kinds":{"snapshot":true}}],` +
		`"end":{"seq":199,"txid":200,"state":{"sum":"000000000000000700000000000000c8","pages":1,"page_size":4096},"time":200000},` +
		`"manifest":{"epoch":1,"n":3,"sha256":"0900000000000000000000000000000000000000000000000000000000000000"},` +
		`"prev":"0800000000000000000000000000000000000000000000000000000000000000"`
	if !strings.HasPrefix(string(b), want+`,"sum":"`) {
		t.Fatalf("got\n%s\nwant it to start\n%s", b, want)
	}
	body := []byte(want + "}")
	sum := sha256.Sum256(body)
	if !bytes.HasSuffix(b, []byte(`"sum":"`+Digest(sum).String()+`"}`)) {
		t.Fatalf("sum is not the SHA-256 of the rest: %s", b)
	}
}

func TestHeadMarkKinds(t *testing.T) {
	h := example().Head
	h.Epoch = 3
	h.Runs[0].Epoch = 3
	h.Manifest = nil
	h.Marks = []Mark{
		{TXID: 1, State: st(1), Snapshot: true, Start: Span{From: 1, To: 3}},
		{TXID: 9, State: st(9), Full: true},
	}
	b, err := EncodeHead(h)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(b, []byte(`"kinds":{"snapshot":true,"start":{"from":1,"to":3}}`)) || !bytes.Contains(b, []byte(`"kinds":{"full":true}`)) {
		t.Fatalf("kinds: %s", b)
	}
	if bytes.Contains(b, []byte(`"manifest"`)) {
		t.Fatalf("no manifest is written: %s", b)
	}
	got, err := DecodeHead(b)
	if err != nil {
		t.Fatal(err)
	}
	if got.Manifest != nil || len(got.Marks) != 2 || got.Marks[0] != h.Marks[0] || got.Marks[1] != h.Marks[1] {
		t.Fatalf("got %+v", got)
	}
}

func TestHeadFirstVersion(t *testing.T) {
	h := example().Head
	h.Version = 1
	h.Prev = Digest{}
	b, err := EncodeHead(h)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(b, []byte(`"prev"`)) {
		t.Fatalf("version 1 has no prev: %s", b)
	}
	if _, err := DecodeHead(b); err != nil {
		t.Fatal(err)
	}
	h.Prev = Digest{1}
	if _, err := EncodeHead(h); !errors.Is(err, ErrInvalid) {
		t.Fatalf("version 1 with a prev: %v", err)
	}
	h.Version = 2
	h.Prev = Digest{}
	if _, err := EncodeHead(h); !errors.Is(err, ErrInvalid) {
		t.Fatalf("version 2 with no prev: %v", err)
	}
}

// resum sets the sum of a head again after b was changed.
func resum(b []byte) []byte {
	i := bytes.LastIndex(b, []byte(`,"sum":"`))
	if i < 0 {
		return b
	}
	body := append(bytes.Clone(b[:i]), '}')
	sum := sha256.Sum256(body)
	return append(bytes.Clone(b[:i]), `,"sum":"`+Digest(sum).String()+`"}`...)
}

func TestDecodeHeadRefuses(t *testing.T) {
	good, err := EncodeHead(example().Head)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeHead(resum(good)); err != nil {
		t.Fatalf("resum breaks a good head: %v", err)
	}
	replace := func(old, new string) []byte {
		if !bytes.Contains(good, []byte(old)) {
			t.Fatalf("%q not in the head", old)
		}
		return bytes.Replace(good, []byte(old), []byte(new), 1)
	}
	cases := map[string][]byte{
		"empty":           nil,
		"cut":             good[:len(good)-1],
		"bad sum":         replace(`"version":5`, `"version":6`),
		"trailing":        append(bytes.Clone(good), '\n'),
		"space":           resum(replace(`"version":5`, `"version": 5`)),
		"field order":     resum(replace(`{"format":2,"replica":"0123456789abcdeffedcba9876543210"`, `{"replica":"0123456789abcdeffedcba9876543210","format":2`)),
		"unknown field":   resum(replace(`"version":5`, `"version":5,"x":1`)),
		"duplicate field": resum(replace(`"version":5`, `"version":4,"version":5`)),
		"field case":      resum(replace(`"version":5`, `"Version":5`)),
		"upper hex":       resum(replace(`"replica":"0123456789abcdef`, `"replica":"0123456789ABCDEF`)),
		"escaped":         resum(replace(`"host":"db-1"`, `"host":"db`+"\\"+`u002d1"`)),
		"format 1":        resum(replace(`{"format":2`, `{"format":1`)),
		"null runs":       resum(replace(`"runs":[`, `"runs":null,"x":[`)),
		"no sum":          good[:bytes.LastIndex(good, []byte(`,"sum"`))],
		"invalid":         resum(replace(`"end":{"seq":199,"txid":200`, `"end":{"seq":199,"txid":199`)),
	}
	for name, b := range cases {
		if _, err := DecodeHead(b); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v, want ErrCorrupt", name, err)
		}
	}
}

func TestManifestRoundTrip(t *testing.T) {
	m := example().Manifest
	// Encode puts the files in their order whatever order they come in.
	m.Files[0], m.Files[1] = m.Files[1], m.Files[0]
	b, sum, err := EncodeManifest(m)
	if err != nil {
		t.Fatal(err)
	}
	if sum != Digest(sha256.Sum256(b)) {
		t.Fatal("the SHA-256 is not of the bytes")
	}
	if m.Files[0].Level != L1 {
		t.Fatal("Encode changed the files it was given")
	}
	got, err := DecodeManifest(b, sum)
	if err != nil {
		t.Fatal(err)
	}
	if got.Files[0].Level != Snapshot || got.Files[1].Level != L1 || got.Files[1] != m.Files[0] {
		t.Fatalf("got %+v", got)
	}
	want := `{"format":2,"replica":"0123456789abcdeffedcba9876543210","files":[` +
		`{"epoch":1,"level":9,"min":1,"max":1,"n":0,"full":true,"pre":{"sum":"00000000000000000000000000000000","pages":0,"page_size":4096},"post":{"sum":"00000000000000070000000000000001","pages":2,"page_size":4096},"time":1000,"made":1500,"size":100,"sha256":"0001000000000000000000000000000000000000000000000000000000000000"},`
	if !strings.HasPrefix(string(b), want) {
		t.Fatalf("got\n%s\nwant it to start\n%s", b, want)
	}
	if _, err := DecodeManifest(b, Digest{1}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("a wrong SHA-256: %v", err)
	}
	empty := Manifest{Format: Format, Replica: testReplica}
	b, sum, err = EncodeManifest(empty)
	if err != nil || string(b) != `{"format":2,"replica":"0123456789abcdeffedcba9876543210","files":[]}` {
		t.Fatalf("empty: %s %v", b, err)
	}
	if _, err := DecodeManifest(b, sum); err != nil {
		t.Fatal(err)
	}
}

func TestDecodeManifestRefuses(t *testing.T) {
	good, _, err := EncodeManifest(example().Manifest)
	if err != nil {
		t.Fatal(err)
	}
	replace := func(old, new string) []byte {
		if !bytes.Contains(good, []byte(old)) {
			t.Fatalf("%q not in the manifest", old)
		}
		return bytes.Replace(good, []byte(old), []byte(new), 1)
	}
	snapshot := `{"epoch":1,"level":9,"min":1,"max":1,"n":0,"full":true,"pre":{"sum":"00000000000000000000000000000000","pages":0,"page_size":4096},"post":{"sum":"00000000000000070000000000000001","pages":2,"page_size":4096},"time":1000,"made":1500,"size":100,"sha256":"0001000000000000000000000000000000000000000000000000000000000000"}`
	cases := map[string][]byte{
		"empty":       nil,
		"trailing":    append(bytes.Clone(good), ' '),
		"unknown":     replace(`"files":[`, `"x":0,"files":[`),
		"level 3":     replace(`"level":1,`, `"level":3,`),
		"null files":  []byte(`{"format":2,"replica":"0123456789abcdeffedcba9876543210","files":null}`),
		"zero size":   replace(`"size":100,"sha256":"0278`, `"size":0,"sha256":"0278`),
		"min over":    replace(`"min":2,"max":120`, `"min":121,"max":120`),
		"bad replica": replace(`"replica":"0123456789abcdeffedcba9876543210"`, `"replica":"0000000000000000000000000000000x"`),
	}
	// The files out of order.
	l1 := string(good[bytes.Index(good, []byte(snapshot))+len(snapshot)+1 : len(good)-2])
	cases["order"] = []byte(`{"format":2,"replica":"0123456789abcdeffedcba9876543210","files":[` + l1 + "," + snapshot + `]}`)
	cases["duplicate"] = []byte(`{"format":2,"replica":"0123456789abcdeffedcba9876543210","files":[` + snapshot + "," + snapshot + "," + l1 + `]}`)
	for name, b := range cases {
		if _, err := DecodeManifest(b, Digest(sha256.Sum256(b))); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v, want ErrCorrupt", name, err)
		}
	}
}

func TestAddMark(t *testing.T) {
	ms := []Mark{{TXID: 1, State: st(1), Snapshot: true}, {TXID: 9, State: st(9), Start: Span{From: 1, To: 2}}}
	cases := []struct {
		name string
		add  Mark
		want []Mark
		err  bool
	}{
		{"new at the end", Mark{TXID: 12, State: st(12), Full: true},
			append(append([]Mark{}, ms...), Mark{TXID: 12, State: st(12), Full: true}), false},
		{"new between", Mark{TXID: 5, State: st(5), Snapshot: true},
			[]Mark{ms[0], {TXID: 5, State: st(5), Snapshot: true}, ms[1]}, false},
		{"kind joins", Mark{TXID: 1, State: st(1), Full: true},
			[]Mark{{TXID: 1, State: st(1), Snapshot: true, Full: true}, ms[1]}, false},
		{"start grows", Mark{TXID: 9, State: st(9), Start: Span{From: 2, To: 3}},
			[]Mark{ms[0], {TXID: 9, State: st(9), Start: Span{From: 1, To: 3}}}, false},
		{"start that does not follow", Mark{TXID: 9, State: st(9), Start: Span{From: 3, To: 4}}, nil, true},
		{"other state", Mark{TXID: 1, State: st(2), Full: true}, nil, true},
		{"no kind", Mark{TXID: 4, State: st(4)}, nil, true},
	}
	for _, c := range cases {
		got, err := AddMark(ms, c.add)
		if c.err {
			if err == nil {
				t.Errorf("%s: no error", c.name)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if len(got) != len(c.want) {
			t.Errorf("%s: got %+v", c.name, got)
			continue
		}
		for i := range got {
			if got[i] != c.want[i] {
				t.Errorf("%s: got %+v", c.name, got)
				break
			}
		}
	}
	if ms[0].Full || ms[1].Start.To != 2 {
		t.Fatal("AddMark changed its input")
	}
}

// seal sets the floor where the runs begin, and the SHA-256 the head gives
// its manifest to that of the manifest, so that a test can change the runs
// and the files and stay valid. A manifest that does not encode keeps the
// SHA-256 it had.
func seal(m *Meta) {
	m.Head.SetFloor()
	if m.Head.Manifest == nil {
		return
	}
	if _, sum, err := EncodeManifest(m.Manifest); err == nil {
		m.Head.Manifest.SHA256 = sum
	}
}

func sealed(m Meta) Meta {
	m = m.clone()
	seal(&m)
	return m
}

// TestHeadFloorAndSeq: the end says the sequence number of the log object
// it is at, and the floor is a sequence number at or before it. Both are
// left out of the bytes when 0, and the bytes are still the one form of
// the head.
func TestHeadFloorAndSeq(t *testing.T) {
	h := v2()
	h.Floor = 2
	h.Runs[0] = h.Runs[0].From(4, st(3))
	b, err := EncodeHead(h)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(b, []byte(`"floor":2,"end":{"seq":9,"txid":8,`)) {
		t.Fatalf("floor and seq: %s", b)
	}
	got, err := DecodeHead(b)
	if err != nil {
		t.Fatal(err)
	}
	if got.Floor != 2 || got.End != h.End {
		t.Fatalf("got floor %d, end %+v", got.Floor, got.End)
	}
	h.Floor = 10
	if _, err := EncodeHead(h); !errors.Is(err, ErrInvalid) {
		t.Fatalf("floor 10 past the end at 9: %v", err)
	}

	// The first version: the end at the snapshot of TXID 1, before the
	// first log object, and the floor 0.
	first := example().Head
	first.Runs = []Run{NewRun(1, Point{TXID: 1, State: st(1)})}
	first.End = Point{TXID: 1, State: st(1), Time: 1000}
	zero, err := EncodeHead(first)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(zero, []byte(`"floor"`)) || bytes.Contains(zero, []byte(`"seq"`)) {
		t.Fatalf("0 is left out: %s", zero)
	}
	// 0 written out is not the byte form.
	for _, b := range [][]byte{
		bytes.Replace(zero, []byte(`"end":{`), []byte(`"floor":0,"end":{`), 1),
		bytes.Replace(zero, []byte(`"end":{`), []byte(`"end":{"seq":0,`), 1),
	} {
		if _, err := DecodeHead(resum(b)); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v, want ErrCorrupt", b, err)
		}
	}
}

// v2 is a head of format 2 on its own: epoch 1 from sequence number 1 with
// no fence (TXIDs 2 to 5), epoch 3 after two fences at 5 and 6 (TXIDs 6 to
// 8 at 7 to 9), and the open run of epoch 4 that head one adds.
func v2() Head {
	return Head{
		Format: Format, Replica: testReplica, Version: 7, Epoch: 4, Writer: testWriter,
		Runs: []Run{
			{Epoch: 1, FLo: 1, FHi: 0, Lo: 1, Hi: 4, TXID: 2, Pre: st(1), Post: st(5)},
			{Epoch: 3, FLo: 5, FHi: 6, Lo: 7, Hi: 9, TXID: 6, Pre: st(5), Post: st(8)},
			{Epoch: 4},
		},
		Marks:    []Mark{{TXID: 1, State: st(1), Snapshot: true}},
		End:      Point{Seq: 9, TXID: 8, State: st(8), Time: 8_000},
		Manifest: &ManifestRef{Epoch: 1, N: 3, SHA256: Digest{9}},
		Prev:     Digest{8},
	}
}

// TestHeadV2RoundTrip: the runs of format 2 hold sequence numbers: the
// fences flo to fhi, the data lo to hi, and txid, the TXID at lo. The open
// run is all 0.
func TestHeadV2RoundTrip(t *testing.T) {
	h := v2()
	b, err := EncodeHead(h)
	if err != nil {
		t.Fatal(err)
	}
	zero := `{"sum":"00000000000000000000000000000000","pages":0,"page_size":0}`
	for _, want := range []string{
		`{"format":2,"replica":"` + rid + `","version":7,"epoch":4,`,
		`"runs":[{"epoch":1,"flo":1,"fhi":0,"lo":1,"hi":4,"txid":2,"pre":{"sum":"00000000000000070000000000000001","pages":2,"page_size":4096},`,
		`{"epoch":3,"flo":5,"fhi":6,"lo":7,"hi":9,"txid":6,`,
		`{"epoch":4,"flo":0,"fhi":0,"lo":0,"hi":0,"txid":0,"pre":` + zero + `,"post":` + zero + `}],`,
		`"end":{"seq":9,"txid":8,`,
	} {
		if !bytes.Contains(b, []byte(want)) {
			t.Fatalf("no %s in\n%s", want, b)
		}
	}
	got, err := DecodeHead(b)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got.Runs, h.Runs) || got.End != h.End || got.Floor != h.Floor {
		t.Fatalf("got runs %+v, end %+v", got.Runs, got.End)
	}
	// A head of format 1 is not one of this format.
	if _, err := DecodeHead(resum(bytes.Replace(b, []byte(`"format":2`), []byte(`"format":1`), 1))); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("format 1: %v", err)
	}

	// What the TXIDs of a run are.
	r := h.Runs[1]
	if r.First() != 6 || r.Last() != 8 || !r.Has(6) || !r.Has(8) || r.Has(5) || r.Has(9) || r.Empty() || r.Open() {
		t.Fatalf("run %+v: first %d, last %d", r, r.First(), r.Last())
	}
	if o := h.Runs[2]; !o.Open() || !o.Empty() || o.Has(0) {
		t.Fatalf("open run %+v", o)
	}
	// A new epoch after the end opens an empty run at the next sequence
	// number and TXID, which grows by Append.
	n := NewRun(5, h.End)
	if n != (Run{Epoch: 5, FLo: 10, FHi: 9, Lo: 10, Hi: 9, TXID: 9, Pre: st(8), Post: st(8)}) || !n.Empty() || n.First() != 9 || n.Last() != 8 {
		t.Fatalf("NewRun %+v", n)
	}
	// An epoch after the first begins with its fence.
	h.Epoch, h.Runs = 5, append(h.Runs[:2:2], begun(5, h.End))
	h.Append(st(9), 9_000)
	if r := h.Runs[2]; r.Hi != 11 || r.Last() != 9 || r.Post != st(9) || h.End != (Point{Seq: 11, TXID: 9, State: st(9), Time: 9_000}) {
		t.Fatalf("after Append: run %+v, end %+v", r, h.End)
	}
	if err := h.Validate(); err != nil {
		t.Fatal(err)
	}
	// From moves the start of a run to a TXID, and the fences before it go.
	f := h.Runs[1].From(7, st(6))
	if f != (Run{Epoch: 3, FLo: 8, FHi: 7, Lo: 8, Hi: 9, TXID: 7, Pre: st(6), Post: st(8)}) {
		t.Fatalf("From %+v", f)
	}
	if same := h.Runs[1].From(6, st(5)); same != h.Runs[1] {
		t.Fatalf("From the same TXID %+v", same)
	}
}

// txRun is the run of epoch 1 of a new replica from TXID lo to hi: no
// fence, the sequence number of a TXID one less.
func txRun(epoch, lo, hi uint64, pre, post lsr.State) Run {
	return Run{Epoch: epoch, FLo: lo - 1, FHi: lo - 2, Lo: lo - 1, Hi: hi - 1, TXID: lo, Pre: pre, Post: post}
}

// fencedRun is the run of an epoch that began with its fence at sequence
// number seq, its data from TXID lo to hi at the numbers after it.
func fencedRun(epoch, seq, lo, hi uint64, pre, post lsr.State) Run {
	return Run{Epoch: epoch, FLo: seq, FHi: seq, Lo: seq + 1, Hi: seq + 1 + hi - lo, TXID: lo, Pre: pre, Post: post}
}

// begun is the empty run of a new epoch after the end of h, its fence at
// the next sequence number.
func begun(epoch uint64, end Point) Run {
	return fencedRun(epoch, end.Seq+1, end.TXID+1, end.TXID, end.State, end.State)
}

// TestSeqMap: a sequence number from the floor to the end has one TXID,
// that of the data object there, or the one a fence follows. A TXID has the
// last sequence number at which the history is at it: the fences after its
// data object come after it.
func TestSeqMap(t *testing.T) {
	type pair struct{ seq, txid uint64 }
	cut := v2()
	cut.Runs[0] = cut.Runs[0].From(4, st(3))
	cut.SetFloor()
	bare := v2()
	bare.Runs = []Run{{Epoch: 4}}
	bare.SetFloor()
	fenced := v2()
	fenced.Runs[1] = Run{Epoch: 3, FLo: 5, FHi: 6, Lo: 7, Hi: 6, TXID: 6, Pre: st(5), Post: st(5)}
	fenced.End = Point{Seq: 6, TXID: 5, State: st(5), Time: 5_000}
	for name, c := range map[string]struct {
		h      Head
		at     []pair // TXIDAt(seq)
		seq    []pair // SeqOf(txid)
		noSeq  []uint64
		noTXID []uint64
	}{
		"v2": {h: v2(),
			at:     []pair{{0, 1}, {1, 2}, {4, 5}, {5, 5}, {6, 5}, {7, 6}, {9, 8}},
			seq:    []pair{{0, 1}, {1, 2}, {3, 4}, {6, 5}, {7, 6}, {9, 8}},
			noSeq:  []uint64{0, 9, 10},
			noTXID: []uint64{10, 1 << 63},
		},
		"floor above 0": {h: cut,
			at:     []pair{{2, 3}, {3, 4}, {4, 5}, {9, 8}},
			seq:    []pair{{2, 3}, {3, 4}, {9, 8}},
			noSeq:  []uint64{1, 2, 9},
			noTXID: []uint64{0, 1, 10},
		},
		"only the open run": {h: bare,
			at:     []pair{{9, 8}},
			seq:    []pair{{9, 8}},
			noSeq:  []uint64{7, 9},
			noTXID: []uint64{8, 10},
		},
		"fences at the end": {h: fenced,
			at:     []pair{{0, 1}, {4, 5}, {5, 5}, {6, 5}},
			seq:    []pair{{0, 1}, {3, 4}, {6, 5}},
			noSeq:  []uint64{6},
			noTXID: []uint64{7},
		},
	} {
		if err := c.h.Validate(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		for _, p := range c.at {
			if txid, ok := c.h.TXIDAt(p.seq); !ok || txid != p.txid {
				t.Errorf("%s: TXIDAt(%d) = %d, %v, want %d", name, p.seq, txid, ok, p.txid)
			}
		}
		for _, p := range c.seq {
			if seq, ok := c.h.SeqOf(p.txid); !ok || seq != p.seq {
				t.Errorf("%s: SeqOf(%d) = %d, %v, want %d", name, p.txid, seq, ok, p.seq)
			}
		}
		for _, x := range c.noSeq {
			if seq, ok := c.h.SeqOf(x); ok {
				t.Errorf("%s: SeqOf(%d) = %d, want none", name, x, seq)
			}
		}
		for _, x := range c.noTXID {
			if txid, ok := c.h.TXIDAt(x); ok {
				t.Errorf("%s: TXIDAt(%d) = %d, want none", name, x, txid)
			}
		}
	}
}
