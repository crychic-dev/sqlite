// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"bytes"
	"crypto/sha256"
	"errors"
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
		Runs:     []Run{{Epoch: 1, Lo: 2, Hi: 200, Pre: st(1), Post: st(200)}},
		Marks:    []Mark{{TXID: 1, State: st(1), Snapshot: true}},
		End:      Point{TXID: 200, State: st(200), Time: 200_000},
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
	want := `{"format":1,"replica":"0123456789abcdeffedcba9876543210","version":5,"epoch":1,` +
		`"writer":{"lineage":"01000000000000000000000000000000","process":"02000000000000000000000000000000","attempt":"03000000000000000000000000000000","host":"db-1","pid":42,"started":1700000000000},` +
		`"runs":[{"epoch":1,"lo":2,"hi":200,"pre":{"sum":"00000000000000070000000000000001","pages":2,"page_size":4096},"post":{"sum":"000000000000000700000000000000c8","pages":1,"page_size":4096}}],` +
		`"marks":[{"txid":1,"state":{"sum":"00000000000000070000000000000001","pages":2,"page_size":4096},"kinds":{"snapshot":true}}],` +
		`"end":{"txid":200,"state":{"sum":"000000000000000700000000000000c8","pages":1,"page_size":4096},"time":200000},` +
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
		"field order":     resum(replace(`{"format":1,"replica":"0123456789abcdeffedcba9876543210"`, `{"replica":"0123456789abcdeffedcba9876543210","format":1`)),
		"unknown field":   resum(replace(`"version":5`, `"version":5,"x":1`)),
		"duplicate field": resum(replace(`"version":5`, `"version":4,"version":5`)),
		"field case":      resum(replace(`"version":5`, `"Version":5`)),
		"upper hex":       resum(replace(`"replica":"0123456789abcdef`, `"replica":"0123456789ABCDEF`)),
		"escaped":         resum(replace(`"host":"db-1"`, `"host":"db`+"\\"+`u002d1"`)),
		"format 2":        resum(replace(`{"format":1`, `{"format":2`)),
		"null runs":       resum(replace(`"runs":[`, `"runs":null,"x":[`)),
		"no sum":          good[:bytes.LastIndex(good, []byte(`,"sum"`))],
		"invalid":         resum(replace(`"end":{"txid":200`, `"end":{"txid":199`)),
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
	want := `{"format":1,"replica":"0123456789abcdeffedcba9876543210","files":[` +
		`{"epoch":1,"level":9,"min":1,"max":1,"n":0,"full":true,"pre":{"sum":"00000000000000000000000000000000","pages":0,"page_size":4096},"post":{"sum":"00000000000000070000000000000001","pages":2,"page_size":4096},"time":1000,"made":1500,"size":100,"sha256":"0001000000000000000000000000000000000000000000000000000000000000"},`
	if !strings.HasPrefix(string(b), want) {
		t.Fatalf("got\n%s\nwant it to start\n%s", b, want)
	}
	if _, err := DecodeManifest(b, Digest{1}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("a wrong SHA-256: %v", err)
	}
	empty := Manifest{Format: Format, Replica: testReplica}
	b, sum, err = EncodeManifest(empty)
	if err != nil || string(b) != `{"format":1,"replica":"0123456789abcdeffedcba9876543210","files":[]}` {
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
		"null files":  []byte(`{"format":1,"replica":"0123456789abcdeffedcba9876543210","files":null}`),
		"zero size":   replace(`"size":100,"sha256":"0278`, `"size":0,"sha256":"0278`),
		"min over":    replace(`"min":2,"max":120`, `"min":121,"max":120`),
		"bad replica": replace(`"replica":"0123456789abcdeffedcba9876543210"`, `"replica":"0000000000000000000000000000000x"`),
	}
	// The files out of order.
	l1 := string(good[bytes.Index(good, []byte(snapshot))+len(snapshot)+1 : len(good)-2])
	cases["order"] = []byte(`{"format":1,"replica":"0123456789abcdeffedcba9876543210","files":[` + l1 + "," + snapshot + `]}`)
	cases["duplicate"] = []byte(`{"format":1,"replica":"0123456789abcdeffedcba9876543210","files":[` + snapshot + "," + snapshot + "," + l1 + `]}`)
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

// seal sets the SHA-256 the head gives its manifest to that of the
// manifest, so that a test can change the files and stay valid. A manifest
// that does not encode keeps the SHA-256 it had.
func seal(m *Meta) {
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
	h := example().Head
	h.End.Seq, h.Floor = 7, 3
	b, err := EncodeHead(h)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(b, []byte(`"floor":3,"end":{"seq":7,"txid":200,`)) {
		t.Fatalf("floor and seq: %s", b)
	}
	got, err := DecodeHead(b)
	if err != nil {
		t.Fatal(err)
	}
	if got.Floor != 3 || got.End != h.End {
		t.Fatalf("got floor %d, end %+v", got.Floor, got.End)
	}
	h.Floor = 7
	if _, err := EncodeHead(h); err != nil {
		t.Fatalf("floor at the end: %v", err)
	}
	h.Floor = 8
	if _, err := EncodeHead(h); !errors.Is(err, ErrInvalid) {
		t.Fatalf("floor 8 past the end at 7: %v", err)
	}

	zero, err := EncodeHead(example().Head)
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
