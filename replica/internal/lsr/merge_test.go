// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package lsr

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"maps"
	"slices"
	"strings"
	"testing"
)

// model is a database in memory, to build files from and apply them to.
type model struct {
	size  uint32
	n     uint32
	pages map[uint32][]byte
	txid  uint64
}

func newModel(size uint32) *model { return &model{size: size, pages: map[uint32][]byte{}} }

func (m *model) clone() *model {
	c := *m
	c.pages = maps.Clone(m.pages)
	return &c
}

func (m *model) state() State {
	s := State{Pages: m.n, PageSize: m.size}
	for pgno, p := range m.pages {
		s.Sum = s.Sum.Add(PageHash(pgno, p))
	}
	return s
}

// commit changes the pages given, sets the page count to n and returns the
// file of that change: all pages when full.
func (m *model) commit(t *testing.T, full bool, n uint32, changes ...tpage) []byte {
	t.Helper()
	pre := m.state()
	if full && m.txid == 0 {
		pre = Empty(m.size)
	}
	for _, c := range changes {
		m.pages[c.pgno] = c.data
	}
	m.n = n
	for pgno := range m.pages {
		if pgno > n {
			delete(m.pages, pgno)
		}
	}
	m.txid++
	h := Header{Full: full, Replica: testReplica, MinTXID: m.txid, MaxTXID: m.txid, Pre: pre, Pages: n, PageSize: m.size,
		Time: int64(m.txid) * 1000, WALSalt: [8]byte{1}, FrameFrom: uint32(m.txid), FrameTo: uint32(m.txid) + 1}
	var pages []tpage
	if full {
		for _, pgno := range slices.Sorted(maps.Keys(m.pages)) {
			pages = append(pages, tpage{pgno, m.pages[pgno]})
		}
	} else {
		for _, c := range changes {
			if c.pgno <= n {
				pages = append(pages, tpage{c.pgno, m.pages[c.pgno]})
			}
		}
		slices.SortFunc(pages, func(a, b tpage) int { return int(a.pgno) - int(b.pgno) })
	}
	b, _ := encode(t, h, pages, m.state().Sum)
	return b
}

// apply applies a decoded file to m.
func (m *model) apply(t *testing.T, b []byte) {
	t.Helper()
	h, pages, s, err := decode(b)
	if err != nil {
		t.Fatal(err)
	}
	if h.Full {
		m.pages = map[uint32][]byte{}
	} else if got := m.state(); got != h.Pre {
		t.Fatalf("file applies to %v, the database is %v", h.Pre, got)
	}
	for _, p := range pages {
		m.pages[p.pgno] = p.data
	}
	m.n, m.size = h.Pages, h.PageSize
	for pgno := range m.pages {
		if pgno > m.n {
			delete(m.pages, pgno)
		}
	}
	if got := m.state(); got != s.Post {
		t.Fatalf("after the file the database is %v, the file says %v", got, s.Post)
	}
}

func input(b []byte) Input {
	return Input{Open: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(b)), nil }, SHA256: sha256.Sum256(b)}
}

func inputs(files ...[]byte) []Input {
	var in []Input
	for _, f := range files {
		in = append(in, input(f))
	}
	return in
}

func pg(n int, seed byte) []byte { return compressible(n, seed) }

// checkMerge merges files, checks the header, and that applying the merged
// file to before gives after.
func checkMerge(t *testing.T, before, after *model, files ...[]byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	h, s, err := Merge(&buf, inputs(files...), nil)
	if err != nil {
		t.Fatal(err)
	}
	first, _, _, _ := decode(files[0])
	last, _, lastSum, _ := decode(files[len(files)-1])
	want := Header{Full: first.Full, Replica: first.Replica, MinTXID: first.MinTXID, MaxTXID: last.MaxTXID, Pre: first.Pre,
		Pages: last.Pages, PageSize: last.PageSize, Time: last.Time}
	if h != want {
		t.Fatalf("header %+v, want %+v", h, want)
	}
	if s.Post != lastSum.Post || s.SHA256 != sha256.Sum256(buf.Bytes()) || s.Size != int64(buf.Len()) {
		t.Fatalf("summary %+v", s)
	}
	got := before.clone()
	got.apply(t, buf.Bytes())
	if got.state() != after.state() || !maps.EqualFunc(got.pages, after.pages, bytes.Equal) {
		t.Fatal("the merged file does not give the database the files give")
	}
	return buf.Bytes()
}

func TestMergePartial(t *testing.T) {
	m := newModel(4096)
	m.commit(t, true, 4, tpage{1, pg(4096, 1)}, tpage{2, pg(4096, 2)}, tpage{3, pg(4096, 3)}, tpage{4, pg(4096, 4)})
	before := m.clone()
	a := m.commit(t, false, 4, tpage{2, pg(4096, 20)})
	b := m.commit(t, false, 6, tpage{2, pg(4096, 21)}, tpage{5, random(4096, 5)}, tpage{6, pg(4096, 6)})
	c := m.commit(t, false, 6, tpage{1, pg(4096, 10)}, tpage{5, pg(4096, 50)})
	out := checkMerge(t, before, m, a, b, c)
	_, pages, _, _ := decode(out)
	var nums []uint32
	for _, p := range pages {
		nums = append(nums, p.pgno)
	}
	if !slices.Equal(nums, []uint32{1, 2, 5, 6}) {
		t.Fatalf("pages %v", nums)
	}
}

func TestMergeFullFirst(t *testing.T) {
	m := newModel(512)
	a := m.commit(t, true, 3, tpage{1, pg(512, 1)}, tpage{2, pg(512, 2)}, tpage{3, pg(512, 3)})
	b := m.commit(t, false, 3, tpage{2, pg(512, 9)})
	c := m.commit(t, false, 4, tpage{4, random(512, 4)})
	out := checkMerge(t, newModel(512), m, a, b, c)
	if h, _, _, _ := decode(out); !h.Full || h.MinTXID != 1 || h.Pre != Empty(512) {
		t.Fatalf("header %+v", h)
	}
}

// A full file in the middle of the history, of another page size.
func TestMergeFullChangesPageSize(t *testing.T) {
	m := newModel(4096)
	m.commit(t, true, 1, tpage{1, pg(4096, 1)})
	m.commit(t, false, 2, tpage{2, pg(4096, 2)})
	before := m.clone()
	m.size = 1024
	m.pages = map[uint32][]byte{}
	a := m.commit(t, true, 2, tpage{1, pg(1024, 1)}, tpage{2, pg(1024, 2)})
	b := m.commit(t, false, 2, tpage{2, pg(1024, 3)})
	checkMerge(t, before, m, a, b)
}

// Pages past a smaller page count are dropped, also when the count grows
// again later: the growth writes every page it adds, and those are kept.
func TestMergeAcrossShrink(t *testing.T) {
	for _, full := range []bool{false, true} {
		m := newModel(512)
		var files [][]byte
		var before *model
		var all []tpage
		for pgno := uint32(1); pgno <= 10; pgno++ {
			all = append(all, tpage{pgno, pg(512, byte(pgno))})
		}
		if full {
			before = newModel(512)
			files = append(files, m.commit(t, true, 10, all...))
		} else {
			m.commit(t, true, 2, all[:2]...)
			before = m.clone()
			files = append(files, m.commit(t, false, 10, all[2:]...))
		}
		files = append(files, m.commit(t, false, 6, tpage{1, pg(512, 11)}))
		files = append(files, m.commit(t, false, 8, tpage{7, pg(512, 17)}, tpage{8, pg(512, 18)}))
		out := checkMerge(t, before, m, files...)
		_, pages, _, _ := decode(out)
		for _, p := range pages {
			if p.pgno > 8 || p.pgno >= 7 && !bytes.Equal(p.data, pg(512, byte(p.pgno+10))) {
				t.Fatalf("full %v: page %d of the first file is in the merged file", full, p.pgno)
			}
		}
	}
}

// A database that shrinks, then grows again: the merged file gives what the
// files give one after the other. A growth that leaves out a page it adds
// is not a file, and the merge refuses it: the page would come back from
// before the shrink.
func TestMergeShrinkThenGrow(t *testing.T) {
	m := newModel(512)
	m.commit(t, true, 3, tpage{1, pg(512, 1)}, tpage{2, pg(512, 2)}, tpage{3, pg(512, 3)})
	before := m.clone()
	a := m.commit(t, false, 1, tpage{1, pg(512, 11)})
	afterA := m.clone()
	b := m.commit(t, false, 3, tpage{2, pg(512, 12)}, tpage{3, pg(512, 13)})
	out := checkMerge(t, before, m, a, b)
	if _, pages, _, _ := decode(out); len(pages) != 3 || !bytes.Equal(pages[1].data, pg(512, 12)) {
		t.Fatalf("merged pages %v", pages)
	}

	// b without its page 2, built byte by byte as the encoder refuses it.
	hb, _, _, err := decode(b)
	if err != nil {
		t.Fatal(err)
	}
	gap := afterA.clone()
	gap.pages[3] = pg(512, 13)
	gap.n = 3
	bad := raw(hb.marshal(), []rec{plain(3, pg(512, 13))}, -1, gap.state().Sum)
	if _, _, _, err := decode(bad); err == nil {
		t.Fatal("decoded a growth without page 2")
	}

	if _, _, err := Merge(io.Discard, inputs(a, bad), nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("merged a growth without page 2: %v", err)
	}
}

func TestMergeOne(t *testing.T) {
	m := newModel(512)
	m.commit(t, true, 1, tpage{1, pg(512, 1)})
	before := m.clone()
	a := m.commit(t, false, 1, tpage{1, pg(512, 2)})
	checkMerge(t, before, m, a)
}

func TestMergeMarks(t *testing.T) {
	m := newModel(512)
	m.commit(t, true, 1, tpage{1, pg(512, 1)})
	var files [][]byte
	for i := range 4 {
		files = append(files, m.commit(t, false, 1, tpage{1, pg(512, byte(i))}))
	}
	// The files hold TXIDs 2 to 5.
	for _, c := range []struct {
		mark uint64
		ok   bool
	}{{1, true}, {2, false}, {3, false}, {4, false}, {5, true}, {6, true}} {
		_, _, err := Merge(io.Discard, inputs(files...), []uint64{100, c.mark})
		if c.ok && err != nil {
			t.Errorf("mark %d: %v", c.mark, err)
		}
		if !c.ok && (!errors.Is(err, ErrMerge) || !strings.Contains(err.Error(), "mark")) {
			t.Errorf("mark %d: %v, want ErrMerge", c.mark, err)
		}
	}
}

func TestMergeRejects(t *testing.T) {
	m := newModel(512)
	m.commit(t, true, 2, tpage{1, pg(512, 1)}, tpage{2, pg(512, 2)})
	a := m.commit(t, false, 2, tpage{1, pg(512, 3)})
	b := m.commit(t, false, 2, tpage{2, pg(512, 4)})
	c := m.commit(t, false, 2, tpage{1, pg(512, 5)})

	// rewrite decodes f and encodes it again with its header changed.
	rewrite := func(f []byte, change func(h *Header)) []byte {
		h, pages, s, err := decode(f)
		if err != nil {
			t.Fatal(err)
		}
		change(&h)
		out, _ := encode(t, h, pages, s.Post.Sum)
		return out
	}
	otherReplica := rewrite(b, func(h *Header) { h.Replica[0] ^= 1 })
	otherPre := rewrite(b, func(h *Header) { h.Pre.Sum = h.Pre.Sum.Add(Hash{Lo: 1}) })
	gap := rewrite(c, func(h *Header) { h.MinTXID++; h.MaxTXID++ })
	overlap := rewrite(b, func(h *Header) { h.MinTXID--; h.MaxTXID++ })
	mf := newModel(512)
	mf.txid = 2
	mf.n = 2
	fullB := mf.commit(t, true, 2, tpage{1, pg(512, 3)}, tpage{2, pg(512, 4)})
	badCRC := bytes.Clone(b)
	badCRC[40] ^= 1
	badSHA := bytes.Clone(b)
	badSHA[len(badSHA)-1] ^= 1

	cases := []struct {
		name string
		in   []Input
		is   error
		want string
	}{
		{"no input", nil, ErrMerge, "no input"},
		{"another replica", inputs(a, otherReplica, c), ErrMerge, "replica"},
		{"another state before", inputs(a, otherPre, c), ErrMerge, "applies to"},
		{"a TXID missing", inputs(a, b, gap), ErrMerge, "TXID"},
		{"TXIDs overlap", inputs(a, overlap), ErrMerge, "TXID"},
		{"out of order", inputs(b, a), ErrMerge, "TXID"},
		{"full not first", inputs(a, fullB), ErrMerge, "full"},
		{"header CRC", inputs(a, badCRC, c), ErrCorrupt, "CRC"},
		{"file SHA-256", inputs(a, badSHA, c), ErrCorrupt, "SHA-256"},
		{"object SHA-256", []Input{input(a), {Open: input(b).Open, SHA256: sha256.Sum256(c)}, input(c)}, ErrCorrupt, "SHA-256"},
	}
	for _, x := range cases {
		t.Run(x.name, func(t *testing.T) {
			var buf bytes.Buffer
			_, _, err := Merge(&buf, x.in, nil)
			if !errors.Is(err, x.is) || !strings.Contains(err.Error(), x.want) {
				t.Fatalf("error %v, want %v saying %q", err, x.is, x.want)
			}
		})
	}

	// An input that holds other bytes when it is read the second time.
	reads := 0
	changing := Input{SHA256: sha256.Sum256(b), Open: func() (io.ReadCloser, error) {
		reads++
		if reads == 2 {
			return io.NopCloser(bytes.NewReader(otherPre)), nil
		}
		return io.NopCloser(bytes.NewReader(b)), nil
	}}
	if _, _, err := Merge(io.Discard, []Input{input(a), changing, input(c)}, nil); err == nil {
		t.Fatal("merged an input that changed between its reads")
	}

	failing := Input{SHA256: sha256.Sum256(b), Open: func() (io.ReadCloser, error) { return nil, errors.New("gone") }}
	if _, _, err := Merge(io.Discard, []Input{input(a), failing}, nil); err == nil || !strings.Contains(err.Error(), "gone") {
		t.Fatalf("an input that does not open: %v", err)
	}
	if _, _, err := Merge(&failAfter{n: 200}, inputs(a, b, c), nil); err == nil || !strings.Contains(err.Error(), "write failed") {
		t.Fatalf("a writer that fails: %v", err)
	}
}

// The merged file is read back and held to a table of the pages built from
// a read of its inputs of its own: a merge that writes another page than
// the last, drops one or adds one fails.
func TestMergeChecksOutput(t *testing.T) {
	m := newModel(512)
	m.commit(t, true, 3, tpage{1, pg(512, 1)}, tpage{2, pg(512, 2)}, tpage{3, pg(512, 3)})
	// The table of the pages is page 1 of b alone: page 3 is past the page
	// count of b, page 2 is in no input.
	a := m.commit(t, false, 3, tpage{1, pg(512, 4)}, tpage{3, pg(512, 5)})
	b := m.commit(t, false, 2, tpage{1, pg(512, 6)})

	type write = func(pgno uint32, data []byte) error
	cases := map[string]func(pgno uint32, data []byte, w write) error{
		"another page": func(pgno uint32, data []byte, w write) error {
			return w(pgno, pg(512, 4)) // page 1 of a
		},
		"a page dropped": func(pgno uint32, data []byte, w write) error {
			return nil
		},
		"a page added": func(pgno uint32, data []byte, w write) error {
			if err := w(pgno, data); err != nil {
				return err
			}
			return w(2, pg(512, 9))
		},
	}
	for name, mangle := range cases {
		t.Run(name, func(t *testing.T) {
			_, _, err := merge(io.Discard, inputs(a, b), nil, mangle)
			if err == nil || !strings.Contains(err.Error(), "does not match") {
				t.Fatalf("error %v", err)
			}
		})
	}
	if _, _, err := merge(io.Discard, inputs(a, b), nil, func(pgno uint32, data []byte, w write) error { return w(pgno, data) }); err != nil {
		t.Fatal(err)
	}
}
