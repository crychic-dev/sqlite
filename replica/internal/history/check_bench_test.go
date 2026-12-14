// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"testing"
	"time"
)

// steady is a replica written a TXID a second for 26 hours with the work
// of the replicator by default: an L1 file a minute, an L2 an hour, a
// snapshot a day, 24 hours of retention. Its manifest holds about 1,500
// files, as the manifest of such a replica does.
func steady(b testing.TB) *sim {
	s := newSim(b, 0)
	s.r.Retention = 24 * time.Hour
	start := s.now
	lastL2, lastSnap := s.now, s.now
	for s.now.Before(start.Add(26 * time.Hour)) {
		s.appendSeconds(60)
		s.merge(L1)
		if s.now.Sub(lastL2) >= time.Hour {
			s.merge(L2)
			lastL2 = s.now
		}
		if s.now.Sub(lastSnap) >= 24*time.Hour {
			s.snapshot()
			lastSnap = s.now
		}
		s.trim()
	}
	return s
}

// appendSeconds appends k level 0 files, one a second.
func (s *sim) appendSeconds(k int) {
	next := s.m.clone()
	h := &next.Head
	var app []Appended
	for range k {
		t := h.End.TXID + 1
		s.now = s.now.Add(time.Second)
		s.times[t] = s.now.UnixMilli()
		f := l0(t, false)
		f.Header.Time = s.times[t]
		app = append(app, f)
		h.End = Point{TXID: t, State: st(t), Time: s.times[t]}
		r := &h.Runs[len(h.Runs)-1]
		r.Hi, r.Post = t, st(t)
	}
	s.write(next, app)
	for _, a := range app {
		s.confirmed[a.Header.MaxTXID] = true
	}
}

// The checks of a version that appends one level 0 file to a replica of
// a day, as each commit runs them.
func BenchmarkCheckNext(b *testing.B) {
	s := steady(b)
	prev := s.m
	next := prev.clone()
	h := &next.Head
	t := h.End.TXID + 1
	f := l0(t, false)
	f.Header.Time = s.now.Add(time.Second).UnixMilli()
	h.End = Point{TXID: t, State: st(t), Time: f.Header.Time}
	r := &h.Runs[len(h.Runs)-1]
	r.Hi, r.Post = t, st(t)
	d, err := HeadDigest(prev.Head)
	if err != nil {
		b.Fatal(err)
	}
	h.Version, h.Prev = prev.Head.Version+1, d
	rules := s.rules([]Appended{f})
	rules.Now = s.now.Add(time.Second)
	b.ReportAllocs()
	for b.Loop() {
		if err := CheckNext(prev, next, rules); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(len(prev.Manifest.Files)), "files")
}

// What a writer runs on each version to know whether something is due to
// come off the lists: Trim, or TrimAt first.
func BenchmarkTrim(b *testing.B) {
	s := steady(b)
	r := s.rules(nil)
	b.Run("Trim", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			s.m.Trim(r)
		}
	})
	b.Run("TrimAt", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			s.m.TrimAt(r)
		}
	})
}
