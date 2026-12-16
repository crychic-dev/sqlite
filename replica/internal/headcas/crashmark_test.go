// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package headcas

import (
	"errors"
	"testing"

	"github.com/liustack/sqlite/replica/internal/history"
)

// A start that died between its fence and its head two wrote no data: the
// start mark the next start puts at the end spans every epoch since the
// last data, the one that wrote it included, so the writer of that epoch
// gets its fork exactly. Whether the epoch before wrote data in the log
// (TXID 2) or only the first snapshot (TXID 1), its run keeps its epoch
// until the start that writes after it.
func TestStartCrashAfterFenceMark(t *testing.T) {
	for _, end := range []uint64{1, 2} {
		e := newEnv(t)
		a := e.mustStart("a", local(1), Options{})
		if end == 2 {
			e.put(a.Layout().Log(e.head().End.Seq+1), []byte("the data object of TXID 2"))
			e.mustWrite(a, 2)
		}
		epoch := e.head().Epoch
		cfg := e.config("a")
		killed := headTwoFails(&cfg)
		if _, err := e.startWith(cfg, local(end), Options{}); !errors.Is(err, killed) {
			t.Fatalf("end %d: Start: %v", end, err)
		}
		e.mustStart("a", local(end), Options{})
		h := e.head()
		var span history.Span
		for _, m := range h.Marks {
			if m.TXID == end && m.Start != (history.Span{}) {
				span = m.Start
			}
		}
		if span != (history.Span{From: epoch, To: h.Epoch}) {
			t.Fatalf("end %d: start mark %+v at the end, want from epoch %d to %d (marks %+v, runs %+v)", end, span, epoch, h.Epoch, h.Marks, h.Runs)
		}
		f, err := ForkOf(h, epoch, end, nil)
		if err != nil || f.LowerBound || f.TXID != end {
			t.Fatalf("end %d: fork of epoch %d: %v %v, want TXID %d exactly", end, epoch, f, err, end)
		}
		e.check()
	}
}
