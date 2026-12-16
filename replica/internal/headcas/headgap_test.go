// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package headcas

import (
	"sync"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/s3mem"
)

// On a store that takes one write of a key a second (R2), a start writes
// its head one and its head two a second apart: each sent once, none
// refused with 429.
func TestStartHeadTwoAfterRateLimit(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	e.store.SetModes(s3mem.Modes{RatePerKey: time.Second})
	var mu sync.Mutex
	puts := 0
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault {
		mu.Lock()
		puts++
		mu.Unlock()
		return s3mem.Fault{}
	}))
	e.advance(time.Minute) // the head was written long ago
	if _, err := e.start("a", local(1), Options{}); err != nil {
		t.Fatal(err)
	}
	if puts != 2 {
		t.Fatalf("%d writes of the head, want the head one and the head two", puts)
	}
	if h := e.head(); h.Epoch != 2 || h.Runs[len(h.Runs)-1].Open() {
		t.Fatalf("epoch %d, runs %+v", h.Epoch, h.Runs)
	}
}
