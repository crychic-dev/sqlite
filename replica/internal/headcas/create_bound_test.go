// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package headcas

import (
	"context"
	"sync"
	"testing"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/s3mem"
)

// With the store down as a new replica is made, the write that makes the
// head is sent as often as any write of the head at start, and the start
// fails: it may have landed.
func TestStartCreateStoreDownBounded(t *testing.T) {
	e := newEnv(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var mu sync.Mutex
	reads, puts := 0, 0
	e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
		mu.Lock()
		defer mu.Unlock()
		if r.Key != testPath+"/head" {
			return s3mem.Fault{}
		}
		switch r.Op {
		case "GET":
			if reads++; reads == 1 {
				return s3mem.Fault{} // the read of S2 finds none
			}
		case "PUT":
			if puts++; puts > 100 {
				// Sent again and again: the caller gives up, so that the
				// test ends.
				cancel()
			}
		}
		return s3mem.Fault{Action: s3mem.Fail, Status: 503, Code: "SlowDown"}
	})
	out := new(Outcome)
	_, err := Start(ctx, e.config("a"), local(1), Options{Outcome: out}, e.create)
	if err == nil {
		t.Fatal("Start with the store down: no error")
	}
	if puts > startTries {
		t.Fatalf("the write that makes the head sent %d times, want at most %d", puts, startTries)
	}
	if f := e.fenced("a", *out); f != history.FencedMaybe {
		t.Fatalf("Fenced %v, want maybe written (%v)", f, err)
	}
}
