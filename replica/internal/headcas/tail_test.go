// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package headcas

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
	"github.com/liustack/sqlite/replica/internal/s3"
	"github.com/liustack/sqlite/replica/internal/s3mem"
)

// layoutOf is the layout of the replica at the test path now.
func (e *env) layoutOf() history.Layout {
	return history.Layout{Path: testPath, Replica: e.head().Replica}
}

// putLog puts b at the log key seq, with the SHA-256 of b as its sha256.
func (e *env) putLog(seq uint64, b []byte) {
	sum := sha256.Sum256(b)
	e.putLogSum(seq, b, hex.EncodeToString(sum[:]))
}

// putLogSum puts b at the log key seq, with the metadata sha256 given,
// none when it is empty.
func (e *env) putLogSum(seq uint64, b []byte, sum string) {
	opt := s3.PutOptions{}
	if sum != "" {
		opt.Metadata = map[string]string{metaSHA256: sum}
	}
	if _, err := e.store.PutObject(context.Background(), e.layoutOf().Log(seq), bytes.NewReader(b), int64(len(b)), opt); err != nil {
		e.t.Fatal(err)
	}
}

// dataFile is a data file of TXID txid of the replica, from the state pre
// to post, made at time: the pages past the count of pre, zeros.
func dataFile(t *testing.T, replica history.ID, txid uint64, pre, post lsr.State, time int64) []byte {
	t.Helper()
	var b bytes.Buffer
	h := lsr.Header{Replica: replica, MinTXID: txid, MaxTXID: txid, Pre: pre, Pages: post.Pages, PageSize: post.PageSize, Time: time}
	enc, err := lsr.NewEncoder(&b, h)
	if err != nil {
		t.Fatal(err)
	}
	for p := pre.Pages + 1; p <= post.Pages; p++ {
		if err := enc.WritePage(p, make([]byte, post.PageSize)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := enc.Finish(post.Sum); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

// fullFile is a full data file of TXID txid of the replica, made at time,
// of pages random pages of 64 KiB: larger than logRead.
func fullFile(t *testing.T, replica history.ID, txid uint64, pages uint32, time int64) []byte {
	t.Helper()
	var b bytes.Buffer
	const size = 1 << 16
	h := lsr.Header{Full: true, Replica: replica, MinTXID: txid, MaxTXID: txid, Pre: lsr.Empty(size), Pages: pages, PageSize: size, Time: time}
	enc, err := lsr.NewEncoder(&b, h)
	if err != nil {
		t.Fatal(err)
	}
	var sum lsr.Hash
	for p := uint32(1); p <= pages; p++ {
		data := make([]byte, size)
		rand.Read(data)
		sum = sum.Add(lsr.PageHash(p, data))
		if err := enc.WritePage(p, data); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := enc.Finish(sum); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

// fenceOf is the bytes of a fence of the replica.
func fenceOf(t *testing.T, replica history.ID, epoch, txid uint64, state lsr.State) []byte {
	t.Helper()
	b, err := lsr.EncodeFence(lsr.Fence{Replica: replica, Epoch: epoch, TXID: txid, State: state, Lineage: newID(), Process: newID(), Nonce: newID()})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// logGets counts the reads of log keys, by key.
func logGets(e *env) func(key string) int {
	var mu sync.Mutex
	n := map[string]int{}
	e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
		if r.Op == "GET" && strings.Contains(r.Key, "/log/") {
			mu.Lock()
			n[r.Key]++
			mu.Unlock()
		}
		return s3mem.Fault{}
	})
	return func(key string) int {
		mu.Lock()
		defer mu.Unlock()
		if key == "" {
			total := 0
			for _, c := range n {
				total += c
			}
			return total
		}
		return n[key]
	}
}

// A start reads the tail of the head, tailBatch keys at once, and stops
// at the first 404. A tail that follows the head lets the start go on.
func TestStartReadsTail(t *testing.T) {
	for _, n := range []int{0, 2, tailBatch - 1, tailBatch, 2*tailBatch + 3} {
		e := newEnv(t)
		e.mustStart("a", local(1), Options{})
		id := e.head().Replica
		// Data objects of TXID 2 on, of the writer before.
		for i := range n {
			seq, txid := uint64(i+1), uint64(i+2)
			e.putLog(seq, dataFile(t, id, txid, st(txid-1), st(txid), int64(txid)*1000))
		}
		gets := logGets(e)
		if _, err := e.start("a", holdingAll(local(1)), Options{}); err != nil {
			t.Fatalf("%d objects: %v", n, err)
		}
		want := (n/tailBatch + 1) * tailBatch
		if got := gets(""); got != want {
			t.Errorf("%d objects: %d reads of the log, want %d", n, got, want)
		}
	}
}

// A tail that does not follow the head, and the head read again is the
// same: ErrBroken, and nothing is written to the bucket.
func TestStartBrokenTail(t *testing.T) {
	type tc struct {
		name string
		put  func(e *env, id history.ID)
	}
	for _, c := range []tc{
		{"TXID skipped", func(e *env, id history.ID) { e.putLog(1, dataFile(t, id, 3, st(2), st(3), 3000)) }},
		{"other state before", func(e *env, id history.ID) { e.putLog(1, dataFile(t, id, 2, st(7), st(2), 2000)) }},
		{"other replica", func(e *env, id history.ID) { e.putLog(1, dataFile(t, newID(), 2, st(1), st(2), 2000)) }},
		{"not a log object", func(e *env, id history.ID) { e.putLog(1, []byte("something else")) }},
		{"empty", func(e *env, id history.ID) { e.putLog(1, nil) }},
		{"no sha256", func(e *env, id history.ID) { e.putLogSum(1, dataFile(t, id, 2, st(1), st(2), 2000), "") }},
		{"bytes not of their sha256", func(e *env, id history.ID) {
			e.putLogSum(1, dataFile(t, id, 2, st(1), st(2), 2000), strings.Repeat("ab", 32))
		}},
		{"fence of a newer epoch", func(e *env, id history.ID) { e.putLog(1, fenceOf(t, id, 5, 1, st(1))) }},
		{"fence after another TXID", func(e *env, id history.ID) { e.putLog(1, fenceOf(t, id, 1, 7, st(7))) }},
		{"after a 404 in the batch, not read", nil},
	} {
		for _, name := range []string{"a", "b"} {
			e := newEnv(t)
			e.mustStart("a", local(1), Options{})
			id := e.head().Replica
			if c.put == nil {
				// Broken past a 404: never read, the start goes on.
				e.putLog(3, []byte("something else"))
				if _, err := e.start(name, local(1), Options{}); name == "a" && err != nil {
					t.Errorf("%s, start of %s: %v", c.name, name, err)
				}
				continue
			}
			c.put(e, id)
			n := len(e.store.Versions(testPath + "/head"))
			keys := len(e.store.Keys())
			_, err := e.start(name, local(1), Options{})
			if !errors.Is(err, ErrBroken) || !errors.Is(err, history.ErrTail) {
				t.Errorf("%s, start of %s: %v, want ErrBroken", c.name, name, err)
			}
			if len(e.store.Versions(testPath+"/head")) != n || len(e.store.Keys()) != keys {
				t.Errorf("%s, start of %s: wrote to the bucket", c.name, name)
			}
		}
	}
}

// A data object of the tail made before the end of the head: ErrBroken.
func TestStartTimeGoesBack(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	id := e.head().Replica
	e.putLog(1, dataFile(t, id, 2, st(1), st(2), 2000))
	e.putLog(2, dataFile(t, id, 3, st(2), st(3), 1999))
	if _, err := e.start("a", local(1), Options{}); !errors.Is(err, ErrBroken) {
		t.Fatalf("Start: %v, want ErrBroken", err)
	}
	e2 := newEnv(t)
	e2.mustStart("a", local(1), Options{})
	e2.putLog(1, dataFile(t, e2.head().Replica, 2, st(1), st(2), 999)) // the end of the head is at 1000
	if _, err := e2.start("a", local(1), Options{}); !errors.Is(err, ErrBroken) {
		t.Fatalf("Start, before the end: %v, want ErrBroken", err)
	}
}

// A tail that does not follow the head it was read for, the head moved on
// meanwhile: ErrOtherWriter of the head read again, not ErrBroken.
func TestStartTailHeadMoved(t *testing.T) {
	e := newEnv(t)
	a := e.mustStart("a", local(1), Options{})
	l := e.layoutOf()
	e.putLog(1, []byte("something else"))
	var once sync.Once
	e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
		if r.Op == "GET" && r.Key == l.Log(1) {
			return s3mem.Fault{Before: func() { once.Do(func() { e.mustWrite(a, 2) }) }}
		}
		return s3mem.Fault{}
	})
	var ow *OtherWriterError
	if _, err := e.start("b", local(1), Options{}); !errors.As(err, &ow) || errors.Is(err, ErrBroken) || ow.End.TXID != 2 {
		t.Fatalf("Start: %v, want ErrOtherWriter of the head that ends at 2", err)
	}
}

// A tail with no 404 in its budget is broken. The read stops at the
// budget.
func TestStartTailBudget(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	id := e.head().Replica
	f := fenceOf(t, id, 1, 1, st(1))
	for seq := uint64(1); seq <= TailBudget; seq++ {
		e.putLog(seq, f)
	}
	gets := logGets(e)
	if _, err := e.start("a", local(1), Options{}); !errors.Is(err, ErrBroken) {
		t.Fatalf("Start: %v, want ErrBroken", err)
	}
	if got := gets(""); got != TailBudget {
		t.Errorf("%d reads of the log, want %d", got, TailBudget)
	}
}

// An object larger than the first read: a second read gives its trailer.
// One that changed between the two reads fails the start, and is not
// taken for a broken replica.
func TestStartTailLargeObject(t *testing.T) {
	for _, changed := range []bool{false, true} {
		e := newEnv(t)
		e.mustStart("a", local(1), Options{})
		l := e.layoutOf()
		big := fullFile(t, e.head().Replica, 2, 20, 2000)
		if len(big) <= logRead {
			t.Fatalf("a file of %d bytes", len(big))
		}
		e.putLog(1, big)
		if !changed {
			gets := logGets(e)
			if _, err := e.start("a", holdingAll(local(2)), Options{}); err != nil {
				t.Fatal(err)
			}
			if got := gets(l.Log(1)); got != 2 {
				t.Errorf("%d reads of the large object, want 2", got)
			}
			continue
		}
		var reads atomic.Int32
		other := fullFile(t, e.head().Replica, 2, 20, 2000)
		e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
			if r.Op == "GET" && r.Key == l.Log(1) && reads.Add(1) == 2 {
				// After the first read, before the second.
				return s3mem.Fault{Before: func() { e.putLog(1, other) }}
			}
			return s3mem.Fault{}
		})
		if _, err := e.start("a", local(2), Options{}); err == nil || errors.Is(err, ErrBroken) || !strings.Contains(err.Error(), "changed between two reads") {
			t.Fatalf("Start: %v", err)
		}
	}
}

// A read of the tail that fails after the head read is this disk's own
// head one: the outcome says so, as for any failure after that read
// (table five, row 1).
func TestStartTailReadFailsOwnHead(t *testing.T) {
	e := newEnv(t)
	e.mustStart("a", local(1), Options{})
	failFence(e)
	if _, err := e.start("a", local(1), Options{}); err == nil {
		t.Fatal("Start with its fence refused: no error")
	}
	e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
		if r.Op == "GET" && strings.Contains(r.Key, "/log/") {
			return s3mem.Fault{Action: s3mem.Fail, Status: 503, Code: "SlowDown"}
		}
		return s3mem.Fault{}
	})
	var out Outcome
	if _, err := e.start("a", local(1), Options{Outcome: &out}); err == nil || !out.OpenOwn {
		t.Fatalf("Start: %v, outcome %+v, want the head read as its own", err, out)
	}
}
