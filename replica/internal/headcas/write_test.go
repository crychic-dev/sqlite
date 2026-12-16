// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package headcas

import (
	"context"
	"errors"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/s3"
	"github.com/liustack/sqlite/replica/internal/s3mem"
)

func TestWrite(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	for end := uint64(2); end <= 10; end++ {
		e.mustWrite(c, end)
	}
	if h := e.head(); h.Version != 10 || h.End.TXID != 10 || c.Base().Head.Version != 10 {
		t.Fatalf("head version %d end %d", h.Version, h.End.TXID)
	}
	e.check()
}

// A version that fails the checks is not sent, and the writer goes on.
func TestWriteCheckFails(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.mustWrite(c, 5)
	bad := appended(c, 3) // the end goes back
	if _, err := c.Write(context.Background(), bad); !errors.Is(err, ErrCheck) || !errors.Is(err, history.ErrEndBack) {
		t.Fatalf("Write: %v", err)
	}
	if len(e.store.Versions(testPath+"/head")) != 2 {
		t.Fatal("a version that fails the checks was sent")
	}
	e.mustWrite(c, 6)
	e.check()
}

// The answer lost, the write landed: confirmed by its bytes.
func TestWriteLostAnswerLanded(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault { return s3mem.Fault{Action: s3mem.Lose} }))
	e.mustWrite(c, 2)
	e.store.SetFault(nil)
	e.mustWrite(c, 3)
	e.check()
}

// The answer lost, the write never landed: not confirmed, and the next
// write goes over the same base.
func TestWriteLostAnswerNotLanded(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault { return s3mem.Fault{Action: s3mem.Drop} }))
	if _, err := e.write(c, 2); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("Write: %v", err)
	}
	e.store.SetFault(nil)
	e.mustWrite(c, 3)
	e.check()
}

// The head unread after a failed write: not confirmed. The write had
// landed: the next write gets 412, reads it, and confirms the one before.
func TestWriteUnknownThenEarlier(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
		switch {
		case r.Op == "PUT" && r.Key == testPath+"/head":
			return s3mem.Fault{Action: s3mem.Lose}
		case r.Op == "GET" && r.Key == testPath+"/head":
			return s3mem.Fault{Action: s3mem.Fail, Status: 503}
		}
		return s3mem.Fault{}
	})
	if _, err := e.write(c, 2); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("Write: %v", err)
	}
	e.store.SetFault(nil)
	got, err := e.write(c, 3)
	if err != nil || got.Intent != uint64(2) || got.Meta.Head.End.TXID != 2 {
		t.Fatalf("Write: confirmed %v, %v", got.Intent, err)
	}
	e.mustWrite(c, 3)
	e.check()
}

// A write held by the network lands after the writer moved on: 412, and
// nothing changes.
func TestWriteLateAfterMovingOn(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault { return s3mem.Fault{Action: s3mem.Late} }))
	if _, err := e.write(c, 2); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("Write: %v", err)
	}
	e.store.SetFault(nil)
	e.mustWrite(c, 3)
	held := e.store.Held()
	if len(held) != 1 {
		t.Fatalf("%d held", len(held))
	}
	if err := held[0].Release(); !errors.Is(err, s3.ErrPreconditionFailed) {
		t.Fatalf("the late write: %v", err)
	}
	e.mustWrite(c, 4)
	e.check()
}

// A write held by the network lands before the next: the next gets 412,
// and the one before is confirmed.
func TestWriteLateBeforeNext(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault { return s3mem.Fault{Action: s3mem.Late} }))
	if _, err := e.write(c, 2); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("Write: %v", err)
	}
	e.store.SetFault(nil)
	if err := e.store.Held()[0].Release(); err != nil {
		t.Fatal(err)
	}
	got, err := e.write(c, 3)
	if err != nil || got.Intent != uint64(2) {
		t.Fatalf("Write: confirmed %v, %v", got.Intent, err)
	}
	e.mustWrite(c, 3)
	e.check()
}

// 429: not confirmed, and the next write waits Hmin, which doubles up to
// 8 seconds and goes back to 0 after a minute with no 429.
func TestWrite429(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	slow := true
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault {
		if slow {
			return s3mem.Fault{Action: s3mem.Fail, Status: 429, Code: "SlowDown"}
		}
		return s3mem.Fault{}
	}))
	var waits []time.Duration
	for range 6 {
		if _, err := e.write(c, 2); !errors.Is(err, ErrNotConfirmed) {
			t.Fatalf("Write: %v", err)
		}
		waits = append(waits, c.Hmin())
	}
	if want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 8 * time.Second, 8 * time.Second}; !slices.Equal(waits, want) {
		t.Errorf("Hmin %v, want %v", waits, want)
	}
	slow = false
	e.sleeps = nil
	e.mustWrite(c, 2)
	if !slices.Equal(e.sleeps, []time.Duration{8 * time.Second}) {
		t.Errorf("slept %v before the write, want 8s", e.sleeps)
	}
	e.advance(time.Minute)
	if c.Hmin() != 0 {
		t.Errorf("Hmin %v a minute after the last 429", c.Hmin())
	}
	e.sleeps = nil
	e.mustWrite(c, 3)
	if len(e.sleeps) != 0 {
		t.Errorf("slept %v", e.sleeps)
	}
	e.check()
}

// 412 to a write over the ETag the head still has, twice in a row: the
// store does not keep conditional writes, and the writer stops.
func TestWrite412Twice(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault {
		return s3mem.Fault{Action: s3mem.Fail, Status: 412, Code: "PreconditionFailed"}
	}))
	if _, err := e.write(c, 2); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("first 412: %v", err)
	}
	if _, err := e.write(c, 2); !errors.Is(err, ErrNoConditionalWrites) {
		t.Fatalf("second 412: %v", err)
	}
	e.store.SetFault(nil)
	if _, err := e.write(c, 2); !errors.Is(err, ErrNoConditionalWrites) || !errors.Is(c.Err(), ErrNoConditionalWrites) {
		t.Fatalf("after: %v", err)
	}
	if len(e.store.Versions(testPath+"/head")) != 1 {
		t.Error("written after it stopped")
	}
}

// One 412 and then a write that lands: the count starts again.
func TestWrite412Once(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	n := 0
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault {
		n++
		if n%2 == 1 {
			return s3mem.Fault{Action: s3mem.Fail, Status: 412, Code: "PreconditionFailed"}
		}
		return s3mem.Fault{}
	}))
	for end := uint64(2); end <= 4; end++ {
		if _, err := e.write(c, end); !errors.Is(err, ErrNotConfirmed) {
			t.Fatalf("Write: %v", err)
		}
		e.mustWrite(c, end)
	}
	e.check()
}

// The head deleted: ErrHeadMissing, and the writer stops.
func TestWriteHeadMissing(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.store.Delete(context.Background(), testPath+"/head")
	if _, err := e.write(c, 2); !errors.Is(err, ErrHeadMissing) {
		t.Fatalf("Write: %v", err)
	}
	if _, err := e.write(c, 2); !errors.Is(err, ErrHeadMissing) {
		t.Fatalf("Write after: %v", err)
	}
}

// cloneCommitter is a twin of c: a machine cloned with its memory, its
// disk copied to the disk name.
func cloneCommitter(t *testing.T, e *env, c *Committer, name string) *Committer {
	t.Helper()
	b, err := os.ReadFile(c.cfg.StateFile)
	if err != nil {
		t.Fatal(err)
	}
	path := e.stateFile(name)
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	twin := *c
	twin.cfg.StateFile = path
	twin.pending = slices.Clone(c.pending)
	twin.st.Attempts = slices.Clone(c.st.Attempts)
	return &twin
}

// Twins write different versions: one wins, the other stops with a fork
// that is a lower bound.
func TestWriteTwins(t *testing.T) {
	e := newEnv(t)
	a := e.mustStart("a", local(1), Options{})
	e.mustWrite(a, 3)
	e.mustWrite(a, 4)
	b := cloneCommitter(t, e, a, "b")
	e.mustWrite(a, 5)
	_, err := e.writeUncounted(b, 6)
	var to *TakenOverError
	if !errors.As(err, &to) || !to.Fork.LowerBound || to.Fork.TXID != 4 {
		t.Fatalf("the twin: %v %+v", err, to)
	}
	e.mustWrite(a, 7)
	e.check()
}

// Twins cloned while a write was out: both confirm it, and at the next
// write one wins.
func TestWriteTwinsInFlight(t *testing.T) {
	e := newEnv(t)
	a := e.mustStart("a", local(1), Options{})
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault { return s3mem.Fault{Action: s3mem.Late} }))
	if _, err := e.write(a, 2); !errors.Is(err, ErrNotConfirmed) {
		t.Fatal(err)
	}
	e.store.SetFault(nil)
	b := cloneCommitter(t, e, a, "b")
	if err := e.store.Held()[0].Release(); err != nil {
		t.Fatal(err)
	}
	for _, c := range []*Committer{a, b} {
		got, err := e.write(c, 3)
		if c == a && (err != nil || got.Intent != uint64(2)) {
			t.Fatalf("a: %v %v", got.Intent, err)
		}
		if c == b && (err != nil || got.Intent != uint64(2)) {
			t.Fatalf("b: %v %v", got.Intent, err)
		}
	}
	e.mustWrite(b, 3)
	if _, err := e.write(a, 3); !errors.Is(err, ErrTakenOver) {
		t.Fatalf("a: %v", err)
	}
	e.check()
}

// Two writers race: one runs, another takes it over with a token while it
// writes. At most one of them writes each version, the history stays one
// line, and the one taken over stops.
func TestWriteRaceTakeOver(t *testing.T) {
	e := newEnv(t)
	a := e.mustStart("a", local(1), Options{})
	var wg sync.WaitGroup
	var aerr error
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for end := uint64(2); ; end++ {
			select {
			case <-stop:
				return
			default:
			}
			time.Sleep(5 * time.Millisecond)
			if _, err := e.write(a, end); err != nil {
				if errors.Is(err, ErrNotConfirmed) {
					end--
					continue
				}
				aerr = err
				return
			}
		}
	}()
	time.Sleep(10 * time.Millisecond)
	var b *Committer
	for b == nil {
		_, err := e.start("b", local(0), Options{})
		var ow *OtherWriterError
		if !errors.As(err, &ow) {
			t.Fatalf("Start b: %v", err)
		}
		s, err := e.start("b", local(0), Options{TakeOver: true})
		if err == nil {
			b = s.Committer
		} else if !errors.Is(err, ErrOtherWriter) {
			t.Fatalf("Start b with the token: %v", err)
		}
	}
	wg.Wait()
	close(stop)
	if !errors.Is(aerr, ErrTakenOver) {
		t.Fatalf("a stopped with %v", aerr)
	}
	e.mustWrite(b, b.Base().Head.End.TXID+1)
	e.check()
}

// A crash after the state file recorded a write and before it went out:
// the next start reads the head it based the write on, its own.
func TestWriteCrashBeforeSend(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.mustWrite(c, 2)
	c.cfg.beforeSend = func([]byte) error { return errCrash }
	if _, err := e.write(c, 3); !errors.Is(err, errCrash) {
		t.Fatalf("Write: %v", err)
	}
	st, _, _ := LoadState(e.stateFile("a"))
	if len(st.Attempts) != 1 {
		t.Fatalf("state %+v", st)
	}
	if s, err := e.start("a", local(3), Options{}); err != nil || s.Mode != Resume {
		t.Fatalf("Start: %v", err)
	}
	e.check()
}

// The same, with the write landed and its answer lost by the crash: the
// head is one the state file recorded, a restart.
func TestWriteCrashAfterSend(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.mustWrite(c, 2)
	// The process dies with its write out: no answer, and no read of the
	// head after it.
	e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
		switch {
		case r.Op == "PUT" && r.Key == testPath+"/head":
			return s3mem.Fault{Action: s3mem.Lose}
		case r.Op == "GET" && r.Key == testPath+"/head":
			return s3mem.Fault{Action: s3mem.Drop}
		}
		return s3mem.Fault{}
	})
	if _, err := c.Write(context.Background(), appended(c, 3)); err == nil {
		t.Fatal("Write: no error")
	}
	e.store.SetFault(nil)
	if e.head().End.TXID != 3 {
		t.Fatal("the write did not land")
	}
	s, err := e.start("a", local(3), Options{})
	if err != nil || s.Mode != Resume || s.TookOver {
		t.Fatalf("Start: %v", err)
	}
	e.check()
}

// A writer taken over stops: every write after gives the same error, and
// none goes out.
func TestWriteStopsAfterTakenOver(t *testing.T) {
	e := newEnv(t)
	a := e.mustStart("a", local(1), Options{})
	var ow *OtherWriterError
	if _, err := e.start("b", local(1), Options{}); !errors.As(err, &ow) {
		t.Fatal(err)
	}
	e.mustStart("b", local(1), Options{TakeOver: true})
	if _, err := e.write(a, 2); !errors.Is(err, ErrTakenOver) {
		t.Fatal(err)
	}
	n := len(e.store.Versions(testPath + "/head"))
	if _, err := e.write(a, 2); !errors.Is(err, ErrTakenOver) || len(e.store.Versions(testPath+"/head")) != n {
		t.Fatalf("Write after: %v", err)
	}
	e.check()
}

func TestFork(t *testing.T) {
	h := history.Head{Epoch: 5, Marks: []history.Mark{
		{TXID: 10, Snapshot: true},
		{TXID: 20, State: st(20), Start: history.Span{From: 2, To: 4}},
		{TXID: 30, State: st(30), Start: history.Span{From: 4, To: 5}},
	}}
	for _, tc := range []struct {
		epoch, local uint64
		want         Fork
	}{
		// The mark at the local point, or before it: exact.
		{2, 20, Fork{TXID: 20}},
		{3, 20, Fork{TXID: 20}},
		{4, 30, Fork{TXID: 30}},
		{4, 31, Fork{TXID: 30}},
		// The mark after it: a lower bound. A version the writer sent
		// that ends at the mark does not move the local point: a takeover
		// names the objects of the writer before.
		{2, 15, Fork{TXID: 15, LowerBound: true}},
		{4, 25, Fork{TXID: 25, LowerBound: true}},
		{2, 8, Fork{TXID: 8, LowerBound: true, BeforeOldest: true, Oldest: 10}},
		// No mark yet: a twin of the same epoch.
		{5, 33, Fork{TXID: 33, LowerBound: true}},
		{5, 8, Fork{TXID: 8, LowerBound: true, BeforeOldest: true, Oldest: 10}},
		// The mark gone with retention.
		{1, 8, Fork{TXID: 8, LowerBound: true, BeforeOldest: true, Oldest: 10}},
		// No local point: the database of the disk never held a state of
		// the replica (table four, row 1), whatever the marks say.
		{2, 0, Fork{Unknown: true}},
		{4, 0, Fork{Unknown: true}},
		{5, 0, Fork{Unknown: true}},
	} {
		if got, err := ForkOf(h, tc.epoch, tc.local); err != nil || got != tc.want {
			t.Errorf("epoch %d local %d: %+v %v, want %+v", tc.epoch, tc.local, got, err, tc.want)
		}
	}
}

// The end a writer confirmed is only a lower bound of its fork when no mark
// at or before it says where it stopped. When that end is before the oldest
// snapshot, the fork may be before the snapshot or after it: the fork says
// it cannot tell, with the lower bound and the snapshot, and never that it
// is before the snapshot (table four, row 4).
func TestForkLowerBoundBeforeOldestUnknown(t *testing.T) {
	h := history.Head{Epoch: 5, Marks: []history.Mark{
		{TXID: 10, Snapshot: true},
		{TXID: 20, State: st(20), Start: history.Span{From: 2, To: 4}},
		{TXID: 30, State: st(30), Start: history.Span{From: 4, To: 5}},
	}}
	want := Fork{TXID: 8, LowerBound: true, BeforeOldest: true, Oldest: 10}
	for _, epoch := range []uint64{
		2, // its mark is at 20, after 8: a twin may have written up to it
		5, // no mark yet: a twin of the same epoch writes it now
		1, // the mark gone with retention
	} {
		got, err := ForkOf(h, epoch, 8)
		if err != nil || got != want {
			t.Errorf("epoch %d, end 8: %+v %v, want %+v", epoch, got, err, want)
		}
		if s := got.String(); !strings.Contains(s, "TXID 8 or later") || !strings.Contains(s, "cannot be told") {
			t.Errorf("epoch %d: %q says no lower bound, or that the fork is before the snapshot", epoch, s)
		}
	}
}

// A change without what the writer knows of its epoch, or without the
// files it appends, fails its checks: nothing goes out.
func TestWriteNeedsWhatTheWriterKnows(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	ch := appended(c, 3)
	ch.Confirmed = nil
	if _, err := c.Write(context.Background(), ch); !errors.Is(err, ErrCheck) || !errors.Is(err, history.ErrRules) {
		t.Fatalf("Write with no Confirmed: %v", err)
	}
	ch = appended(c, 3)
	ch.Appended = nil
	if _, err := c.Write(context.Background(), ch); !errors.Is(err, ErrCheck) || !errors.Is(err, history.ErrAppend) {
		t.Fatalf("Write with no files appended: %v", err)
	}
	if len(e.store.Versions(testPath+"/head")) != 1 || c.Err() != nil {
		t.Fatal("sent, or stopped")
	}
	e.mustWrite(c, 3)
	e.check()
}

// newManifest names the files of the base of c in a new manifest n of
// its epoch, uploaded.
func newManifest(t *testing.T, e *env, c *Committer, n uint64) Change {
	t.Helper()
	ch := appended(c, c.Base().Head.End.TXID)
	m := &ch.Next
	b, sum, err := history.EncodeManifest(m.Manifest)
	if err != nil {
		t.Fatal(err)
	}
	key := c.Layout().Manifest(c.Epoch(), n)
	if _, _, ok := e.store.Object(key); !ok {
		e.put(key, b)
	}
	m.Head.Manifest = &history.ManifestRef{Epoch: c.Epoch(), N: n, SHA256: sum}
	return ch
}

// The writer keeps what its epoch took off the lists: a version that
// names it again fails its checks. The confirmed write says what it took
// off.
func TestWriteDroppedNotNamedAgain(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.mustWrite(c, 3)
	got, err := c.Write(context.Background(), newManifest(t, e, c, 2))
	if err != nil {
		t.Fatal(err)
	}
	e.noteConfirmed(c.baseRaw)
	old := history.Key{Kind: history.KeyManifest, Epoch: 1, N: 1}
	if !slices.Contains(got.Removed, old) {
		t.Fatalf("removed %v, want the manifest %v", got.Removed, old)
	}
	if _, err := c.Write(context.Background(), newManifest(t, e, c, 1)); !errors.Is(err, ErrCheck) || !errors.Is(err, history.ErrNamedAgain) {
		t.Fatalf("Write naming the old manifest again: %v", err)
	}
	e.mustWrite(c, 4)
	e.check()
}

// Writes the store refused with an answer never land: the state file
// keeps only the writes whose outcome is not known, and stays small
// through a long run of 429.
func TestWriteRefusedLeaveTheStateFile(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	var action s3mem.Action
	e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault {
		return s3mem.Fault{Action: action, Status: 429, Code: "SlowDown"}
	}))
	// One write with no answer: it may land, it stays.
	action = s3mem.Drop
	if _, err := e.write(c, 2); !errors.Is(err, ErrNotConfirmed) {
		t.Fatal(err)
	}
	action = s3mem.Fail
	for range 200 {
		if _, err := e.write(c, 2); !errors.Is(err, ErrNotConfirmed) {
			t.Fatal(err)
		}
	}
	st, _, err := LoadState(e.stateFile("a"))
	if err != nil {
		t.Fatal(err)
	}
	// The one with no answer: each refused one went from the state file
	// once refused.
	if len(st.Attempts) != 1 || len(c.pending) != 1 {
		t.Fatalf("%d writes in the state file, %d pending, after 200 answered 429", len(st.Attempts), len(c.pending))
	}
	if info, _ := os.Stat(e.stateFile("a")); info.Size() > 16<<10 {
		t.Errorf("the state file is %d bytes", info.Size())
	}
	for _, status := range []int{400, 403, 404, 409, 412} {
		action = s3mem.Fail
		e.store.SetFault(headWrites(func(s3mem.Request) s3mem.Fault {
			return s3mem.Fault{Action: action, Status: status}
		}))
		e.write(c, 2)
		if len(c.pending) != 1 {
			t.Errorf("%d: %d pending", status, len(c.pending))
		}
	}
	e.store.SetFault(nil)
	e.mustWrite(c, 2)
	e.check()
}

// noETag is a store whose answers about the head carry no ETag: to a PUT
// while put is set, to a GET while get is set.
type noETag struct {
	*s3mem.Store
	put, get bool
}

func (s *noETag) PutObject(ctx context.Context, key string, body io.ReaderAt, size int64, opt s3.PutOptions) (string, error) {
	etag, err := s.Store.PutObject(ctx, key, body, size, opt)
	if s.put && key == testPath+"/head" {
		etag = ""
	}
	return etag, err
}

func (s *noETag) GetObject(ctx context.Context, key string, limit int64) ([]byte, string, error) {
	b, etag, err := s.Store.GetObject(ctx, key, limit)
	if s.get && key == testPath+"/head" {
		etag = ""
	}
	return b, etag, err
}

func (s *noETag) GetObjectIfNoneMatch(ctx context.Context, key, etag string, limit int64) ([]byte, string, bool, error) {
	b, now, modified, err := s.Store.GetObjectIfNoneMatch(ctx, key, etag, limit)
	if s.get && key == testPath+"/head" {
		now = ""
	}
	return b, now, modified, err
}

// The answer to the write that makes the head has no ETag: the writer
// reads the head for it, and its next write still goes over the ETag of
// its base. Another writer took over meanwhile: the write is refused, and
// the history of the other stays.
func TestWriteNoETag(t *testing.T) {
	e := newEnv(t)
	store := &noETag{Store: e.store, put: true}
	cfg := e.config("a")
	cfg.Store = store
	s, err := e.startWith(cfg, local(1), Options{})
	if err != nil {
		t.Fatal(err)
	}
	a := s.Committer
	if a.baseETag == "" {
		t.Fatal("the base has no ETag")
	}
	store.put = false
	var ow *OtherWriterError
	if _, err := e.start("b", local(1), Options{}); !errors.As(err, &ow) {
		t.Fatal(err)
	}
	b := e.mustStart("b", local(1), Options{TakeOver: true})
	e.mustWrite(b, 4)
	if _, err := e.write(a, 2); !errors.Is(err, ErrTakenOver) {
		t.Fatalf("a: %v", err)
	}
	if e.head().End.TXID != 4 {
		t.Fatalf("the head ends at %d", e.head().End.TXID)
	}
	e.check()
}

// No ETag in the answers to writes and reads of the head: Start fails and
// takes nothing as its base, and a write of a writer whose reads of the
// head lost their ETag is not confirmed. Once the ETags are back, each
// goes on.
func TestStartNoETag(t *testing.T) {
	e := newEnv(t)
	store := &noETag{Store: e.store, put: true, get: true}
	cfg := e.config("a")
	cfg.Store = store
	if _, err := e.startWith(cfg, local(1), Options{}); !errors.Is(err, errNoETag) {
		t.Fatalf("Start: %v", err)
	}
	store.put, store.get = false, false
	a, err := e.startWith(cfg, local(1), Options{})
	if err != nil {
		t.Fatal(err)
	}
	c := a.Committer
	store.put, store.get = true, true
	if _, err := e.write(c, 2); !errors.Is(err, ErrNotConfirmed) || !errors.Is(err, errNoETag) {
		t.Fatalf("Write: %v", err)
	}
	if c.baseETag == "" {
		t.Fatal("the base has no ETag")
	}
	// The write to 2 landed: the next confirms it by its bytes.
	store.put, store.get = false, false
	if got, err := e.write(c, 3); err != nil || got.Intent != uint64(2) {
		t.Fatalf("Write: %v %v", got.Intent, err)
	}
	e.mustWrite(c, 3)
	e.check()
}

// A 429 slows the writer down whatever the read of the head after it
// gives: here none.
func TestWrite429NoRead(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
		switch {
		case r.Op == "PUT" && r.Key == testPath+"/head":
			return s3mem.Fault{Action: s3mem.Fail, Status: 429, Code: "SlowDown"}
		case r.Op == "GET" && r.Key == testPath+"/head":
			return s3mem.Fault{Action: s3mem.Fail, Status: 503, Code: "ServiceUnavailable"}
		}
		return s3mem.Fault{}
	})
	if _, err := e.write(c, 2); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("Write: %v", err)
	}
	if c.Hmin() != time.Second {
		t.Fatalf("Hmin %v after a 429, want 1s", c.Hmin())
	}
	e.store.SetFault(nil)
	e.mustWrite(c, 2)
	e.check()
}

// Twins part after TXID 4, the first writes to 7, and a third machine
// takes over at 7. The other twin learns it at its next write: its fork
// is 4 as a lower bound, since 5 to 7 in the replica are its twin's.
func TestWriteTwinsThenTakeOver(t *testing.T) {
	e := newEnv(t)
	a := e.mustStart("a", local(1), Options{})
	e.mustWrite(a, 4)
	b := cloneCommitter(t, e, a, "b")
	e.mustWrite(a, 7)
	var ow *OtherWriterError
	if _, err := e.start("c", local(7), Options{}); !errors.As(err, &ow) {
		t.Fatal(err)
	}
	e.mustStart("c", local(7), Options{TakeOver: true})
	_, err := e.writeUncounted(b, 5)
	var to *TakenOverError
	if !errors.As(err, &to) || to.Fork != (Fork{TXID: 4, LowerBound: true}) {
		t.Fatalf("the twin: %v %+v", err, to)
	}
	// Its disk says the same when it starts again.
	_, err = e.startWith(b.cfg, local(5), Options{})
	if !errors.As(err, &ow) || ow.Fork == nil || *ow.Fork != (Fork{TXID: 4, LowerBound: true}) {
		t.Fatalf("Start of the twin: %v %+v", err, ow)
	}
	e.check()
}

// No twin: the last write of a writer lands with no answer and no read
// of the head after, and another machine takes over at its end and
// writes on. The fork is that end, exact: the replica names the files of
// the writer up to there, whichever version it learns it from.
func TestForkWriteLandedUnseen(t *testing.T) {
	e := newEnv(t)
	a := e.mustStart("a", local(1), Options{})
	e.mustWrite(a, 4)
	e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
		switch {
		case r.Op == "PUT" && r.Key == testPath+"/head":
			return s3mem.Fault{Action: s3mem.Lose}
		case r.Op == "GET" && r.Key == testPath+"/head":
			return s3mem.Fault{Action: s3mem.Drop}
		}
		return s3mem.Fault{}
	})
	if _, err := e.write(a, 7); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("Write: %v", err)
	}
	e.store.SetFault(nil)
	var ow *OtherWriterError
	if _, err := e.start("c", local(7), Options{}); !errors.As(err, &ow) {
		t.Fatal(err)
	}
	c := e.mustStart("c", local(7), Options{TakeOver: true})
	e.mustWrite(c, 8)
	_, err := e.write(a, 9)
	var to *TakenOverError
	if !errors.As(err, &to) || to.Fork != (Fork{TXID: 7}) {
		t.Fatalf("a: %v %+v", err, to)
	}
	_, err = e.startWith(a.cfg, local(9), Options{})
	if !errors.As(err, &ow) || ow.Fork == nil || *ow.Fork != (Fork{TXID: 7}) {
		t.Fatalf("Start of a: %v %+v", err, ow)
	}
	e.check()
}

// No twin: a process dies with its last write out, which lands. The next
// process of the disk reads it as its own, and another machine takes over
// at its end before the new epoch: the fork is that end, exact.
func TestForkRestartLosesEpoch(t *testing.T) {
	e := newEnv(t)
	a := e.mustStart("a", local(1), Options{})
	e.mustWrite(a, 4)
	e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
		switch {
		case r.Op == "PUT" && r.Key == testPath+"/head":
			return s3mem.Fault{Action: s3mem.Lose}
		case r.Op == "GET" && r.Key == testPath+"/head":
			return s3mem.Fault{Action: s3mem.Drop}
		}
		return s3mem.Fault{}
	})
	if _, err := e.write(a, 7); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("Write: %v", err)
	}
	e.store.SetFault(nil)
	cfg := e.config("a")
	cfg.beforeSend = once(func() error {
		var ow *OtherWriterError
		if _, err := e.start("c", local(7), Options{}); !errors.As(err, &ow) {
			return err
		}
		_, err := e.start("c", local(7), Options{TakeOver: true})
		return err
	})
	_, err := e.startWith(cfg, local(7), Options{})
	var ow *OtherWriterError
	if !errors.As(err, &ow) || ow.Fork == nil || *ow.Fork != (Fork{TXID: 7}) {
		t.Fatalf("Start of a: %v %+v", err, ow)
	}
	e.check()
}

// A disk that wrote the replica up to 10 was taken over, then took it back
// to fill an empty database in its place, and stopped before the fill was
// copied in. Another machine took over after it. The database of the disk
// never held a state of the replica since its takeover: the local point of
// the epoch before is not its own, and the fork is unknown (table four,
// row 1), not 10 or later.
func TestForkTakeOverClearsLocal(t *testing.T) {
	e := newEnv(t)
	a := e.mustStart("a", local(1), Options{})
	e.mustWrite(a, 10)
	var ow *OtherWriterError
	if _, err := e.start("b", local(10), Options{}); !errors.As(err, &ow) {
		t.Fatal(err)
	}
	e.mustStart("b", local(10), Options{TakeOver: true})
	// No HeldAt: the fill never got copied in.
	s, err := Start(context.Background(), e.config("a"), local(0), Options{RestoreIfEmpty: true}, e.create)
	if err != nil || !s.TookOver || s.Mode != Fill {
		t.Fatalf("the takeover to fill: %v %+v", err, s)
	}
	e.noteConfirmed(s.Committer.baseRaw)
	e.mustStart("c", local(10), Options{TakeOver: true})
	_, err = e.start("a", local(0), Options{})
	if !errors.As(err, &ow) || ow.Fork == nil || *ow.Fork != (Fork{Unknown: true}) {
		t.Fatalf("Start of a: %v %+v", err, ow)
	}
	e.check()
}

// The work on the replica reads the fork of the writer (an upload that
// finds another object at its key) while the uploads count objects
// (HeldAt): both may run at once.
func TestForkWhileHeldAt(t *testing.T) {
	e := newEnv(t)
	a := e.mustStart("a", local(1), Options{})
	h := a.Base().Head
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range uint64(1000) {
			a.HeldAt(i)
		}
	}()
	for range 1000 {
		if _, err := a.Fork(h); err != nil {
			t.Fatal(err)
		}
	}
	<-done
}

// A write confirmed settles every write over its base: the state file
// says so at once, not at the next write, so that a start after a crash
// finds no write whose outcome it does not know (design 4.5 and 6.6, item
// 19).
func TestAttemptsDroppedAfterLaterConfirm(t *testing.T) {
	e := newEnv(t)
	c := e.mustStart("a", local(1), Options{})
	e.mustWrite(c, 2)
	s, ok, err := LoadState(e.stateFile("a"))
	if err != nil || !ok {
		t.Fatalf("LoadState: %v %v", ok, err)
	}
	if len(s.Attempts) != 0 {
		t.Fatalf("%d writes of unknown outcome in the state file after a confirmed write", len(s.Attempts))
	}
	if s.Base == nil || s.Base.Version != c.Base().Head.Version || s.End != 2 {
		t.Fatalf("the state file: base %+v end %d, want version %d end 2", s.Base, s.End, c.Base().Head.Version)
	}
}

// A version that keeps the manifest takes files off by its delta: a file
// of the manifest it puts in Gone, and one the version before named in
// Recent that it drops. Both are removed, the file it still names is not.
func TestRemovedKeysDelta(t *testing.T) {
	file := func(lo, hi uint64) history.File {
		return history.File{Epoch: 1, Level: history.L1, Min: lo, Max: hi, N: hi}
	}
	a, b, c := file(2, 4), file(5, 7), file(8, 9)
	base := history.Meta{Head: history.Head{Manifest: &history.ManifestRef{Epoch: 1, N: 1}},
		Manifest: history.Manifest{Files: []history.File{a, b}}}
	prev := base.WithFiles([]history.File{a, b, c})
	next := base.WithFiles([]history.File{a})
	if len(prev.Head.Recent) != 1 || len(next.Head.Gone) != 1 {
		t.Fatalf("the delta before %v, after %v", prev.Head.Recent, next.Head.Gone)
	}
	got := removedKeys(prev, next)
	want := []history.Key{b.Key(), c.Key()}
	slices.SortFunc(got, func(x, y history.Key) int { return int(x.Min) - int(y.Min) })
	if !slices.Equal(got, want) {
		t.Fatalf("removed %v, want %v", got, want)
	}
}
