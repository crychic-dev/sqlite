// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package sqlite

import (
	"context"
	"testing"
	"time"
)

// busyCall runs c.busyWait with a sleep no test waits out, and gives its
// answer.
func busyCall(c *conn, interrupted chan struct{}) chan bool {
	return busyCallLate(c, false, interrupted)
}

func busyCallLate(c *conn, late bool, interrupted chan struct{}) chan bool {
	out := make(chan bool, 1)
	go func() {
		again, _ := c.busyWait(time.Hour, late, interrupted, nil)
		out <- again
	}()
	return out
}

func busyAnswer(t *testing.T, out chan bool, want bool) {
	t.Helper()
	select {
	case got := <-out:
		if got != want {
			t.Fatalf("the wait answered %v, want %v", got, want)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the wait did not end")
	}
}

func busyStill(t *testing.T, out chan bool) {
	t.Helper()
	select {
	case got := <-out:
		t.Fatalf("the wait ended early, with %v", got)
	case <-time.After(50 * time.Millisecond):
	}
}

// A connection that a writer of the process keeps out of the file waits
// until that writer gives the write lock back, and no longer.
func TestBusyWaitForTheWriter(t *testing.T) {
	l := &writeLock{held: true, freed: make(chan struct{}, 1)}
	writer := &conn{wl: l, writing: true}
	writer.noteLock(1, 1) // its commit holds the file
	reader := &conn{wl: l}

	out := busyCall(reader, nil)
	busyStill(t, out)
	writer.noteLock(-1, -1)
	busyStill(t, out) // the lock of the driver is what it waits for
	l.release(nil)
	busyAnswer(t, out, true)
	busyLockFree(t, l)

	// For a connection that has waited half its busy timeout, the lock
	// goes to the next writer once the connection has run, and not
	// before.
	l.held = true
	writer.noteLock(1, 1)
	out = busyCallLate(reader, true, nil)
	busyStill(t, out)
	next := make(chan error, 1)
	go func() { next <- l.acquire(context.Background(), time.Hour) }()
	for n := 0; n == 0; {
		time.Sleep(time.Millisecond)
		l.mu.Lock()
		n = len(l.waiters)
		l.mu.Unlock()
	}
	writer.noteLock(-1, -1)
	l.mu.Lock()
	gap := l.gap
	l.gap = nil // release closes it: here the connection is not woken yet
	l.mu.Unlock()
	l.release(nil)
	select {
	case err := <-next:
		t.Fatalf("the next writer has the lock before the connection ran: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(gap)
	busyAnswer(t, out, true)
	if err := <-next; err != nil {
		t.Fatal(err)
	}
	l.release(nil)
	busyLockFree(t, l)

	// A connection whose wait ends for another reason, as the lock is
	// held for it, hands the lock on all the same.
	l.held = true
	writer.noteLock(1, 1)
	ctx, cancel := context.WithCancel(context.Background())
	reader.waitCtx = ctx
	out = busyCallLate(reader, true, nil)
	busyStill(t, out)
	l.mu.Lock()
	l.turn = true
	l.mu.Unlock()
	cancel()
	busyAnswer(t, out, false)
	writer.noteLock(-1, -1)
	busyLockFree(t, l)
}

// busyLockFree says no one holds l and no one waits at it.
func busyLockFree(t *testing.T, l *writeLock) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.held || l.turn || l.gapLate != 0 || len(l.waiters) != 0 {
		t.Fatalf("held %v, turn %v, %d and %d waiters", l.held, l.turn, l.gapLate, len(l.waiters))
	}
}

// The connection that commits and cannot, because readers of the process
// hold the file, waits until the last of them lets go. It is the one that
// holds SQLite's PENDING, whatever the driver says of it: the connection
// that runs a batch of the queue as it gives the write lock back is no
// longer writing for the driver, and the readers it waits for are not
// another process.
func TestBusyWaitForReaders(t *testing.T) {
	l := &writeLock{held: true, freed: make(chan struct{}, 1)}
	writer := &conn{wl: l, leading: true}
	writer.noteLock(1, 1)
	r1, r2 := &conn{wl: l}, &conn{wl: l}
	r1.noteLock(1, 0)
	r2.noteLock(1, 0)

	out := busyCall(writer, nil)
	busyStill(t, out)
	r1.noteLock(-1, 0)
	busyStill(t, out) // r2 still reads
	r2.noteLock(-1, 0)
	busyAnswer(t, out, true)
	if l.wantFree.Load() {
		t.Fatal("the writer still asks to be woken")
	}

	// A token left on the channel does not end the next wait.
	r1.noteLock(1, 0)
	l.wantFree.Store(true)
	r2.noteLock(1, 0)
	r2.noteLock(-1, 0)
	l.wantFree.Store(false)
	out = busyCall(writer, nil)
	busyStill(t, out)
	r1.noteLock(-1, 0)
	busyAnswer(t, out, true)
}

// A connection that holds the write lock of the process, or runs a batch of
// the queue with it, and waits for no reader of the process, is kept out by
// another process: it looks again after pollOther, however long SQLite's
// handler would sleep. One that does not hold the lock sleeps as long as
// SQLite's handler would (TestBusyWaitEnds).
func TestBusyWaitOtherProcess(t *testing.T) {
	for _, c := range []*conn{
		{wl: &writeLock{held: true}, writing: true},
		{wl: &writeLock{held: true}, leading: true},
	} {
		start := time.Now()
		again, polled := c.busyWait(time.Hour, false, nil, nil)
		if !again || !polled {
			t.Fatalf("again %v, polled %v, want both", again, polled)
		}
		if d := time.Since(start); d < pollOther || d > 5*time.Second {
			t.Fatalf("writing %v, leading %v: the wait took %v, want %v", c.writing, c.leading, d, pollOther)
		}
	}
}

// Kept out by another process in the step of a statement that writes main,
// a connection tries for WAL_WRITE_LOCK at once and then each pollOther,
// for as long as SQLite's handler would sleep, and returns once it has it:
// SQLite tries again at once. A context that is done ends the wait. One
// that waits for a writer of its own process never tries.
func TestBusyWaitReserves(t *testing.T) {
	tries, after := 0, 0
	try := func() bool { tries++; return tries > after }
	c := &conn{wl: &writeLock{held: true}, writing: true}
	start := time.Now()
	if again, polled := c.busyWait(time.Hour, false, nil, try); !again || !polled || tries != 1 {
		t.Fatalf("again %v, polled %v, %d tries, want true, true, 1", again, polled, tries)
	}
	if d := time.Since(start); d >= pollOther {
		t.Errorf("the wait that reserved at once took %v, want under %v", d, pollOther)
	}
	tries, after = 0, 3
	if again, polled := c.busyWait(time.Hour, false, nil, try); !again || !polled || tries != 4 {
		t.Fatalf("again %v, polled %v, %d tries, want true, true, 4", again, polled, tries)
	}
	tries, after = 0, 1<<30
	start = time.Now()
	if again, polled := c.busyWait(10*time.Millisecond, false, nil, try); !again || !polled || tries < 2 {
		t.Fatalf("again %v, polled %v, %d tries, want true, true, 2 or more", again, polled, tries)
	}
	if d := time.Since(start); d < 10*time.Millisecond {
		t.Errorf("the wait that never reserved took %v, want 10ms", d)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c.waitCtx = ctx
	if again, _ := c.busyWait(time.Hour, false, nil, try); again {
		t.Error("a done context did not end the wait")
	}
	// A writer that commits in a rollback journal and waits for a reader
	// of its own process is woken as the reader lets go, and does not try.
	// With no reader of the process left it is another process that keeps
	// it out, and it tries.
	l := &writeLock{held: true, freed: make(chan struct{}, 1)}
	writer, reader := &conn{wl: l, writing: true}, &conn{wl: l}
	writer.noteLock(1, 1)
	reader.noteLock(1, 0)
	tries, after = 0, 0
	writer.busyWait(time.Millisecond, false, nil, try)
	if tries != 0 {
		t.Error("a writer that waited for a reader of its process tried for the lock")
	}
	reader.noteLock(-1, 0)
	writer.busyWait(time.Millisecond, false, nil, try)
	if tries != 1 {
		t.Errorf("a writer kept out by another process tried %d times, want 1", tries)
	}
}

// A lock no connection of the process holds is waited for as SQLite would,
// and a context that is done, or an interrupt, ends each of the three waits.
func TestBusyWaitEnds(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  func(l *writeLock, c, other *conn)
	}{
		{"another process", func(l *writeLock, c, other *conn) {}},
		{"a writer", func(l *writeLock, c, other *conn) {
			l.held = true
			other.noteLock(1, 1)
		}},
		{"readers", func(l *writeLock, c, other *conn) {
			c.noteLock(1, 1)
			other.noteLock(1, 0)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := &writeLock{freed: make(chan struct{}, 1)}
			c, other := &conn{wl: l}, &conn{wl: l}
			tc.set(l, c, other)

			ctx, cancel := context.WithCancel(context.Background())
			c.waitCtx = ctx
			out := busyCall(c, nil)
			busyStill(t, out)
			cancel()
			busyAnswer(t, out, false)
			c.waitCtx = nil

			interrupted := make(chan struct{}, 1)
			out = busyCall(c, interrupted)
			busyStill(t, out)
			interrupted <- struct{}{}
			busyAnswer(t, out, true) // SQLite then looks at its interrupt flag

			// The time SQLite's handler would sleep.
			start := time.Now()
			if again, polled := c.busyWait(20*time.Millisecond, false, nil, nil); !again || polled {
				t.Fatalf("again %v, polled %v, want again only", again, polled)
			}
			if d := time.Since(start); d < 20*time.Millisecond || d > 5*time.Second {
				t.Fatalf("the wait took %v, want 20ms", d)
			}
		})
	}
}

// A connection with no file, as one in memory, sleeps as SQLite would.
func TestBusyWaitWithoutFile(t *testing.T) {
	c := &conn{}
	start := time.Now()
	if again, polled := c.busyWait(5*time.Millisecond, false, nil, nil); !again || polled {
		t.Fatalf("again %v, polled %v, want again only", again, polled)
	}
	if d := time.Since(start); d < 5*time.Millisecond {
		t.Fatalf("the wait took %v, want 5ms", d)
	}
}
