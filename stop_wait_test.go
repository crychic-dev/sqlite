// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build ((linux || darwin) && (amd64 || arm64)) || (windows && (amd64 || arm64))

package sqlite

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"
)

// gateCtx is a context the test ends, whose Err waits for the test: a
// waiter that saw its end stops there, before it looks at the lock again,
// and the test does what it likes meanwhile.
type gateCtx struct {
	context.Context
	done  chan struct{}
	inErr chan struct{}
	goOn  chan struct{}
}

func newGateCtx() *gateCtx {
	return &gateCtx{Context: context.Background(), done: make(chan struct{}), inErr: make(chan struct{}, 1), goOn: make(chan struct{})}
}

func (c *gateCtx) Done() <-chan struct{} { return c.done }

func (c *gateCtx) Err() error {
	select {
	case <-c.done:
	default:
		return nil
	}
	select {
	case c.inErr <- struct{}{}:
	default:
	}
	<-c.goOn
	return context.Canceled
}

// waitInLine runs acquireWrite in a goroutine with ctx, once it is in line.
func waitInLine(t *testing.T, l *writeLock, ctx context.Context) chan error {
	t.Helper()
	out := make(chan error, 1)
	go func() { out <- l.acquireWrite(ctx, math.MaxInt64, nil) }()
	for {
		l.mu.Lock()
		n := len(l.waiters)
		l.mu.Unlock()
		if n == 1 {
			return out
		}
		time.Sleep(time.Millisecond)
	}
}

func lockHeld(l *writeLock) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.held
}

// A writer waits for the write lock another transaction holds when the
// writes stop and its context ends, in each order the three can come in
// with the hand over of the lock. A waiter the lock did not go to never
// gives it back, and one it went to always does when the writes stopped.
func TestStopAndCancelOfAWaiter(t *testing.T) {
	why := errors.New("stopped by the test")
	for _, tc := range []struct {
		name string
		// run does what comes after the waiter saw its context end and
		// before it looks at the lock again, the lock being held by
		// another.
		run func(l *writeLock)
		// want is what the waiter gets, and heldAfter whether the lock is
		// held then.
		want      error
		heldAfter bool
	}{
		{"stop then cancel", func(l *writeLock) { l.stop(why) }, why, true},
		{"handed, stop, then cancel", func(l *writeLock) { l.release(nil); l.stop(why) }, why, false},
		{"handed then cancel", func(l *writeLock) { l.release(nil) }, nil, true},
		{"cancel alone", func(l *writeLock) {}, context.Canceled, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := &writeLock{held: true}
			ctx := newGateCtx()
			got := waitInLine(t, l, ctx)
			close(ctx.done)
			<-ctx.inErr
			tc.run(l)
			close(ctx.goOn)
			if err := <-got; !errors.Is(err, tc.want) || (tc.want == nil) != (err == nil) {
				t.Fatalf("the waiter got %v, want %v", err, tc.want)
			}
			if h := lockHeld(l); h != tc.heldAfter {
				t.Fatalf("held %v, want %v", h, tc.heldAfter)
			}
		})
	}

	// The waiter leaves its place in line and then the writes stop: the
	// holder still holds the lock, and gives it to no one.
	t.Run("cancel then stop", func(t *testing.T) {
		l := &writeLock{held: true}
		ctx := newGateCtx()
		got := waitInLine(t, l, ctx)
		close(ctx.done)
		<-ctx.inErr
		close(ctx.goOn)
		if err := <-got; !errors.Is(err, context.Canceled) {
			t.Fatalf("the waiter got %v", err)
		}
		l.stop(why)
		if !lockHeld(l) {
			t.Fatal("the lock is free while its holder runs")
		}
		l.release(nil)
		if lockHeld(l) {
			t.Fatal("the lock is held after its holder gave it back")
		}
	})

	// The writes stop as the waiter waits, and it hears it there: the lock
	// stays with its holder, which gives it to no one.
	t.Run("stop wakes the waiter", func(t *testing.T) {
		l := &writeLock{held: true}
		got := waitInLine(t, l, context.Background())
		l.stop(why)
		if err := <-got; !errors.Is(err, why) {
			t.Fatalf("the waiter got %v", err)
		}
		if !lockHeld(l) {
			t.Fatal("the lock is free while its holder runs")
		}
		l.release(nil)
		if lockHeld(l) {
			t.Fatal("the lock is held after its holder gave it back")
		}
	})
}
