// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"context"
	"crypto/sha256"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/liustack/sqlite/replica/internal/headcas"
	"github.com/liustack/sqlite/replica/internal/history"
)

// fencedOf is the Fenced of the error err of Start, failing the test when
// err is not a *StartError.
func fencedOf(t *testing.T, err error) Fenced {
	t.Helper()
	var se *StartError
	if !errors.As(err, &se) {
		t.Fatalf("Start: %v (%T), want a *StartError", err, err)
	}
	return se.Fenced
}

// A machine refused with ErrOtherWriter changed no head, unless a write of
// the head an earlier start of it sent may still land: then it says it may
// have, and that the machine before may have stopped.
func TestFencedPreviousAttemptStillPending(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "x.db")
	a := newReplica(t, name, cfg)
	dbA := openDB(t, name)
	run(t, dbA, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	syncNow(t, a)

	other := filepath.Join(t.TempDir(), "x.db")
	_, err := New(context.Background(), other, cfg)
	var ow *OtherWriterError
	if !errors.As(err, &ow) || !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("Start of another machine: %v, want ErrOtherWriter", err)
	}
	if f := fencedOf(t, err); f != HeadNotWritten {
		t.Fatalf("Fenced %v, want %v", f, HeadNotWritten)
	}

	// An earlier takeover of the other machine sent its write of the head,
	// over the head as it is, and saw no answer: the state file holds it.
	// (A start that reads that head again takes it as its own base, and
	// goes on: the token was for it.)
	c, path, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	raw, _, err := c.GetObject(context.Background(), path+"/head", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	h, err := history.DecodeHead(raw)
	if err != nil {
		t.Fatal(err)
	}
	base := headcas.Base{Version: h.Version, SHA256: sha256.Sum256(raw)}
	h.Version, h.Epoch, h.Prev = h.Version+1, h.Epoch+1, base.SHA256
	h.Runs = append(h.Runs, history.Run{Epoch: h.Epoch, Lo: h.End.TXID + 1, Hi: h.End.TXID, Pre: h.End.State, Post: h.End.State})
	attempt, err := history.EncodeHead(h)
	if err != nil {
		t.Fatal(err)
	}
	st, ok, err := headcas.LoadState(headState(other))
	if err != nil || !ok {
		t.Fatalf("state file: %v %v", ok, err)
	}
	st.URL, st.Replica, st.Base, st.Attempts = cfg.store().URL, h.Replica, &base, [][]byte{attempt}
	if err := headcas.SaveState(headState(other), st); err != nil {
		t.Fatal(err)
	}
	// A third machine took the replica over: the write of the other one
	// may have landed before it, and been written over.
	newReplica(t, filepath.Join(t.TempDir(), "x.db"), cfg.with(takeOver(t, cfg)))
	_, err = New(context.Background(), other, cfg)
	if !errors.As(err, &ow) || !errors.Is(err, ErrOtherWriter) {
		t.Fatalf("Start of another machine with a write pending: %v, want ErrOtherWriter", err)
	}
	if f := fencedOf(t, err); f != HeadMaybeWritten {
		t.Fatalf("Fenced %v, want %v", f, HeadMaybeWritten)
	}
}

// The error of a Start says what it did to the head in words: nothing
// more when it changed nothing, and that it may have, and the machine
// before may have stopped, when that is not known.
func TestStartUnknownOutcomeText(t *testing.T) {
	under := errors.New("replica: the store")
	for _, c := range []struct {
		f    Fenced
		want string
	}{
		{HeadNotWritten, "replica: the store"},
		{HeadWritten, "replica: the store (this machine wrote the head of the replica: a machine that wrote it before stops its writes)"},
		{HeadMaybeWritten, "replica: the store (this machine may already have changed the head of the replica, and the machine that wrote it before may have stopped its writes)"},
	} {
		err := &StartError{Fenced: c.f, Err: under}
		if got := err.Error(); got != c.want {
			t.Errorf("%v: %q, want %q", c.f, got, c.want)
		}
		if !errors.Is(err, under) {
			t.Errorf("%v: errors.Is does not find the error under it", c.f)
		}
	}

	// A start refused while a write of an earlier one is pending says so.
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "x.db")
	a := newReplica(t, name, cfg)
	syncNow(t, a)
	other := filepath.Join(t.TempDir(), "x.db")
	if _, err := New(context.Background(), other, cfg); err == nil || strings.Contains(err.Error(), "may") {
		t.Fatalf("Start of another machine: %v, want ErrOtherWriter with nothing written", err)
	}
	st, _, err := headcas.LoadState(headState(other))
	if err != nil {
		t.Fatal(err)
	}
	st.URL, st.Attempts = cfg.store().URL, [][]byte{[]byte("a write of the head")}
	if err := headcas.SaveState(headState(other), st); err != nil {
		t.Fatal(err)
	}
	_, err = New(context.Background(), other, cfg)
	if err == nil || !strings.Contains(err.Error(), "may already have changed the head") {
		t.Fatalf("Start of another machine with a write pending: %v", err)
	}
}

// Every error of Start says Fenced, also one before it reads anything.
func TestStartErrorBeforeHead(t *testing.T) {
	db := openDB(t, filepath.Join(t.TempDir(), "x.db"))
	_, err := start(context.Background(), db, Store{}, nil)
	if f := fencedOf(t, err); f != HeadNotWritten {
		t.Fatalf("Fenced %v, want %v", f, HeadNotWritten)
	}
}
