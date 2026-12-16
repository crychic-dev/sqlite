// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package s3mem

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/liustack/sqlite/replica/internal/s3"
)

func TestGet(t *testing.T) {
	ctx := context.Background()
	s := New()
	if _, err := s.PutObject(ctx, "k", strings.NewReader("abcdef"), 6, s3.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	read := func(off, n int64) (string, error) {
		r, err := s.Get(ctx, "k", off, n)
		if err != nil {
			return "", err
		}
		defer r.Close()
		b, err := io.ReadAll(r)
		return string(b), err
	}
	for _, tc := range []struct {
		off, n int64
		want   string
	}{{0, -1, "abcdef"}, {2, -1, "cdef"}, {0, 3, "abc"}, {4, 10, "ef"}} {
		if got, err := read(tc.off, tc.n); got != tc.want || err != nil {
			t.Errorf("Get %d %d: %q %v, want %q", tc.off, tc.n, got, err, tc.want)
		}
	}
	if _, err := read(6, 1); status(err) != 416 {
		t.Errorf("Get past the end: %v, want 416", err)
	}
	if _, err := s.Get(ctx, "none", 0, -1); !errors.Is(err, s3.ErrNotFound) {
		t.Errorf("Get of no object: %v", err)
	}
	s.SetFault(func(r Request) Fault {
		if r.Op == "GET" {
			return Fault{Action: Fail, Status: 503}
		}
		return Fault{}
	})
	if _, err := read(0, -1); status(err) != 503 {
		t.Errorf("Get with a fault: %v", err)
	}
}

// GetRange reads as the client's does: the bytes of the range, the size
// of the object, its ETag and metadata.
func TestGetRange(t *testing.T) {
	ctx := context.Background()
	s := New()
	etag, err := s.PutObject(ctx, "k", strings.NewReader("abcdef"), 6, s3.PutOptions{Metadata: map[string]string{"sha256": "x"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		off, n int64
		want   string
	}{{0, 6, "abcdef"}, {2, 2, "cd"}, {4, 10, "ef"}, {0, 1 << 20, "abcdef"}} {
		got, err := s.GetRange(ctx, "k", tc.off, tc.n)
		if err != nil || string(got.Body) != tc.want || got.Size != 6 || got.ETag != etag || got.Metadata["sha256"] != "x" {
			t.Errorf("GetRange %d %d: %+v %v, want %q", tc.off, tc.n, got, err, tc.want)
		}
	}
	if _, err := s.GetRange(ctx, "k", 6, 1); status(err) != 416 {
		t.Errorf("GetRange past the end: %v, want 416", err)
	}
	if _, err := s.GetRange(ctx, "k", 0, 0); err == nil {
		t.Error("GetRange of no bytes: no error")
	}
	if _, err := s.GetRange(ctx, "none", 0, 1); !errors.Is(err, s3.ErrNotFound) {
		t.Errorf("GetRange of no object: %v", err)
	}
	got, _ := s.GetRange(ctx, "k", 0, 6)
	got.Body[0], got.Metadata["sha256"] = 'z', "y"
	if again, _ := s.GetRange(ctx, "k", 0, 6); string(again.Body) != "abcdef" || again.Metadata["sha256"] != "x" {
		t.Errorf("a change to what GetRange gave changed the object: %+v", again)
	}
	s.SetFault(func(r Request) Fault {
		if r.Op == "GET" {
			return Fault{Action: Fail, Status: 503}
		}
		return Fault{}
	})
	if _, err := s.GetRange(ctx, "k", 0, 1); status(err) != 503 {
		t.Errorf("GetRange with a fault: %v", err)
	}
}
