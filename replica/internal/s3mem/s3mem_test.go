// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package s3mem

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/s3"
)

func status(err error) int {
	var e *s3.Error
	if errors.As(err, &e) {
		return e.StatusCode
	}
	return 0
}

func TestConditions(t *testing.T) {
	ctx := context.Background()
	s := New()
	put := func(body string, opt s3.PutOptions) (string, error) {
		return s.PutObject(ctx, "k", strings.NewReader(body), int64(len(body)), opt)
	}
	if _, err := put("a", s3.PutOptions{IfMatch: new(`"x"`)}); status(err) != 404 {
		t.Errorf("If-Match on no object: %v, want 404", err)
	}
	e1, err := put("a", s3.PutOptions{IfNoneMatch: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := put("b", s3.PutOptions{IfNoneMatch: true}); !errors.Is(err, s3.ErrPreconditionFailed) {
		t.Errorf("If-None-Match on an object: %v", err)
	}
	if _, err := put("b", s3.PutOptions{IfMatch: new(`"x"`)}); !errors.Is(err, s3.ErrPreconditionFailed) {
		t.Errorf("If-Match with a wrong ETag: %v", err)
	}
	e2, err := put("b", s3.PutOptions{IfMatch: new(e1)})
	if err != nil || e2 == e1 {
		t.Fatalf("If-Match with the right ETag: %s %v", e2, err)
	}
	if b, etag, err := s.GetObject(ctx, "k", 10); string(b) != "b" || etag != e2 || err != nil {
		t.Errorf("GetObject: %q %s %v", b, etag, err)
	}
	if v := s.Versions("k"); len(v) != 2 || string(v[1].Body) != "b" || v[1].IfMatch != e1 {
		t.Errorf("versions %+v", v)
	}
	s.SetModes(Modes{MatchMissing412: true})
	if _, err := s.PutObject(ctx, "k2", strings.NewReader("a"), 1, s3.PutOptions{IfMatch: new(`"x"`)}); status(err) != 412 {
		t.Errorf("If-Match on no object, as R2: %v, want 412", err)
	}
	s.SetModes(Modes{MatchMissingWrites: true})
	if _, err := s.PutObject(ctx, "k3", strings.NewReader("a"), 1, s3.PutOptions{IfMatch: new(`"x"`)}); err != nil {
		t.Errorf("If-Match on no object, with the bug: %v", err)
	}
}

func TestFaults(t *testing.T) {
	ctx := context.Background()
	s := New()
	var action Action
	s.SetFault(func(r Request) Fault {
		if r.Op == "PUT" {
			return Fault{Action: action, Status: 503}
		}
		return Fault{}
	})
	put := func(key string) error {
		_, err := s.PutObject(ctx, key, strings.NewReader("a"), 1, s3.PutOptions{})
		return err
	}
	for _, tc := range []struct {
		action Action
		lands  bool
	}{{Fail, false}, {Drop, false}, {Lose, true}, {Late, false}} {
		action = tc.action
		key := "k" + string(rune('0'+tc.action))
		err := put(key)
		if tc.action == Fail && status(err) != 503 || tc.action != Fail && !errors.Is(err, s3.ErrNoAnswer) {
			t.Errorf("action %d: %v", tc.action, err)
		}
		if _, _, ok := s.Object(key); ok != tc.lands {
			t.Errorf("action %d: landed %v", tc.action, ok)
		}
	}
	h := s.Held()
	if len(h) != 1 {
		t.Fatalf("%d held", len(h))
	}
	if err := h[0].Release(); err != nil {
		t.Fatal(err)
	}
	if _, _, ok := s.Object(h[0].Request().Key); !ok || len(s.Held()) != 0 {
		t.Error("the late request did not land")
	}
}

func TestRatePerKey(t *testing.T) {
	ctx := context.Background()
	s := New()
	now := time.Unix(1000, 0)
	s.SetNow(func() time.Time { return now })
	s.SetModes(Modes{RatePerKey: time.Second})
	put := func() error { _, err := s.PutObject(ctx, "k", strings.NewReader("a"), 1, s3.PutOptions{}); return err }
	if err := put(); err != nil {
		t.Fatal(err)
	}
	if err := put(); status(err) != 429 {
		t.Errorf("second write in a second: %v, want 429", err)
	}
	now = now.Add(time.Second)
	if err := put(); err != nil {
		t.Errorf("after a second: %v", err)
	}
}

// What the store gives a test, its versions, the requests a fault sees
// and the requests held, are copies: changing them leaves the store as it
// was.
func TestGivesCopies(t *testing.T) {
	ctx := context.Background()
	s := New()
	var seen []Request
	s.SetFault(func(r Request) Fault {
		seen = append(seen, r)
		if r.Op == "PUT" && r.Key == "late" {
			return Fault{Action: Late}
		}
		return Fault{}
	})
	for _, key := range []string{"k", "late"} {
		s.PutObject(ctx, key, strings.NewReader("a"), 1, s3.PutOptions{})
	}
	s.Versions("k")[0].Body[0] = 'b'
	for _, r := range seen {
		r.Body[0] = 'c'
	}
	h := s.Held()
	h[0].Request().Body[0] = 'd'
	if err := h[0].Release(); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"k", "late"} {
		if b, _, err := s.GetObject(ctx, key, 10); string(b) != "a" || err != nil {
			t.Errorf("GetObject %s: %q %v", key, b, err)
		}
		if v := s.Versions(key); len(v) != 1 || string(v[0].Body) != "a" {
			t.Errorf("versions of %s: %+v", key, v)
		}
	}
}

// Late on a DELETE holds it: the object stays until Release.
func TestLateDelete(t *testing.T) {
	ctx := context.Background()
	s := New()
	s.PutObject(ctx, "k", strings.NewReader("a"), 1, s3.PutOptions{})
	s.SetFault(func(r Request) Fault {
		if r.Op == "DELETE" {
			return Fault{Action: Late}
		}
		return Fault{}
	})
	if err := s.Delete(ctx, "k"); !errors.Is(err, s3.ErrNoAnswer) {
		t.Fatalf("Delete: %v", err)
	}
	h := s.Held()
	if _, _, ok := s.Object("k"); !ok || len(h) != 1 || h[0].Request().Op != "DELETE" {
		t.Fatalf("the late DELETE: object there %v, %d held", ok, len(h))
	}
	if err := h[0].Release(); err != nil {
		t.Fatal(err)
	}
	if _, _, ok := s.Object("k"); ok || len(s.Held()) != 0 {
		t.Error("the late DELETE did not land")
	}
}

// An If-Match with an empty ETag is refused, as the client refuses it.
func TestEmptyIfMatch(t *testing.T) {
	ctx := context.Background()
	s := New()
	s.PutObject(ctx, "k", strings.NewReader("a"), 1, s3.PutOptions{})
	if _, err := s.PutObject(ctx, "k", strings.NewReader("b"), 1, s3.PutOptions{IfMatch: new("")}); err == nil || status(err) != 0 {
		t.Errorf("If-Match with no ETag: %v, want it refused before the store", err)
	}
	if v := s.Versions("k"); len(v) != 1 {
		t.Errorf("%d versions", len(v))
	}
}

// A conditional GET answers as the client's does: unchanged (304) when
// the ETag is the object's, the object otherwise, 404 when there is
// none. A fault sees it with its ETag, and can delay or fail it.
func TestConditionalGet(t *testing.T) {
	ctx := context.Background()
	s := New()
	e1, _ := s.PutObject(ctx, "k", strings.NewReader("a"), 1, s3.PutOptions{})
	b, etag, modified, err := s.GetObjectIfNoneMatch(ctx, "k", e1, 10)
	if err != nil || modified || b != nil || etag != e1 {
		t.Errorf("the ETag it has: %q %s modified %v, %v", b, etag, modified, err)
	}
	e2, _ := s.PutObject(ctx, "k", strings.NewReader("b"), 1, s3.PutOptions{})
	b, etag, modified, err = s.GetObjectIfNoneMatch(ctx, "k", e1, 10)
	if err != nil || !modified || string(b) != "b" || etag != e2 {
		t.Errorf("an older ETag: %q %s modified %v, %v", b, etag, modified, err)
	}
	if _, _, _, err := s.GetObjectIfNoneMatch(ctx, "none", e1, 10); !errors.Is(err, s3.ErrNotFound) {
		t.Errorf("no object: %v", err)
	}
	if _, _, _, err := s.GetObjectIfNoneMatch(ctx, "k", e1, 0); err == nil {
		t.Error("past its limit: no error")
	}
	if _, _, _, err := s.GetObjectIfNoneMatch(ctx, "k", "", 10); err == nil || status(err) != 0 {
		t.Errorf("an empty ETag: %v, want it refused before the store", err)
	}

	var seen []Request
	s.SetFault(func(r Request) Fault {
		seen = append(seen, r)
		if r.Op == "GET" && r.ETag != "" {
			return Fault{Action: Fail, Status: 503, Code: "SlowDown", Delay: 20 * time.Millisecond}
		}
		return Fault{}
	})
	start := time.Now()
	if _, _, _, err := s.GetObjectIfNoneMatch(ctx, "k", e2, 10); status(err) != 503 || time.Since(start) < 20*time.Millisecond {
		t.Errorf("the fault: %v after %v", err, time.Since(start))
	}
	if _, _, err := s.GetObject(ctx, "k", 10); err != nil {
		t.Errorf("a GET with no condition: %v", err)
	}
	if len(seen) != 2 || seen[0].ETag != e2 || seen[1].ETag != "" {
		t.Errorf("seen %+v", seen)
	}
}
