// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package s3mem

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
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

// file is a local file of the test, whose bytes a fault changes between
// two reads of the client.
func file(t *testing.T, b string) *os.File {
	t.Helper()
	f, err := os.Create(filepath.Join(t.TempDir(), "f"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	if _, err := f.WriteString(b); err != nil {
		t.Fatal(err)
	}
	return f
}

// The store checks the SHA-256 each request is signed with against the
// bytes sent, unless IgnoreBodyHash: bytes that changed between the
// client's hash and its send are refused, as are bytes PutBytes gives
// with a SHA-256 that is not theirs. A store that does not check takes
// them. Before runs between the hash and the send.
func TestBodyHash(t *testing.T) {
	ctx := context.Background()
	for _, ignore := range []bool{false, true} {
		t.Run(fmt.Sprintf("ignore=%v", ignore), func(t *testing.T) {
			s := New()
			s.SetModes(Modes{IgnoreBodyHash: ignore})
			b := []byte("0123456789")
			sum := sha256.Sum256(b)
			wrong := sha256.Sum256([]byte("other"))
			if _, err := s.PutBytes(ctx, "right", b, s3.PutOptions{SHA256: &sum}); err != nil {
				t.Fatal(err)
			}
			_, err := s.PutBytes(ctx, "wrong", b, s3.PutOptions{SHA256: &wrong})
			landed(t, s, "PutBytes of a wrong SHA-256", "wrong", err, ignore, "0123456789")
			if _, err := s.PutBytes(ctx, "none", b, s3.PutOptions{}); err == nil || status(err) != 0 {
				t.Errorf("PutBytes with no SHA-256: %v, want it refused before the store", err)
			}

			// One PUT of a local file changed after the client hashed it.
			f := file(t, "0123456789")
			s.SetFault(func(r Request) Fault {
				if r.Op == "PUT" && r.Key == "changed" {
					return Fault{Before: func() { f.WriteAt([]byte("x"), 0) }}
				}
				return Fault{}
			})
			_, err = s.PutObject(ctx, "changed", f, 10, s3.PutOptions{})
			landed(t, s, "a file changed after its hash", "changed", err, ignore, "x123456789")

			// In parts: one changed between its hash and its send.
			s.SetPartSize(4)
			f = file(t, "0123456789")
			var seen []string
			s.SetFault(func(r Request) Fault {
				seen = append(seen, fmt.Sprintf("%s %s %s", r.Op, r.Key, r.Body))
				if r.Op == "UploadPart" && string(r.Body) == "4567" {
					return Fault{Before: func() { f.WriteAt([]byte("x"), 5) }}
				}
				return Fault{}
			})
			_, err = s.PutObject(ctx, "parts", f, 10, s3.PutOptions{Multipart: true})
			landed(t, s, "a part changed after its hash", "parts", err, ignore, "01234x6789")
			want := []string{"UploadPart parts 0123", "UploadPart parts 4567"}
			if ignore {
				want = append(want, "UploadPart parts 89", "PUT parts 01234x6789")
			}
			if fmt.Sprint(seen) != fmt.Sprint(want) {
				t.Errorf("requests %q, want %q", seen, want)
			}

			// In parts, the SHA-256 of the whole given: a part changed before
			// its hash is caught before the completion, on any store.
			f = file(t, "0123456789")
			whole := sha256.Sum256([]byte("0123456789"))
			seen = nil
			s.SetFault(func(r Request) Fault {
				seen = append(seen, fmt.Sprintf("%s %s %s", r.Op, r.Key, r.Body))
				if r.Op == "UploadPart" && string(r.Body) == "0123" {
					return Fault{Before: func() { f.WriteAt([]byte("x"), 9) }}
				}
				return Fault{}
			})
			_, err = s.PutObject(ctx, "whole", f, 10, s3.PutOptions{Multipart: true, SHA256: &whole})
			if !errors.Is(err, s3.ErrBodyChanged) {
				t.Errorf("parts not of the SHA-256 of the whole: %v, want ErrBodyChanged", err)
			}
			if _, _, ok := s.Object("whole"); ok {
				t.Error("parts not of the SHA-256 of the whole: landed")
			}
			if want := []string{"UploadPart whole 0123", "UploadPart whole 4567", "UploadPart whole 8x"}; fmt.Sprint(seen) != fmt.Sprint(want) {
				t.Errorf("requests %q, want %q", seen, want)
			}
		})
	}
}

// landed checks what a PUT of bytes the store should refuse did: refused
// with a 400, nothing at key, or, on a store that does not check, the
// bytes sent at key.
func landed(t *testing.T, s *Store, what, key string, err error, ignore bool, sent string) {
	t.Helper()
	b, _, ok := s.Object(key)
	switch {
	case ignore && (err != nil || string(b) != sent):
		t.Errorf("%s, a store that does not check: %q there, %v", what, b, err)
	case !ignore && (status(err) != 400 || ok):
		t.Errorf("%s: %v, %q there, want a 400 and nothing", what, err, b)
	}
}

// The steps of a multipart upload, each a request a fault sees: parts are
// checked against the SHA-256 they are signed with (unless
// IgnoreBodyHash), the completion makes the object of the parts it names,
// with If-None-Match, and ends the upload, as an abort does.
func TestMultipartSteps(t *testing.T) {
	ctx := context.Background()
	s := New()
	var ops []string
	s.SetFault(func(r Request) Fault {
		ops = append(ops, r.Op)
		return Fault{}
	})
	part := []byte("0123")
	wrong := sha256.Sum256([]byte("other"))
	id, err := s.CreateMultipartUpload(ctx, "k", s3.PutOptions{Metadata: map[string]string{"sha256": "ab"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.UploadPart(ctx, "k", id, 1, part, wrong); status(err) != 400 {
		t.Errorf("a part of a wrong SHA-256: %v, want 400", err)
	}
	e1, err := s.UploadPart(ctx, "k", id, 1, part, sha256.Sum256(part))
	if err != nil || e1 == "" {
		t.Fatalf("UploadPart: %q, %v", e1, err)
	}
	if _, err := s.CompleteMultipartUpload(ctx, "k", id, []s3.Part{{PartNumber: 1, ETag: `"x"`}}, true); status(err) != 400 {
		t.Errorf("a completion naming a part not sent: %v, want 400", err)
	}
	etag, err := s.CompleteMultipartUpload(ctx, "k", id, []s3.Part{{PartNumber: 1, ETag: e1}}, true)
	if err != nil {
		t.Fatal(err)
	}
	if b, got, ok := s.Object("k"); !ok || string(b) != "0123" || got != etag || !strings.HasSuffix(etag, `-1"`) {
		t.Errorf("the object: %q %s, ETag answered %s", b, got, etag)
	}
	if info, err := s.Head(ctx, "k"); err != nil || info.Metadata["sha256"] != "ab" {
		t.Errorf("Head: %+v %v", info, err)
	}
	if _, err := s.CompleteMultipartUpload(ctx, "k", id, []s3.Part{{PartNumber: 1, ETag: e1}}, false); status(err) != 404 {
		t.Errorf("a completion of an upload completed: %v, want 404", err)
	}
	if _, err := s.UploadPart(ctx, "k", id, 2, part, sha256.Sum256(part)); status(err) != 404 {
		t.Errorf("a part of an upload completed: %v, want 404", err)
	}

	// If-None-Match on a key that has an object.
	id, _ = s.CreateMultipartUpload(ctx, "k", s3.PutOptions{})
	e1, _ = s.UploadPart(ctx, "k", id, 1, part, sha256.Sum256(part))
	if _, err := s.CompleteMultipartUpload(ctx, "k", id, []s3.Part{{PartNumber: 1, ETag: e1}}, true); status(err) != 412 {
		t.Errorf("If-None-Match on an object: %v, want 412", err)
	}
	if err := s.AbortMultipartUpload(ctx, "k", id); err != nil {
		t.Fatal(err)
	}
	if _, err := s.UploadPart(ctx, "k", id, 1, part, sha256.Sum256(part)); status(err) != 404 {
		t.Errorf("a part of an upload aborted: %v, want 404", err)
	}

	// A store that does not check takes the part, and makes the object of
	// the bytes sent.
	s.SetModes(Modes{IgnoreBodyHash: true})
	id, _ = s.CreateMultipartUpload(ctx, "k2", s3.PutOptions{})
	e1, err = s.UploadPart(ctx, "k2", id, 1, part, wrong)
	if err != nil {
		t.Fatalf("a part of a wrong SHA-256 on a store that does not check: %v", err)
	}
	if _, err := s.CompleteMultipartUpload(ctx, "k2", id, []s3.Part{{PartNumber: 1, ETag: e1}}, true); err != nil {
		t.Fatal(err)
	}
	if b, _, _ := s.Object("k2"); string(b) != "0123" {
		t.Errorf("the object %q", b)
	}
	want := "CreateMultipartUpload UploadPart UploadPart CompleteMultipartUpload CompleteMultipartUpload HEAD CompleteMultipartUpload UploadPart" +
		" CreateMultipartUpload UploadPart CompleteMultipartUpload AbortMultipartUpload UploadPart" +
		" CreateMultipartUpload UploadPart CompleteMultipartUpload"
	if got := strings.Join(ops, " "); got != want {
		t.Errorf("requests\n%s\nwant\n%s", got, want)
	}
}

// A cache in front: every read of a key gives the object as the first
// read of it found it, whatever was written since. A conditional read of
// the old ETag answers unchanged.
func TestCache(t *testing.T) {
	ctx := context.Background()
	s := New()
	s.SetModes(Modes{Cache: true})
	e1, _ := s.PutObject(ctx, "k", strings.NewReader("a"), 1, s3.PutOptions{})
	if b, etag, err := s.GetObject(ctx, "k", 10); string(b) != "a" || etag != e1 || err != nil {
		t.Fatalf("GetObject: %q %s %v", b, etag, err)
	}
	e2, err := s.PutObject(ctx, "k", strings.NewReader("b"), 1, s3.PutOptions{IfMatch: new(e1)})
	if err != nil {
		t.Fatal(err)
	}
	if b, etag, err := s.GetObject(ctx, "k", 10); string(b) != "a" || etag != e1 || err != nil {
		t.Errorf("GetObject after a write: %q %s %v, want the cached a", b, etag, err)
	}
	if _, etag, modified, err := s.GetObjectIfNoneMatch(ctx, "k", e1, 10); modified || etag != e1 || err != nil {
		t.Errorf("a conditional GET of the old ETag: %s modified %v, %v, want unchanged", etag, modified, err)
	}
	if r, err := s.Get(ctx, "k", 0, -1); err != nil {
		t.Error(err)
	} else if b, _ := io.ReadAll(r); string(b) != "a" {
		t.Errorf("Get: %q", b)
	}
	if info, err := s.Head(ctx, "k"); err != nil || info.ETag != e1 {
		t.Errorf("Head: %+v %v", info, err)
	}
	// A key not read before is read as it is, then kept.
	s.PutObject(ctx, "k2", strings.NewReader("c"), 1, s3.PutOptions{})
	if _, _, modified, err := s.GetObjectIfNoneMatch(ctx, "k2", e2, 10); !modified || err != nil {
		t.Errorf("a key not read before: modified %v, %v", modified, err)
	}
	// Without the cache, the object written last.
	s.SetModes(Modes{})
	if b, etag, err := s.GetObject(ctx, "k", 10); string(b) != "b" || etag != e2 || err != nil {
		t.Errorf("GetObject with no cache: %q %s %v", b, etag, err)
	}
}

// Reused ETags: the writes of a key take the ETags "r1" and "r2" in turn,
// so a writer that holds an ETag two writes old writes over the key.
func TestReuseETags(t *testing.T) {
	ctx := context.Background()
	s := New()
	s.SetModes(Modes{ReuseETags: true})
	put := func(body, ifMatch string) (string, error) {
		opt := s3.PutOptions{}
		if ifMatch != "" {
			opt.IfMatch = new(ifMatch)
		}
		return s.PutObject(ctx, "k", strings.NewReader(body), int64(len(body)), opt)
	}
	e1, _ := put("a", "")
	e2, err := put("b", e1)
	if err != nil {
		t.Fatal(err)
	}
	e3, err := put("c", e2)
	if err != nil || e1 != `"r1"` || e2 != `"r2"` || e3 != e1 {
		t.Fatalf("ETags %s %s %s, %v", e1, e2, e3, err)
	}
	if _, err := put("d", e1); err != nil {
		t.Errorf("a write over the ETag of the first version: %v, want it taken", err)
	}
	if b, _, _ := s.Object("k"); string(b) != "d" {
		t.Errorf("the object %q", b)
	}
}
