// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package s3mem is an S3 store in memory for tests, with the methods of
// the client of package s3 the replicator calls. Conditional writes are
// linear: each is checked and applied under one lock. A test can make the
// store break the rules a store must keep (Modes), and make any request
// fail, lose its answer, or land late (Fault).
//
// It keeps every version each key was written with, so that a test can
// look at every version of the head the store ever took.
package s3mem

import (
	"cmp"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"iter"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/liustack/sqlite/replica/internal/s3"
)

// Modes are the ways a store can break the rules of conditional writes,
// and the limits of R2.
type Modes struct {
	// IgnoreIfMatch writes over an object whatever ETag If-Match gives.
	IgnoreIfMatch bool
	// MatchMissingWrites writes when If-Match names a key with no object
	// (MinIO before its fix #21526).
	MatchMissingWrites bool
	// MatchMissing412 answers 412 to If-Match on a key with no object,
	// where AWS answers 404.
	MatchMissing412 bool
	// IgnoreIfNoneMatch writes over an object with If-None-Match.
	IgnoreIfNoneMatch bool
	// IgnoreMultipartIfNoneMatch does so for multipart uploads only.
	IgnoreMultipartIfNoneMatch bool
	// RatePerKey answers 429 to a write of a key written less than this
	// before (R2 takes one write of a key a second).
	RatePerKey time.Duration
}

// Request is a request as a fault sees it.
type Request struct {
	N           int    // of all requests to the store, from 1
	Op          string // PUT, GET, HEAD, LIST or DELETE
	Key         string // the prefix of a LIST
	Body        []byte // a copy: changing it changes nothing in the store
	IfMatch     string
	IfNoneMatch bool
	Multipart   bool
	// ETag is the If-None-Match of a conditional GET, empty for any other
	// request.
	ETag string
}

// Action is what a fault does with a request.
type Action int

// Actions of a fault.
const (
	// Pass the request on.
	Pass Action = iota
	// Fail answers Status (and Code), and the request does nothing.
	Fail
	// Lose applies the request and answers nothing (s3.ErrNoAnswer).
	Lose
	// Drop answers nothing, and the request does nothing.
	Drop
	// Late answers nothing now, and holds a PUT or a DELETE: it lands when
	// the test calls Release on it (Store.Held). A read is not held: it
	// answers nothing.
	Late
)

// copy is r with a body of its own, for a fault or a test to change.
func (r Request) copy() Request {
	r.Body = slices.Clone(r.Body)
	return r
}

// Fault is what happens to one request.
type Fault struct {
	Action Action
	Status int    // of Fail
	Code   string // of Fail
	// Delay waits before the request reaches the store.
	Delay time.Duration
}

// Version is one write a key took.
type Version struct {
	Body        []byte
	ETag        string
	IfMatch     string // the condition it was written with
	IfNoneMatch bool
	Time        time.Time
}

type object struct {
	body     []byte
	etag     string
	meta     map[string]string
	modified time.Time
}

// Store is the store. The zero value is not ready: use New.
type Store struct {
	mu        sync.Mutex
	objects   map[string]*object
	versions  map[string][]Version
	lastWrite map[string]time.Time
	modes     Modes
	fault     func(Request) Fault
	now       func() time.Time
	n         int
	held      []*Held
}

// New is an empty store.
func New() *Store {
	return &Store{objects: map[string]*object{}, versions: map[string][]Version{}, lastWrite: map[string]time.Time{}, now: time.Now}
}

// SetModes sets the ways the store breaks the rules.
func (s *Store) SetModes(m Modes) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.modes = m
}

// SetFault sets what happens to each request from now on, nil for nothing.
func (s *Store) SetFault(f func(Request) Fault) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fault = f
}

// SetNow sets the clock of the times of the objects and of RatePerKey.
func (s *Store) SetNow(now func() time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.now = now
}

// Versions is every write key took, in order, each body a copy.
func (s *Store) Versions(key string) []Version {
	s.mu.Lock()
	defer s.mu.Unlock()
	vs := slices.Clone(s.versions[key])
	for i := range vs {
		vs[i].Body = slices.Clone(vs[i].Body)
	}
	return vs
}

// Object is the object at key now.
func (s *Store) Object(key string) ([]byte, string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, ok := s.objects[key]
	if !ok {
		return nil, "", false
	}
	return slices.Clone(o.body), o.etag, true
}

// Keys is the keys of the objects there now, in order.
func (s *Store) Keys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Sorted(maps.Keys(s.objects))
}

// Held is the requests held by Late that have not landed.
func (s *Store) Held() []*Held {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.held)
}

// Held is a request that lands late.
type Held struct {
	s    *Store
	req  Request
	land func() error
}

// Request is the request held, its body a copy.
func (h *Held) Request() Request { return h.req.copy() }

// Release lands the request now, once, and gives the error the store would have
// answered.
func (h *Held) Release() error {
	h.s.mu.Lock()
	defer h.s.mu.Unlock()
	if !slices.Contains(h.s.held, h) {
		return fmt.Errorf("s3mem: %s %s landed already", h.req.Op, h.req.Key)
	}
	h.s.held = slices.DeleteFunc(h.s.held, func(x *Held) bool { return x == h })
	return h.land()
}

func errorOf(op, key string, status int, code string) error {
	return &s3.Error{Op: op, Key: key, StatusCode: status, Code: code}
}

func noAnswer(op, key string) error {
	return fmt.Errorf("s3mem: %s %s: %w", op, key, s3.ErrNoAnswer)
}

func etagOf(b []byte, multipart bool) string {
	sum := md5.Sum(b)
	e := hex.EncodeToString(sum[:])
	if multipart {
		e += "-1"
	}
	return `"` + e + `"`
}

// enter counts the request and asks the fault what to do. A fault that
// fails the request gives its error.
func (s *Store) enter(ctx context.Context, r Request) (Fault, error) {
	s.mu.Lock()
	s.n++
	r.N = s.n
	f := Fault{}
	if s.fault != nil {
		f = s.fault(r.copy())
	}
	s.mu.Unlock()
	if f.Delay > 0 {
		t := time.NewTimer(f.Delay)
		select {
		case <-ctx.Done():
			t.Stop()
			return f, ctx.Err()
		case <-t.C:
		}
	}
	if err := ctx.Err(); err != nil {
		return f, err
	}
	switch f.Action {
	case Fail:
		return f, errorOf(r.Op, r.Key, f.Status, f.Code)
	case Drop:
		return f, noAnswer(r.Op, r.Key)
	}
	return f, nil
}

// PutObject writes the object, with the conditions of opt.
func (s *Store) PutObject(ctx context.Context, key string, body io.ReaderAt, size int64, opt s3.PutOptions) (string, error) {
	b := make([]byte, size)
	if _, err := body.ReadAt(b, 0); err != nil && !(err == io.EOF && size == 0) {
		return "", err
	}
	if opt.IfMatch != nil && opt.IfNoneMatch {
		return "", fmt.Errorf("s3mem: PUT %s: both If-Match and If-None-Match", key)
	}
	if opt.IfMatch != nil && *opt.IfMatch == "" {
		return "", fmt.Errorf("s3mem: PUT %s: If-Match with no ETag", key)
	}
	r := Request{Op: "PUT", Key: key, Body: b, IfMatch: ifMatch(opt), IfNoneMatch: opt.IfNoneMatch, Multipart: opt.Multipart}
	f, err := s.enter(ctx, r)
	if err != nil {
		return "", err
	}
	meta := maps.Clone(opt.Metadata)
	var etag string
	put := func() error {
		if err := signed(key, body, b, opt); err != nil {
			return err
		}
		var err error
		etag, err = s.put(key, b, meta, opt)
		return err
	}
	switch f.Action {
	case Late:
		s.mu.Lock()
		s.held = append(s.held, &Held{s: s, req: r.copy(), land: put})
		s.mu.Unlock()
		return "", noAnswer("PUT", key)
	case Lose:
		s.mu.Lock()
		put()
		s.mu.Unlock()
		return "", noAnswer("PUT", key)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := put(); err != nil {
		return "", err
	}
	return etag, nil
}

// signed refuses the bytes b of a PUT of key when body gave the client the
// SHA-256 it signed the request with (s3.Summed) and b does not have it, as
// S3 does (XAmzContentSHA256Mismatch): of the whole object in one PUT, of
// each part in parts.
func signed(key string, body io.ReaderAt, b []byte, opt s3.PutOptions) error {
	sb, ok := body.(s3.Summed)
	if !ok {
		return nil
	}
	size := int64(len(b))
	part := size
	if opt.Multipart {
		part = s3.PartSize(size)
	}
	for off := int64(0); off < size || off == 0; off += part {
		n := min(part, size-off)
		want, ok := sb.SHA256(off, n)
		if ok && sha256.Sum256(b[off:off+n]) != want {
			return errorOf("PUT", key, http.StatusBadRequest, "XAmzContentSHA256Mismatch")
		}
		if n == 0 {
			break
		}
	}
	return nil
}

// ifMatch is the ETag of the If-Match of opt, empty for none.
func ifMatch(opt s3.PutOptions) string {
	if opt.IfMatch == nil {
		return ""
	}
	return *opt.IfMatch
}

// put applies a PUT under s.mu.
func (s *Store) put(key string, b []byte, meta map[string]string, opt s3.PutOptions) (string, error) {
	now := s.now()
	m := s.modes
	if m.RatePerKey > 0 {
		if last, ok := s.lastWrite[key]; ok && now.Sub(last) < m.RatePerKey {
			return "", errorOf("PUT", key, http.StatusTooManyRequests, "SlowDown")
		}
	}
	old, exists := s.objects[key]
	switch {
	case opt.IfNoneMatch && exists && !m.IgnoreIfNoneMatch && !(opt.Multipart && m.IgnoreMultipartIfNoneMatch):
		return "", errorOf("PUT", key, http.StatusPreconditionFailed, "PreconditionFailed")
	case opt.IfMatch != nil && !exists && !m.MatchMissingWrites:
		if m.MatchMissing412 {
			return "", errorOf("PUT", key, http.StatusPreconditionFailed, "PreconditionFailed")
		}
		return "", errorOf("PUT", key, http.StatusNotFound, "NoSuchKey")
	case opt.IfMatch != nil && exists && old.etag != *opt.IfMatch && !m.IgnoreIfMatch:
		return "", errorOf("PUT", key, http.StatusPreconditionFailed, "PreconditionFailed")
	}
	etag := etagOf(b, opt.Multipart)
	s.objects[key] = &object{body: b, etag: etag, meta: meta, modified: now}
	s.versions[key] = append(s.versions[key], Version{Body: b, ETag: etag, IfMatch: ifMatch(opt), IfNoneMatch: opt.IfNoneMatch, Time: now})
	s.lastWrite[key] = now
	return etag, nil
}

// GetObject reads the whole object and its ETag.
func (s *Store) GetObject(ctx context.Context, key string, limit int64) ([]byte, string, error) {
	f, err := s.enter(ctx, Request{Op: "GET", Key: key})
	if err != nil {
		return nil, "", err
	}
	s.mu.Lock()
	o, ok := s.objects[key]
	s.mu.Unlock()
	switch {
	case f.Action == Lose || f.Action == Late:
		return nil, "", noAnswer("GET", key)
	case !ok:
		return nil, "", errorOf("GET", key, http.StatusNotFound, "NoSuchKey")
	case int64(len(o.body)) > limit:
		return nil, "", fmt.Errorf("s3mem: GET %s: larger than %d bytes", key, limit)
	}
	return slices.Clone(o.body), o.etag, nil
}

// Head reads the size, ETag and metadata of the object.
func (s *Store) Head(ctx context.Context, key string) (s3.Info, error) {
	f, err := s.enter(ctx, Request{Op: "HEAD", Key: key})
	if err != nil {
		return s3.Info{}, err
	}
	s.mu.Lock()
	o, ok := s.objects[key]
	s.mu.Unlock()
	switch {
	case f.Action == Lose || f.Action == Late:
		return s3.Info{}, noAnswer("HEAD", key)
	case !ok:
		return s3.Info{}, errorOf("HEAD", key, http.StatusNotFound, "NoSuchKey")
	}
	return s3.Info{Size: int64(len(o.body)), LastModified: o.modified, ETag: o.etag, Metadata: maps.Clone(o.meta)}, nil
}

// Delete removes the object, if there is one.
func (s *Store) Delete(ctx context.Context, key string) error {
	f, err := s.enter(ctx, Request{Op: "DELETE", Key: key})
	if err != nil {
		return err
	}
	del := func() error {
		delete(s.objects, key)
		return nil
	}
	switch f.Action {
	case Drop:
		return noAnswer("DELETE", key)
	case Late:
		s.mu.Lock()
		s.held = append(s.held, &Held{s: s, req: Request{Op: "DELETE", Key: key}, land: del})
		s.mu.Unlock()
		return noAnswer("DELETE", key)
	}
	s.mu.Lock()
	del()
	s.mu.Unlock()
	if f.Action != Pass {
		return noAnswer("DELETE", key)
	}
	return nil
}

// List gives the objects under prefix after startAfter, in key order.
func (s *Store) List(ctx context.Context, prefix, startAfter string) iter.Seq2[s3.Object, error] {
	return func(yield func(s3.Object, error) bool) {
		f, err := s.enter(ctx, Request{Op: "LIST", Key: prefix})
		if err == nil && f.Action != Pass {
			err = noAnswer("LIST", prefix)
		}
		if err != nil {
			yield(s3.Object{}, err)
			return
		}
		s.mu.Lock()
		var out []s3.Object
		for k, o := range s.objects {
			if strings.HasPrefix(k, prefix) && k > startAfter {
				out = append(out, s3.Object{Key: k, Size: int64(len(o.body)), LastModified: o.modified, ETag: o.etag})
			}
		}
		s.mu.Unlock()
		slices.SortFunc(out, func(a, b s3.Object) int { return cmp.Compare(a.Key, b.Key) })
		for _, o := range out {
			if !yield(o, nil) {
				return
			}
		}
	}
}
