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
	"strconv"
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
	// IgnoreBodyHash takes the bytes of a PUT or a part whatever SHA-256
	// the request is signed with (P3 broken).
	IgnoreBodyHash bool
	// Cache puts a cache in front of the reads: GET, conditional GET and
	// HEAD of a key give the object as the first read of it found it,
	// whatever was written since (P5 broken).
	Cache bool
	// ReuseETags gives the writes of a key the ETags "r1" and "r2" in turn,
	// so that two versions of a key have the same ETag (P4 broken).
	ReuseETags bool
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
	// Before runs as the request is sent: after the client hashed the body
	// of a PUT or a part, and before it reads it again to send it. A test
	// changes a local file there.
	Before func()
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
	partSize  int64 // 0 for the client's (s3.PartSize)
	// uploads are the multipart uploads begun by CreateMultipartUpload and
	// not ended, by ID.
	uploads    map[string]*upload
	nextUpload int
	// cached is what the reads of each key give with Modes.Cache.
	cached map[string]*object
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

// SetPartSize sets the size of the parts of a PUT in parts, as a test sets
// the client's, 0 for the client's own.
func (s *Store) SetPartSize(n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.partSize = n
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

// lookup is the object a read of key finds: through the cache with
// Modes.Cache.
func (s *Store) lookup(key string) (*object, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.modes.Cache {
		if o, ok := s.cached[key]; ok {
			return o, true
		}
	}
	o, ok := s.objects[key]
	if ok && s.modes.Cache {
		if s.cached == nil {
			s.cached = map[string]*object{}
		}
		s.cached[key] = o
	}
	return o, ok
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

// etagOf is the ETag of b, of a multipart upload of parts parts when
// multipart.
func etagOf(b []byte, multipart bool, parts int) string {
	sum := md5.Sum(b)
	e := hex.EncodeToString(sum[:])
	if multipart {
		e += "-" + strconv.Itoa(parts)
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
	if f.Before != nil {
		f.Before()
	}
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

// PutObject writes the object, with the conditions of opt, reading body
// as the client does: once to hash it (a Summed body gives its own sums),
// and again to send it, so that a test can change it between the two
// (Fault.Before). An object larger than a part, or with opt.Multipart,
// goes in parts, each a request UploadPart, and lands with a request PUT
// (Multipart set) that is the completion. With opt.SHA256 the bytes read
// to hash are checked against it before that last request. An error found
// before the request that writes the object is s3.ErrNotSent, as the
// client's.
func (s *Store) PutObject(ctx context.Context, key string, body io.ReaderAt, size int64, opt s3.PutOptions) (string, error) {
	if size < 0 {
		return "", fmt.Errorf("s3mem: PUT %s: a size of %d", key, size)
	}
	if opt.IfMatch != nil && opt.IfNoneMatch {
		return "", fmt.Errorf("s3mem: PUT %s: both If-Match and If-None-Match", key)
	}
	if opt.IfMatch != nil && *opt.IfMatch == "" {
		return "", fmt.Errorf("s3mem: PUT %s: If-Match with no ETag", key)
	}
	s.mu.Lock()
	part := s.partSize
	s.mu.Unlock()
	if part == 0 {
		part = s3.PartSize(size)
	}
	if size > part || opt.Multipart && size > 0 {
		opt.Multipart = true
		return s.putParts(ctx, key, body, size, part, opt)
	}
	hashed, err := read(body, 0, size)
	if err != nil {
		return "", s3.NotSent(err)
	}
	sum := sha256.Sum256(hashed)
	if opt.SHA256 != nil && sum != *opt.SHA256 {
		return "", s3.NotSent(fmt.Errorf("s3mem: PUT %s: %w", key, s3.ErrBodyChanged))
	}
	if sb, ok := body.(s3.Summed); ok && opt.SHA256 == nil {
		if given, ok := sb.SHA256(0, size); ok {
			sum = given
		}
	}
	return s.send(ctx, key, hashed, sum, func() ([]byte, error) { return read(body, 0, size) }, opt)
}

// PutBytes writes b in one PUT, signed with opt.SHA256 as the client's
// does: b is not hashed again.
func (s *Store) PutBytes(ctx context.Context, key string, b []byte, opt s3.PutOptions) (string, error) {
	s.mu.Lock()
	part := s.partSize
	s.mu.Unlock()
	if part == 0 {
		part = s3.PartSize(0)
	}
	switch {
	case opt.SHA256 == nil:
		return "", fmt.Errorf("s3mem: PUT %s: PutBytes with no SHA-256", key)
	case opt.Multipart || int64(len(b)) > part:
		return "", fmt.Errorf("s3mem: PUT %s: PutBytes of %d bytes in parts", key, len(b))
	case opt.IfMatch != nil && opt.IfNoneMatch:
		return "", fmt.Errorf("s3mem: PUT %s: both If-Match and If-None-Match", key)
	case opt.IfMatch != nil && *opt.IfMatch == "":
		return "", fmt.Errorf("s3mem: PUT %s: If-Match with no ETag", key)
	}
	b = slices.Clone(b)
	return s.send(ctx, key, b, *opt.SHA256, func() ([]byte, error) { return b, nil }, opt)
}

// send sends one PUT of key: hashed is what the client hashed, sum the
// SHA-256 it signs with, and sent reads the bytes it sends, as the request
// goes.
func (s *Store) send(ctx context.Context, key string, hashed []byte, sum [sha256.Size]byte, sent func() ([]byte, error), opt s3.PutOptions) (string, error) {
	r := Request{Op: "PUT", Key: key, Body: hashed, IfMatch: ifMatch(opt), IfNoneMatch: opt.IfNoneMatch}
	f, err := s.enter(ctx, r)
	if err != nil {
		return "", err
	}
	b, err := sent()
	if err != nil {
		return "", err
	}
	meta := maps.Clone(opt.Metadata)
	var etag string
	put := func() error {
		if err := s.signed("PUT", key, b, sum); err != nil {
			return err
		}
		var err error
		etag, err = s.put(key, b, 1, meta, opt)
		return err
	}
	return etag, s.land(key, r, f, put)
}

// putParts sends the object in parts of part bytes, as the client does:
// what fails before the completion is s3.ErrNotSent.
func (s *Store) putParts(ctx context.Context, key string, body io.ReaderAt, size, part int64, opt s3.PutOptions) (string, error) {
	b, n, err := s.sendParts(ctx, key, body, size, part, opt)
	if err != nil {
		return "", s3.NotSent(err)
	}
	r := Request{Op: "PUT", Key: key, Body: b, IfMatch: ifMatch(opt), IfNoneMatch: opt.IfNoneMatch, Multipart: true}
	f, err := s.enter(ctx, r)
	if err != nil {
		return "", err
	}
	meta := maps.Clone(opt.Metadata)
	var etag string
	put := func() error {
		var err error
		etag, err = s.put(key, b, n, meta, opt)
		return err
	}
	return etag, s.land(key, r, f, put)
}

// sendParts sends the parts of the object, and gives its bytes and the
// number of parts.
func (s *Store) sendParts(ctx context.Context, key string, body io.ReaderAt, size, part int64, opt s3.PutOptions) ([]byte, int, error) {
	sb, summed := body.(s3.Summed)
	whole := sha256.New()
	var b []byte
	n := 0
	for off := int64(0); off < size; off += part {
		size := min(part, size-off)
		hashed, err := read(body, off, size)
		if err != nil {
			return nil, 0, err
		}
		whole.Write(hashed)
		sum := sha256.Sum256(hashed)
		if summed && opt.SHA256 == nil {
			if given, ok := sb.SHA256(off, size); ok {
				sum = given
			}
		}
		f, err := s.enter(ctx, Request{Op: "UploadPart", Key: key, Body: hashed})
		if err == nil && f.Action != Pass {
			err = noAnswer("UploadPart", key)
		}
		if err != nil {
			return nil, 0, err
		}
		sent, err := read(body, off, size)
		if err != nil {
			return nil, 0, err
		}
		s.mu.Lock()
		err = s.signed("UploadPart", key, sent, sum)
		s.mu.Unlock()
		if err != nil {
			return nil, 0, err
		}
		b = append(b, sent...)
		n++
	}
	if opt.SHA256 != nil && [sha256.Size]byte(whole.Sum(nil)) != *opt.SHA256 {
		return nil, 0, fmt.Errorf("s3mem: CompleteMultipartUpload %s: %w", key, s3.ErrBodyChanged)
	}
	return b, n, nil
}

// land applies put as the fault f of the request r says: now, late, or
// with its answer lost.
func (s *Store) land(key string, r Request, f Fault, put func() error) error {
	switch f.Action {
	case Late:
		s.mu.Lock()
		s.held = append(s.held, &Held{s: s, req: r.copy(), land: put})
		s.mu.Unlock()
		return noAnswer("PUT", key)
	case Lose:
		s.mu.Lock()
		put()
		s.mu.Unlock()
		return noAnswer("PUT", key)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return put()
}

// read reads n bytes of r from off.
func read(r io.ReaderAt, off, n int64) ([]byte, error) {
	b := make([]byte, n)
	if k, err := r.ReadAt(b, off); int64(k) < n || err != nil && !(err == io.EOF && int64(k) == n) {
		if err == nil || err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return b, nil
}

// signed refuses the bytes b of a request op of key signed with sum when
// they are not of it, as S3 does (XAmzContentSHA256Mismatch), unless the
// store does not check (IgnoreBodyHash). Under s.mu.
func (s *Store) signed(op, key string, b []byte, sum [sha256.Size]byte) error {
	if !s.modes.IgnoreBodyHash && sha256.Sum256(b) != sum {
		return errorOf(op, key, http.StatusBadRequest, "XAmzContentSHA256Mismatch")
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
func (s *Store) put(key string, b []byte, parts int, meta map[string]string, opt s3.PutOptions) (string, error) {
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
	etag := etagOf(b, opt.Multipart, parts)
	if m.ReuseETags {
		etag = [2]string{`"r2"`, `"r1"`}[(len(s.versions[key])+1)%2]
	}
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
	o, ok := s.lookup(key)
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
	o, ok := s.lookup(key)
	switch {
	case f.Action == Lose || f.Action == Late:
		return s3.Info{}, noAnswer("HEAD", key)
	case !ok:
		return s3.Info{}, errorOf("HEAD", key, http.StatusNotFound, "NoSuchKey")
	}
	return s3.Info{Size: int64(len(o.body)), LastModified: o.modified, ETag: o.etag, Metadata: maps.Clone(o.meta)}, nil
}

// HeadOnce is Head: the store in memory sends no request again.
func (s *Store) HeadOnce(ctx context.Context, key string) (s3.Info, error) {
	return s.Head(ctx, key)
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
