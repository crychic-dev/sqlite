// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package s3mem

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
)

// Get reads the object at key as the client's Get does: n bytes from byte
// off, or all from off when n < 0. A range that starts at or past the end
// is a 416.
func (s *Store) Get(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	if off < 0 || n == 0 {
		return nil, fmt.Errorf("s3mem: GET %s: %d bytes from %d", key, n, off)
	}
	f, err := s.enter(ctx, Request{Op: "GET", Key: key})
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	o, ok := s.objects[key]
	s.mu.Unlock()
	switch {
	case f.Action == Lose || f.Action == Late:
		return nil, noAnswer("GET", key)
	case !ok:
		return nil, errorOf("GET", key, http.StatusNotFound, "NoSuchKey")
	case (off > 0 || n > 0) && off >= int64(len(o.body)):
		return nil, errorOf("GET", key, http.StatusRequestedRangeNotSatisfiable, "InvalidRange")
	}
	// A put gives an object a new body, never changes the old one.
	b := o.body[off:]
	if n > 0 && n < int64(len(b)) {
		b = b[:n]
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

// GetObjectIfNoneMatch reads the whole object unless its ETag is etag, as
// the client's does: modified is false, with no body and etag, when it is.
func (s *Store) GetObjectIfNoneMatch(ctx context.Context, key, etag string, limit int64) ([]byte, string, bool, error) {
	if etag == "" {
		return nil, "", false, fmt.Errorf("s3mem: GET %s: If-None-Match with no ETag", key)
	}
	f, err := s.enter(ctx, Request{Op: "GET", Key: key, ETag: etag})
	if err != nil {
		return nil, "", false, err
	}
	s.mu.Lock()
	o, ok := s.objects[key]
	s.mu.Unlock()
	switch {
	case f.Action == Lose || f.Action == Late:
		return nil, "", false, noAnswer("GET", key)
	case !ok:
		return nil, "", false, errorOf("GET", key, http.StatusNotFound, "NoSuchKey")
	case o.etag == etag:
		return nil, etag, false, nil
	case int64(len(o.body)) > limit:
		return nil, "", false, fmt.Errorf("s3mem: GET %s: larger than %d bytes", key, limit)
	}
	return slices.Clone(o.body), o.etag, true, nil
}
