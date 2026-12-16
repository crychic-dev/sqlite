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
	"maps"
	"net/http"
	"slices"

	"github.com/liustack/sqlite/replica/internal/s3"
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
	o, ok := s.lookup(key)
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
	o, ok := s.lookup(key)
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

// GetRange reads n bytes of the object from byte off as the client's
// GetRange does, with the size, ETag and metadata of the object. A range
// that starts at or past the end is a 416.
func (s *Store) GetRange(ctx context.Context, key string, off, n int64) (s3.Range, error) {
	if off < 0 || n <= 0 {
		return s3.Range{}, fmt.Errorf("s3mem: GET %s: %d bytes from %d", key, n, off)
	}
	f, err := s.enter(ctx, Request{Op: "GET", Key: key})
	if err != nil {
		return s3.Range{}, err
	}
	o, ok := s.lookup(key)
	switch {
	case f.Action == Lose || f.Action == Late:
		return s3.Range{}, noAnswer("GET", key)
	case !ok:
		return s3.Range{}, errorOf("GET", key, http.StatusNotFound, "NoSuchKey")
	case off >= int64(len(o.body)):
		return s3.Range{}, errorOf("GET", key, http.StatusRequestedRangeNotSatisfiable, "InvalidRange")
	}
	b := o.body[off:min(off+n, int64(len(o.body)))]
	return s3.Range{Body: slices.Clone(b), Size: int64(len(o.body)), ETag: o.etag, Metadata: maps.Clone(o.meta)}, nil
}
