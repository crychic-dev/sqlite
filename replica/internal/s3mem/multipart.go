// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package s3mem

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"net/http"
	"slices"
	"strconv"

	"github.com/liustack/sqlite/replica/internal/s3"
)

// The steps of a multipart upload, as the client's: each a request of its
// name that a fault sees. Fail and Drop do nothing, Lose does the step and
// answers nothing, and Late answers nothing and does nothing.

// upload is a multipart upload begun and not ended.
type upload struct {
	key   string
	meta  map[string]string
	parts map[int]uploaded
}

type uploaded struct {
	body []byte
	etag string
}

// step enters the request op of key: an error when the fault fails it,
// drops it, or holds it (Late, which does nothing here).
func (s *Store) step(ctx context.Context, op, key string, body []byte) (Fault, error) {
	f, err := s.enter(ctx, Request{Op: op, Key: key, Body: body})
	if err == nil && f.Action == Late {
		err = noAnswer(op, key)
	}
	return f, err
}

// answer is err, or no answer when the fault lost it.
func answer[T any](f Fault, op, key string, v T, err error) (T, error) {
	if err == nil && f.Action == Lose {
		var zero T
		return zero, noAnswer(op, key)
	}
	return v, err
}

// CreateMultipartUpload begins an upload of key and gives its ID.
func (s *Store) CreateMultipartUpload(ctx context.Context, key string, opt s3.PutOptions) (string, error) {
	f, err := s.step(ctx, "CreateMultipartUpload", key, nil)
	if err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.uploads == nil {
		s.uploads = map[string]*upload{}
	}
	s.nextUpload++
	id := "U" + strconv.Itoa(s.nextUpload)
	s.uploads[id] = &upload{key: key, meta: maps.Clone(opt.Metadata), parts: map[int]uploaded{}}
	return answer(f, "CreateMultipartUpload", key, id, nil)
}

// UploadPart takes body as part num of the upload, refused when it is not
// the bytes of sum (unless IgnoreBodyHash), and gives the part's ETag.
func (s *Store) UploadPart(ctx context.Context, key, uploadID string, num int, body []byte, sum [sha256.Size]byte) (string, error) {
	body = slices.Clone(body)
	f, err := s.step(ctx, "UploadPart", key, body)
	if err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.uploads[uploadID]
	switch {
	case !ok || u.key != key:
		return "", errorOf("UploadPart", key, http.StatusNotFound, "NoSuchUpload")
	case num < 1 || num > 10000:
		return "", errorOf("UploadPart", key, http.StatusBadRequest, "InvalidArgument")
	}
	if err := s.signed("UploadPart", key, body, sum); err != nil {
		return "", err
	}
	m := md5.Sum(body)
	etag := `"` + hex.EncodeToString(m[:]) + `"`
	u.parts[num] = uploaded{body, etag}
	return answer(f, "UploadPart", key, etag, nil)
}

// CompleteMultipartUpload makes the object of the parts named, which must
// be parts sent with those ETags, in order, only if the key has none when
// ifNoneMatch, and ends the upload.
func (s *Store) CompleteMultipartUpload(ctx context.Context, key, uploadID string, parts []s3.Part, ifNoneMatch bool) (string, error) {
	f, err := s.step(ctx, "CompleteMultipartUpload", key, nil)
	if err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.uploads[uploadID]
	if !ok || u.key != key {
		return "", errorOf("CompleteMultipartUpload", key, http.StatusNotFound, "NoSuchUpload")
	}
	if len(parts) == 0 {
		return "", errorOf("CompleteMultipartUpload", key, http.StatusBadRequest, "MalformedXML")
	}
	var b []byte
	for i, p := range parts {
		got, ok := u.parts[p.PartNumber]
		if !ok || got.etag != p.ETag || i > 0 && p.PartNumber <= parts[i-1].PartNumber {
			return "", errorOf("CompleteMultipartUpload", key, http.StatusBadRequest, "InvalidPart")
		}
		b = append(b, got.body...)
	}
	etag, err := s.put(key, b, len(parts), u.meta, s3.PutOptions{IfNoneMatch: ifNoneMatch, Multipart: true})
	if err != nil {
		return "", err
	}
	delete(s.uploads, uploadID)
	return answer(f, "CompleteMultipartUpload", key, etag, nil)
}

// AbortMultipartUpload ends the upload and drops its parts.
func (s *Store) AbortMultipartUpload(ctx context.Context, key, uploadID string) error {
	f, err := s.step(ctx, "AbortMultipartUpload", key, nil)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if u, ok := s.uploads[uploadID]; !ok || u.key != key {
		return errorOf("AbortMultipartUpload", key, http.StatusNotFound, "NoSuchUpload")
	}
	delete(s.uploads, uploadID)
	_, err = answer(f, "AbortMultipartUpload", key, struct{}{}, nil)
	return err
}
