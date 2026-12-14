// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"

	"github.com/liustack/sqlite/replica/internal/s3"
)

// parseURL reads a replica URL, s3://bucket/path?endpoint=...&region=...,
// into the store's config (without credentials) and the path of the replica
// in the bucket.
func parseURL(raw string) (s3.Config, string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		// url's errors quote the URL, which must hold no secret anyway.
		return s3.Config{}, "", errors.New("replica: the URL does not parse")
	}
	if u.Scheme != "s3" {
		return s3.Config{}, "", fmt.Errorf("replica: the URL is %s://, not s3://", u.Scheme)
	}
	if u.User != nil {
		return s3.Config{}, "", errors.New("replica: the URL holds a user: credentials go in Store.Credentials")
	}
	path := strings.Trim(u.Path, "/")
	if u.Host == "" || path == "" {
		return s3.Config{}, "", errors.New("replica: the URL needs a bucket and a path: s3://bucket/path")
	}
	cfg := s3.Config{Bucket: u.Host}
	for k, v := range u.Query() {
		if len(v) != 1 {
			return s3.Config{}, "", fmt.Errorf("replica: the URL has %s %d times", k, len(v))
		}
		switch k {
		case "endpoint":
			cfg.Endpoint = v[0]
		case "region":
			cfg.Region = v[0]
		default:
			return s3.Config{}, "", fmt.Errorf("replica: the URL has %s, which is not endpoint or region", k)
		}
	}
	if cfg.Region == "" {
		if cfg.Region = os.Getenv("AWS_REGION"); cfg.Region == "" {
			cfg.Region = "us-east-1"
		}
	}
	if cfg.Endpoint == "" {
		cfg.Endpoint = "https://s3." + cfg.Region + ".amazonaws.com"
	}
	return cfg, path, nil
}

// listsDeletes says whether the store at endpoint documents that a listing
// no longer shows a key once its DELETE returned: AWS S3 ("A process
// deletes an existing object and immediately lists keys within its
// bucket. The object does not appear in the listing.",
// https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel)
// and the S3 API of R2 (deletes and listings strongly consistent,
// https://developers.cloudflare.com/r2/reference/consistency/). MinIO
// and Tigris document no such thing for listings. Verify trusts the
// listings of S3 and R2 alone. Another host, a proxy in front of them too,
// gets a HEAD for each object, which needs no such promise.
func listsDeletes(endpoint string) bool {
	u, err := url.Parse(endpoint)
	if err != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	for _, suffix := range []string{".amazonaws.com", ".amazonaws.com.cn", ".r2.cloudflarestorage.com"} {
		if strings.HasSuffix(host, suffix) {
			return true
		}
	}
	return false
}

// listsDeletes is listsDeletes of the endpoint of s, false for the store
// in memory of the tests.
func (s Store) listsDeletes() bool {
	if s.mem != nil {
		return false
	}
	cfg, _, err := parseURL(s.URL)
	return err == nil && listsDeletes(cfg.Endpoint)
}
