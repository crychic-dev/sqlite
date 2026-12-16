// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package headcas

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/liustack/sqlite/replica/internal/s3"
)

// Check reads the head with If-None-Match of the ETag of the base, after
// an object of the log was made (design 5.1, step 4, I15): the object
// counts only when the head is still this writer's.
//
//   - 304, or 200 with the ETag of the base: the head is the base. It
//     gives nil and no error.
//   - 200 of the bytes of a write this process sent over the base whose
//     outcome it did not know: that write landed, and is confirmed as R5
//     confirms it. It gives the write confirmed.
//   - 200 of anything else: ErrTakenOver, the writer stops.
//   - 404: ErrHeadMissing, the writer stops.
//   - no answer, or an error: ErrNotConfirmed. Nothing counts, and the
//     caller checks again later.
func (c *Committer) Check(ctx context.Context) (*Confirmed, error) {
	if c.err != nil {
		return nil, c.err
	}
	key := c.layout.Head()
	raw, etag, modified, err := c.cfg.Store.GetObjectIfNoneMatch(ctx, key, c.baseETag, headLimit)
	switch {
	case errors.Is(err, s3.ErrNotFound):
		return nil, c.stop(ErrHeadMissing)
	case err != nil:
		return nil, fmt.Errorf("%w: reading the head: %w", ErrNotConfirmed, err)
	case !modified || etag == c.baseETag:
		return nil, nil
	case etag == "":
		return nil, fmt.Errorf("%w: %w: GET %s", ErrNotConfirmed, errNoETag, key)
	}
	if i := slices.IndexFunc(c.pending, func(a attempt) bool { return bytes.Equal(a.raw, raw) }); i >= 0 {
		got := c.confirm(i, etag)
		return &got, nil
	}
	return nil, c.stop(c.takenOver(raw))
}
