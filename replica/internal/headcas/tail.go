// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package headcas

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sync"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
	"github.com/liustack/sqlite/replica/internal/s3"
)

// tailBudget is the most keys a read of the tail reads (design 4.4, I14):
// a tail longer than that, or with no 404 in it, is broken.
const tailBudget = 4096 + 64

// tailBatch is how many keys of the tail are read at once.
const tailBatch = 8

// logRead is the first range read of a log object. Of a larger object, a
// second read gives its trailer.
const logRead = 1 << 20

// readTail reads the tail of the head raw, h decoded (S3): the log from
// h.End.Seq+1, tailBatch keys at once, up to the first 404, at most
// tailBudget keys, and checks it. A tail that does not follow h is
// ErrBroken when the head is still raw, read again, and ErrOtherWriter of
// the head read when it is not: another writer moved it on meanwhile.
func (s *starter) readTail(ctx context.Context, l history.Layout, h history.Head, raw []byte) (history.Tail, error) {
	c := s.c
	var objs []history.LogObject
	for seq := h.End.Seq + 1; len(objs) < tailBudget; seq += tailBatch {
		batch := make([]history.LogObject, min(tailBatch, tailBudget-len(objs)))
		errs := make([]error, len(batch))
		var wg sync.WaitGroup
		for i := range batch {
			wg.Go(func() { batch[i], errs[i] = c.readLog(ctx, l, seq+uint64(i)) })
		}
		wg.Wait()
		// What was read after the first 404 is dropped, its errors too.
		end := len(batch)
		if i := slices.IndexFunc(batch, func(o history.LogObject) bool { return o.Missing }); i >= 0 {
			end = i + 1
		}
		if err := errors.Join(errs[:end]...); err != nil {
			return history.Tail{}, fmt.Errorf("headcas: reading the tail of the head: %w", err)
		}
		objs = append(objs, batch[:end]...)
		if batch[end-1].Missing {
			break
		}
	}
	t, err := h.CheckTail(objs, tailBudget)
	if !errors.Is(err, history.ErrTail) {
		return t, err
	}
	// The head may have moved on since it was read (design 4.4).
	again, _, gerr := c.getHead(ctx, l.Head())
	switch {
	case gerr != nil:
		return history.Tail{}, fmt.Errorf("%w, and reading the head again: %w", err, gerr)
	case bytes.Equal(again, raw):
		return history.Tail{}, fmt.Errorf("%w: %w", ErrBroken, err)
	}
	oh, derr := history.DecodeHead(again)
	if derr != nil {
		return history.Tail{}, fmt.Errorf("headcas: the head read again after its tail failed its checks (%w): %w", err, derr)
	}
	return history.Tail{}, c.otherWriter(oh)
}

// readLog reads the log key seq: its first logRead bytes, and the trailer
// of a larger object. A 404 is Missing. Bytes that are neither a fence
// nor the ends of a data file give an object of neither kind, which
// CheckTail refuses.
func (c *Committer) readLog(ctx context.Context, l history.Layout, seq uint64) (history.LogObject, error) {
	key := l.Log(seq)
	o := history.LogObject{Seq: seq}
	r, err := c.cfg.Store.GetRange(ctx, key, 0, logRead)
	switch {
	case errors.Is(err, s3.ErrNotFound):
		o.Missing = true
		return o, nil
	case status(err) == http.StatusRequestedRangeNotSatisfiable:
		// An empty object.
		return o, nil
	case err != nil:
		return o, err
	}
	var sum history.Digest
	if sum.UnmarshalText([]byte(r.Metadata[metaSHA256])) == nil {
		o.SHA256 = sum
	}
	whole := int64(len(r.Body)) == r.Size
	if whole {
		o.Read = sha256.Sum256(r.Body)
		if f, err := lsr.DecodeFence(r.Body); err == nil {
			o.Fence = &history.Fence{Replica: f.Replica, Epoch: f.Epoch, TXID: f.TXID, State: f.State}
			return o, nil
		}
	}
	var ends io.ReaderAt = bytes.NewReader(r.Body)
	if !whole {
		t, err := c.cfg.Store.GetRange(ctx, key, r.Size-lsr.TrailerSize, lsr.TrailerSize)
		if err != nil {
			return o, fmt.Errorf("the trailer of %s: %w", key, err)
		}
		if t.ETag != r.ETag || t.Size != r.Size {
			return o, fmt.Errorf("headcas: %s changed between two reads: ETag %s of %d bytes, then %s of %d", key, r.ETag, r.Size, t.ETag, t.Size)
		}
		ends = twoRanges{first: r.Body, last: t.Body, size: r.Size}
	}
	if h, post, err := lsr.ReadEnds(ends, r.Size); err == nil {
		o.Data, o.PostSum = &h, post.Sum
	}
	return o, nil
}

// metaSHA256 is the metadata that holds the SHA-256 of a log object, in
// lower case hex.
const metaSHA256 = "sha256"

// twoRanges is an object of size bytes of which a reader holds the first
// bytes and the last: reads of other bytes fail.
type twoRanges struct {
	first, last []byte
	size        int64
}

func (t twoRanges) ReadAt(b []byte, off int64) (int, error) {
	switch end := off + int64(len(b)); {
	case off >= 0 && end <= int64(len(t.first)):
		return copy(b, t.first[off:]), nil
	case off >= t.size-int64(len(t.last)) && end <= t.size:
		return copy(b, t.last[off-(t.size-int64(len(t.last))):]), nil
	}
	return 0, fmt.Errorf("headcas: bytes %d to %d of an object of %d bytes, not read", off, off+int64(len(b)), t.size)
}
