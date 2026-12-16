// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package headcas

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
	"github.com/liustack/sqlite/replica/internal/s3"
)

// metaEpoch is the metadata that holds the epoch of the writer that made a
// log object: for a person who looks into the bucket, never for a check.
const metaEpoch = "epoch"

// fence is S7 (design 5.3): the fence of the epoch at the log key after the
// end T of the head one, the base. An object already there that follows T
// (a late PUT of the writer before, or the fence of an older start that
// stopped) is adopted once the head is still the head one, and T moves to
// it: the fence goes at the key after. It gives what the head two takes
// in: the objects adopted, then the fence, and the objects adopted as the
// tail gives them.
//
// The fence does not keep the writer before from counting an object: the
// head one did, as its check of the head after each object fails. The
// fence only says where this epoch begins in the log.
func (s *starter) fence(ctx context.Context) ([]history.Appended, []history.TailObject, error) {
	c := s.c
	h := c.base.Head
	end := h.End
	var objs []history.Appended
	var adopted []history.TailObject
	for seq := end.Seq + 1; ; seq++ {
		if len(objs) >= TailBudget {
			return nil, nil, fmt.Errorf("%w: %d objects in the way of the fence after the head one", ErrBroken, len(objs))
		}
		f := lsr.Fence{Replica: h.Replica, Epoch: c.epoch, TXID: end.TXID, State: end.State,
			Lineage: c.st.Lineage, Process: c.cfg.Process, Nonce: newID()}
		b, err := lsr.EncodeFence(f)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: the fence: %w", ErrCheck, err)
		}
		o, stood, err := s.putFence(ctx, seq, b)
		if err != nil {
			return nil, nil, err
		}
		if stood {
			return append(objs, history.Appended{Fence: &history.Fence{Replica: h.Replica, Epoch: c.epoch, TXID: end.TXID, State: end.State}}), adopted, nil
		}
		if o.Fence != nil && o.Fence.Epoch >= c.epoch {
			// Another start of this epoch or a later one.
			raw, _, err := c.getHead(ctx, c.layout.Head())
			if err != nil {
				return nil, nil, fmt.Errorf("%w: a fence of epoch %d at sequence number %d, and reading the head: %w", ErrTakenOver, o.Fence.Epoch, seq, err)
			}
			return nil, nil, c.stop(c.takenOver(raw))
		}
		at := history.Head{Replica: h.Replica, Epoch: c.epoch, End: end}
		t, terr := at.CheckTail([]history.LogObject{o, {Seq: seq + 1, Missing: true}}, 2)
		if terr != nil && !errors.Is(terr, history.ErrTail) {
			return nil, nil, terr
		}
		// What the object in the way says is proved by a read of the head
		// after it (I15): still the head one.
		raw, _, err := c.getHead(ctx, c.layout.Head())
		switch {
		case errors.Is(err, s3.ErrNotFound):
			return nil, nil, c.stop(ErrHeadMissing)
		case err != nil:
			return nil, nil, fmt.Errorf("headcas: reading the head after an object in the way of the fence: %w", err)
		case !bytes.Equal(raw, c.baseRaw):
			return nil, nil, c.stop(c.takenOver(raw))
		case terr != nil:
			return nil, nil, fmt.Errorf("%w: the object in the way of the fence: %w", ErrBroken, terr)
		}
		objs = append(objs, t.Appended(at)...)
		adopted = append(adopted, t.Objects...)
		end = t.End
	}
}

// startTries is how many times a start sends a request it got no answer
// to, at most, as the client of the store sends any other request: after
// that the start fails, whatever the deadline of its caller.
const startTries = 3

// putFence puts the fence b at the log key seq with If-None-Match, the
// same bytes again after no answer, at most startTries times, until the
// key holds an object: the fence (stood), or another one, read (design
// 5.3, S7).
func (s *starter) putFence(ctx context.Context, seq uint64, b []byte) (history.LogObject, bool, error) {
	c := s.c
	key := c.layout.Log(seq)
	sum := sha256.Sum256(b)
	opt := s3.PutOptions{IfNoneMatch: true, Once: true, SHA256: &sum,
		Metadata: map[string]string{metaSHA256: hex.EncodeToString(sum[:]), metaEpoch: strconv.FormatUint(c.epoch, 10)}}
	var last error
	for try := 1; ; try++ {
		if try > startTries {
			return history.LogObject{}, false, fmt.Errorf("headcas: the fence at %s, sent %d times: %w", key, startTries, last)
		}
		if try > 1 {
			if err := c.cfg.Sleep(ctx, max(c.Hmin(), retryWait)); err != nil {
				return history.LogObject{}, false, fmt.Errorf("%w: %w", err, last)
			}
		}
		_, err := c.cfg.Store.PutBytes(ctx, key, b, opt)
		switch {
		case err == nil:
			return history.LogObject{}, true, nil
		case status(err) == 429:
			c.slowDown()
			last = err
			continue
		case !errors.Is(err, s3.ErrPreconditionFailed) && !s3.Retryable(err):
			return history.LogObject{}, false, fmt.Errorf("headcas: the fence at %s: %w", key, err)
		}
		// No answer, or one that may pass: the key is read before the
		// same bytes go again.
		last = err
		o, _, err := ReadLog(ctx, c.cfg.Store, c.layout, seq)
		switch {
		case err != nil:
			// Not known what the key holds: the same bytes again, which a
			// fence that landed answers with 412.
			last = fmt.Errorf("%w, and reading the key: %w", last, err)
			continue
		case o.Missing:
			continue
		case o.Read == history.Digest(sum):
			return history.LogObject{}, true, nil
		}
		return o, false, nil
	}
}
