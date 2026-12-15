// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package headcas

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/s3"
)

// probeGap is the least time between two writes of one key: R2 takes one
// a second.
const probeGap = 1100 * time.Millisecond

// probeTries is how many times a write of the probe that got 429 is sent
// again before the probe gives ErrSlowDown.
const probeTries = 3

// probeLeft is how old an object of a probe of this disk must be for a
// later probe to delete it: one an hour old is of a probe that died.
const probeLeft = time.Hour

// probe checks that the store keeps the conditional writes the head
// needs (design 10.2), each step on a key of its own, the steps at once.
// A step that fails gives ErrNoConditionalWrites with its name. A write of
// a step that got no answer, or an answer that may pass (5xx), says
// nothing of those rules: a store also closes connections that sat idle,
// and a write sent on one as it closes gets no answer. The step then runs
// again on a new key, where a write it sends cannot meet one of its own
// that landed, up to probeTries times more. The probe runs before this
// machine writes anything to the bucket, and deletes its objects after,
// and those a probe of this disk left an hour ago or more.
func (s *starter) probe(ctx context.Context) error {
	c := s.c
	random := newID()
	var mu sync.Mutex
	var written []string
	key := func(step string, try int) string {
		r := random
		if try > 0 {
			r = newID()
		}
		k := history.ProbeKey(c.cfg.Path, c.st.Lineage, r, step)
		mu.Lock()
		written = append(written, k)
		mu.Unlock()
		return k
	}
	p := prober{c: c}
	steps := []struct {
		name string
		run  func(context.Context, string) error
	}{
		{history.ProbePut, func(ctx context.Context, k string) error { return p.createTwice(ctx, k, false) }},
		{history.ProbeMultipart, func(ctx context.Context, k string) error { return p.createTwice(ctx, k, true) }},
		{history.ProbeMatchMissing, p.matchMissing},
		{history.ProbeMatchRight, p.matchRight},
		{history.ProbeMatchWrong, p.matchWrong},
	}
	errs := make([]error, len(steps))
	var wg sync.WaitGroup
	for i, st := range steps {
		wg.Go(func() {
			for try := 0; ; try++ {
				err := st.run(ctx, key(st.name, try))
				if err == nil {
					return
				}
				if try == probeTries || !mayPass(err) || ctx.Err() != nil {
					errs[i] = fmt.Errorf("the probe of the store, step %s: %w", st.name, err)
					return
				}
				if err := c.cfg.Sleep(ctx, probeGap); err != nil {
					errs[i] = fmt.Errorf("the probe of the store, step %s: %w", st.name, err)
					return
				}
			}
		})
	}
	wg.Wait()
	for _, k := range written {
		// Best effort: an object left is deleted by a later probe.
		c.cfg.Store.Delete(ctx, k)
	}
	s.cleanProbes(ctx, random)
	// The first step that failed, in the order of the steps.
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	s.probed = true
	return nil
}

// mayPass says whether a step that failed with err may pass on a new key:
// no answer or a 5xx, not a broken rule, and not a store that kept
// answering 429 (ErrSlowDown).
func mayPass(err error) bool {
	return s3.Retryable(err) && !errors.Is(err, ErrNoConditionalWrites) && !errors.Is(err, ErrSlowDown)
}

// cleanProbes deletes the objects of probes of this disk an hour old or
// more: keys that parse in full as a probe of its lineage, of one of the
// steps. Nothing else under probe/ is touched: another replica can have
// its path there.
func (s *starter) cleanProbes(ctx context.Context, current history.ID) {
	c := s.c
	prefix := c.cfg.Path + "/probe/" + c.st.Lineage.String() + "."
	now := c.cfg.Now()
	var old []string
	for o, err := range c.cfg.Store.List(ctx, prefix, "") {
		if err != nil {
			return
		}
		random, _, err := history.ParseProbe(c.cfg.Path, c.st.Lineage, o.Key)
		if err != nil || random == current || now.Sub(o.LastModified) < probeLeft {
			continue
		}
		old = append(old, o.Key)
	}
	for _, k := range old {
		c.cfg.Store.Delete(ctx, k)
	}
}

// prober runs the steps of the probe. body is the store again, for the
// steps of P3 and P5, which need more of it than Store.
type prober struct {
	c    *Committer
	body bodyStore
}

// errBroken is a step whose answer breaks the rules.
func broken(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrNoConditionalWrites}, args...)...)
}

// put sends one write of the probe, again after 429 up to probeTries
// times, probeGap apart.
func (p prober) put(ctx context.Context, key, body string, opt s3.PutOptions) (string, error) {
	opt.Once = true
	for try := 0; ; try++ {
		etag, err := p.c.cfg.Store.PutObject(ctx, key, strings.NewReader(body), int64(len(body)), opt)
		if status(err) != http.StatusTooManyRequests {
			return etag, err
		}
		if try == probeTries {
			return "", fmt.Errorf("%w: %w", ErrSlowDown, err)
		}
		if err := p.c.cfg.Sleep(ctx, probeGap); err != nil {
			return "", err
		}
	}
}

func status(err error) int {
	var e *s3.Error
	if errors.As(err, &e) {
		return e.StatusCode
	}
	return 0
}

// refused is the error of an answer that is not what the step wants: a
// store that does not keep the rules when it answered a 4xx other than
// 429, or an error that may pass (no answer, 5xx) to give as it is.
func refused(err error, want string) error {
	if errors.Is(err, ErrSlowDown) || s3.Retryable(err) || status(err) == 0 {
		return err
	}
	return broken("%s, got %w", want, err)
}

// created writes a new key with If-None-Match and gives its ETag.
func (p prober) created(ctx context.Context, key string, multipart bool) (string, error) {
	etag, err := p.put(ctx, key, "1", s3.PutOptions{IfNoneMatch: true, Multipart: multipart})
	if err != nil {
		return "", refused(err, "a new key written with If-None-Match")
	}
	if etag == "" {
		return "", broken("no ETag in the answer of a write")
	}
	return etag, p.c.cfg.Sleep(ctx, probeGap)
}

// createTwice: a new key with If-None-Match twice, the second must be 412.
func (p prober) createTwice(ctx context.Context, key string, multipart bool) error {
	if _, err := p.created(ctx, key, multipart); err != nil {
		return err
	}
	_, err := p.put(ctx, key, "2", s3.PutOptions{IfNoneMatch: true, Multipart: multipart})
	switch {
	case err == nil:
		return broken("a second write with If-None-Match was taken")
	case status(err) != http.StatusPreconditionFailed:
		return refused(err, "412 to a second write with If-None-Match")
	}
	return nil
}

// matchMissing: If-Match on a key with no object must be 404 or 412.
func (p prober) matchMissing(ctx context.Context, key string) error {
	_, err := p.put(ctx, key, "1", s3.PutOptions{IfMatch: new(`"` + newID().String() + `"`)})
	switch {
	case err == nil:
		return broken("a write with If-Match was taken on a key with no object")
	case status(err) != http.StatusNotFound && status(err) != http.StatusPreconditionFailed:
		return refused(err, "404 or 412 to If-Match on a key with no object")
	}
	return nil
}

// matchRight: If-Match with the ETag of the object, and other bytes, must
// be taken, with a new ETag.
func (p prober) matchRight(ctx context.Context, key string) error {
	etag, err := p.created(ctx, key, false)
	if err != nil {
		return err
	}
	etag2, err := p.put(ctx, key, "2", s3.PutOptions{IfMatch: new(etag)})
	switch {
	case err != nil:
		return refused(err, "a write with If-Match of the ETag of the object taken")
	case etag2 == etag:
		return broken("a write with other bytes kept the ETag %s", etag)
	}
	return nil
}

// matchWrong: If-Match with another ETag must be 412.
func (p prober) matchWrong(ctx context.Context, key string) error {
	if _, err := p.created(ctx, key, false); err != nil {
		return err
	}
	_, err := p.put(ctx, key, "2", s3.PutOptions{IfMatch: new(`"` + newID().String() + `"`)})
	switch {
	case err == nil:
		return broken("a write with If-Match of another ETag was taken")
	case status(err) != http.StatusPreconditionFailed:
		return refused(err, "412 to If-Match of another ETag")
	}
	return nil
}

// bodyStore is what the steps of P3 and P5 need of the store besides
// Store. *s3.Client has these methods, and so has the store in memory of
// the tests.
type bodyStore interface {
	GetObjectIfNoneMatch(ctx context.Context, key, etag string, limit int64) (body []byte, newETag string, modified bool, err error)
	PutBytes(ctx context.Context, key string, b []byte, opt s3.PutOptions) (string, error)
	CreateMultipartUpload(ctx context.Context, key string, opt s3.PutOptions) (string, error)
	UploadPart(ctx context.Context, key, uploadID string, num int, body []byte, sum [sha256.Size]byte) (string, error)
	CompleteMultipartUpload(ctx context.Context, key, uploadID string, parts []s3.Part, ifNoneMatch bool) (string, error)
	AbortMultipartUpload(ctx context.Context, key, uploadID string) error
}

// probeRead is the most a step reads of an object of the probe.
const probeRead = 1 << 10

// conditionalGet (P5): a new key, read once (which fills a cache, if one
// is in front), then written over with If-Match. A GET with If-None-Match
// of the first ETag must give the object written, with its ETag. A 304,
// the first ETag or bytes, or a 4xx is ErrStaleReads: a check of the head
// would read an old one.
func (p prober) conditionalGet(ctx context.Context, key string) error {
	e1, err := p.created(ctx, key, false)
	if err != nil {
		return err
	}
	if _, _, err := p.c.cfg.Store.GetObject(ctx, key, probeRead); err != nil {
		return stale(err, "a read of the object written")
	}
	e2, err := p.put(ctx, key, "2", s3.PutOptions{IfMatch: new(e1)})
	if err != nil {
		return refused(err, "a write with If-Match of the ETag of the object taken")
	}
	b, etag, modified, err := p.body.GetObjectIfNoneMatch(ctx, key, e1, probeRead)
	switch {
	case err != nil:
		return stale(err, "a GET with If-None-Match of the ETag before a write")
	case !modified:
		return fmt.Errorf("%w: a GET with If-None-Match of the ETag before a write answered 304", ErrStaleReads)
	case etag != e2 || string(b) != "2":
		return fmt.Errorf("%w: a GET with If-None-Match of the ETag before a write gave %q of ETag %s, the write made %s", ErrStaleReads, b, etag, e2)
	}
	return nil
}

// stale is the error of a read of the step of P5 that failed: one that
// may pass (no answer, 5xx, 429) as it is, any other ErrStaleReads.
func stale(err error, what string) error {
	if s3.Retryable(err) || errors.Is(err, ErrSlowDown) || status(err) == 0 {
		return err
	}
	return fmt.Errorf("%w: %s: %w", ErrStaleReads, what, err)
}

// noHash is the error of a step of P3 that the store failed.
func noHash(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrNoBodyHash}, args...)...)
}

// hashRefused says whether err is the store refusing a body for its
// SHA-256: a 400. A 403 is not: it says the request was not let in.
func hashRefused(err error) bool { return status(err) == http.StatusBadRequest }

// slow sends a request of a step of P3 again after a 429, up to probeTries
// times, probeGap apart.
func (p prober) slow(ctx context.Context, send func() error) error {
	for try := 0; ; try++ {
		err := send()
		if status(err) != http.StatusTooManyRequests {
			return err
		}
		if try == probeTries {
			return fmt.Errorf("%w: %w", ErrSlowDown, err)
		}
		if err := p.c.cfg.Sleep(ctx, probeGap); err != nil {
			return err
		}
	}
}

// hashPart (P3, in parts): an upload with no condition, so that no 412
// is taken for a refusal. A part signed with a wrong SHA-256 must be
// refused with a 400, then the same part signed with its own taken, the
// upload completed, and the object read back be the part. An answer that
// may pass (no answer, 5xx, 429 past the tries) is given as it is.
func (p prober) hashPart(ctx context.Context, key string) (err error) {
	part := []byte(newID().String())
	wrong := sha256.Sum256(append([]byte("not "), part...))
	var id string
	if err := p.slow(ctx, func() (err error) { id, err = p.body.CreateMultipartUpload(ctx, key, s3.PutOptions{}); return err }); err != nil {
		return passes(err, "a multipart upload begun")
	}
	defer func() {
		if err != nil {
			// Best effort: a lifecycle rule of the bucket drops what is left.
			p.body.AbortMultipartUpload(ctx, key, id)
		}
	}()
	err = p.slow(ctx, func() error { _, err := p.body.UploadPart(ctx, key, id, 1, part, wrong); return err })
	switch {
	case err == nil:
		return noHash("a part signed with a wrong SHA-256 was taken")
	case !hashRefused(err):
		return passes(err, "400 to a part signed with a wrong SHA-256")
	}
	var etag string
	if err := p.slow(ctx, func() (err error) {
		etag, err = p.body.UploadPart(ctx, key, id, 1, part, sha256.Sum256(part))
		return err
	}); err != nil {
		return passes(err, "the part signed with its own SHA-256 taken")
	}
	if err := p.slow(ctx, func() error {
		_, err := p.body.CompleteMultipartUpload(ctx, key, id, []s3.Part{{PartNumber: 1, ETag: etag}}, false)
		return err
	}); err != nil {
		return passes(err, "the upload completed")
	}
	b, _, err := p.c.cfg.Store.GetObject(ctx, key, probeRead)
	switch {
	case err != nil:
		return passes(err, "the object of the upload read back")
	case string(b) != string(part):
		return noHash("the object of the upload is %q, its part was %q", b, part)
	}
	return nil
}

// hashPut (P3, one PUT): a PUT signed with a wrong SHA-256 must be
// refused with a 400, and the key then have no object.
func (p prober) hashPut(ctx context.Context, key string) error {
	body := []byte(newID().String())
	wrong := sha256.Sum256(append([]byte("not "), body...))
	err := p.slow(ctx, func() error {
		_, err := p.body.PutBytes(ctx, key, body, s3.PutOptions{SHA256: &wrong, Once: true})
		return err
	})
	switch {
	case err == nil:
		return noHash("a PUT signed with a wrong SHA-256 was taken")
	case !hashRefused(err):
		return passes(err, "400 to a PUT signed with a wrong SHA-256")
	}
	_, _, err = p.c.cfg.Store.GetObject(ctx, key, probeRead)
	switch {
	case err == nil:
		return noHash("a PUT signed with a wrong SHA-256 was refused and made the object")
	case !errors.Is(err, s3.ErrNotFound):
		return passes(err, "no object after a PUT of a wrong SHA-256")
	}
	return nil
}

// passes is the error of a step of P3 that did not get what it wants: one
// that may pass (no answer, 5xx, a 429 past the tries) as it is, any other
// ErrNoBodyHash.
func passes(err error, want string) error {
	if errors.Is(err, ErrSlowDown) || s3.Retryable(err) || status(err) == 0 {
		return err
	}
	return noHash("%s, got %w", want, err)
}
