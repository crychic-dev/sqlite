// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package headcas

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/s3"
	"github.com/liustack/sqlite/replica/internal/s3mem"
)

// Each way a store breaks the rules fails the probe at its step, and the
// start writes nothing of the replica.
func TestProbeRefuses(t *testing.T) {
	for _, tc := range []struct {
		modes s3mem.Modes
		step  string
		want  error
	}{
		{s3mem.Modes{IgnoreIfNoneMatch: true}, history.ProbePut, ErrNoConditionalWrites},
		{s3mem.Modes{IgnoreMultipartIfNoneMatch: true}, history.ProbeMultipart, ErrNoConditionalWrites},
		{s3mem.Modes{MatchMissingWrites: true}, history.ProbeMatchMissing, ErrNoConditionalWrites},
		{s3mem.Modes{IgnoreIfMatch: true}, history.ProbeMatchWrong, ErrNoConditionalWrites},
		{s3mem.Modes{Cache: true}, history.ProbeGetChanged, ErrStaleReads},
		{s3mem.Modes{IgnoreBodyHash: true}, history.ProbeHashPart, ErrNoBodyHash},
	} {
		e := newEnv(t)
		e.store.SetModes(tc.modes)
		_, err := e.start("a", local(1), Options{})
		if !errors.Is(err, tc.want) || !strings.Contains(err.Error(), tc.step) {
			t.Errorf("%+v: %v, want the step %s", tc.modes, err, tc.step)
		}
		for _, k := range e.store.Keys() {
			if !strings.HasPrefix(k, testPath+"/probe/") {
				t.Errorf("%+v: %s written", tc.modes, k)
			}
		}
	}
}

// A store as R2: 412 for If-Match on no object, one write of a key a
// second. The probe passes, waiting between writes of one key.
func TestProbeR2(t *testing.T) {
	e := newEnv(t)
	e.store.SetModes(s3mem.Modes{MatchMissing412: true, RatePerKey: time.Second})
	if _, err := e.start("a", local(1), Options{}); err != nil {
		t.Fatal(err)
	}
	e.check()
}

// A probe that gets 429 more than three times at a step: the store is
// slowing down, an error to try again, not ErrNoConditionalWrites.
func TestProbe429(t *testing.T) {
	e := newEnv(t)
	n := 0
	e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
		if r.Op == "PUT" && strings.HasSuffix(r.Key, "/"+history.ProbeMatchWrong) {
			n++
			return s3mem.Fault{Action: s3mem.Fail, Status: 429, Code: "SlowDown"}
		}
		return s3mem.Fault{}
	})
	_, err := e.start("a", local(1), Options{})
	if !errors.Is(err, ErrSlowDown) || errors.Is(err, ErrNoConditionalWrites) || n != 4 {
		t.Fatalf("Start: %v after %d tries", err, n)
	}
	// Twice is fine.
	e = newEnv(t)
	n = 0
	e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
		if r.Op == "PUT" && strings.HasSuffix(r.Key, "/"+history.ProbeMatchWrong) && n < 2 {
			n++
			return s3mem.Fault{Action: s3mem.Fail, Status: 429, Code: "SlowDown"}
		}
		return s3mem.Fault{}
	})
	if _, err := e.start("a", local(1), Options{}); err != nil {
		t.Fatal(err)
	}
}

// The probe deletes the objects a crashed probe of this disk left an hour
// ago or more, and nothing else under probe/.
func TestProbeCleansItsOwn(t *testing.T) {
	e := newEnv(t)
	cfg := e.config("a")
	// The disk has its lineage.
	if _, err := Start(context.Background(), cfg, local(1), Options{}, e.create); err != nil {
		t.Fatal(err)
	}
	st, _, _ := LoadState(cfg.StateFile)
	own := history.ProbeKey(testPath, st.Lineage, newID(), history.ProbePut)
	young := history.ProbeKey(testPath, st.Lineage, newID(), history.ProbeMatchRight)
	keep := []string{
		history.ProbeKey(testPath, newID(), newID(), history.ProbePut), // another disk's
		testPath + "/probe/" + st.Lineage.String() + ".x/put",          // not a probe key
		history.ProbeKey(testPath, st.Lineage, newID(), history.ProbePut) + "/more",
		testPath + "/probe/" + st.Lineage.String() + "." + newID().String() + "/other-step",
	}
	for _, k := range append([]string{own}, keep...) {
		e.put(k, []byte("x"))
	}
	e.advance(time.Hour)
	e.put(young, []byte("x"))
	if _, err := e.start("a", local(1), Options{}); err != nil {
		t.Fatal(err)
	}
	got := e.keysUnder(testPath + "/probe/")
	want := append(slices.Clone(keep), young)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("probe keys %v, want %v", got, want)
	}
}

// A write of a step that gets no answer, or an answer that may pass, says
// nothing of the rules the store keeps: the step runs again on a new key,
// and the probe passes and deletes every object it wrote. A store also
// closes connections that sat idle, and a write sent on one as it closes
// gets no answer.
func TestProbeNoAnswer(t *testing.T) {
	write := map[string]bool{"PUT": true, "CreateMultipartUpload": true, "UploadPart": true, "CompleteMultipartUpload": true}
	faults := []s3mem.Fault{
		{Action: s3mem.Lose},
		{Action: s3mem.Drop},
		{Action: s3mem.Fail, Status: 503, Code: "ServiceUnavailable"},
	}
	for _, step := range history.ProbeSteps {
		for nth := 1; nth <= 2; nth++ {
			for _, f := range faults {
				e := newEnv(t)
				n := 0
				e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
					if write[r.Op] && strings.HasSuffix(r.Key, "/"+step) {
						if n++; n == nth {
							return f
						}
					}
					return s3mem.Fault{}
				})
				if _, err := e.start("a", local(1), Options{}); err != nil {
					t.Errorf("%s, write %d, %+v: %v", step, nth, f, err)
					continue
				}
				if got := e.keysUnder(testPath + "/probe/"); len(got) != 0 {
					t.Errorf("%s, write %d, %+v: left %v", step, nth, f, got)
				}
				if n == 0 {
					t.Errorf("%s: no write of the step seen", step)
				}
			}
		}
	}
}

// probeKey is a key of the step step of a probe of the test.
func probeKey(step string) string {
	return history.ProbeKey(testPath, newID(), newID(), step)
}

// newProber is a prober on the store of e.
func newProber(e *env) prober {
	return prober{c: &Committer{cfg: e.config("a")}}
}

// P5: a store whose conditional reads see the object written last passes,
// one with a cache in front fails with ErrStaleReads. A read that gets no
// answer or a 5xx says nothing: the step may pass on a new key.
func TestProbeConditionalGet(t *testing.T) {
	e := newEnv(t)
	p := newProber(e)
	ctx := context.Background()
	if err := p.conditionalGet(ctx, probeKey(history.ProbeGetChanged)); err != nil {
		t.Fatal(err)
	}

	e.store.SetModes(s3mem.Modes{Cache: true})
	err := p.conditionalGet(ctx, probeKey(history.ProbeGetChanged))
	if !errors.Is(err, ErrStaleReads) || mayPass(err) {
		t.Errorf("a cache in front: %v, want ErrStaleReads", err)
	}
	e.store.SetModes(s3mem.Modes{})

	for _, f := range []s3mem.Fault{
		{Action: s3mem.Drop},
		{Action: s3mem.Fail, Status: 503, Code: "ServiceUnavailable"},
	} {
		e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
			if r.Op == "GET" && r.ETag != "" {
				return f
			}
			return s3mem.Fault{}
		})
		if err := p.conditionalGet(ctx, probeKey(history.ProbeGetChanged)); err == nil || !mayPass(err) {
			t.Errorf("%+v: %v, want an error that may pass", f, err)
		}
	}
	// A 4xx to a conditional read: the store does not answer it as it must.
	e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
		if r.Op == "GET" && r.ETag != "" {
			return s3mem.Fault{Action: s3mem.Fail, Status: 400, Code: "InvalidArgument"}
		}
		return s3mem.Fault{}
	})
	if err := p.conditionalGet(ctx, probeKey(history.ProbeGetChanged)); !errors.Is(err, ErrStaleReads) || mayPass(err) {
		t.Errorf("a 400 to a conditional read: %v, want ErrStaleReads", err)
	}
}

// P3 on a store that checks the SHA-256 of each body: both steps pass.
// The part step sends a part of a wrong SHA-256, the same part right,
// the completion, and reads the object back. The PUT step sends a PUT of
// a wrong SHA-256 and reads back nothing. A 5xx or a 429 to the part of a
// wrong SHA-256 says nothing: the step may pass on a new key.
func TestProbeBodyHash(t *testing.T) {
	e := newEnv(t)
	p := newProber(e)
	ctx := context.Background()
	var ops []string
	e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
		ops = append(ops, r.Op)
		return s3mem.Fault{}
	})
	if err := p.hashPart(ctx, probeKey(history.ProbeHashPart)); err != nil {
		t.Fatal(err)
	}
	if want := "CreateMultipartUpload UploadPart UploadPart CompleteMultipartUpload GET"; strings.Join(ops, " ") != want {
		t.Errorf("part: requests %q, want %q", strings.Join(ops, " "), want)
	}
	ops = nil
	if err := p.hashPut(ctx, probeKey(history.ProbeHashPut)); err != nil {
		t.Fatal(err)
	}
	if want := "PUT GET"; strings.Join(ops, " ") != want {
		t.Errorf("PUT: requests %q, want %q", strings.Join(ops, " "), want)
	}

	for _, f := range []s3mem.Fault{
		{Action: s3mem.Drop},
		{Action: s3mem.Fail, Status: 503, Code: "ServiceUnavailable"},
		{Action: s3mem.Fail, Status: 500, Code: "InternalError"},
	} {
		n := 0
		e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
			if r.Op == "UploadPart" || r.Op == "PUT" {
				if n++; n == 1 {
					return f
				}
			}
			return s3mem.Fault{}
		})
		if err := p.hashPart(ctx, probeKey(history.ProbeHashPart)); err == nil || !mayPass(err) {
			t.Errorf("part, %+v: %v, want an error that may pass", f, err)
		}
		n = 0
		if err := p.hashPut(ctx, probeKey(history.ProbeHashPut)); err == nil || !mayPass(err) {
			t.Errorf("PUT, %+v: %v, want an error that may pass", f, err)
		}
	}
	// 429 three times, then the answer: the step waits and goes on.
	n := 0
	e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
		if r.Op == "UploadPart" || r.Op == "PUT" {
			if n++; n <= 3 {
				return s3mem.Fault{Action: s3mem.Fail, Status: 429, Code: "SlowDown"}
			}
		}
		return s3mem.Fault{}
	})
	if err := p.hashPart(ctx, probeKey(history.ProbeHashPart)); err != nil {
		t.Errorf("part after three 429: %v", err)
	}
	n = 0
	if err := p.hashPut(ctx, probeKey(history.ProbeHashPut)); err != nil {
		t.Errorf("PUT after three 429: %v", err)
	}
}

// A store that keeps conditional writes and does not check the SHA-256 of
// a body fails P3, though it passes the probe of conditional writes: the
// part of a wrong SHA-256 must be refused in an upload with no condition,
// and then the same part with its own SHA-256 taken, so that a refusal for
// another reason does not pass. A 403 is no refusal for the hash.
func TestProbeBadPartRejectedForRightReason(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	e.store.SetModes(s3mem.Modes{IgnoreBodyHash: true})
	p := newProber(e)
	if err := p.createTwice(ctx, probeKey(history.ProbeMultipart), true); err != nil {
		t.Fatalf("conditional multipart writes: %v", err)
	}
	if err := p.hashPart(ctx, probeKey(history.ProbeHashPart)); !errors.Is(err, ErrNoBodyHash) || mayPass(err) {
		t.Errorf("part, a store that does not check: %v, want ErrNoBodyHash", err)
	}
	if err := p.hashPut(ctx, probeKey(history.ProbeHashPut)); !errors.Is(err, ErrNoBodyHash) || mayPass(err) {
		t.Errorf("PUT, a store that does not check: %v, want ErrNoBodyHash", err)
	}

	for _, tc := range []struct {
		name  string
		fault func(r s3mem.Request, n int) s3mem.Fault
	}{
		{"403 to the wrong part", func(r s3mem.Request, n int) s3mem.Fault {
			if r.Op == "UploadPart" && n == 1 {
				return s3mem.Fault{Action: s3mem.Fail, Status: 403, Code: "AccessDenied"}
			}
			return s3mem.Fault{}
		}},
		{"every part refused", func(r s3mem.Request, n int) s3mem.Fault {
			if r.Op == "UploadPart" {
				return s3mem.Fault{Action: s3mem.Fail, Status: 400, Code: "BadDigest"}
			}
			return s3mem.Fault{}
		}},
		{"404 to the wrong part", func(r s3mem.Request, n int) s3mem.Fault {
			if r.Op == "UploadPart" && n == 1 {
				return s3mem.Fault{Action: s3mem.Fail, Status: 404, Code: "NoSuchUpload"}
			}
			return s3mem.Fault{}
		}},
	} {
		e := newEnv(t)
		p := newProber(e)
		n := 0
		e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
			if r.Op == "UploadPart" {
				n++
			}
			return tc.fault(r, n)
		})
		if err := p.hashPart(ctx, probeKey(history.ProbeHashPart)); !errors.Is(err, ErrNoBodyHash) || mayPass(err) {
			t.Errorf("%s: %v, want ErrNoBodyHash", tc.name, err)
		}
	}

	// A PUT of a wrong SHA-256 refused with a 403: not a refusal for the
	// hash.
	e = newEnv(t)
	p = newProber(e)
	e.store.SetFault(func(r s3mem.Request) s3mem.Fault {
		if r.Op == "PUT" {
			return s3mem.Fault{Action: s3mem.Fail, Status: 403, Code: "AccessDenied"}
		}
		return s3mem.Fault{}
	})
	if err := p.hashPut(ctx, probeKey(history.ProbeHashPut)); !errors.Is(err, ErrNoBodyHash) || mayPass(err) {
		t.Errorf("PUT, 403: %v, want ErrNoBodyHash", err)
	}
}

// liar is a store that answers as told: a conditional GET with the bytes
// and ETag of the version before, a GET of what it is given, a PUT of
// bytes that lands and answers 400.
type liar struct {
	*s3mem.Store
	oldGet   string // "body", "etag" or "both": what a conditional GET gives of the version before
	got      []byte
	put400   bool
	previous map[string][2]string // the body and ETag each key had
}

func (s *liar) PutObject(ctx context.Context, key string, body io.ReaderAt, size int64, opt s3.PutOptions) (string, error) {
	if b, etag, ok := s.Store.Object(key); ok {
		s.previous[key] = [2]string{string(b), etag}
	}
	return s.Store.PutObject(ctx, key, body, size, opt)
}

func (s *liar) GetObjectIfNoneMatch(ctx context.Context, key, etag string, limit int64) ([]byte, string, bool, error) {
	b, now, modified, err := s.Store.GetObjectIfNoneMatch(ctx, key, etag, limit)
	p := s.previous[key]
	if s.oldGet == "body" || s.oldGet == "both" {
		b = []byte(p[0])
	}
	if s.oldGet == "etag" || s.oldGet == "both" {
		now = p[1]
	}
	return b, now, modified, err
}

func (s *liar) GetObject(ctx context.Context, key string, limit int64) ([]byte, string, error) {
	b, etag, err := s.Store.GetObject(ctx, key, limit)
	if s.got != nil && err == nil {
		b = s.got
	}
	return b, etag, err
}

func (s *liar) PutBytes(ctx context.Context, key string, b []byte, opt s3.PutOptions) (string, error) {
	if s.put400 {
		sum := sha256.Sum256(b)
		s.Store.PutBytes(ctx, key, b, s3.PutOptions{SHA256: &sum})
		return "", &s3.Error{Op: "PUT", Key: key, StatusCode: 400, Code: "XAmzContentSHA256Mismatch"}
	}
	return s.Store.PutBytes(ctx, key, b, opt)
}

// Answers no store should give fail the steps: a conditional GET of the
// version before with 200, an upload whose object is not its part, a PUT
// refused that made its object.
func TestProbeLiars(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		liar liar
		step func(prober, context.Context, string) error
		key  string
		want error
	}{
		{"200 of the version before", liar{oldGet: "both"}, prober.conditionalGet, history.ProbeGetChanged, ErrStaleReads},
		{"200 of the ETag before", liar{oldGet: "etag"}, prober.conditionalGet, history.ProbeGetChanged, ErrStaleReads},
		{"200 of the bytes before", liar{oldGet: "body"}, prober.conditionalGet, history.ProbeGetChanged, ErrStaleReads},
		{"the object of an upload", liar{got: []byte("other")}, prober.hashPart, history.ProbeHashPart, ErrNoBodyHash},
		{"a PUT refused that landed", liar{put400: true}, prober.hashPut, history.ProbeHashPut, ErrNoBodyHash},
	} {
		e := newEnv(t)
		l := tc.liar
		l.Store, l.previous = e.store, map[string][2]string{}
		cfg := e.config("a")
		cfg.Store = &l
		p := prober{c: &Committer{cfg: cfg}}
		if err := tc.step(p, ctx, probeKey(tc.key)); !errors.Is(err, tc.want) {
			t.Errorf("%s: %v, want %v", tc.name, err, tc.want)
		}
	}
}
