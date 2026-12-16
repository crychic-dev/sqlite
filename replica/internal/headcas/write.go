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
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
	"github.com/liustack/sqlite/replica/internal/s3"
)

// Committer writes the versions of the head of one epoch, one at a time.
// It is not safe for concurrent use: the commit path alone writes the
// head. Fork may run beside it (an upload of the work on the replica that
// finds another object at its key).
type Committer struct {
	cfg    Config
	layout history.Layout
	st     State // as the state file has it, or will before the next write
	// endMu guards st.End where the commit path moves it on (HeldAt) and
	// where another goroutine reads it (Fork). The commit path reads it
	// without. A pointer, so that a test may copy a Committer as a machine
	// cloned with its memory.
	endMu *sync.Mutex

	// The confirmed version: what the next version is written over.
	base     history.Meta
	baseRaw  []byte
	baseETag string
	// baseOwned says base is a head of this disk (Base.Owned).
	baseOwned bool

	epoch uint64
	// pending are the writes over base this process sent, whose outcome
	// is not known. Any of them can land until base changes.
	pending []attempt
	// previous are the writes over base a process of this disk before
	// sent, from the state file.
	previous [][]byte
	// dropped is the keys of files and manifests the versions this
	// process confirmed took off the lists: never named again.
	dropped map[history.Key]bool

	hmin     time.Duration
	last429  time.Time
	lastSent time.Time
	refused  int // 412 answers in a row to writes over an ETag the head kept

	err error // why it stopped, nil while it writes
}

type attempt struct {
	raw    []byte
	meta   history.Meta
	intent any
}

// Change is a version to write and what the writer knows of it that the
// versions do not say, which its checks need (history.Rules).
type Change struct {
	// Next is the version. Write sets its version number, prev and
	// writer.
	Next history.Meta
	// Appended is the level 0 files Next appends after the end of the
	// base, as staged: none when the end does not move.
	Appended []history.Appended
	// Confirmed gives the state after the level 0 file of a TXID this
	// epoch uploaded and a confirmed version named, false when not known.
	// It must be given.
	Confirmed func(txid uint64) (lsr.State, bool)
	// Intent is given back when this write is confirmed.
	Intent any
}

// Confirmed is a write confirmed: the version, the intent the caller gave
// with it, and the keys it took off the lists of the version before
// (R7 (i): they are deleted G after).
type Confirmed struct {
	Meta    history.Meta
	Intent  any
	Removed []history.Key
}

// Base is the confirmed version, which the next is written over. The
// caller does not change it.
func (c *Committer) Base() history.Meta { return c.base }

// HeldAt says the database of this disk held the state of the replica at
// txid: a start went on from it, a fill copied it in, or the object of
// txid this writer made counted. The local point of a fork (ForkOf),
// which the state file records with the next write of the head, moves on
// to it, never back. A version of the head confirmed does not move it.
func (c *Committer) HeldAt(txid uint64) {
	c.endMu.Lock()
	c.st.End = max(c.st.End, txid)
	c.endMu.Unlock()
}

// HeldAtStart is HeldAt for what a start found, before the commit path
// runs: the state file records it at once, so that a takeover before the
// next write of the head does not leave the disk with no local point. The
// objects counted after it are recorded with the writes of the head.
func (c *Committer) HeldAtStart(txid uint64) error {
	c.HeldAt(txid)
	return SaveState(c.cfg.StateFile, c.st)
}

// Epoch is the epoch of the versions this writer writes.
func (c *Committer) Epoch() uint64 { return c.epoch }

// Layout gives the keys of the replica.
func (c *Committer) Layout() history.Layout { return c.layout }

// Lineage is the ID of the staging folder.
func (c *Committer) Lineage() history.ID { return c.st.Lineage }

// Err is why the writer stopped: ErrTakenOver, ErrHeadMissing or
// ErrNoConditionalWrites. Nil while it writes.
func (c *Committer) Err() error { return c.err }

// Hmin is how long after the last write the next waits: 0, and after a
// 429 1 second, doubled at each 429 up to 8, back to 0 once a minute
// passed with no 429.
func (c *Committer) Hmin() time.Duration {
	if c.hmin > 0 && c.cfg.Now().Sub(c.last429) >= time.Minute {
		c.hmin = 0
	}
	return c.hmin
}

func (c *Committer) slowDown() {
	switch h := c.Hmin(); {
	case h == 0:
		c.hmin = time.Second
	default:
		c.hmin = min(2*h, 8*time.Second)
	}
	c.last429 = c.cfg.Now()
}

// wait waits until Hmin after the last write.
func (c *Committer) wait(ctx context.Context) error {
	h := c.Hmin()
	if h == 0 || c.lastSent.IsZero() {
		return ctx.Err()
	}
	return c.cfg.Sleep(ctx, c.lastSent.Add(h).Sub(c.cfg.Now()))
}

// Write writes ch.Next over the confirmed version, as the version after
// it: it sets the version number, prev and writer, and checks it against
// the confirmed version with history.CheckNext first, with what ch gives
// and the keys this epoch dropped. It waits for Hmin first.
//
// It gives the write confirmed, which can be an earlier write over the
// same base that landed late: the caller compares the intent. Or:
//   - ErrNotConfirmed: write again later, over the same base.
//   - ErrCheck: next breaks a rule, a bug. Nothing was sent.
//   - ErrTakenOver, ErrHeadMissing, ErrNoConditionalWrites: the writer
//     stopped, and every Write after gives the same error.
//   - an error of the state file: nothing was sent.
func (c *Committer) Write(ctx context.Context, ch Change) (Confirmed, error) {
	if c.err != nil {
		return Confirmed{}, c.err
	}
	if err := c.wait(ctx); err != nil {
		return Confirmed{}, err
	}
	r, err := c.try(ctx, ch)
	if err != nil {
		return Confirmed{}, err
	}
	switch r.kind {
	case confirmed:
		return r.confirmed, nil
	case notWritten, unknown:
		return Confirmed{}, fmt.Errorf("%w: %w", ErrNotConfirmed, r.cause)
	case missing:
		return Confirmed{}, c.stop(ErrHeadMissing)
	case noConditional:
		return Confirmed{}, c.stop(fmt.Errorf("%w: 412 twice to a write over the ETag the head has", ErrNoConditionalWrites))
	}
	// Another writer, or a process of this disk before this one, which
	// cannot write over a base this process wrote.
	return Confirmed{}, c.stop(c.takenOver(r.head))
}

func (c *Committer) stop(err error) error {
	c.err = err
	return err
}

// takenOver is ErrTakenOver with what the head raw says.
func (c *Committer) takenOver(raw []byte) error {
	h, err := history.DecodeHead(raw)
	if err != nil {
		return fmt.Errorf("%w: the head now does not decode: %w", ErrTakenOver, err)
	}
	f, err := c.fork(h)
	if err != nil {
		return fmt.Errorf("%w: %s pid %d writes it in epoch %d, and the fork point: %w", ErrTakenOver, h.Writer.Host, h.Writer.PID, h.Epoch, err)
	}
	return &TakenOverError{Host: h.Writer.Host, PID: h.Writer.PID, Epoch: h.Epoch, Fork: f}
}

// fork is the fork of this writer, read from the head h of a writer after
// it.
func (c *Committer) fork(h history.Head) (Fork, error) {
	c.endMu.Lock()
	end := c.st.End
	c.endMu.Unlock()
	return ForkOf(h, c.epoch, end)
}

// Fork is the fork of this writer, read from the head h of a writer after
// it.
func (c *Committer) Fork(h history.Head) (Fork, error) { return c.fork(h) }

type resultKind int

const (
	confirmed     resultKind = iota // a write of this process landed
	previous                        // a write of a process of this disk before landed
	other                           // another writer wrote the head
	missing                         // the head is gone
	notWritten                      // the head is still the base
	noConditional                   // notWritten, the second 412 in a row
	unknown                         // the head could not be read
)

type result struct {
	kind      resultKind
	confirmed Confirmed
	head      []byte // of previous and other
	etag      string // of previous
	cause     error  // the answer of the write, or of the read
}

// try sends one write of ch.Next over the base and finds out what became
// of it.
func (c *Committer) try(ctx context.Context, ch Change) (result, error) {
	a, err := c.build(ch)
	if err != nil {
		return result{}, err
	}
	return c.send(ctx, a)
}

// build checks ch.Next against the base and gives the bytes of its write.
func (c *Committer) build(ch Change) (attempt, error) {
	next := ch.Next
	h := &next.Head
	if h.Epoch != c.epoch {
		return attempt{}, fmt.Errorf("%w: a version of epoch %d from the writer of epoch %d", ErrCheck, h.Epoch, c.epoch)
	}
	h.Version = c.base.Head.Version + 1
	h.Prev = sha256.Sum256(c.baseRaw)
	h.Writer = c.writer()
	l := c.cfg.Limits
	rules := history.Rules{Now: c.cfg.Wall(), L0Keep: l.L0Keep, L1Keep: l.L1Keep, Retention: l.Retention,
		Confirmed: ch.Confirmed, Dropped: func(k history.Key) bool { return c.dropped[k] }, Appended: ch.Appended}
	if err := history.CheckNext(c.base, next, rules); err != nil {
		return attempt{}, fmt.Errorf("%w: %w", ErrCheck, err)
	}
	raw, err := history.EncodeHead(*h)
	if err != nil {
		return attempt{}, fmt.Errorf("%w: %w", ErrCheck, err)
	}
	return attempt{raw: raw, meta: next, intent: ch.Intent}, nil
}

// send sends the write a over the base, one more send of its bytes, and
// finds out what became of it. The state file records each send, the same
// bytes sent again too (design 6.6): a send refused with a 4xx takes off
// its own record only.
func (c *Committer) send(ctx context.Context, a attempt) (result, error) {
	raw := a.raw
	c.pending = append(c.pending, a)
	if err := c.record(); err != nil {
		c.pending = c.pending[:len(c.pending)-1]
		return result{}, err
	}
	if c.cfg.beforeSend != nil {
		if err := c.cfg.beforeSend(raw); err != nil {
			return result{}, err
		}
	}
	etag, err := c.cfg.Store.PutObject(ctx, c.layout.Head(), bytes.NewReader(raw), int64(len(raw)), s3.PutOptions{IfMatch: new(c.baseETag), Once: true})
	c.lastSent = c.cfg.Now()
	if err == nil && etag == "" {
		// Landed, with no ETag to write the next over: the read tells it.
		err = errNoETag
	}
	if err == nil {
		return result{kind: confirmed, confirmed: c.confirm(len(c.pending)-1, etag)}, nil
	}
	return c.settle(ctx, err), nil
}

func (c *Committer) writer() history.Writer {
	return history.Writer{Lineage: c.st.Lineage, Process: c.cfg.Process, Attempt: newID(), Host: c.cfg.Host, PID: c.cfg.PID, Started: c.cfg.Started}
}

// record writes the state file: the base and every write sent over it,
// the last one to go out included.
func (c *Committer) record() error {
	c.track()
	return SaveState(c.cfg.StateFile, c.st)
}

// track sets the state the next write of the state file records: the base
// and every write sent over it. The writes recorded over another base
// that nothing settled stay, among the others (design 4.5): a later
// confirmed version settles them.
func (c *Committer) track() {
	base := Base{Version: c.base.Head.Version, SHA256: sha256.Sum256(c.baseRaw), Owned: c.baseOwned}
	if len(c.st.Attempts) > 0 && (c.st.Base == nil || c.st.Base.Version != base.Version || c.st.Base.SHA256 != base.SHA256) {
		c.stash()
	}
	c.st.Base = &base
	c.st.Attempts = slices.Clone(c.previous)
	for _, a := range c.pending {
		c.st.Attempts = append(c.st.Attempts, a.raw)
	}
}

// stash moves the writes of unknown outcome the state file holds for its
// URL among the others, before it begins with another URL or replica:
// they stay until a head of their URL settles them.
func (c *Committer) stash() {
	url := c.attemptsURL()
	for _, raw := range c.st.Attempts {
		c.st.Others = append(c.st.Others, Attempt{URL: url, Raw: raw})
	}
	c.st.Attempts, c.previous = nil, nil
}

// attemptsURL is the URL the writes the state file records are sent to:
// the one of Creating for writes that make a head, else its URL.
func (c *Committer) attemptsURL() string {
	if c.st.Base == nil && c.st.Creating != nil {
		return c.st.Creating.URL
	}
	return c.st.URL
}

// settleOthers drops the others of this URL that the confirmed base
// settles: those of another replica, whose head is gone for good, and
// those over a version before it, which can no longer land (design 4.5).
func (c *Committer) settleOthers() {
	h := c.base.Head
	c.st.Others = slices.DeleteFunc(c.st.Others, func(a Attempt) bool {
		if a.URL != c.cfg.URL {
			return false
		}
		o, err := history.DecodeHead(a.Raw)
		// A write that does not decode proves nothing: it stays, and says
		// more is unknown.
		return err == nil && (o.Replica != h.Replica || o.Version <= h.Version)
	})
}

// dropNeverLands drops the writes the head h proves never land, and says
// whether it dropped one (design 6.6, the fourth way): a write that
// begins an epoch, over a version of the epoch before, when h is a later
// version of that epoch. A write that begins an epoch and landed is
// followed only by versions of a later epoch, and the version it was
// written over is gone for good. A write that does not begin an epoch is
// over a version of its own epoch, which no later version of the epoch
// before can follow: it is never dropped.
func (c *Committer) dropNeverLands(h history.Head) bool {
	never := func(raw []byte) bool {
		a, err := history.DecodeHead(raw)
		return err == nil && a.Replica == h.Replica && h.Epoch+1 == a.Epoch && h.Version >= a.Version
	}
	n := len(c.pending) + len(c.previous) + len(c.st.Attempts) + len(c.st.Others)
	c.pending = slices.DeleteFunc(c.pending, func(a attempt) bool { return never(a.raw) })
	c.previous = slices.DeleteFunc(c.previous, never)
	if c.attemptsURL() == c.cfg.URL {
		c.st.Attempts = slices.DeleteFunc(slices.Clone(c.st.Attempts), never)
	}
	c.st.Others = slices.DeleteFunc(slices.Clone(c.st.Others), func(a Attempt) bool { return a.URL == c.cfg.URL && never(a.Raw) })
	return len(c.pending)+len(c.previous)+len(c.st.Attempts)+len(c.st.Others) < n
}

// settle reads the head after a write that had no 200 (R5).
func (c *Committer) settle(ctx context.Context, putErr error) result {
	status := 0
	if e := (*s3.Error)(nil); errors.As(putErr, &e) {
		status = e.StatusCode
	}
	if status == http.StatusTooManyRequests {
		// Whatever the read below gives.
		c.slowDown()
	}
	raw, etag, err := c.getHead(ctx, c.layout.Head())
	if err == nil {
		if i := slices.IndexFunc(c.pending, func(a attempt) bool { return bytes.Equal(a.raw, raw) }); i >= 0 {
			return result{kind: confirmed, confirmed: c.confirm(i, etag)}
		}
	}
	settled := false
	if status >= 400 && status < 500 {
		// The store answered the write and refused it: it never lands.
		c.pending = c.pending[:len(c.pending)-1]
		settled = true
	}
	if err == nil {
		if h, derr := history.DecodeHead(raw); derr == nil && c.dropNeverLands(h) {
			settled = true
		}
	}
	if settled {
		// The state file keeps only writes whose outcome is not known,
		// now, so that a start that fails here does not count them. When
		// it cannot be written, the next start settles them again: it only
		// ever says more is unknown.
		_ = c.record()
	}
	switch {
	case errors.Is(err, s3.ErrNotFound):
		return result{kind: missing, cause: putErr}
	case err != nil:
		return result{kind: unknown, cause: fmt.Errorf("%w, and reading the head: %w", putErr, err)}
	}
	if slices.ContainsFunc(c.previous, func(b []byte) bool { return bytes.Equal(b, raw) }) {
		return result{kind: previous, head: raw, etag: etag, cause: putErr}
	}
	if etag != c.baseETag {
		return result{kind: other, head: raw, cause: putErr}
	}
	// The head is still the base: the write did not land, or has not yet.
	if status == http.StatusPreconditionFailed {
		if c.refused++; c.refused >= 2 {
			return result{kind: noConditional, cause: putErr}
		}
		return result{kind: notWritten, cause: putErr}
	}
	c.refused = 0
	return result{kind: notWritten, cause: putErr}
}

// getHead reads the head at key and its ETag: an answer with no ETag is
// errNoETag.
func (c *Committer) getHead(ctx context.Context, key string) ([]byte, string, error) {
	raw, etag, err := c.cfg.Store.GetObject(ctx, key, headLimit)
	if err == nil && etag == "" {
		return nil, "", fmt.Errorf("%w: GET %s", errNoETag, key)
	}
	return raw, etag, err
}

// confirm makes the write pending[i], whose ETag is etag, the base: every
// other write over the old base is void, and the state file records the
// new base before the next write goes out. What it took off the lists of
// the base is dropped for good.
func (c *Committer) confirm(i int, etag string) Confirmed {
	if etag == "" {
		panic("headcas: a base with no ETag")
	}
	a := c.pending[i]
	removed := removedKeys(c.base, a.meta)
	for _, k := range removed {
		if k.Kind != history.KeyLog {
			c.dropped[k] = true
		}
	}
	c.base, c.baseRaw, c.baseETag, c.baseOwned = a.meta, a.raw, etag, true
	c.pending, c.previous = nil, nil
	c.refused = 0
	// The epoch of the last version confirmed: a fork read from the state
	// file is of it. The local point stays where it is (HeldAt).
	c.st.Epoch = a.meta.Head.Epoch
	// Every write over the old base is settled: none can land over the new
	// one. The state file says so now, not at the next write, so that a
	// start after a crash finds no write of unknown outcome (design 4.5).
	// When it cannot be written, it keeps writes the next start settles
	// by reading the head (R5): it only ever says more is unknown.
	c.st.Attempts = nil
	c.track()
	c.settleOthers()
	_ = SaveState(c.cfg.StateFile, c.st)
	return Confirmed{Meta: a.meta, Intent: a.intent, Removed: removed}
}

// removedKeys is the keys prev names and next does not: its manifest,
// files of its manifest, and the log objects of its runs: fences and data.
func removedKeys(prev, next history.Meta) []history.Key {
	var out []history.Key
	if a, b := prev.Head.Manifest, next.Head.Manifest; a != nil && (b == nil || a.Epoch != b.Epoch || a.N != b.N) {
		out = append(out, history.Key{Kind: history.KeyManifest, Epoch: a.Epoch, N: a.N})
	}
	kept := map[history.Key]bool{}
	for _, f := range next.Files() {
		kept[f.Key()] = true
	}
	for _, f := range prev.Files() {
		if !kept[f.Key()] {
			out = append(out, f.Key())
		}
	}
	for _, r := range prev.Head.Runs {
		for s := r.FLo; s <= r.Hi && !r.Open(); s++ {
			if !namesLog(next.Head, s) {
				out = append(out, history.Key{Kind: history.KeyLog, Seq: s})
			}
		}
	}
	return out
}

// namesLog says a run of h names the log object, a fence or data, at the
// sequence number seq.
func namesLog(h history.Head, seq uint64) bool {
	for _, r := range h.Runs {
		if !r.Open() && r.FLo <= seq && seq <= r.Hi {
			return true
		}
	}
	return false
}
