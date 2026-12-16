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
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
	"github.com/liustack/sqlite/replica/internal/s3"
)

// Options say who may take the replica over, and for what.
type Options struct {
	// TakeOver is TO of table two (design 6.4): a restore with TakeOver()
	// takes the replica over from the writer of the head.
	TakeOver bool
	// RestoreIfEmpty, with Local.Empty, is RIE of table two: an empty
	// database is restored from the replica, which this disk takes over
	// when another wrote it last.
	RestoreIfEmpty bool
	// Restore says the start is of a restore (design 5.6): it never makes
	// a head (no head is ErrNoHead, or ErrHeadMissing when the path holds
	// objects only a replica with a head puts), and without TakeOver it
	// ends once table two and Local.Decide said it may go on, writing
	// nothing to the bucket: Started has no Committer then.
	Restore bool
	// Outcome, when not nil, is filled with what the start did to the
	// head, whether it fails or not: Fenced reads it.
	Outcome *Outcome
}

// Outcome is what one start did to the head, as far as the state file
// does not say it (design 6.6, table five).
type Outcome struct {
	// Confirmed says a write of the head of this disk landed, as this
	// start found: one it sent and confirmed, or one a start before sent
	// that it read as the head.
	Confirmed bool
	// Sent says a write this start sent may still land: it is neither
	// confirmed nor settled as one that never lands.
	Sent bool
	// OpenOwn says the head this start read is the base the state file
	// records, with its last run open: the head one of a start of this
	// disk before that failed after it.
	OpenOwn bool
}

// Fenced is table five for a start that did o, with the state file at
// path as it is now: whether the start changed the head. An empty path
// is a state file that cannot be read.
func Fenced(path string, o Outcome) (history.Fenced, error) {
	in := history.FencedIn{Confirmed: o.Confirmed, OpenOwn: o.OpenOwn, Sent: o.Sent}
	if path != "" {
		st, _, err := LoadState(path)
		in.Readable = err == nil
		in.Pending = len(st.Attempts) > 0 || len(st.Others) > 0
	}
	return history.Decide(in)
}

// Local is what Start needs to know of the local database.
type Local struct {
	// Empty says the database holds nothing.
	Empty bool
	// Decide says how the database goes on from the version m of the head
	// (history.Decide, table three), before anything is written to the
	// bucket: Resume, Fill or FullCopy. takeOver says this disk takes the
	// replica over: no staged file goes on across it. Its error stops
	// Start, such as an empty database of another page size than the
	// replica, which a fill cannot change.
	Decide func(ctx context.Context, m history.Meta, takeOver bool) (Mode, error)
	// Held says a file of this disk of the replica, read whole and checked,
	// a staged file or a kept one, has the bytes of SHA-256 sum. Nil holds
	// none.
	Held func(replica history.ID, sum history.Digest) bool
	// TakeOver, when not nil, runs once table two gave a takeover, after
	// the Decide of it: at S4 before the head one, and at S7, when adopted
	// data made the start a takeover or moved its end, before the head
	// two. The staged files that are not of the database the disk takes go
	// aside first (design 5.3, S6). Its error stops the start.
	TakeOver func(ctx context.Context) error
}

// holds is E over the objects of a tail (design 2): every data object
// among them is the bytes of a file l holds. When one is not, it gives
// its TXID.
func (l Local) holds(replica history.ID, objs []history.TailObject) (bool, uint64) {
	for _, o := range objs {
		if !o.Fence && (l.Held == nil || !l.Held(replica, o.SHA256)) {
			return false, o.TXID
		}
	}
	return true, 0
}

// Mode is what Start found to do after the head.
type Mode int

const (
	// Created: a new replica, whose first version names the snapshot
	// Create uploaded. Nothing else to upload.
	Created Mode = iota + 1
	// Resume: the database goes on from the end. Upload what it has after it.
	Resume
	// Fill: the database is empty. Restore the end into it.
	Fill
	// FullCopy: nothing proves the database goes on from the end: it goes
	// after the end as a full file.
	FullCopy
)

func (m Mode) String() string {
	switch m {
	case Created:
		return "created"
	case Resume:
		return "resume"
	case Fill:
		return "fill"
	case FullCopy:
		return "full copy"
	}
	return fmt.Sprintf("Mode(%d)", int(m))
}

// Started is what Start did.
type Started struct {
	// Committer writes the versions of the new epoch, over the version
	// that began it.
	Committer *Committer
	Mode      Mode
	// TookOver says the start took the replica over from another writer
	// (Options.TakeOver, or Options.RestoreIfEmpty on an empty database).
	TookOver bool
	// NewReplica, when not nil, says a new replica was made at this URL
	// by a disk that wrote another one before.
	NewReplica *NewReplica
}

// NewReplica is a new replica made by a disk that wrote another one.
type NewReplica struct {
	OldURL     string
	OldReplica history.ID
	OldEnd     uint64 // the end of the old replica this disk last knew
	Replica    history.ID
}

// Create uploads the snapshot of TXID 1 of the local database to the
// keys of epoch 1 of the layout, and the manifest that names it, and
// gives the first version: its runs, marks, end and manifest. Start sets
// the rest of the head.
type Create func(ctx context.Context, l history.Layout) (history.Meta, error)

// retryWait is the wait before a write of the head at start is sent again
// after no answer.
const retryWait = time.Second

// Start decides whether this machine writes the replica at cfg.Path, and
// begins its epoch (design 5.3): it reads the head and its tail, writes
// the head one, puts the fence of the epoch in the log after what is in
// its way, and writes the head two. It writes nothing to the bucket when
// it refuses: ErrOtherWriter, ErrHeadMissing, ErrBroken, ErrNoHead.
// After the head one it stops with ErrTakenOver when another writer
// moved the head on. A write of the head or the fence with no answer is
// sent again, at most startTries times in all, and then the start fails.
func Start(ctx context.Context, cfg Config, l Local, opt Options, create Create) (*Started, error) {
	if err := cfg.defaults(); err != nil {
		return nil, err
	}
	st, ok, err := LoadState(cfg.StateFile)
	if err != nil {
		return nil, err
	}
	if !ok {
		st = State{Lineage: newID()}
		if err := SaveState(cfg.StateFile, st); err != nil {
			return nil, err
		}
	}
	out := opt.Outcome
	if out == nil {
		out = new(Outcome)
	}
	s := &starter{c: &Committer{cfg: cfg, st: st, endMu: new(sync.Mutex), dropped: map[history.Key]bool{}}, local: l, opt: opt, create: create, out: out}
	defer func() {
		// What this start sent and did not settle is pending.
		out.Sent = len(s.c.pending) > 0
	}()
	return s.run(ctx)
}

type starter struct {
	c      *Committer
	local  Local
	opt    Options
	create Create
	out    *Outcome
	probed bool
	// made says this start made the write that makes the head (newReplica),
	// with the objects it names: not one a start before recorded, of this
	// process or another, whose objects were counted by a capture that is
	// gone.
	made bool
	// pin is the replica and the epoch of the first head this start read
	// (S2), or of a write of this disk it took for its own since: a head
	// read again past it is another writer's takeover, never gone past.
	pin *pin
	// retries is how many times a takeover started over because the
	// writer before moved its head on.
	retries int
}

// pin is a head a start does not go past: its replica, epoch and version,
// and whether its last run is open (a head one).
type pin struct {
	replica history.ID
	epoch   uint64
	version uint64
	open    bool
}

func pinOf(h history.Head) *pin {
	return &pin{replica: h.Replica, epoch: h.Epoch, version: h.Version, open: h.Runs[len(h.Runs)-1].Open()}
}

// headGap is the least time between the head one and the head two of a
// start, as between two writes of one key by the probe.
const headGap = probeGap

// takeOverRetries is how many times a takeover starts over, at most, when
// the writer before moved its head on as it wrote its head one.
const takeOverRetries = 3

// errAgain: a write of the head of a process of this disk before landed.
// The start reads the head again.
var errAgain = errors.New("headcas: the head changed to a write of this disk")

func (s *starter) run(ctx context.Context) (*Started, error) {
	c := s.c
	for {
		raw, etag, err := c.getHead(ctx, history.Layout{Path: c.cfg.Path}.Head())
		if errors.Is(err, s3.ErrNotFound) {
			var done *Started
			done, raw, etag, err = s.noHead(ctx)
			if done != nil || err != nil {
				return done, err
			}
		} else if err != nil {
			return nil, err
		}
		done, err := s.decide(ctx, raw, etag)
		if errors.Is(err, errAgain) {
			continue
		}
		return done, err
	}
}

// noHead is step 3 with no head at the path: table two, rows 1 to 4
// (design 5.9), over what the state file says of this URL and a LIST of
// the path. It makes a replica, and gives the head another writer made
// meanwhile, or the head this disk recorded and sent again, for step 4.
// A restore makes none, and fails with ErrNoHead or a *HeadMissingError.
func (s *starter) noHead(ctx context.Context) (done *Started, raw []byte, etag string, err error) {
	c, st := s.c, s.c.st
	// A replica this disk began to make here. Its objects are sorted as any
	// other: what it puts before its head keeps rows 1 and 2 open, more
	// says its head landed and the replica went on (row 3a).
	cr := st.Creating
	if cr != nil && cr.URL != c.cfg.URL {
		// A write that makes a head at another URL is left as it is: the
		// objects it names are there, not here.
		cr = nil
	}
	creating := history.CreateNone
	switch {
	case cr != nil && st.Base == nil && len(st.Attempts) > 0:
		// Recorded counts as sent: a crash between the record and the
		// send cannot be told from one after it.
		creating = history.CreateSent
	case cr != nil:
		creating = history.CreateUnsent
	}
	// The path is listed first, whatever this disk began there: a replica
	// whose head is gone is never written over (design 4.5, item 22).
	var ids []string
	var newest time.Time
	listed, headListed := history.ListedNone, false
	for o, err := range c.cfg.Store.List(ctx, c.cfg.Path+"/", "") {
		if err != nil {
			return nil, nil, "", err
		}
		rest := strings.TrimPrefix(o.Key, c.cfg.Path+"/")
		if strings.HasPrefix(rest, "probe/") {
			continue
		}
		if rest == "head" {
			// A head made since the read: it is read again.
			headListed = true
			continue
		}
		id, _, _ := strings.Cut(rest, "/")
		if !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
		if o.LastModified.After(newest) {
			newest = o.LastModified
		}
		switch {
		case !beforeHead(c.cfg.Path, id, o.Key):
			// Objects only a replica with a head puts.
			listed = history.ListedOther
		case listed == history.ListedNone:
			// What a new replica puts before its head: one that was never
			// made, such as of a machine with no disk of its own killed
			// there, or one being made.
			listed = history.ListedCreateOnly
		}
	}
	// A 404 says there was no head at the read, not at the LIST: the head
	// is read again before the start stops on a head that is gone, and
	// when the LIST found one. Found, the start goes the way of a head that
	// is there, everything gathered again.
	again := func() ([]byte, string, error) {
		raw, etag, err := c.getHead(ctx, history.Layout{Path: c.cfg.Path}.Head())
		if errors.Is(err, s3.ErrNotFound) {
			return nil, "", nil
		}
		return raw, etag, err
	}
	if headListed {
		if raw, etag, err := again(); err != nil || raw != nil {
			return nil, raw, etag, err
		}
	}
	if s.opt.Restore {
		// A restore makes no head: there is no replica, or its head is
		// gone when the path holds objects only a replica with a head
		// puts.
		if listed != history.ListedOther {
			return nil, nil, "", ErrNoHead
		}
		if raw, etag, err := again(); err != nil || raw != nil {
			return nil, raw, etag, err
		}
		return nil, nil, "", &HeadMissingError{Replicas: ids, Newest: newest}
	}
	may, err := history.Decide(history.Eligible{Head: history.HeadMissing, Creating: creating, Listed: listed,
		Recorded: st.URL == c.cfg.URL && st.Replica != (history.ID{})})
	if err != nil {
		return nil, nil, "", err
	}
	switch may {
	case history.SendCreate:
		// A write that makes the head was sent, with no outcome known:
		// the same bytes again (each record is), if what they name is
		// still there.
		raw := st.Attempts[0]
		m, err := s.namedThere(ctx, raw)
		if errors.Is(err, ErrHeadMissing) {
			if raw, etag, aerr := again(); aerr != nil || raw != nil {
				return nil, raw, etag, aerr
			}
		}
		if err != nil {
			return nil, nil, "", err
		}
		// The probe before the first write to the bucket, this one too: a
		// store that no longer keeps If-None-Match would put it over a head
		// another writer made meanwhile.
		if err := s.probe(ctx); err != nil {
			return nil, nil, "", err
		}
		c.layout = history.Layout{Path: c.cfg.Path, Replica: m.Head.Replica}
		c.pending = []attempt{{raw: raw, meta: m}}
		return s.sendCreate(ctx)
	case history.CreateNewID, history.CreateFresh:
		// A replica half made here and not sent gets a new ID: its
		// objects stay, a machine started from an image of this disk may
		// be making the same one. So do the objects of replicas half made
		// by others.
		return s.newReplica(ctx)
	case history.StopNoHead:
		if raw, etag, err := again(); err != nil || raw != nil {
			return nil, raw, etag, err
		}
		return nil, nil, "", &HeadMissingError{Replicas: ids, Newest: newest}
	}
	return nil, nil, "", fmt.Errorf("headcas: table two says %v with no head", may)
}

// beforeHead says the object key under the folder id of path is one of the
// two a new replica puts before its head: the snapshot of TXID 1 of epoch
// 1 and a manifest of epoch 1.
func beforeHead(path, id, key string) bool {
	var r history.ID
	if r.UnmarshalText([]byte(id)) != nil {
		return false
	}
	k, err := history.Layout{Path: path, Replica: r}.Parse(key)
	if err != nil || k.Epoch != 1 {
		return false
	}
	switch k.Kind {
	case history.KeyFile:
		return k.Level == history.Snapshot && k.Min == 1 && k.Max == 1
	case history.KeyManifest:
		return true
	}
	return false
}

// namedThere reads the manifest the first version raw names, and finds
// each of its files: a path emptied since gives ErrHeadMissing.
func (s *starter) namedThere(ctx context.Context, raw []byte) (history.Meta, error) {
	h, err := history.DecodeHead(raw)
	if err != nil {
		return history.Meta{}, fmt.Errorf("headcas: the write of the head the state file recorded: %w", err)
	}
	l := history.Layout{Path: s.c.cfg.Path, Replica: h.Replica}
	m, err := s.c.readManifest(ctx, l, h)
	if errors.Is(err, s3.ErrNotFound) {
		return history.Meta{}, fmt.Errorf("%w: the manifest of the head this machine sent is gone: %w", ErrHeadMissing, err)
	} else if err != nil {
		return history.Meta{}, err
	}
	for _, f := range m.Files() {
		if _, err := s.c.cfg.Store.Head(ctx, l.Key(f.Key())); errors.Is(err, s3.ErrNotFound) {
			return history.Meta{}, fmt.Errorf("%w: a file of the head this machine sent is gone: %w", ErrHeadMissing, err)
		} else if err != nil {
			return history.Meta{}, err
		}
	}
	return m, nil
}

// readManifest is the meta of the head h: h and the manifest it names.
func (c *Committer) readManifest(ctx context.Context, l history.Layout, h history.Head) (history.Meta, error) {
	m := history.Meta{Head: h}
	r := h.Manifest
	if r == nil {
		return m, nil
	}
	b, _, err := c.cfg.Store.GetObject(ctx, l.Manifest(r.Epoch, r.N), manifestLimit)
	if err != nil {
		return history.Meta{}, err
	}
	if m.Manifest, err = history.DecodeManifest(b, r.SHA256); err != nil {
		return history.Meta{}, err
	}
	return m, nil
}

// newReplica makes a new replica at the empty path (step 3, a new
// replica).
func (s *starter) newReplica(ctx context.Context) (*Started, []byte, string, error) {
	c := s.c
	id := newID()
	var ev *NewReplica
	if c.st.Replica != (history.ID{}) {
		ev = &NewReplica{OldURL: c.st.URL, OldReplica: c.st.Replica, OldEnd: c.st.End, Replica: id}
	}
	// The attempts recorded are of another replica, or of another URL: they
	// stay among the others, unsettled, in the same write, so that none is
	// taken for a write of this one.
	c.stash()
	c.st.Creating = &Creating{URL: c.cfg.URL, Replica: id}
	if err := SaveState(c.cfg.StateFile, c.st); err != nil {
		return nil, nil, "", err
	}
	if err := s.probe(ctx); err != nil {
		return nil, nil, "", err
	}
	if c.cfg.beforeCreate != nil {
		if err := c.cfg.beforeCreate(); err != nil {
			return nil, nil, "", err
		}
	}
	c.layout = history.Layout{Path: c.cfg.Path, Replica: id}
	m, err := s.create(ctx, c.layout)
	if err != nil {
		return nil, nil, "", err
	}
	h := &m.Head
	h.Format, h.Replica, h.Version, h.Epoch, h.Prev = history.Format, id, 1, 1, history.Digest{}
	h.Writer = c.writer()
	if err := history.CheckFirst(m); err != nil {
		return nil, nil, "", fmt.Errorf("%w: %w", ErrCheck, err)
	}
	raw, err := history.EncodeHead(*h)
	if err != nil {
		return nil, nil, "", fmt.Errorf("%w: %w", ErrCheck, err)
	}
	c.st.Base, c.st.Attempts = nil, [][]byte{raw}
	if err := SaveState(c.cfg.StateFile, c.st); err != nil {
		return nil, nil, "", err
	}
	c.pending = []attempt{{raw: raw, meta: m}}
	s.made = true
	done, raw2, etag, err := s.sendCreate(ctx)
	if done != nil {
		done.NewReplica = ev
	}
	return done, raw2, etag, err
}

// sendCreate sends the write that makes the head, pending[0], with
// If-None-Match, until it is known: made by it (a Started when this
// process made it, the head for step 4 when a process before did), or
// another head for step 4. With no answer and no head read, it is sent
// at most startTries times, and the start fails.
func (s *starter) sendCreate(ctx context.Context) (*Started, []byte, string, error) {
	c := s.c
	raw := c.pending[0].raw
	for try := 1; ; try++ {
		if try > 1 {
			if err := c.cfg.Sleep(ctx, max(c.Hmin(), retryWait)); err != nil {
				return nil, nil, "", err
			}
		}
		if c.cfg.beforeSend != nil {
			if err := c.cfg.beforeSend(raw); err != nil {
				return nil, nil, "", err
			}
		}
		etag, err := c.cfg.Store.PutObject(ctx, c.layout.Head(), bytes.NewReader(raw), int64(len(raw)), s3.PutOptions{IfNoneMatch: true, Once: true})
		c.lastSent = c.cfg.Now()
		if err == nil && etag == "" {
			// Made, with no ETag to write the next over: the read tells it.
			err = errNoETag
		}
		if err == nil {
			return s.created(etag)
		}
		var e *s3.Error
		if errors.As(err, &e) && e.StatusCode == 429 {
			c.slowDown()
		}
		got, getag, gerr := c.getHead(ctx, c.layout.Head())
		switch {
		case errors.Is(gerr, errNoETag):
			return nil, nil, "", gerr
		case errors.Is(gerr, s3.ErrNotFound), gerr != nil:
			// Not made yet, or not known: the same bytes again.
			if ctx.Err() != nil {
				return nil, nil, "", fmt.Errorf("%w, and reading the head: %w", err, gerr)
			}
			if try == startTries {
				return nil, nil, "", fmt.Errorf("headcas: the write that makes the head, sent %d times: %w", startTries, err)
			}
			continue
		case bytes.Equal(got, raw):
			return s.created(getag)
		}
		// Another writer made the head first, or wrote over the head
		// this write made: a head of the replica this disk was making is
		// one that write made, the only one that names its ID. The write
		// can land only where the head is gone, and a head gone from a
		// path that had one is ErrHeadMissing, not a reason to send this
		// write again: the state file forgets it. Its objects stay.
		if h, err := history.DecodeHead(got); err == nil && h.Replica == c.pending[0].meta.Head.Replica {
			s.out.Confirmed = true
		}
		c.st.Creating, c.st.Base, c.st.Attempts = nil, nil, nil
		c.pending = nil
		if err := SaveState(c.cfg.StateFile, c.st); err != nil {
			return nil, nil, "", err
		}
		return nil, got, getag, nil
	}
}

// created: the write that makes the head landed, with ETag etag. The
// state file records it as the base at once.
func (s *starter) created(etag string) (*Started, []byte, string, error) {
	c := s.c
	// The replica and its URL go into the state file with the base, in
	// the one write confirm makes: a power loss after it leaves a state
	// file whose base is of this URL, which the next start takes the head
	// as its own by.
	h := c.pending[0].meta.Head
	c.st.URL, c.st.Replica, c.st.Creating = c.cfg.URL, h.Replica, nil
	// The database held the first state of the new replica: the local
	// point of a fork.
	c.st.End = h.End.TXID
	c.confirm(0, etag)
	s.out.Confirmed = true
	c.st.Base, c.st.Attempts = &Base{Version: 1, SHA256: sha256.Sum256(c.baseRaw), Owned: true}, nil
	if err := SaveState(c.cfg.StateFile, c.st); err != nil {
		return nil, nil, "", err
	}
	if !s.made {
		// Made by a write a start before sent, of this process or
		// another: its epoch and the count of its objects are not this
		// start's. A restart.
		return nil, c.baseRaw, etag, nil
	}
	c.epoch = 1
	return &Started{Committer: c, Mode: Created}, nil, "", nil
}

// decide is S3 to S9 over the head raw, read at S2.
func (s *starter) decide(ctx context.Context, raw []byte, etag string) (*Started, error) {
	c, st := s.c, s.c.st
	h, err := history.DecodeHead(raw)
	if err != nil {
		return nil, fmt.Errorf("headcas: the head: %w", err)
	}
	l := history.Layout{Path: c.cfg.Path, Replica: h.Replica}
	sum := history.Digest(sha256.Sum256(raw))
	// The base and the writes recorded are of the URL of the state file.
	here := c.attemptsURL() == c.cfg.URL
	// The head is the base the writes recorded go over, and a head of this
	// disk only when the state file says it owned it: the head of another
	// writer a takeover recorded before its write landed is not.
	overBase := here && st.Base != nil && st.Base.SHA256 == sum
	atBase := overBase && st.Base.Owned
	restart := atBase || here && slices.ContainsFunc(st.Attempts, func(b []byte) bool { return bytes.Equal(b, raw) })
	// A write this disk sent to this URL before it went to another, which
	// landed: the head is this disk's (R5), and that write is settled.
	if i := slices.IndexFunc(st.Others, func(a Attempt) bool { return a.URL == c.cfg.URL && bytes.Equal(a.Raw, raw) }); i >= 0 {
		restart = true
		c.st.Others = slices.Delete(slices.Clone(st.Others), i, i+1)
	}
	// The head is a write of this disk that landed: whatever this start
	// does next, the disk wrote it.
	landed := restart && !atBase
	if landed {
		s.out.Confirmed = true
	}
	// The head is the head one of a start of this disk before: whatever
	// this start does next, the writer before it is fenced (table five,
	// row 1). A closed head of this disk fenced no one this start knows of.
	if atBase && h.Runs[len(h.Runs)-1].Open() {
		s.out.OpenOwn = true
	}
	// The writes the head proves can never land are settled (design 6.6,
	// the fourth way), and the state file says so at once, so that a
	// failure of this start does not count them. When it cannot be
	// written, the next start settles them again: it only ever says more
	// is unknown.
	if c.dropNeverLands(h) {
		_ = SaveState(c.cfg.StateFile, c.st)
	}
	// A head read again past the pin: another replica made at the path
	// since, another writer that took over since, or one that goes on from
	// its head one. This start does not go past it.
	if p := s.pin; p == nil {
		s.pin = pinOf(h)
	} else if !restart && (h.Replica != p.replica || h.Epoch > p.epoch || p.open && h.Epoch == p.epoch && h.Version > p.version) {
		return nil, c.otherWriter(h)
	}
	// S3: the tail of the head, read once what the head says of this disk
	// is known (Outcome): a failure here says it too.
	tail, err := s.readTail(ctx, l, h, raw)
	if err != nil {
		return nil, err
	}
	// Table two: a head this disk wrote goes on when the tail after it is
	// on this disk (E), another only by a restore that takes it over or
	// on an empty database to restore into.
	seen := history.HeadOwn
	if !restart {
		seen = history.HeadOther
	}
	held, unheld := s.local.holds(h.Replica, tail.Objects)
	eligible := history.Eligible{Head: seen, Tail: held,
		RestoreIfEmpty: s.opt.RestoreIfEmpty && s.local.Empty,
		TakeOver:       s.opt.TakeOver}
	may, err := history.Decide(eligible)
	if err != nil {
		return nil, err
	}
	tookOver := may == history.GoOnTakeOver
	if may == history.StopOther {
		return nil, c.notHere(h, tail.Data, restart, unheld)
	} else if may != history.GoOnRestart && !tookOver {
		return nil, fmt.Errorf("headcas: table two says %v to a head that is there", may)
	}
	m, err := c.readManifest(ctx, l, h)
	if err != nil {
		return nil, fmt.Errorf("headcas: the manifest of the head: %w", err)
	}
	// S4 over the history with its tail: it ends where the tail ends.
	view, err := m.WithTail(tail)
	if err != nil {
		return nil, fmt.Errorf("headcas: the head with its tail: %w", err)
	}
	mode, err := s.local.Decide(ctx, view, tookOver)
	if err != nil {
		return nil, err
	}
	if s.opt.Restore && !s.opt.TakeOver {
		// A restore on the head of this disk: nothing to write.
		return &Started{Mode: mode}, nil
	}

	if !s.probed {
		if err := s.probe(ctx); err != nil {
			return nil, err
		}
	}
	if tookOver && s.local.TakeOver != nil {
		if err := s.local.TakeOver(ctx); err != nil {
			return nil, err
		}
	}

	// S6: the head one.
	c.layout = l
	c.base, c.baseRaw, c.baseETag, c.baseOwned = m, raw, etag, restart
	c.pending, c.previous = nil, nil
	if overBase {
		c.previous = slices.Clone(st.Attempts)
	}
	if st.Replica != h.Replica || st.URL != c.cfg.URL {
		// The writes recorded are of the replica or URL before.
		c.stash()
		c.st.URL, c.st.Replica, c.st.Epoch, c.st.End = c.cfg.URL, h.Replica, 0, 0
	} else if landed {
		// The head is a write a process of this disk sent: confirmed now,
		// and the state file gets its epoch with the next write. It settles
		// every write over the base before it (design 4.5). The local
		// point stays the one recorded: a takeover names the objects of
		// the writer before.
		c.st.Epoch = h.Epoch
		c.st.Attempts = nil
	}
	if tookOver {
		// The database of a takeover is new or empty: it holds no state
		// of the replica until a restore or a fill is in it (HeldAt). The
		// local point of an epoch before is of another database.
		c.st.End = 0
	}
	if landed {
		c.settleOthers()
	}
	if cr := c.st.Creating; cr != nil && cr.URL == c.cfg.URL {
		c.st.Creating = nil
	}
	c.epoch = h.Epoch + 1
	objs := tail.Appended(h)
	one, err := m.HeadOne(c.epoch, objs)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrCheck, err)
	}
	a, err := c.build(Change{Next: one, Appended: objs, Confirmed: nothingConfirmed})
	if err != nil {
		return nil, err
	}
	r, err := s.sendAll(ctx, a)
	if err != nil {
		return nil, err
	}
	switch r.kind {
	case previous:
		// A write of a process before landed: the head is this disk's.
		// Read it again and start over it, pinned to it.
		s.out.Confirmed = true
		if oh, err := history.DecodeHead(r.head); err == nil {
			s.pin = pinOf(oh)
		}
		return nil, errAgain
	case other:
		oh, err := history.DecodeHead(r.head)
		if err != nil {
			return nil, fmt.Errorf("headcas: the head: %w", err)
		}
		// A takeover over a closed head that finds the same writer moved
		// it on, in the replica and epoch of the pin, starts over from
		// S2, at most takeOverRetries times. A later epoch is another
		// takeover, and a head one the head goes on from is one that
		// goes on: never gone past.
		if tookOver && s.retries < takeOverRetries && oh.Replica == s.pin.replica && oh.Epoch == s.pin.epoch &&
			oh.Version > h.Version && !h.Runs[len(h.Runs)-1].Open() {
			s.retries++
			return nil, errAgain
		}
		return nil, c.otherWriter(oh)
	case missing:
		return nil, ErrHeadMissing
	case noConditional:
		return nil, fmt.Errorf("%w: 412 twice to a write over the ETag the head has", ErrNoConditionalWrites)
	}
	// The writer before is fenced: its next check of the head fails.
	s.out.Confirmed = true

	// S7: the fence, after what is in its way.
	objs, adopted, err := s.fence(ctx)
	if err != nil {
		return nil, err
	}
	two, err := c.base.HeadTwo(objs)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrCheck, err)
	}
	if two.Head.End.TXID != one.Head.End.TXID {
		// Data was adopted: once the fence stands, table two is read
		// again with E over the adopted data too (H, RIE and TO as at
		// S4), and the database is decided again over the end that
		// moved. Data this disk does not hold stops the start before its
		// head two, unless it may take the replica over: then it does,
		// from here.
		if ok, txid := s.local.holds(h.Replica, adopted); !ok && eligible.Tail {
			eligible.Tail, unheld = false, txid
		}
		if may, err = history.Decide(eligible); err != nil {
			return nil, err
		}
		switch may {
		case history.StopOther:
			return nil, c.notHere(c.base.Head, two.Head.End, true, unheld)
		case history.GoOnTakeOver:
			// As at S6, before the head two.
			tookOver = true
			c.st.End = 0
		}
		if mode, err = s.local.Decide(ctx, two, tookOver); err != nil {
			return nil, err
		}
		// A takeover moves the staging its decision sends aside before
		// the head two, as before the head one at S4: a crash after the
		// head two leaves no staging of the database before under a head
		// of this disk.
		if tookOver && s.local.TakeOver != nil {
			if err := s.local.TakeOver(ctx); err != nil {
				return nil, err
			}
		}
	}

	// S9: the head two, a second after the head one at least: a store may
	// take one write of a key a second (R2), and refuse a head two sent
	// sooner with 429, which costs a request and the same wait.
	if d := c.lastSent.Add(headGap).Sub(c.cfg.Now()); d > 0 {
		if err := c.cfg.Sleep(ctx, d); err != nil {
			return nil, err
		}
	}
	if a, err = c.build(Change{Next: two, Appended: objs, Confirmed: nothingConfirmed}); err != nil {
		return nil, err
	}
	if r, err = s.sendAll(ctx, a); err != nil {
		return nil, err
	}
	switch r.kind {
	case confirmed:
		return &Started{Committer: c, Mode: mode, TookOver: tookOver}, nil
	case missing:
		return nil, c.stop(ErrHeadMissing)
	case noConditional:
		return nil, c.stop(fmt.Errorf("%w: 412 twice to a write over the ETag the head has", ErrNoConditionalWrites))
	}
	return nil, c.stop(c.takenOver(r.head))
}

// sendAll sends the write a until what became of it is known: the same
// bytes again while the head is the base (R5), Hmin or retryWait apart,
// each a send of its own, at most startTries times.
func (s *starter) sendAll(ctx context.Context, a attempt) (result, error) {
	c := s.c
	for try := 1; ; try++ {
		r, err := c.send(ctx, a)
		if err != nil || r.kind != notWritten && r.kind != unknown {
			return r, err
		}
		if try == startTries {
			return result{}, fmt.Errorf("headcas: the write of the head, sent %d times: %w", startTries, r.cause)
		}
		if err := c.cfg.Sleep(ctx, max(c.Hmin(), retryWait)); err != nil {
			return result{}, fmt.Errorf("%w: %w", err, r.cause)
		}
	}
}

// otherWriter is ErrOtherWriter for the head h, with the fork when this
// disk wrote the replica.
func (c *Committer) otherWriter(h history.Head) error {
	e := &OtherWriterError{Replica: h.Replica, Version: h.Version,
		Host: h.Writer.Host, PID: h.Writer.PID, End: h.End}
	if st := c.st; st.Replica == h.Replica && st.Epoch > 0 {
		f, err := st.Fork(h)
		if err != nil {
			return errors.Join(e, err)
		}
		e.Fork = &f
	}
	return e
}

func nothingConfirmed(uint64) (lsr.State, bool) { return lsr.State{}, false }

// notHere is ErrOtherWriter of table two, row 7, over the head h whose
// data ends at d: of the head, or, on a head this disk wrote (own), of
// data after it whose bytes are on no file of this disk, TXID unheld.
func (c *Committer) notHere(h history.Head, d history.Point, own bool, unheld uint64) error {
	err := c.otherWriter(h)
	var e *OtherWriterError
	if errors.As(err, &e) {
		e.End = d
		if own {
			e.Unheld = unheld
		}
	}
	return err
}
