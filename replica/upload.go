// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"slices"
	"time"

	"github.com/liustack/sqlite/internal/replhook"
	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/headcas"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
	"github.com/liustack/sqlite/replica/internal/s3"
)

// metaSHA256 is the metadata of each object put once: the SHA-256 of the
// whole object, in hex, by which a write of this process sent again is
// told from another writer's object at the key (R3).
const metaSHA256 = "sha256"

// The lengths of the tail of the head, the objects this writer counted
// that no confirmed version names yet. At each multiple of tailWrite the
// commit path writes the head, which takes them in: a failed write is
// told, and the uploads go on. At tailCap it uploads nothing more until a
// write of the head lands. Tests change them.
var (
	tailWrite = 256
	tailCap   = 4096
)

// notConfirmedTries is how many uploads in a row that ended with
// ErrNotConfirmed (the check read, or a write of the head the tail needs,
// not answered) a Sync goes through before it gives the error. It waits
// notConfirmedWait before the second, and twice as long before each after.
const (
	notConfirmedTries = 4
	notConfirmedWait  = 100 * time.Millisecond
)

// errClosed is the error of an upload after Close.
var errClosed = errors.New("replica: closed")

// errTailFull is the error of an upload that stopped at tailCap objects
// the head does not name, until a write of the head lands.
var errTailFull = errors.New("replica: the head names none of the last objects uploaded, and uploads wait for a write of it")

// run uploads the staged files as the capturer stages them, until ctx is
// done. A failed round is tried again later, longer after each failure up
// to a minute, and new staged files wait for that try: a store that is
// down gets few requests. Once replication stopped, it does nothing: the
// capturer stages and checkpoints on, up to StagingLimit.
func (r *replicator) run(ctx context.Context) {
	defer close(r.done)
	if r.opt.manual {
		<-ctx.Done()
		return
	}
	var retry <-chan time.Time
	staged := r.c.Staged()
	wait := time.Second
	for {
		select {
		case <-ctx.Done():
			return
		case <-staged:
		case <-retry:
		}
		retry, staged = nil, r.c.Staged()
		err := r.upload(ctx)
		switch {
		case r.stopped.Load() != nil:
			<-ctx.Done()
			return
		case err == nil:
			wait = time.Second
			if r.stale.Load() {
				// The state file is written with the next try.
				retry = time.After(wait)
			}
		case ctx.Err() != nil:
			return
		default:
			r.report(err)
			retry = time.After(wait)
			staged = nil
			wait = min(2*wait, time.Minute)
		}
	}
}

// upload counts every file staged up to now, or fails. It records its
// error in the status. ctx bounds the wait for another round too.
func (r *replicator) upload(ctx context.Context) error {
	select {
	case r.busy <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-r.busy }()
	if r.closed {
		return errClosed
	}
	return r.uploadAll(ctx, headIfFull)
}

// uploadTo has the staged files up to TXID t counted. An upload that
// ended with ErrNotConfirmed is tried again after a wait, longer each
// time, notConfirmedTries times in a row at most: a store that does not
// answer the reads of the head gets them backed off.
func (r *replicator) uploadTo(ctx context.Context, t uint64) error {
	for tries := 1; ; tries++ {
		// Staging again after a damaged file (errRestaged) numbers on from
		// the last object counted, with a full copy that holds all that
		// was staged before: once it counts, so does what t named.
		t = min(t, r.c.Durable())
		if r.countedEnd() >= t {
			return nil
		}
		err := r.upload(ctx)
		switch {
		case err == nil:
		case errors.Is(err, headcas.ErrNotConfirmed) && tries < notConfirmedTries:
			if serr := sleep(ctx, notConfirmedWait<<(tries-1)); serr != nil {
				return fmt.Errorf("%w, and then %w", err, serr)
			}
		default:
			return err
		}
	}
}

// countedEnd is the TXID of the last object counted.
func (r *replicator) countedEnd() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.status.Latest.TXID
}

// When uploadAll writes the head after its rounds.
type headWhen int

const (
	headIfFull  headWhen = iota // only at the multiples of tailWrite and at tailCap
	headIfMaint                 // also when the work on the replica is due
)

// uploadAll runs rounds of the commit path until every file staged as it
// began counts, holding busy, then writes the head when when says so.
// Every round goes through it, so that Status.Err and the state file
// always tell how the last one went.
func (r *replicator) uploadAll(ctx context.Context, when headWhen) (err error) {
	if st := r.stopped.Load(); st != nil {
		return st
	}
	durable := r.c.Durable()
	restaged := false
	for err == nil && r.last.TXID < durable {
		err = r.round(ctx, durable)
		if errors.Is(err, errRestaged) && !restaged {
			// A full copy took the place of a damaged file: it goes up
			// now, once. A disk that damages that one too gets the error.
			restaged, err, durable = true, nil, r.c.Durable()
		}
	}
	if err == nil && r.made != nil {
		// Nothing more was staged: the object made last is checked.
		err = r.check(ctx)
	}
	switch {
	case err != nil:
	case when == headIfMaint:
		// A write sent before that lands late is confirmed in place of the
		// one built: what is still due goes in one more.
		for try := 0; err == nil && try < 2 && (r.maintDue() || r.snapshotWaits() || r.tailDue()); try++ {
			err = r.writeHead(ctx)
		}
	}
	defer r.saveState()
	if st := r.stopped.Load(); st != nil {
		return st
	}
	// A write of the head that failed is told until one lands.
	told := err
	if told == nil {
		told = r.headErr
	}
	r.setStatus(func(s *State) { s.Err = told })
	if told == nil && r.succeeded() {
		r.emit(Event{Kind: EventUploadsResumed})
	}
	return err
}

// tailDue says whether the work on the replica writes the head for the
// tail alone: it holds objects, and a merge into L1 is due.
// Under busy.
func (r *replicator) tailDue() bool {
	return len(r.tail) > 0 && !r.sched.now().Before(r.mergeDue(r.com.Base(), history.L1))
}

// round is the commit path: a PUT whose outcome is not known goes again,
// the object made last is checked, then each staged file after the last
// object counted, up to TXID to, is put at the next log key and checked,
// one after the other. At tailCap objects the head does not name, nothing
// more goes up until a write of the head lands.
func (r *replicator) round(ctx context.Context, to uint64) error {
	if r.sending != nil {
		switch err := r.send(ctx); {
		case errors.Is(err, errDamaged):
			return r.restage(ctx, err)
		case err != nil:
			return err
		}
	}
	if r.made != nil {
		if err := r.check(ctx); err != nil {
			return err
		}
	}
	for t := r.last.TXID + 1; t <= to; t++ {
		if len(r.tail) >= tailCap {
			if err := r.writeHead(ctx); err != nil {
				return err
			}
			if len(r.tail) >= tailCap {
				return errTailFull
			}
		}
		f, err := capture.ReadStaged(r.name, t)
		switch {
		case errors.Is(err, lsr.ErrCorrupt):
			// Cut short, or a header that does not check.
			return r.restage(ctx, fmt.Errorf("%w: %w", errDamaged, err))
		case err != nil:
			return err
		}
		if err := r.follows(f); err != nil {
			return r.halt(err)
		}
		seq := r.last.Seq + 1
		switch err := r.putLog(ctx, seq, f); {
		case errors.Is(err, errDamaged):
			return r.restage(ctx, err)
		case err != nil:
			return err
		}
		if err := r.check(ctx); err != nil {
			return err
		}
		if len(r.tail)%tailWrite == 0 {
			// A failed write leaves the objects in the tail: they count,
			// and the uploads go on up to tailCap.
			if err := r.writeHead(ctx); err != nil {
				if st := r.stopped.Load(); st != nil {
					return st
				}
				r.report(err)
			}
		}
	}
	return nil
}

// follows checks that the staged file f goes on from the last object
// counted: the next TXID, from the state after it (a full copy from any),
// staged no earlier. A file that does not is a bug: ErrCheck.
func (r *replicator) follows(f capture.StagedFile) error {
	last, h := r.last, f.Header
	switch {
	case h.MinTXID != last.TXID+1 || h.MaxTXID != last.TXID+1:
		return fmt.Errorf("%w: the staged file %s holds TXIDs %d to %d, and the replica goes on at TXID %d", headcas.ErrCheck, f.Name, h.MinTXID, h.MaxTXID, last.TXID+1)
	case !h.Full && h.Pre != last.State:
		return fmt.Errorf("%w: the staged file %s goes on from the state %v, and the replica is at %v", headcas.ErrCheck, f.Name, h.Pre, last.State)
	case h.Time < last.Time:
		return fmt.Errorf("%w: the staged file %s was staged at %d, before the last object counted, at %d", headcas.ErrCheck, f.Name, h.Time, last.Time)
	}
	return nil
}

// check reads the head after the object made last, with If-None-Match:
// when it is still this writer's, the object counts. A write of the head
// this writer sent that the read finds landed is confirmed with it.
func (r *replicator) check(ctx context.Context) error {
	conf, err := r.com.Check(ctx)
	switch {
	case err == nil:
	case errors.Is(err, headcas.ErrTakenOver), errors.Is(err, headcas.ErrHeadMissing):
		return r.halt(err)
	default:
		return err
	}
	if conf != nil {
		r.confirmed(*conf)
	}
	o := *r.made
	r.made = nil
	r.tail = append(r.tail, o)
	r.last = history.Point{Seq: o.seq, TXID: o.Header.MinTXID, State: o.Post, Time: o.Header.Time}
	r.com.Counted(r.last.TXID)
	r.c.Counted(r.last.TXID)
	r.setLatest(r.last)
	if r.maint.wakeOnEnd {
		r.maint.wakeOnEnd = false
		r.wakeMaint()
	}
	return nil
}

// restage has the capturer stage a full copy of the database after the
// last object counted, in place of the staged file after it, which is
// damaged (why, under errDamaged), the files from it on moved aside, and
// gives errRestaged: uploads go on from there.
func (r *replicator) restage(ctx context.Context, why error) error {
	if r.c == nil {
		return why
	}
	at := r.last
	if err := r.c.Damaged(ctx, capture.Point{TXID: at.TXID, State: at.State, Time: at.Time}, why); err != nil {
		return errors.Join(why, err)
	}
	return fmt.Errorf("%w: %w", errRestaged, why)
}

// writeHead writes a version of the head that takes in the tail, with the
// work on the replica due (maintain.go). Under busy.
func (r *replicator) writeHead(ctx context.Context) error {
	if st := r.stopped.Load(); st != nil {
		return st
	}
	base := r.com.Base()
	next := cloneHead(base)
	h := &next.Head
	appended := make([]history.Appended, 0, len(r.tail))
	for _, o := range r.tail {
		if o.seq != h.End.Seq+1 || o.Header.MinTXID != h.End.TXID+1 {
			return r.halt(fmt.Errorf("%w: the object of TXID %d counted at sequence number %d, and the head ends at %d, TXID %d",
				headcas.ErrCheck, o.Header.MinTXID, o.seq, h.End.Seq, h.End.TXID))
		}
		if o.Header.Full {
			marks, err := history.AddMark(h.Marks, history.Mark{TXID: h.End.TXID, State: h.End.State, Full: true})
			if err != nil {
				return r.halt(fmt.Errorf("%w: %w", headcas.ErrCheck, err))
			}
			h.Marks = marks
		}
		h.Append(o.Post, o.Header.Time)
		appended = append(appended, history.Appended{Header: o.Header, Post: o.Post})
	}
	// The work on the replica goes with the version: when its part fails
	// the checks, a bug, the version goes without it (R2).
	r.wall = r.sched.now()
	plain := next
	next, withMaint, err := r.withMaintenance(ctx, base, plain)
	switch {
	case errors.Is(err, headcas.ErrCheck):
		r.maintFailed(err)
		next, withMaint = plain, false
	case err != nil:
		return err
	}
	if len(appended) == 0 && !withMaint {
		return nil
	}
	conf, err := r.com.Write(ctx, headcas.Change{Next: next, Appended: appended, Confirmed: r.confirmedState})
	if withMaint && errors.Is(err, headcas.ErrCheck) {
		r.maintFailed(err)
		if len(appended) == 0 {
			return nil
		}
		conf, err = r.com.Write(ctx, headcas.Change{Next: plain, Appended: appended, Confirmed: r.confirmedState})
	}
	switch {
	case err == nil:
	case errors.Is(err, headcas.ErrTakenOver), errors.Is(err, headcas.ErrHeadMissing),
		errors.Is(err, headcas.ErrNoConditionalWrites), errors.Is(err, headcas.ErrCheck):
		return r.halt(err)
	default:
		// Not answered (ErrNotConfirmed), or the state file could not be
		// written and nothing was sent: Status tells it until a write lands.
		r.headErr = err
		return err
	}
	return r.confirmed(conf)
}

// confirmed takes conf, a version of the head this writer wrote and
// confirmed, which may be an earlier write that landed late: the objects
// of the tail it names leave the tail, the work on the replica takes what
// it named, and the staged files it names are removed, or kept for the
// merges. Under busy.
func (r *replicator) confirmed(conf headcas.Confirmed) error {
	r.headErr = nil
	r.maintConfirmed(conf)
	end := conf.Meta.Head.End.TXID
	r.noteConfirmed(conf.Meta)
	r.setHead(conf.Meta)
	if r.c != nil {
		return r.c.DoneKeeping(end, r.keepFrom(conf.Meta))
	}
	return nil
}

// noteConfirmed moves the objects of the tail the confirmed version m
// names to the table of states confirmed: no version takes them in again.
// It then takes off the second the TXIDs no later version can name a new
// state at: a new merged file ends after the start of the merges into L1
// (history.Meta.Merges), and a new snapshot at a TXID staged after the
// merges that came before it, which is not before that start. With the
// work on the replica stopped, no version names a new state but at the
// objects it takes in, which the checks hold to how they were staged.
// Under busy.
func (r *replicator) noteConfirmed(m history.Meta) {
	end := m.Head.End.TXID
	n := 0
	for ; n < len(r.tail) && r.tail[n].Header.MinTXID <= end; n++ {
		o := r.tail[n]
		if len(r.confirmedL0s) == 0 {
			r.confirmedLow = o.Header.MinTXID
		}
		r.confirmedL0s[o.Header.MinTXID] = confirmedL0{o.Post, o.sum}
	}
	r.tail = slices.Delete(r.tail, 0, n)
	floor := m.MergeStart(history.L1)
	if r.maint.off != nil {
		floor = end + 1
	}
	for ; r.confirmedLow < floor && len(r.confirmedL0s) > 0; r.confirmedLow++ {
		delete(r.confirmedL0s, r.confirmedLow)
	}
}

// A tailObject is a data object this writer made at the log key seq: the
// staged file as it was checked and put, and the SHA-256 of what went up.
type tailObject struct {
	capture.StagedFile
	seq uint64
	sum history.Digest
}

// A confirmedL0 is a level 0 file this epoch uploaded that a confirmed
// version names: the state after it, and the SHA-256 of what went up.
type confirmedL0 struct {
	post lsr.State
	sum  history.Digest
}

// keptStaged is the most staged files uploaded that stay on disk for the
// merges into L1 to read (keepFrom): 30 minutes of them at the default
// SyncInterval. Past it a merge downloads them.
const keptStaged = 1800

// keepFrom is the first TXID whose staged file stays on disk once
// uploaded, once m is confirmed: those after the start of the merges into
// L1, which read them there (merge), keptStaged of them at most, and those
// of a merge that reads from earlier. With the work on the replica
// stopped, none. Under busy, which merge holds as it says what it reads.
func (r *replicator) keepFrom(m history.Meta) uint64 {
	end := m.Head.End.TXID
	if r.maint.off != nil {
		return end + 1
	}
	from := m.MergeStart(history.L1) + 1
	if end > keptStaged {
		from = max(from, end-keptStaged+1)
	}
	if t := r.maint.reading; t != 0 {
		from = min(from, t)
	}
	return from
}

// confirmedState is headcas.Change.Confirmed: the state after the level 0
// file of txid this epoch uploaded, once a confirmed version named it.
func (r *replicator) confirmedState(txid uint64) (lsr.State, bool) {
	c, ok := r.confirmedL0s[txid]
	return c.post, ok
}

// cloneHead is a copy of m whose head can change. It shares the files of
// its manifest with m: no one changes those in place, a change goes to a
// copy (cloneMeta).
func cloneHead(m history.Meta) history.Meta {
	m.Head.Runs = slices.Clone(m.Head.Runs)
	m.Head.Marks = slices.Clone(m.Head.Marks)
	m.Head.Recent = slices.Clone(m.Head.Recent)
	m.Head.Gone = slices.Clone(m.Head.Gone)
	if p := m.Head.Manifest; p != nil {
		c := *p
		m.Head.Manifest = &c
	}
	return m
}

// cloneMeta is a copy of m whose lists can change.
func cloneMeta(m history.Meta) history.Meta {
	m.Head.Runs = slices.Clone(m.Head.Runs)
	m.Head.Marks = slices.Clone(m.Head.Marks)
	m.Head.Recent = slices.Clone(m.Head.Recent)
	m.Head.Gone = slices.Clone(m.Head.Gone)
	if p := m.Head.Manifest; p != nil {
		c := *p
		m.Head.Manifest = &c
	}
	m.Manifest.Files = slices.Clone(m.Manifest.Files)
	return m
}

// errDamaged is the error of a staged file whose bytes are not what was
// staged (checkStaged): it is not uploaded.
var errDamaged = errors.New("replica: a staged file is damaged")

// errRestaged is the error of a round that found a staged file damaged and
// had the capturer stage again from where it goes on (capture.Damaged):
// the files staged after it are gone, and a full copy is in its place.
var errRestaged = errors.New("replica: staged again after a damaged file")

// putFile puts the staged file f at key once (put), and gives its SHA-256.
// The pass that sums it for the upload also checks it (checkStaged): a
// file that fails is never uploaded. The upload reads the file again only
// to send it, and the store refuses bytes that changed since: the SHA-256
// of this pass is the payload hash of each request (fileSums).
func (r *replicator) putFile(ctx context.Context, key string, f capture.StagedFile) (history.Digest, error) {
	file, err := os.Open(f.Name)
	if err != nil {
		return history.Digest{}, err
	}
	defer file.Close()
	st, err := file.Stat()
	if err != nil {
		return history.Digest{}, err
	}
	sums, err := checkStaged(file, st.Size(), f)
	if err != nil {
		return history.Digest{}, err
	}
	return sums.whole, r.put(ctx, key, sums, sums.size, sums.whole)
}

// checkStaged reads the size bytes of the staged file f from file once,
// sums them (sumFile) and checks them against what was staged: the
// SHA-256 its trailer holds of the bytes before it, and its size, header
// and the state after it as they were listed (f). A file that fails is
// errDamaged.
func checkStaged(file io.ReaderAt, size int64, f capture.StagedFile) (*fileSums, error) {
	damaged := func(format string, args ...any) error {
		return fmt.Errorf("%w: %s: %s", errDamaged, f.Name, fmt.Sprintf(format, args...))
	}
	if size != f.Size || size < lsr.HeaderSize+lsr.TrailerSize {
		return nil, damaged("%d bytes, %d staged", size, f.Size)
	}
	sums, err := sumFile(file, size)
	if err != nil {
		return nil, err
	}
	if sums.inner != sums.tail {
		return nil, damaged("its trailer says SHA-256 %x, its bytes have %x", sums.tail, sums.inner)
	}
	hdr, post, err := lsr.ReadEnds(file, size)
	if err != nil {
		return nil, damaged("%v", err)
	}
	if hdr != f.Header || post != f.Post {
		return nil, damaged("its header and end are not those staged")
	}
	return sums, nil
}

// A sending is the PUT of a data object at a log key whose outcome is not
// known yet, sent with the same bytes each time. A file that fits one PUT
// is held in memory as it was checked. A larger one goes up in parts read
// again at each send, and the upload completes only when the bytes read
// have the SHA-256 of its check.
type sending struct {
	tailObject
	body []byte // nil for a file that goes in parts
	// sent says that a request that may have made the object went out:
	// the PUT, or the completion of the upload in parts, whatever its
	// answer. A send that failed before it (s3.ErrNotSent), as in a part,
	// leaves sent as it was.
	sent bool
}

// putLog makes the data object of the staged file f at the log key seq
// (send), after it is checked (checkStaged, errDamaged when it fails).
func (r *replicator) putLog(ctx context.Context, seq uint64, f capture.StagedFile) error {
	file, err := os.Open(f.Name)
	if err != nil {
		return err
	}
	defer file.Close()
	s := &sending{tailObject: tailObject{StagedFile: f, seq: seq}}
	var body io.ReaderAt = file
	size := f.Size
	if size <= s3.PartSize(size) {
		// One byte more than staged tells a file that grew.
		b, err := io.ReadAll(io.LimitReader(file, size+1))
		if err != nil {
			return err
		}
		s.body, body, size = b, bytes.NewReader(b), int64(len(b))
	} else if st, err := file.Stat(); err != nil {
		return err
	} else {
		size = st.Size()
	}
	sums, err := checkStaged(body, size, f)
	if err != nil {
		return err
	}
	s.sum = sums.whole
	r.sending = s
	return r.send(ctx)
}

// sendTries is how many times one call of send sends a data object while
// the key is found empty after each.
const sendTries = 3

// send sends r.sending until its outcome is known: made (r.made), or
// another object at the key (ErrTakenOver). A send with no answer, a 5xx,
// a 429 or a 409, and a 412, are told by a HEAD of the key: its own
// SHA-256 there is made, another object is another writer's, and nothing
// there after a send with no outcome gets the same bytes again after a
// wait. When the HEAD fails, or the key stays empty, the outcome is still
// not known: send gives the error, and the next round sends again. A
// refused send goes again in the next round too. The client of the store
// sends the PUT and the HEAD once each (Once): send is what sends them
// again, a HEAD between two PUTs, and waits before a PUT after a 429.
//
// A file that goes in parts is read again at each send. Found changed, cut
// short or gone (s3.ErrBodyChanged), before anything went at this key, it
// is damaged (errDamaged): it is staged again. After a send that may have
// made the object, the HEAD tells: its own SHA-256 there is made, and
// nothing there stops replication, as the bytes that send went with are no
// longer on the disk to send again.
func (r *replicator) send(ctx context.Context) error {
	s := r.sending
	key := r.com.Layout().Log(s.seq)
	sum := [sha256.Size]byte(s.sum)
	digest := hex.EncodeToString(sum[:])
	opt := s3.PutOptions{IfNoneMatch: true, Once: true, SHA256: &sum, Metadata: map[string]string{metaSHA256: digest}}
	for try := 1; ; try++ {
		went, err := r.sendOnce(ctx, key, s, opt)
		s.sent = s.sent || went
		var se *s3.Error
		// A multipart upload the store no longer knows as it completes it.
		lost := errors.As(err, &se) && se.StatusCode == http.StatusNotFound && se.Code == "NoSuchUpload"
		changed := errors.Is(err, s3.ErrBodyChanged)
		switch {
		case err == nil:
			r.made, r.sending = &s.tailObject, nil
			return nil
		case changed && !s.sent:
			r.sending = nil
			return fmt.Errorf("%w: %s: %w", errDamaged, s.Name, err)
		case changed, errors.Is(err, s3.ErrPreconditionFailed), s3.Retryable(err), lost, ctx.Err() != nil:
		default:
			return err
		}
		info, herr := r.client.HeadOnce(ctx, key)
		switch {
		case herr == nil && info.Metadata[metaSHA256] == digest:
			r.made, r.sending = &s.tailObject, nil
			return nil
		case herr == nil, errors.Is(err, s3.ErrPreconditionFailed) && errors.Is(herr, s3.ErrNotFound):
			// Another object, or a 412 of one that is gone.
			r.sending = nil
			return r.halt(r.takenOverAt(ctx, key))
		case !errors.Is(herr, s3.ErrNotFound):
			return fmt.Errorf("%w, and reading %s: %w", err, key, herr)
		case changed:
			return r.halt(fmt.Errorf("replica: the upload of sequence number %d has an outcome not known, and the staged file %s it sends again changed on the local disk: %w", s.seq, s.Name, err))
		case try >= sendTries:
			return err
		}
		wait := 100 * time.Millisecond * time.Duration(try)
		if errors.As(err, &se) && se.StatusCode == http.StatusTooManyRequests {
			wait = 1100 * time.Millisecond
		}
		if err := sleep(ctx, wait); err != nil {
			return err
		}
	}
}

// sendOnce sends the bytes of s once: from memory, or the file read again
// in parts. went says whether the request that may make the object went
// out: the PUT, or the completion of the upload in parts. Not when the
// file could not be opened, is gone, or the send failed before it
// (s3.ErrNotSent): in a part, which the client sends again alone, or as
// the parts find the file cut short or changed (s3.ErrBodyChanged).
func (r *replicator) sendOnce(ctx context.Context, key string, s *sending, opt s3.PutOptions) (went bool, err error) {
	if s.body != nil {
		_, err := r.client.PutBytes(ctx, key, s.body, opt)
		return !errors.Is(err, s3.ErrNotSent), err
	}
	file, err := os.Open(s.Name)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return false, fmt.Errorf("%w: the staged file %s is gone", s3.ErrBodyChanged, s.Name)
	case err != nil:
		return false, err
	}
	defer file.Close()
	_, err = r.client.PutObject(ctx, key, stagedBody{file, s.Size}, s.Size, opt)
	return !errors.Is(err, s3.ErrNotSent), err
}

// stagedBody is a staged file of size bytes sent in parts: a read that
// finds it shorter is s3.ErrBodyChanged, as for bytes that changed.
type stagedBody struct {
	file *os.File
	size int64
}

func (b stagedBody) ReadAt(p []byte, off int64) (int, error) {
	n, err := b.file.ReadAt(p, off)
	if n < len(p) && errors.Is(err, io.EOF) {
		err = fmt.Errorf("%w: the staged file %s is shorter than the %d bytes staged", s3.ErrBodyChanged, b.file.Name(), b.size)
	}
	return n, err
}

// sleep waits d, or until ctx is done.
func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// fileSums is a file of the replica to upload and the SHA-256 sumFile
// computed of it in one read: of its bytes before its trailer, of its
// trailer (its last 32 bytes, as read), of the whole file, and of each
// part when it goes up in parts (s3.PartSize). The upload signs its
// requests with them (s3.Summed): it reads the file only to send it, and
// the store refuses bytes that changed since they were checked.
type fileSums struct {
	io.ReaderAt
	size        int64
	inner, tail [sha256.Size]byte
	whole       history.Digest
	part        int64 // 0 when it goes in one PUT
	parts       [][sha256.Size]byte
}

// SHA256 is s3.Summed.
func (s *fileSums) SHA256(off, n int64) ([sha256.Size]byte, bool) {
	if s.part == 0 {
		return s.whole, off == 0 && n == s.size
	}
	i := off / s.part
	if off%s.part != 0 || i >= int64(len(s.parts)) || n != min(s.part, s.size-off) {
		return [sha256.Size]byte{}, false
	}
	return s.parts[i], true
}

// sumFile reads the size bytes of r once, and gives their SHA-256.
func sumFile(r io.ReaderAt, size int64) (*fileSums, error) {
	s := &fileSums{ReaderAt: r, size: size}
	if ps := s3.PartSize(size); size > ps {
		s.part = ps
	}
	h, ph := sha256.New(), sha256.New()
	body := size - sha256.Size
	buf := make([]byte, min(size, 256<<10))
	for off := int64(0); off < size; {
		// A read stops at the trailer and at the end of a part.
		n := min(int64(len(buf)), size-off)
		if off < body {
			n = min(n, body-off)
		}
		if s.part > 0 {
			n = min(n, s.part-off%s.part)
		}
		if k, err := r.ReadAt(buf[:n], off); int64(k) < n {
			if err == nil || errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return nil, err
		}
		h.Write(buf[:n])
		if from := max(off, body); from < off+n {
			copy(s.tail[from-body:], buf[from-off:n])
		}
		off += n
		if off == body {
			h.Sum(s.inner[:0])
		}
		if s.part > 0 {
			ph.Write(buf[:n])
			if off%s.part == 0 || off == size {
				s.parts = append(s.parts, [sha256.Size]byte(ph.Sum(nil)))
				ph.Reset()
			}
		}
	}
	s.whole = history.Digest(h.Sum(nil))
	return s, nil
}

// put puts size bytes of body, whose SHA-256 is sum, at key with
// If-None-Match (R3). A 412 is a key that has an object: the same one is a
// write of this process sent again, another means another writer took the
// key, and put fails with ErrTakenOver. A multipart upload whose completion
// lost its answer (404 NoSuchUpload) is the same: the key has this
// object, or nothing, and then it goes again.
func (r *replicator) put(ctx context.Context, key string, body io.ReaderAt, size int64, sum history.Digest) error {
	if _, ok := body.(s3.Summed); !ok {
		body = &fileSums{ReaderAt: body, size: size, whole: sum}
	}
	digest := hex.EncodeToString(sum[:])
	opt := s3.PutOptions{IfNoneMatch: true, Metadata: map[string]string{metaSHA256: digest}}
	for again := false; ; again = true {
		_, err := r.client.PutObject(ctx, key, body, size, opt)
		var se *s3.Error
		lost := errors.As(err, &se) && se.StatusCode == http.StatusNotFound && se.Code == "NoSuchUpload"
		if err == nil || !errors.Is(err, s3.ErrPreconditionFailed) && !lost {
			return err
		}
		info, herr := r.client.Head(ctx, key)
		switch {
		case herr == nil && info.Metadata[metaSHA256] == digest:
			return nil
		case lost && errors.Is(herr, s3.ErrNotFound) && !again:
			continue
		case herr != nil && !errors.Is(herr, s3.ErrNotFound):
			return herr
		}
		return r.takenOverAt(ctx, key)
	}
}

// takenOverAt is the error of an upload that found another object at key,
// of this epoch: ErrTakenOver, with the writer of the head now.
func (r *replicator) takenOverAt(ctx context.Context, key string) error {
	err := fmt.Errorf("%w: %s holds an object of another writer", headcas.ErrTakenOver, key)
	if r.com == nil {
		return err
	}
	raw, _, gerr := r.client.GetObject(ctx, r.com.Layout().Head(), 64<<20)
	if gerr != nil {
		return err
	}
	h, derr := history.DecodeHead(raw)
	if derr != nil {
		return err
	}
	// The writes of the head sent and not settled are the commit path's,
	// not read here: without them the fork is at worst a lower bound.
	f, ferr := headcas.ForkOf(h, r.com.Epoch(), r.countedEnd(), nil)
	if ferr != nil {
		return fmt.Errorf("%w, and the fork point: %w", err, ferr)
	}
	return &headcas.TakenOverError{Host: h.Writer.Host, PID: h.Writer.PID, Epoch: h.Epoch, Fork: f}
}

// halt stops replication for good, for why (design 6.6): writes to the
// database in this process fail from now on with the StoppedError it
// gives, Status says why, OnEvent gets EventTakenOver or EventStopped,
// nothing more goes to the store, and the lock of the staging folder stays
// held until the process ends. It runs once: a second why is dropped.
func (r *replicator) halt(why error) *StoppedError {
	if st := r.stopped.Load(); st != nil {
		return st
	}
	pub := publicErr(why, r.name, r.store.URL)
	if errors.Is(why, headcas.ErrCheck) {
		pub = fmt.Errorf("replica: a version of the head of %s fails its checks, a bug of the replicator: %w", r.store.URL, why)
	}
	st := &StoppedError{Path: r.name, Err: pub}
	if !r.stopped.CompareAndSwap(nil, st) {
		return r.stopped.Load()
	}
	if err := replhook.Stop(r.name, st); err != nil {
		r.report(fmt.Errorf("replica: stopping the writes to %s: %w", r.name, err))
	}
	r.lk.Keep()
	var to *TakenOverError
	taken := errors.As(pub, &to)
	r.setStatus(func(s *State) {
		s.Phase, s.Err = PhaseStopped, st
		if taken {
			f := to.Fork
			s.Fork = &f
		}
	})
	if taken {
		r.emit(Event{Kind: EventTakenOver, Err: pub})
	} else {
		r.emit(Event{Kind: EventStopped, Err: pub})
	}
	r.saveState()
	return st
}
