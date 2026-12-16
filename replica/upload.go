// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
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

// The most files and bytes of level 0 one version of the head appends. A
// single file larger goes alone.
const (
	roundFiles = 256
	roundBytes = 64 << 20
)

// notConfirmedTries is how many rounds in a row whose write of the head
// was not confirmed a Sync goes through before it gives the error: the
// head is written again over the same version, after Hmin when the store
// limited the rate (429).
const notConfirmedTries = 4

// errClosed is the error of an upload after Close.
var errClosed = errors.New("replica: closed")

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

// upload has every file staged up to now in a version of the head
// confirmed, or fails. It records its error in the status. ctx bounds the
// wait for another round too.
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
	return r.uploadAll(ctx, false)
}

// uploadTo has the staged files up to TXID t in a version of the head
// confirmed (R6). A round whose write of the head was not confirmed is
// tried again, notConfirmedTries times in a row at most.
func (r *replicator) uploadTo(ctx context.Context, t uint64) error {
	for tries := 1; ; tries++ {
		// Staging again after a damaged file (errRestaged) numbers on from
		// where the replica goes on, with a full copy that holds all that
		// was staged before: once it is confirmed, so is what t named.
		t = min(t, r.c.Durable())
		if r.confirmedEnd() >= t {
			return nil
		}
		err := r.upload(ctx)
		switch {
		case err == nil:
		case errors.Is(err, headcas.ErrNotConfirmed) && tries < notConfirmedTries:
		default:
			return err
		}
	}
}

// confirmedEnd is the end of the last version of the head confirmed.
func (r *replicator) confirmedEnd() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.status.Latest.TXID
}

// uploadAll runs rounds of the commit path until a version of the head
// confirmed holds every file staged as it began, holding busy. Every round
// goes through it, so that Status.Err and the state file always tell how
// the last one went. With maint, a version follows that names the files of
// the work on the replica and takes off the lists what is due, when the
// rounds did not.
func (r *replicator) uploadAll(ctx context.Context, maint bool) (err error) {
	if st := r.stopped.Load(); st != nil {
		return st
	}
	durable := r.c.Durable()
	restaged := false
	for err == nil && r.com.Base().Head.End.TXID < durable {
		err = r.round(ctx, durable)
		if errors.Is(err, errRestaged) && !restaged {
			// A full copy took the place of a damaged file: it goes up
			// now, once. A disk that damages that one too gets the error.
			restaged, err, durable = true, nil, r.c.Durable()
		}
	}
	if err == nil && maint && r.maintDue() {
		_, err = r.commitFiles(ctx, nil)
	}
	defer r.saveState()
	if st := r.stopped.Load(); st != nil {
		return st
	}
	r.setStatus(func(s *State) { s.Err = err })
	if err == nil && r.succeeded() {
		r.emit(Event{Kind: EventUploadsResumed})
	}
	return err
}

// round is one round of the commit path (design 6.5): it uploads the
// staged files after the end of the confirmed version, up to TXID to,
// roundFiles or roundBytes at most, and writes a version of the head that
// appends them.
func (r *replicator) round(ctx context.Context, to uint64) error {
	end := r.com.Base().Head.End
	var files []capture.StagedFile
	var size int64
	for t := end.TXID + 1; t <= to && len(files) < roundFiles; t++ {
		// A file uploaded in a round before goes as it was uploaded.
		u, ok := r.uploaded[t]
		f := u.StagedFile
		if !ok {
			var err error
			f, err = capture.ReadStaged(r.name, t)
			switch {
			case errors.Is(err, lsr.ErrCorrupt) && len(files) > 0:
				// The files before it go up first: the next round finds it.
				return r.commitRound(ctx, files)
			case errors.Is(err, lsr.ErrCorrupt):
				// Cut short, or a header that does not check.
				return r.restage(ctx, end, fmt.Errorf("%w: %w", errDamaged, err))
			case err != nil:
				return err
			}
		}
		if len(files) > 0 && size+f.Size > roundBytes {
			break
		}
		files = append(files, f)
		size += f.Size
	}
	return r.commitRound(ctx, files)
}

// commitRound is commitFiles, for a round.
func (r *replicator) commitRound(ctx context.Context, files []capture.StagedFile) error {
	_, err := r.commitFiles(ctx, files)
	return err
}

// restage has the capturer stage a full copy of the database after at, in
// place of the staged file after it, which is damaged (why, under
// errDamaged), the files from it on moved aside, and gives errRestaged:
// uploads go on from at.
func (r *replicator) restage(ctx context.Context, at history.Point, why error) error {
	if r.c == nil {
		return why
	}
	if err := r.c.Damaged(ctx, capture.Point{TXID: at.TXID, State: at.State, Time: at.Time}, why); err != nil {
		return errors.Join(why, err)
	}
	return fmt.Errorf("%w: %w", errRestaged, why)
}

// commitFiles uploads files, the staged files right after the end of the
// confirmed version of the head, as data objects at the log keys after
// its end (those not uploaded before), and writes a version that appends them. n is how
// many the version confirmed holds: all, or fewer when a write of the head
// sent before for fewer landed late. The version also names what the work
// on the replica made, and takes off the lists what is due (maintain.go):
// with no files, it is written only for that.
func (r *replicator) commitFiles(ctx context.Context, files []capture.StagedFile) (n int, err error) {
	if st := r.stopped.Load(); st != nil {
		return 0, st
	}
	base := r.com.Base()
	layout := r.com.Layout()
	next := cloneHead(base)
	h := &next.Head
	appended := make([]history.Appended, 0, len(files))
	for _, f := range files {
		t := h.End.TXID + 1
		// A file uploaded in a round before is named as it was checked and
		// uploaded: the staged file may read otherwise by now.
		u, uploaded := r.uploaded[t]
		up := u.StagedFile
		if !uploaded {
			up = f
		}
		if up.Header.MinTXID != t || up.Header.MaxTXID != t {
			return 0, fmt.Errorf("replica: the staged file %s holds TXIDs %d to %d, and the replica goes on at TXID %d", f.Name, up.Header.MinTXID, up.Header.MaxTXID, t)
		}
		if up.Header.Pre != h.End.State {
			return 0, fmt.Errorf("replica: the staged file %s goes on from the state %v, and the replica is at %v", f.Name, up.Header.Pre, h.End.State)
		}
		// The data object of t goes at the log key after the end: the
		// sequence numbers of the version confirmed go on one a TXID.
		seq := h.End.Seq + 1
		if uploaded && u.seq != seq {
			return 0, r.halt(fmt.Errorf("%w: TXID %d went up at sequence number %d, and the replica goes on at %d", headcas.ErrCheck, t, u.seq, seq))
		}
		if !uploaded {
			sum, err := r.putFile(ctx, layout.Log(seq), f)
			if err != nil {
				switch {
				case errors.Is(err, headcas.ErrTakenOver):
					return 0, r.halt(err)
				case errors.Is(err, errDamaged):
					// The files before it in this round are uploaded, and
					// it goes on from the last: staging goes on from there.
					return 0, r.restage(ctx, h.End, err)
				}
				return 0, err
			}
			r.uploaded[t] = uploadedL0{up, seq, sum}
		}
		if up.Header.Full {
			marks, err := history.AddMark(h.Marks, history.Mark{TXID: h.End.TXID, State: h.End.State, Full: true})
			if err != nil {
				return 0, r.halt(fmt.Errorf("%w: %w", headcas.ErrCheck, err))
			}
			h.Marks = marks
		}
		h.Append(up.Post, up.Header.Time)
		appended = append(appended, history.Appended{Header: up.Header, Post: up.Post})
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
		return 0, err
	}
	if len(appended) == 0 && !withMaint {
		return 0, nil
	}
	conf, err := r.com.Write(ctx, headcas.Change{Next: next, Appended: appended, Confirmed: r.confirmedState})
	if withMaint && errors.Is(err, headcas.ErrCheck) {
		r.maintFailed(err)
		if len(appended) == 0 {
			return 0, nil
		}
		conf, err = r.com.Write(ctx, headcas.Change{Next: plain, Appended: appended, Confirmed: r.confirmedState})
	}
	switch {
	case err == nil:
	case errors.Is(err, headcas.ErrNotConfirmed):
		return 0, err
	case errors.Is(err, headcas.ErrTakenOver), errors.Is(err, headcas.ErrHeadMissing),
		errors.Is(err, headcas.ErrNoConditionalWrites), errors.Is(err, headcas.ErrCheck):
		return 0, r.halt(err)
	default:
		// The state file could not be written: nothing was sent.
		return 0, err
	}
	r.maintConfirmed(conf)
	confEnd := conf.Meta.Head.End.TXID
	r.noteConfirmed(base.Head.End.TXID, conf.Meta)
	r.setLatest(conf.Meta)
	if confEnd > base.Head.End.TXID && r.maint.wakeOnEnd {
		r.maint.wakeOnEnd = false
		r.wakeMaint()
	}
	if r.c != nil {
		if err := r.c.DoneKeeping(confEnd, r.keepFrom(conf.Meta)); err != nil {
			return int(confEnd - base.Head.End.TXID), err
		}
	}
	return int(confEnd - base.Head.End.TXID), nil
}

// noteConfirmed moves the level 0 files after TXID from that the confirmed
// version m names from the table of uploads to the table of states
// confirmed: no round uploads or names them again. It then takes off the
// second the TXIDs no later version can name a new state at: a new merged
// file ends after the start of the merges into L1 (history.Meta.Merges),
// and a new snapshot at a TXID staged after the merges that came before
// it, which is not before that start. With the work on the
// replica stopped, no version names a new state but at the files it
// appends, which the checks hold to how they were staged. Under busy.
func (r *replicator) noteConfirmed(from uint64, m history.Meta) {
	end := m.Head.End.TXID
	for t := from + 1; t <= end; t++ {
		if len(r.confirmed) == 0 {
			r.confirmedLow = t
		}
		u := r.uploaded[t]
		r.confirmed[t] = confirmedL0{u.Post, u.sum}
		delete(r.uploaded, t)
	}
	floor := m.MergeStart(history.L1)
	if r.maint.off != nil {
		floor = end + 1
	}
	for ; r.confirmedLow < floor && len(r.confirmed) > 0; r.confirmedLow++ {
		delete(r.confirmed, r.confirmedLow)
	}
}

// An uploadedL0 is a level 0 file this epoch uploaded, as it was checked
// and uploaded, the sequence number of its log key, and the SHA-256 of
// what went up.
type uploadedL0 struct {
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
	c, ok := r.confirmed[txid]
	return c.post, ok
}

// cloneHead is a copy of m whose head can change. It shares the files of
// its manifest with m: no one changes those in place, a change goes to a
// copy (cloneMeta).
func cloneHead(m history.Meta) history.Meta {
	m.Head.Runs = slices.Clone(m.Head.Runs)
	m.Head.Marks = slices.Clone(m.Head.Marks)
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
	if p := m.Head.Manifest; p != nil {
		c := *p
		m.Head.Manifest = &c
	}
	m.Manifest.Files = slices.Clone(m.Manifest.Files)
	return m
}

// errDamaged is the error of a staged file whose bytes are not what was
// staged (putFile): it is not uploaded.
var errDamaged = errors.New("replica: a staged file is damaged")

// errRestaged is the error of a round that found a staged file damaged and
// had the capturer stage again from where it goes on (capture.Damaged):
// the files staged after it are gone, and a full copy is in its place.
var errRestaged = errors.New("replica: staged again after a damaged file")

// putFile puts the staged file f at key once (put), and gives its SHA-256.
// The pass that sums it for the upload also checks it against what was
// staged: the SHA-256 its trailer holds of the bytes before it, and its
// size, header and the state after it as they were listed (f). A file
// that fails is never uploaded: errDamaged. The upload reads the file
// again only to send it, and the store refuses bytes that changed since:
// the SHA-256 of this pass is the payload hash of each request (fileSums).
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
	size := st.Size()
	damaged := func(format string, args ...any) error {
		return fmt.Errorf("%w: %s: %s", errDamaged, f.Name, fmt.Sprintf(format, args...))
	}
	if size != f.Size || size < lsr.HeaderSize+lsr.TrailerSize {
		return history.Digest{}, damaged("%d bytes, %d staged", size, f.Size)
	}
	sums, err := sumFile(file, size)
	if err != nil {
		return history.Digest{}, err
	}
	if sums.inner != sums.tail {
		return history.Digest{}, damaged("its trailer says SHA-256 %x, its bytes have %x", sums.tail, sums.inner)
	}
	hdr, post, err := lsr.ReadEnds(file, size)
	if err != nil {
		return history.Digest{}, damaged("%v", err)
	}
	if hdr != f.Header || post != f.Post {
		return history.Digest{}, damaged("its header and end are not those staged")
	}
	return sums.whole, r.put(ctx, key, sums, size, sums.whole)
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
	f, ferr := headcas.ForkOf(h, r.com.Epoch(), r.confirmedEnd(), nil)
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
