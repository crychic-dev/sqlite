// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package restore

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"

	"github.com/liustack/sqlite/replica/internal/headcas"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
	"github.com/liustack/sqlite/replica/internal/s3"
)

const (
	// maxAgain is how many times a restore begins again from the head
	// after an object the head named was gone (design 6.10 step 8). The
	// design says at most 3 times: the first attempt and 3 more.
	maxAgain = 3
	// headLimit is the largest head read, manifestLimit the largest
	// manifest, as headcas reads them.
	headLimit     = 64 << 20
	manifestLimit = 1 << 30
	// downloads is how many files are downloaded at once.
	downloads = 8
)

// gone says err is a 404 of a named object.
func gone(err error) bool { return errors.Is(err, s3.ErrNotFound) }

// bad is ErrBadFile for the object at key.
func bad(key string, format string, args ...any) error {
	return fmt.Errorf("%w: %s: %s", ErrBadFile, key, fmt.Sprintf(format, args...))
}

// damaged is err of reading the object at key: ErrBadFile when the bytes
// break a rule of the format, as they are when the store gave other bytes
// than the writer put, else the error of the reading.
func damaged(key string, err error) error {
	if errors.Is(err, lsr.ErrCorrupt) || errors.Is(err, history.ErrCorrupt) {
		return fmt.Errorf("%w: %s: %w", ErrBadFile, key, err)
	}
	return fmt.Errorf("restore: %s: %w", key, err)
}

func (c *Config) check() error {
	switch {
	case c.Store == nil:
		return errors.New("restore: no store")
	case c.Beside == "":
		return errors.New("restore: no database to restore beside")
	}
	return nil
}

func (c *Config) layout(replica history.ID) history.Layout {
	return history.Layout{Path: c.Path, Replica: replica}
}

// readMeta reads the head and the manifest it names (design 6.10 step 1).
// No head is ErrNoReplica, a manifest gone a 404 of a named object.
func readMeta(ctx context.Context, cfg Config) (history.Meta, error) {
	return readMetaOver(ctx, cfg, nil)
}

// errMoved is under the error of readMeta when the manifest the head
// named was gone, or another, and the head read again is another version:
// the writer moved on and deleted the old manifest, and a late PUT of a
// twin may have made its key again. The caller reads the head again.
var errMoved = errors.New("restore: the head moved on as its manifest was read")

// readMetaOver is readMeta that takes the manifest of prev, a version read
// before, when the head names the same one: then it reads the head alone.
// When the manifest is gone or another than the head names, it reads the
// head again: the error is under errMoved when that is another version.
// An error after the head decoded comes with the head, without a manifest.
func readMetaOver(ctx context.Context, cfg Config, prev *history.Meta) (history.Meta, error) {
	h, err := readHead(ctx, cfg)
	if err != nil {
		return history.Meta{}, err
	}
	m := history.Meta{Head: h}
	r := h.Manifest
	if r == nil {
		return m, nil
	}
	if prev != nil && prev.Head.Replica == h.Replica && prev.Head.Manifest != nil && *prev.Head.Manifest == *r {
		m.Manifest = prev.Manifest
		return m, nil
	}
	key := cfg.layout(h.Replica).Manifest(r.Epoch, r.N)
	b, _, err := cfg.Store.GetObject(ctx, key, manifestLimit)
	if err == nil {
		if m.Manifest, err = history.DecodeManifest(b, r.SHA256); err == nil {
			return m, nil
		}
		err = damaged(key, err)
	} else {
		err = fmt.Errorf("restore: %s: %w", key, err)
	}
	// The head decoded: m keeps it, for its end and its fork points
	// (CheckLocal).
	m = history.Meta{Head: h}
	if !gone(err) && !errors.Is(err, history.ErrOtherManifest) {
		return m, err
	}
	now, herr := readHead(ctx, cfg)
	if herr != nil {
		return m, errors.Join(err, herr)
	}
	if now.Replica != h.Replica || now.Version != h.Version {
		return m, fmt.Errorf("%w (version %d, now %d): %w", errMoved, h.Version, now.Version, err)
	}
	return m, err
}

// readHead reads the head. No head is ErrNoReplica.
func readHead(ctx context.Context, cfg Config) (history.Head, error) {
	key := history.Layout{Path: cfg.Path}.Head()
	raw, _, err := cfg.Store.GetObject(ctx, key, headLimit)
	if gone(err) {
		// Not wrapped: no head is not an object that went meanwhile.
		return history.Head{}, fmt.Errorf("%w: no %s", ErrNoReplica, key)
	} else if err != nil {
		return history.Head{}, fmt.Errorf("restore: %s: %w", key, err)
	}
	h, err := history.DecodeHead(raw)
	if err != nil {
		return history.Head{}, damaged(key, err)
	}
	return h, nil
}

// Restore restores target from the head at cfg.Path (design 6.10): it
// reads the head, plans, and builds and checks the database. When an
// object the head named is gone, it throws its work away and begins again
// from the head, maxAgain times at most. So it does when the head, read
// again once the files are applied, no longer names a file it read: the
// writer may have deleted the key after the grace, and a late PUT of a
// twin (a clone of the writer with its memory) made it again with a file
// of another branch, which no check of the file alone tells from the one
// that was named.
// So it does too when the manifest is gone or another than the head
// names, and the head, read again, moved on: a late PUT may have made an
// old manifest again. The log objects it read are held to the floor of
// the head read once they are downloaded instead (design 5.11 step 5): a
// floor at or past one of them begins it again from that head. A tail
// that does not follow the head is ErrBroken while the head, read again,
// is the same version, and begins it again from the head read when not.
func Restore(ctx context.Context, cfg Config, target Target) (*Result, error) {
	res, _, err := restoreAgain(ctx, cfg, target)
	return res, err
}

// restoreAgain is Restore, and the last version of the head it read, the
// zero Meta when it read none: with its tail taken in (history.WithTail)
// when the restore read the tail and succeeded.
func restoreAgain(ctx context.Context, cfg Config, target Target) (*Result, history.Meta, error) {
	if err := cfg.check(); err != nil {
		return nil, history.Meta{}, err
	}
	var m history.Meta
	// again is the version read after an attempt, which the next one
	// plans from.
	var again *history.Meta
	var last error
	for n := 1; n <= 1+maxAgain; n++ {
		if cfg.onAttempt != nil {
			cfg.onAttempt(n)
		}
		if again != nil {
			m, again = *again, nil
		} else {
			read, err := readMeta(ctx, cfg)
			if err != nil {
				if read.Head.Version != 0 {
					m = read
				}
				if !gone(err) && !errors.Is(err, errMoved) {
					return nil, m, err
				}
				last = err
				continue
			}
			m = read
		}
		res, used, err := restoreMeta(ctx, cfg, m, target, true)
		var ag *againError
		switch {
		case errors.As(err, &ag):
			// The head moved on as the restore read the log (design 5.11
			// steps 2 and 5): from the version read then.
			again, last = &ag.now, err
			continue
		case errors.Is(err, history.ErrTail):
			// The tail does not follow the head: broken only while the
			// head is the one it was read after (design 4.4).
			now, rerr := readMetaOver(ctx, cfg, &m)
			switch {
			case rerr != nil && !gone(rerr) && !errors.Is(rerr, errMoved):
				return nil, m, errors.Join(err, rerr)
			case rerr == nil && now.Head.Replica == m.Head.Replica && now.Head.Version == m.Head.Version:
				return nil, m, fmt.Errorf("%w: %w", headcas.ErrBroken, err)
			case rerr == nil:
				again = &now
			}
			last = err
			continue
		case err != nil && !errors.Is(err, ErrBadFile) && !errors.Is(err, ErrIntegrity) && (gone(err) || errors.Is(err, errMoved)):
			last = err
			continue
		case err != nil && !errors.Is(err, ErrBadFile) && !errors.Is(err, ErrIntegrity) && lowest(used) == 0:
			return nil, m, err
		}
		// The database the files made, or a file that is not what the
		// head says, holds only while the head names every file of the
		// manifest read. The log objects read are proven by the floor: a
		// restore that succeeded proved them by the read of the head after
		// the log. A failure after a read of the log is an error of the
		// replica only while the head read again has its floor below every
		// log key read: a key at or below the floor proves nothing, the
		// writer may have deleted it and a late PUT made it again.
		now, rerr := readMetaOver(ctx, cfg, &m)
		if rerr != nil {
			if res != nil {
				res.Remove()
			}
			if !gone(rerr) && !errors.Is(rerr, errMoved) {
				return nil, m, errors.Join(err, rerr)
			}
			last = rerr
			continue
		}
		key, named := stillNamed(cfg, m, now, used)
		switch low := lowest(used); {
		case err != nil && now.Head.Replica == m.Head.Replica && low > 0 && now.Head.Floor >= low:
			again = &now
			last = fmt.Errorf("restore: the floor of the head moved to %d, at or past the log key %d the restore read: %w", now.Head.Floor, low, err)
			continue
		case named && err != nil:
			return nil, m, err
		case named:
			return res, res.Meta, nil
		}
		if res != nil {
			res.Remove()
		}
		again = &now
		last = fmt.Errorf("restore: the head no longer names %s, which the restore read", key)
		if err != nil {
			last = fmt.Errorf("%w, and %w", last, err)
		}
	}
	return nil, m, fmt.Errorf("restore: gave up after %d attempts, each begun again on an object gone or a head that moved on, the last with: %w", 1+maxAgain, last)
}

// read is a file of the version a restore planned from that it read: a
// file of the manifest, or the log key seq, which holds the data object of
// TXID txid (0 for the first key of the tail, read before the restore
// knows what it holds).
type read struct {
	file      *history.File
	seq, txid uint64
}

// lowest is the first log key of used, 0 when used holds none.
func lowest(used []read) uint64 {
	var low uint64
	for _, r := range used {
		if r.file == nil && (low == 0 || r.seq < low) {
			low = r.seq
		}
	}
	return low
}

// stillNamed says whether now, the head read again, names each file of
// the manifest in used, which a restore read of m. It gives the key of
// one it does not. The log keys of used are not looked at: the floor of
// the head proves them.
func stillNamed(cfg Config, m, now history.Meta, used []read) (string, bool) {
	l := cfg.layout(m.Head.Replica)
	same := now.Head.Replica == m.Head.Replica
	for _, r := range used {
		f := r.file
		if f == nil {
			continue
		}
		if !same || !slices.ContainsFunc(now.Manifest.Files, func(g history.File) bool { return g.Key() == f.Key() && g.SHA256 == f.SHA256 }) {
			return l.Key(f.Key()), false
		}
	}
	return "", true
}

// againError is the error of an attempt whose log reads the head read
// after them does not prove: the floor of now is at or past a log key the
// attempt read, or now is of another replica. The next attempt plans from
// now (design 5.11 step 5).
type againError struct {
	now history.Meta
	why string
}

func (e *againError) Error() string { return "restore: " + e.why }

// keepTail is the most bytes of the objects of a tail a restore keeps from
// its read of the tail, so that it does not download them again.
const keepTail = 64 << 20

// inTail says t may be a state of the tail of m: the latest, one by time,
// or a TXID after the end of m (design 5.11 step 2).
func (t Target) inTail(m history.Meta) bool {
	return t.latest() || !t.at.IsZero() || t.txid > m.Head.End.TXID
}

// Fill restores the end of m, a version the writer confirmed, as Start
// does for an empty database (design 6.4 step 7, 5.11): that end and no
// other state, so it reads no tail after it. It does not read the head:
// an object of m that is gone means another writer took the replica over
// and deleted it, and it fails with headcas.ErrTakenOver.
func Fill(ctx context.Context, cfg Config, m history.Meta) (*Result, error) {
	if err := cfg.check(); err != nil {
		return nil, err
	}
	if cfg.onAttempt != nil {
		cfg.onAttempt(1)
	}
	res, _, err := restoreMeta(ctx, cfg, m, Latest(), false)
	if gone(err) {
		return nil, fmt.Errorf("%w: an object of the version this writer confirmed is gone: %w", headcas.ErrTakenOver, err)
	}
	return res, err
}

// plan plans target from m (design 6.10 steps 2 to 4). It adds to used
// the level 0 files whose headers it reads.
func plan(ctx context.Context, cfg Config, m history.Meta, target Target, used *[]read) (history.Plan, error) {
	switch {
	case target.txid > 0:
		return m.Plan(target.txid)
	case !target.at.IsZero():
		l := cfg.layout(m.Head.Replica)
		return m.PlanTime(target.at, func(_, seq, txid uint64) (int64, error) {
			key := l.Log(seq)
			*used = append(*used, read{seq: seq, txid: txid})
			h, err := readHeader(ctx, cfg, key)
			if err != nil {
				return 0, err
			}
			if history.ID(h.Replica) != m.Head.Replica || h.MinTXID != txid || h.MaxTXID != txid {
				return 0, bad(key, "the header says TXIDs %d to %d of replica %v", h.MinTXID, h.MaxTXID, history.ID(h.Replica))
			}
			return h.Time, nil
		})
	}
	return m.Plan(m.Head.End.TXID)
}

// readHeader reads the header of the file at key, and nothing past it.
func readHeader(ctx context.Context, cfg Config, key string) (lsr.Header, error) {
	body, err := cfg.Store.Get(ctx, key, 0, lsr.HeaderSize)
	if err != nil {
		return lsr.Header{}, fmt.Errorf("restore: %s: %w", key, err)
	}
	defer body.Close()
	h, err := lsr.ReadHeader(body)
	if err != nil {
		return lsr.Header{}, damaged(key, err)
	}
	return h, nil
}

// job is a file of a plan.
type job struct {
	key       string
	file      *history.File // a file of the manifest, nil for a data object
	seq, txid uint64        // of a data object
	// full says a level 0 file must be full: a full mark is before it.
	full bool
	// body is the bytes of a log object the read of the tail kept, nil
	// when it is downloaded.
	body []byte
	// dir and name are where it was downloaded.
	dir  *os.Root
	name string
	// end is the step the file ends, nil when it does not end one.
	end *history.Step
}

// checkHeader checks the header of the file of j against its key and the
// manifest (design 6.10 step 6).
func (j *job) checkHeader(h lsr.Header, replica history.ID) error {
	if r := history.ID(h.Replica); r != replica {
		return bad(j.key, "a file of replica %v", r)
	}
	if f := j.file; f != nil {
		switch {
		case h.MinTXID != f.Min || h.MaxTXID != f.Max:
			return bad(j.key, "the file holds TXIDs %d to %d", h.MinTXID, h.MaxTXID)
		case h.Full != f.Full || h.Pre != f.Pre || h.Pages != f.Post.Pages || h.PageSize != f.Post.PageSize || h.Time != f.Time:
			return bad(j.key, "the header (full %v, from %v, to %d pages of %d, time %d) is not the manifest's (full %v, from %v, to %v, time %d)",
				h.Full, h.Pre, h.Pages, h.PageSize, h.Time, f.Full, f.Pre, f.Post, f.Time)
		}
		return nil
	}
	switch {
	case h.MinTXID != j.txid || h.MaxTXID != j.txid:
		return bad(j.key, "the file holds TXIDs %d to %d", h.MinTXID, h.MaxTXID)
	case h.Full != j.full:
		return bad(j.key, "the file is full %v, and a full mark before it %v", h.Full, j.full)
	}
	return nil
}

// checkSummary checks the file of j, read whole, against the manifest.
func (j *job) checkSummary(s lsr.Summary) error {
	if f := j.file; f != nil && (history.Digest(s.SHA256) != f.SHA256 || s.Size != f.Size || s.Post != f.Post) {
		return bad(j.key, "SHA-256 %x, %d bytes, state after %v: the manifest says %v, %d bytes, %v",
			s.SHA256, s.Size, s.Post, f.SHA256, f.Size, f.Post)
	}
	return nil
}

// jobs is the files of the plan, the snapshot first.
func jobs(l history.Layout, m history.Meta, p history.Plan) []*job {
	full := map[uint64]bool{}
	for _, k := range m.Head.Marks {
		full[k.TXID] = k.Full
	}
	var out []*job
	for i := range p.Steps {
		s := &p.Steps[i]
		switch s.Kind {
		case history.StepFile:
			f := s.File
			out = append(out, &job{key: l.Key(f.Key()), file: &f})
		case history.StepL0:
			for t := s.From; t <= s.To; t++ {
				seq := s.Lo + t - s.From
				out = append(out, &job{key: l.Log(seq), seq: seq, txid: t, full: full[t-1]})
			}
		}
		out[len(out)-1].end = s
	}
	return out
}

// newName is a name beside cfg.Beside no file has.
func newName(cfg Config) string {
	var id [8]byte
	rand.Read(id[:])
	return cfg.Beside + "." + hex.EncodeToString(id[:])
}

// restoreMeta restores target from the version m (design 5.11 steps 2 to
// 7). A reader (Restore, Verify, CheckLocal) reads the tail of m when the
// target may be in it, plans from m and its tail, and proves the log keys
// it read, the 404 that ended the tail too, by a read of the head after
// them: the floor of that head must be below them all, else the attempt
// ends with an *againError. The fill (reader false) restores the end of m
// and proves nothing (design 5.0). A tail that does not follow m is an
// error under history.ErrTail. It gives the files of m and the log keys it
// read or began to read, also when it fails.
func restoreMeta(ctx context.Context, cfg Config, m history.Meta, target Target, reader bool) (*Result, []read, error) {
	var used []read
	l := cfg.layout(m.Head.Replica)
	view := m
	bodies := map[uint64][]byte{}
	if reader && target.inTail(m) {
		used = append(used, read{seq: m.Head.End.Seq + 1})
		var kept int
		objs, err := headcas.ReadLogs(ctx, cfg.Store, l, m.Head.End.Seq+1, func(seq uint64, b []byte) {
			if kept+len(b) <= keepTail {
				bodies[seq], kept = b, kept+len(b)
			}
		})
		if err != nil {
			return nil, used, fmt.Errorf("restore: reading the tail of the head: %w", err)
		}
		t, err := m.Head.CheckTail(objs, headcas.TailBudget)
		if err != nil {
			return nil, used, err
		}
		if view, err = m.WithTail(t); err != nil {
			return nil, used, err
		}
	}
	p, err := plan(ctx, cfg, view, target, &used)
	if err != nil {
		return nil, used, err
	}
	js := jobs(l, view, p)
	for _, j := range js {
		used = append(used, read{file: j.file, seq: j.seq, txid: j.txid})
	}
	low := lowest(used)
	var prove func(context.Context) error
	if reader && low > 0 {
		prove = func(ctx context.Context) error {
			now, err := readMetaOver(ctx, cfg, &m)
			switch {
			case err != nil:
				return err
			case now.Head.Replica != m.Head.Replica:
				return &againError{now: now, why: fmt.Sprintf("the head is of replica %v, read after the log of replica %v", now.Head.Replica, m.Head.Replica)}
			case now.Head.Floor >= low:
				return &againError{now: now, why: fmt.Sprintf("the floor of the head moved to %d, at or past the log key %d the restore read", now.Head.Floor, low)}
			}
			return nil
		}
	}
	res, err := restoreJobs(ctx, cfg, view, target, p, js, bodies, prove)
	return res, used, err
}

// restoreJobs restores target from js, the files of the plan p of m. It
// downloads the log objects first, then calls prove, when not nil, then
// downloads the files of the manifest (design 5.11 steps 5 and 6). A log
// object whose bytes the read of the tail kept (bodies, by sequence
// number) is not downloaded again.
func restoreJobs(ctx context.Context, cfg Config, m history.Meta, target Target, p history.Plan, js []*job, bodies map[uint64][]byte, prove func(context.Context) error) (_ *Result, err error) {
	base := newName(cfg)
	dir := base + ".files"
	if err := os.Mkdir(dir, 0o755); err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	// The files downloaded are named in the folder opened once, as the
	// system resolves its path: not by filepath.Join, which drops "x/.." by
	// the letters of the path, another folder than the system's when x is
	// a symbolic link.
	files, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer files.Close()
	name := base + ".restoring"
	f, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			f.Close()
			os.Remove(name)
		}
	}()
	// The files but the snapshot first: the writer deletes those soonest.
	// The log objects before the files: the floor proves them (step 5).
	var logs, rest []*job
	for i, j := range js[1:] {
		j.dir, j.name = files, fmt.Sprintf("%d.lsr", i)
		if j.file == nil {
			j.body = bodies[j.seq]
			logs = append(logs, j)
		} else {
			rest = append(rest, j)
		}
	}
	derr := download(ctx, cfg, m.Head.Replica, logs)
	if prove != nil {
		// Also when a log object failed: a key read again by a late PUT
		// after the floor passed it is not an error of the replica.
		var ag *againError
		if perr := prove(ctx); errors.As(perr, &ag) || derr == nil && perr != nil {
			return nil, perr
		}
	}
	if derr != nil {
		return nil, derr
	}
	if err := download(ctx, cfg, m.Head.Replica, rest); err != nil {
		return nil, err
	}
	a := &applier{f: f}
	step := 0
	for i, j := range js {
		if err := a.applyJob(ctx, cfg, m.Head.Replica, j, i == 0); err != nil {
			return nil, err
		}
		if j.end != nil {
			s := j.end
			if s.PostKnown && a.state != s.Post {
				return nil, bad(j.key, "TXID %d in state %v, the head says %v", s.To, a.state, s.Post)
			}
			if step++; step < len(p.Steps) && a.state != p.Steps[step].Pre {
				return nil, bad(j.key, "TXID %d in state %v, the plan goes on from %v", s.To, a.state, p.Steps[step].Pre)
			}
		}
	}
	point := Point{TXID: p.Target, State: a.state, Time: a.last.Time}
	if a.last.MaxTXID != p.Target {
		return nil, fmt.Errorf("restore: the plan ends at TXID %d, not %d", a.last.MaxTXID, p.Target)
	}
	if target.latest() && (point.TXID != m.Head.End.TXID || point.State != m.Head.End.State) {
		// Step 7.
		return nil, fmt.Errorf("%w: the files end at TXID %d in %v, the head at %d in %v",
			ErrBadFile, point.TXID, point.State, m.Head.End.TXID, m.Head.End.State)
	}
	if err := f.Sync(); err != nil {
		return nil, err
	}
	if !cfg.noCheck {
		if err := integrityCheck(f, cfg.Schema); err != nil {
			return nil, err
		}
	}
	if err := f.Close(); err != nil {
		return nil, err
	}
	read := map[string]bool{}
	for _, j := range js {
		read[j.key] = true
	}
	return &Result{Name: name, Point: point, Meta: m, read: read}, nil
}

// download downloads the files of js, checking each as it comes, a few at
// once. It gives the first error.
func download(ctx context.Context, cfg Config, replica history.ID, js []*job) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ch := make(chan *job)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var first error
	for range min(downloads, len(js)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range ch {
				if err := fetch(ctx, cfg, replica, j); err != nil {
					mu.Lock()
					if first == nil {
						first = err
						cancel()
					}
					mu.Unlock()
				}
			}
		}()
	}
send:
	for _, j := range js {
		select {
		case ch <- j:
		case <-ctx.Done():
			break send
		}
	}
	close(ch)
	wg.Wait()
	if first != nil {
		return first
	}
	return ctx.Err()
}

// fetch downloads the file of j into j.name in j.dir and checks it whole.
func fetch(ctx context.Context, cfg Config, replica history.ID, j *job) error {
	var body io.ReadCloser = io.NopCloser(bytes.NewReader(j.body))
	if j.body == nil {
		var err error
		if body, err = cfg.Store.Get(ctx, j.key, 0, -1); err != nil {
			return fmt.Errorf("restore: %s: %w", j.key, err)
		}
	}
	defer body.Close()
	out, err := j.dir.OpenFile(j.name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	defer out.Close()
	w := bufio.NewWriterSize(out, 1<<20)
	h, s, err := lsr.Verify(io.TeeReader(body, w))
	if err != nil {
		return damaged(j.key, err)
	}
	if err := j.checkHeader(h, replica); err != nil {
		return err
	}
	if err := j.checkSummary(s); err != nil {
		return err
	}
	if err := w.Flush(); err != nil {
		return err
	}
	return out.Close()
}
