// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package restore

import (
	"bufio"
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
// old manifest again.
func Restore(ctx context.Context, cfg Config, target Target) (*Result, error) {
	res, _, err := restoreAgain(ctx, cfg, target)
	return res, err
}

// restoreAgain is Restore, and the last version of the head it read, the
// zero Meta when it read none.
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
		res, used, err := restoreMeta(ctx, cfg, m, target)
		if err != nil && !errors.Is(err, ErrBadFile) && !errors.Is(err, ErrIntegrity) {
			if !gone(err) {
				return nil, m, err
			}
			last = err
			continue
		}
		// The database the files made, or a file that is not what the
		// head says, holds only while the head names every file read.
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
		switch {
		case named && err != nil:
			return nil, m, err
		case named:
			return res, m, nil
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
	return nil, m, fmt.Errorf("restore: each of %d attempts read an object the head then no longer named: %w", 1+maxAgain, last)
}

// read is a file of the version a restore planned from that it read: a
// file of the manifest, or the level 0 file of TXID txid of epoch.
type read struct {
	file        *history.File
	epoch, txid uint64
}

// stillNamed says whether now, the head read again, names each file of
// used, which a restore read of m. It gives the key of one it does not.
func stillNamed(cfg Config, m, now history.Meta, used []read) (string, bool) {
	l := cfg.layout(m.Head.Replica)
	same := now.Head.Replica == m.Head.Replica
	for _, r := range used {
		if f := r.file; f != nil {
			if !same || !slices.ContainsFunc(now.Manifest.Files, func(g history.File) bool { return g.Key() == f.Key() && g.SHA256 == f.SHA256 }) {
				return l.Key(f.Key()), false
			}
			continue
		}
		if !same || !slices.ContainsFunc(now.Head.Runs, func(run history.Run) bool {
			return run.Epoch == r.epoch && run.Lo <= r.txid && r.txid <= run.Hi
		}) {
			return l.L0(r.epoch, r.txid), false
		}
	}
	return "", true
}

// Fill restores the end of m, a version the writer confirmed, as Start
// does for an empty database (design 6.4 step 7). It does not read the
// head: an object of m that is gone means another writer took the replica
// over and deleted it, and it fails with headcas.ErrTakenOver.
func Fill(ctx context.Context, cfg Config, m history.Meta) (*Result, error) {
	if err := cfg.check(); err != nil {
		return nil, err
	}
	if cfg.onAttempt != nil {
		cfg.onAttempt(1)
	}
	res, _, err := restoreMeta(ctx, cfg, m, Latest())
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
		return m.PlanTime(target.at, func(epoch, txid uint64) (int64, error) {
			key := l.L0(epoch, txid)
			*used = append(*used, read{epoch: epoch, txid: txid})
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
	key         string
	file        *history.File // a file of the manifest, nil for a level 0 file
	epoch, txid uint64        // of a level 0 file
	// full says a level 0 file must be full: a full mark is before it.
	full bool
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
				out = append(out, &job{key: l.L0(s.Epoch, t), epoch: s.Epoch, txid: t, full: full[t-1]})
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

// restoreMeta restores target from the version m (design 6.10 steps 2 to
// 7). It gives the files of m it read or began to read, also when it
// fails.
func restoreMeta(ctx context.Context, cfg Config, m history.Meta, target Target) (*Result, []read, error) {
	var used []read
	p, err := plan(ctx, cfg, m, target, &used)
	if err != nil {
		return nil, used, err
	}
	js := jobs(cfg.layout(m.Head.Replica), m, p)
	for _, j := range js {
		used = append(used, read{file: j.file, epoch: j.epoch, txid: j.txid})
	}
	res, err := restoreJobs(ctx, cfg, m, target, p, js)
	return res, used, err
}

// restoreJobs restores target from js, the files of the plan p of m.
func restoreJobs(ctx context.Context, cfg Config, m history.Meta, target Target, p history.Plan, js []*job) (_ *Result, err error) {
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
	// The files but the snapshot first: the writer deletes those soonest
	// (step 5).
	for i, j := range js[1:] {
		j.dir, j.name = files, fmt.Sprintf("%d.lsr", i)
	}
	if err := download(ctx, cfg, m.Head.Replica, js[1:]); err != nil {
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
	point := history.Point{TXID: p.Target, State: a.state, Time: a.last.Time}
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
	body, err := cfg.Store.Get(ctx, j.key, 0, -1)
	if err != nil {
		return fmt.Errorf("restore: %s: %w", j.key, err)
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
