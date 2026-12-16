// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/headcas"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
)

// The work on the replica besides the commits (design 6.8, 6.9): merges,
// snapshots, retention and deletes. Its data goes up apart from the
// commits, in a goroutine of its own, and it changes the lists of the
// replica only through the next version of the head the commit path
// writes, which history.CheckNext checks. On a database with no writes, a
// version that does only that is written once the work is due, and then
// nothing more until the next is.

// schedule is when the work on the replica runs. Tests change it.
type schedule struct {
	// now is the wall clock the work judges by, and the clock of the grace
	// before a delete.
	now func() time.Time
	// l1 and l2: level 0 files merge into an L1 file every l1, at
	// multiples of it, and L1 files into an L2 file every l2.
	l1, l2 time.Duration
	// l0Keep and l1Keep are how long level 0 files stay after a merged
	// file holds them, and L1 files after an L2 holds them.
	l0Keep, l1Keep time.Duration
	// snapshots: a snapshot every snapshots, at multiples of it, when the
	// database changed since the last one.
	snapshots time.Duration
	retention time.Duration
	// grace is how long a key stays after a version took it off the
	// lists, and after Start before the first sweep. sweep is how often
	// the sweep runs after that.
	grace time.Duration
	sweep time.Duration
}

func defaultSchedule(retention time.Duration) schedule {
	return schedule{
		now: time.Now,
		l1:  time.Minute, l2: time.Hour,
		l0Keep: 30 * time.Minute, l1Keep: 24 * time.Hour,
		snapshots: min(retention, 24*time.Hour),
		retention: retention,
		grace:     10 * time.Minute,
		sweep:     time.Hour,
	}
}

// rules are the times of history.Rules at now.
func (s schedule) rules(now time.Time) history.Rules {
	return history.Rules{Now: now, L0Keep: s.l0Keep, L1Keep: s.l1Keep, Retention: s.retention}
}

// maxMergeInputs is the most files one call of lsr.Merge reads, so that a
// merge opens a bounded number of files: a longer merge merges the first
// ones, then that file with the next ones.
const maxMergeInputs = 256

// maintenance is what the work on the replica keeps, under busy.
type maintenance struct {
	// queue is the files uploaded and not named yet, which the next
	// version names when it can, and numbering the numbering of the TXIDs
	// (capture.Capturer.Numbering) each snapshot among them was read in.
	queue     []history.File
	numbering map[history.Key]int
	// times is when each TXID this run counted was staged, for the
	// snapshots to compare with, from pinned on while a snapshot is read
	// and until it is queued (pinned 0 for none).
	times  map[uint64]int64
	pinned uint64
	// built is the manifest of the last version with maintenance not
	// confirmed, for the next try of the same lists.
	built *builtManifest
	// off is why maintenance stopped until the next Start: a version with
	// it failed its checks, a bug.
	off error
	// deletes is the keys to delete and when (design 6.9 (i)).
	deletes []deletion
	// sweepAt is when the sweep of the orphans runs next (6.9 (ii)).
	sweepAt time.Time
	// wakeOnEnd says the work on the replica waits for the end to move:
	// the next commit wakes it (wakeMaint).
	wakeOnEnd bool
}

type deletion struct {
	key string
	due time.Time
}

type builtManifest struct {
	files []history.File
	ref   history.ManifestRef
	man   history.Manifest
}

// maintLoop runs the work on the replica as it comes due, until ctx is
// done. A failure is tried again later, longer after each up to a minute.
func (r *replicator) maintLoop(ctx context.Context) {
	defer close(r.maintDone)
	if r.opt.manual {
		return
	}
	wait := time.Second
	for {
		next, err := r.maintain(ctx)
		if ctx.Err() != nil || r.stopped.Load() != nil {
			return
		}
		wake := r.wake
		var d time.Duration
		switch {
		case err != nil:
			r.report(err)
			// A failure waits its time, whatever the commits do.
			wake = nil
			d = wait
			wait = min(2*wait, time.Minute)
		case next.IsZero():
			wait = time.Second
			d = -1
		default:
			wait = time.Second
			// Work due that could not be done (it waits for a version)
			// is looked at again soon, not at once.
			d = max(next.Sub(r.sched.now()), min(time.Second, r.sched.l1))
		}
		var timer <-chan time.Time
		t := time.NewTimer(max(d, 0))
		if d >= 0 {
			timer = t.C
		}
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-wake:
		case <-timer:
		}
		t.Stop()
	}
}

// wakeMaint tells the work on the replica that the end moved.
func (r *replicator) wakeMaint() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// held runs f holding busy, unless Close uploaded already or replication
// stopped.
func (r *replicator) held(ctx context.Context, f func() error) error {
	select {
	case r.busy <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-r.busy }()
	if st := r.stopped.Load(); st != nil {
		return st
	}
	if r.closed {
		return errClosed
	}
	return f()
}

// maintView is what a pass of the work on the replica reads under busy.
type maintView struct {
	base    history.Meta
	queued  int
	tail    int // objects counted that the head does not name
	off     bool
	deletes []deletion // due
	sweep   bool
	pending map[string]bool // the keys of deletes, all of them
	next    time.Time       // of the deletes and the sweep
}

// view reads what a pass of the work on the replica reads. With arm, it
// also says whether the next commit wakes the work: when no merge into L1
// is possible, or no snapshot due, until the end moves. Other work comes
// due with time alone, or with the files the work made itself.
func (r *replicator) view(ctx context.Context, now time.Time, arm bool) (v maintView, err error) {
	err = r.held(ctx, func() error {
		m := &r.maint
		if arm {
			base := r.com.Base()
			snaps := base.Snapshots()
			// With objects in the tail, the pass is due with the merge into
			// L1 that takes them in (nextDue).
			m.wakeOnEnd = len(r.tail) == 0 && base.MergeStart(history.L1) >= base.Head.End.TXID ||
				len(snaps) > 0 && r.c.Durable() <= snaps[len(snaps)-1].Max
		}
		v = maintView{base: cloneMeta(r.com.Base()), queued: len(m.queue), tail: len(r.tail), off: m.off != nil, pending: map[string]bool{}}
		for _, d := range m.deletes {
			v.pending[d.key] = true
			if !now.Before(d.due) {
				v.deletes = append(v.deletes, d)
			} else {
				v.next = earliest(v.next, d.due)
			}
		}
		v.sweep = !now.Before(m.sweepAt)
		if !v.sweep {
			v.next = earliest(v.next, m.sweepAt)
		}
		return nil
	})
	return v, err
}

// earliest is the earlier of a and b, zero standing for never.
func earliest(a, b time.Time) time.Time {
	if a.IsZero() || !b.IsZero() && b.Before(a) {
		return b
	}
	return a
}

// maintain does the work on the replica that is due, one pass: the
// deletes, the sweep, the merges and a snapshot, then a version that names
// what it made and takes off the lists what is due. It returns when work
// is due next, zero when none is until the end moves.
func (r *replicator) maintain(ctx context.Context) (time.Time, error) {
	if r.opt.passHook != nil {
		r.opt.passHook()
	}
	now := r.sched.now()
	v, err := r.view(ctx, now, false)
	if err != nil {
		return time.Time{}, err
	}
	var errs []error
	if len(v.deletes) > 0 {
		errs = append(errs, r.deleteDue(ctx, v.deletes))
	}
	if v.sweep {
		errs = append(errs, r.sweepOrphans(ctx, now))
	}
	if v.queued == 0 && !v.off {
		files, numbering, err := r.make(ctx, v.base, now)
		errs = append(errs, r.queueMade(ctx, files, numbering), err)
	}
	if err := errors.Join(errs...); errors.Is(err, headcas.ErrTakenOver) {
		return time.Time{}, r.held(ctx, func() error { return r.halt(err) })
	}
	// The version that names what was made, and takes off the lists what
	// is due: with the files staged meanwhile, or alone. A delete that
	// failed does not hold it back. With no work of its own, the staged
	// files are left to the uploads, which back off on their own while
	// the store is down.
	errs = append(errs, r.held(ctx, func() error {
		if !r.maintDue() && !r.snapshotWaits() && !r.tailDue() {
			return nil
		}
		return r.uploadAll(ctx, headIfMaint)
	}))
	if err := errors.Join(errs...); err != nil {
		return time.Time{}, err
	}
	return r.nextDue(ctx, r.sched.now())
}

// queueMade puts the files make uploaded in the queue, the numbering of
// the snapshot with it, and lets go of the times the snapshot held while
// it was read (pinned), in one hold: a version written in between would
// forget the time of its TXID, and the snapshot could never be named.
func (r *replicator) queueMade(ctx context.Context, files []history.File, numbering int) error {
	return r.held(context.WithoutCancel(ctx), func() error {
		r.maint.pinned = 0
		r.maint.queue = append(r.maint.queue, files...)
		for _, f := range files {
			if f.Level == history.Snapshot {
				r.maint.numbering[f.Key()] = numbering
			}
		}
		return nil
	})
}

// make runs the merges and the snapshot due at now on base, and gives the
// files it uploaded. They are not named yet. A merge that fails stops the
// merges after it. The snapshot due is still taken when a file went up
// before the failure, so that a merge the store keeps refusing does not
// hold back the snapshots. With nothing up, the store may be down, and
// the snapshot, a read of the whole database, waits for the next pass.
func (r *replicator) make(ctx context.Context, base history.Meta, now time.Time) (_ []history.File, numbering int, _ error) {
	var out []history.File
	if err := r.cleanMerged(base); err != nil {
		return nil, 0, err
	}
	mergeErr := r.mergesDue(ctx, base, now, &out)
	if mergeErr != nil && len(out) == 0 {
		return out, 0, mergeErr
	}
	if due, ok := r.snapshotDue(base); ok && !now.Before(due) {
		f, n, err := r.snapshot(ctx, base)
		if err != nil {
			return out, 0, errors.Join(mergeErr, err)
		}
		if f.Max > 0 {
			out, numbering = append(out, f), n
		}
	}
	return out, numbering, mergeErr
}

// mergesDue runs the merges due at now on base, adding each file it
// uploads to out, until one fails.
func (r *replicator) mergesDue(ctx context.Context, base history.Meta, now time.Time, out *[]history.File) error {
	for _, level := range []int{history.L1, history.L2} {
		if now.Before(r.mergeDue(base, level)) {
			continue
		}
		merges, err := base.Merges(level, nil)
		if err != nil {
			return err
		}
		for _, m := range merges {
			f, err := r.merge(ctx, base, m)
			if err != nil {
				return err
			}
			*out = append(*out, f)
		}
	}
	return nil
}

// nextDue is when work is due next, from what the replica holds now.
func (r *replicator) nextDue(ctx context.Context, now time.Time) (time.Time, error) {
	v, err := r.view(ctx, now, true)
	if err != nil {
		return time.Time{}, err
	}
	next := v.next
	if v.off {
		return next, nil
	}
	if v.queued > 0 {
		// Files wait for a version: they are named with the next commit,
		// or by the next pass.
		next = earliest(next, now)
	}
	if v.tail > 0 {
		// The head takes in the tail with the next merge into L1.
		next = earliest(next, r.mergeDue(v.base, history.L1))
	}
	for _, level := range []int{history.L1, history.L2} {
		if ms, err := v.base.Merges(level, nil); err == nil && len(ms) > 0 {
			next = earliest(next, r.mergeDue(v.base, level))
		}
	}
	if due, ok := r.snapshotDue(v.base); ok {
		next = earliest(next, due)
	}
	return next, nil
}

// mergeDue is when the next merge into level is due: at the multiple of
// its interval after the newest file of the level was made, or with none
// the newest snapshot, as when the replica was made.
func (r *replicator) mergeDue(base history.Meta, level int) time.Time {
	every := r.sched.l1
	if level == history.L2 {
		every = r.sched.l2
	}
	var made int64
	for _, f := range base.Files() {
		if f.Level == level {
			made = max(made, f.Made)
		}
	}
	if made == 0 {
		snaps := base.Snapshots()
		made = snaps[len(snaps)-1].Made
	}
	return time.UnixMilli(made).Truncate(every).Add(every)
}

// snapshotDue is when the next snapshot is due, false while the database
// did not change since the newest: at the multiple of the interval after
// the newest was made.
func (r *replicator) snapshotDue(base history.Meta) (time.Time, bool) {
	snaps := base.Snapshots()
	if len(snaps) == 0 {
		return time.Time{}, false
	}
	newest := snaps[len(snaps)-1]
	if r.c.Durable() <= newest.Max {
		return time.Time{}, false
	}
	every := r.sched.snapshots
	return time.UnixMilli(newest.Made).Truncate(every).Add(every), true
}

// mergeDir is the folder a merge downloads its files to and writes in,
// one merge at a time. They are copies of the database: only the user
// reads them.
func mergeDir(name string) string { return filepath.Join(name+"-replica", "merge") }

// mergedDir is the folder of the L1 files this process merged and
// uploaded, named by their SHA-256, until an L2 holds them: the merges
// into L2 read them there.
func mergedDir(name string) string { return filepath.Join(name+"-replica", "merged") }

// merge makes and uploads the file m, from the files base names. Each is
// read from this disk when this process has it there and it has the
// SHA-256 of what went up, else downloaded: a level 0 file this epoch
// uploaded is read from its staged file, with the SHA-256 of its upload,
// and an L1 file from mergedDir, with the SHA-256 of the manifest. A file
// read here or downloaded must have its SHA-256 when it is known.
// lsr.Merge checks them page by page as it merges, and the merged file
// must begin and end where m says. It is not named yet. An L1 file it
// makes stays in mergedDir until an L2 holds it.
func (r *replicator) merge(ctx context.Context, base history.Meta, m history.Merge) (history.File, error) {
	layout, epoch := r.com.Layout(), r.com.Epoch()
	var ins []input
	if m.Level == history.L1 {
		sums, err := r.readStaged(ctx, m, epoch)
		if err != nil {
			return history.File{}, err
		}
		for t := m.Min; t <= m.Max; t++ {
			in := input{key: layout.Log(m.Lo + t - m.Min)}
			if sum, ok := sums[t]; ok {
				staged := filepath.Join(capture.StageDir(r.name), capture.FileName(t, t))
				in.sum, in.local = &sum, []string{capture.KeptName(staged), staged}
			}
			ins = append(ins, in)
		}
	} else {
		for _, f := range m.Files {
			sum := f.SHA256
			ins = append(ins, input{key: layout.Key(f.Key()), sum: &sum, local: []string{mergedName(r.name, sum)}})
		}
	}
	dir := mergeDir(r.name)
	if err := os.RemoveAll(dir); err != nil {
		return history.File{}, err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return history.File{}, err
	}
	defer os.RemoveAll(dir)
	var marks []uint64
	for _, k := range base.Head.Marks {
		marks = append(marks, k.TXID)
	}
	var (
		acc  []lsr.Input // the merged file so far
		name string
		h    lsr.Header
		sum  lsr.Summary
	)
	for i, part := 0, 0; i < len(ins); part++ {
		batch := acc
		for ; i < len(ins) && len(batch) < maxMergeInputs; i++ {
			in, digest, err := r.fetch(ctx, ins[i], filepath.Join(dir, fmt.Sprintf("in-%d.lsr", i)))
			if err != nil {
				return history.File{}, err
			}
			batch = append(batch, lsr.Input{Open: opener(in), SHA256: digest})
		}
		out := filepath.Join(dir, fmt.Sprintf("out-%d.lsr", part))
		var err error
		if h, sum, err = mergeInto(out, batch, marks); err != nil {
			return history.File{}, fmt.Errorf("replica: merging TXIDs %d to %d into level %d: %w", m.Min, m.Max, m.Level, err)
		}
		for j := range i {
			os.Remove(filepath.Join(dir, fmt.Sprintf("in-%d.lsr", j)))
		}
		if name != "" {
			os.Remove(name)
		}
		name = out
		acc = []lsr.Input{{Open: opener(out), SHA256: sum.SHA256}}
	}
	if h.MinTXID != m.Min || h.MaxTXID != m.Max || h.Pre != m.Pre {
		return history.File{}, fmt.Errorf("replica: the merge of TXIDs %d to %d into level %d gave TXIDs %d to %d from %v, not from %v",
			m.Min, m.Max, m.Level, h.MinTXID, h.MaxTXID, h.Pre, m.Pre)
	}
	if m.Level == history.L2 {
		if last := m.Files[len(m.Files)-1]; sum.Post != last.Post {
			return history.File{}, fmt.Errorf("replica: the merge of TXIDs %d to %d into level 2 ends in %v, not %v", m.Min, m.Max, sum.Post, last.Post)
		}
	}
	n := r.n.Add(1)
	key := layout.File(epoch, m.Level, m.Min, m.Max, n)
	digest, err := r.putFile(ctx, key, capture.StagedFile{Header: h, Post: sum.Post, Size: sum.Size, Name: name})
	if err != nil {
		return history.File{}, err
	}
	if digest != history.Digest(sum.SHA256) {
		return history.File{}, fmt.Errorf("replica: the file merged into %s changed on the disk before it went up", key)
	}
	if m.Level == history.L1 {
		r.keepMerged(name, digest)
	} else {
		// The L2 holds them: no merge reads them again.
		for _, f := range m.Files {
			os.Remove(mergedName(r.name, f.SHA256))
		}
	}
	return history.File{Epoch: epoch, Level: m.Level, Min: m.Min, Max: m.Max, N: n, Full: h.Full, Pre: h.Pre, Post: sum.Post,
		Time: h.Time, Made: r.sched.now().UnixMilli(), Size: sum.Size, SHA256: digest}, nil
}

// An input is a file a merge reads: its key, its SHA-256 when it is known,
// and where this disk may hold it.
type input struct {
	key   string
	sum   *history.Digest
	local []string // with sum, the names it may have, in order
}

// readStaged gives the SHA-256 of the level 0 files of m, a merge into L1,
// that the merge reads from their staged files: those of this epoch whose
// upload a confirmed version names, by the SHA-256 of their upload. The
// staging folder keeps them until a confirmed head names the merged file
// that holds them, the newest 64 MiB of them (capture.Options.MergeKeep):
// one it removed first is downloaded (fetch). nil for none.
func (r *replicator) readStaged(ctx context.Context, m history.Merge, epoch uint64) (map[uint64]history.Digest, error) {
	if m.Epoch != epoch {
		return nil, nil
	}
	var sums map[uint64]history.Digest
	err := r.held(ctx, func() error {
		for t := m.Min; t <= m.Max; t++ {
			if c, ok := r.confirmedL0s[t]; ok {
				if sums == nil {
					sums = map[uint64]history.Digest{}
				}
				sums[t] = c.sum
			}
		}
		return nil
	})
	return sums, err
}

// fetch gives the file of in to merge at name, and its SHA-256: a hard
// link to the first of in.local that holds the bytes of in.sum, so that
// the file stays as the merge reads it whatever happens to the name it
// had, else the object downloaded, which must have the SHA-256 in.sum
// when there is one.
func (r *replicator) fetch(ctx context.Context, in input, name string) (string, history.Digest, error) {
	for _, local := range in.local {
		// Gone, renamed, or changed on the disk: the next, or a download.
		if os.Link(local, name) != nil {
			continue
		}
		if sum, err := fileSHA256(name); err == nil && sum == *in.sum {
			return name, sum, nil
		}
		if err := os.Remove(name); err != nil {
			return "", history.Digest{}, err
		}
	}
	digest, err := r.download(ctx, in.key, name)
	if err != nil {
		return "", history.Digest{}, err
	}
	if in.sum != nil && digest != *in.sum {
		return "", history.Digest{}, fmt.Errorf("replica: %s is not the file the replica names: its SHA-256 differs", in.key)
	}
	return name, digest, nil
}

// fileSHA256 is the SHA-256 of the file name.
func fileSHA256(name string) (history.Digest, error) {
	f, err := os.Open(name)
	if err != nil {
		return history.Digest{}, err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return history.Digest{}, err
	}
	return history.Digest(h.Sum(nil)), nil
}

// mergedKept is the most L1 files mergedDir keeps, two hours of them: past
// it, or past StagingLimit bytes, the oldest go, and the merge into L2
// downloads them.
const mergedKept = 120

// mergedName is the file in mergedDir of the L1 file of SHA-256 sum.
func mergedName(name string, sum history.Digest) string {
	return filepath.Join(mergedDir(name), hex.EncodeToString(sum[:])+".lsr")
}

// keepMerged moves the L1 file name, uploaded with the SHA-256 sum, into
// mergedDir. A failure is told, and the merge into L2 downloads it.
func (r *replicator) keepMerged(name string, sum history.Digest) {
	err := os.MkdirAll(mergedDir(r.name), 0o700)
	if err == nil {
		err = os.Rename(name, mergedName(r.name, sum))
	}
	if err != nil {
		r.report(fmt.Errorf("replica: keeping the merged file for the next merge: %w", err))
	}
}

// cleanMerged removes from mergedDir the files that are not of the L1
// files of base no L2 holds yet, those the merges into L2 read, and of
// these the oldest past mergedKept files or StagingLimit bytes, so that a
// merge into L2 that keeps failing does not fill the disk.
func (r *replicator) cleanMerged(base history.Meta) error {
	entries, err := os.ReadDir(mergedDir(r.name))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	var wanted []history.File
	start := base.MergeStart(history.L2)
	for _, f := range base.Files() {
		if f.Level == history.L1 && f.Min > start {
			wanted = append(wanted, f)
		}
	}
	// Newest first: the oldest go past the bounds.
	slices.SortFunc(wanted, func(a, b history.File) int { return cmp.Compare(b.Min, a.Min) })
	keep := map[string]bool{}
	var bytes int64
	for _, f := range wanted {
		if len(keep) == mergedKept || bytes+f.Size > r.opt.stagingLimit {
			break
		}
		keep[filepath.Base(mergedName(r.name, f.SHA256))] = true
		bytes += f.Size
	}
	for _, e := range entries {
		if !keep[e.Name()] {
			if err := os.Remove(filepath.Join(mergedDir(r.name), e.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	}
	return nil
}

// opener opens the file name for lsr.Merge.
func opener(name string) func() (io.ReadCloser, error) {
	return func() (io.ReadCloser, error) { return os.Open(name) }
}

// mergeInto merges in into the new file name. It is not synced: it is
// uploaded and removed, the folder is removed before the next merge, and
// the upload checks it against the SHA-256 the merge computed.
func mergeInto(name string, in []lsr.Input, marks []uint64) (lsr.Header, lsr.Summary, error) {
	f, err := os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return lsr.Header{}, lsr.Summary{}, err
	}
	h, sum, err := lsr.Merge(f, in, marks)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return h, sum, err
}

// download copies the object at key to the new file name, and gives its
// SHA-256.
func (r *replicator) download(ctx context.Context, key, name string) (history.Digest, error) {
	body, err := r.client.Get(ctx, key, 0, -1)
	if err != nil {
		return history.Digest{}, err
	}
	defer body.Close()
	f, err := os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return history.Digest{}, err
	}
	h := sha256.New()
	_, err = io.Copy(io.MultiWriter(f, h), body)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return history.Digest{}, fmt.Errorf("replica: downloading %s: %w", key, err)
	}
	return history.Digest(h.Sum(nil)), nil
}

// snapshot takes a snapshot of the database and uploads it, when it holds
// more than the newest snapshot base names: the full file of TXIDs 1 to
// the last staged, read from the database. It is not named yet. A zero
// File is no snapshot. It gives the numbering of the TXIDs it was read in.
// From the start of its read the times of the TXIDs from the last one
// counted on stay (snapshotIn), until queueMade queues what it made.
func (r *replicator) snapshot(ctx context.Context, base history.Meta) (history.File, int, error) {
	if err := r.held(ctx, func() error { r.maint.pinned = r.last.TXID; return nil }); err != nil {
		return history.File{}, 0, err
	}
	snap, err := r.c.Snapshot(ctx)
	if err != nil {
		return history.File{}, 0, err
	}
	name, txid := snap.Name, snap.TXID
	defer os.Remove(name)
	snaps := base.Snapshots()
	if txid <= snaps[len(snaps)-1].Max {
		return history.File{}, 0, nil
	}
	f, err := os.Open(name)
	if err != nil {
		return history.File{}, 0, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return history.File{}, 0, err
	}
	h, post, err := lsr.ReadEnds(f, st.Size())
	f.Close()
	if err != nil {
		return history.File{}, 0, err
	}
	layout, epoch := r.com.Layout(), r.com.Epoch()
	n := r.n.Add(1)
	digest, err := r.putFile(ctx, layout.File(epoch, history.Snapshot, 1, txid, n), capture.StagedFile{Header: h, Post: post, Size: st.Size(), Name: name})
	if err != nil {
		return history.File{}, 0, err
	}
	return history.File{Epoch: epoch, Level: history.Snapshot, Min: 1, Max: txid, N: n, Full: true, Pre: h.Pre, Post: post,
		Time: h.Time, Made: r.sched.now().UnixMilli(), Size: st.Size(), SHA256: digest}, snap.Numbering, nil
}

// snapshotIn is how the queued snapshot f compares with the history of
// base at its TXID: the numbering it was read in against the one now, and
// its state and time against those of the history there. The time is the
// one this run staged the TXID at, else the end of base or an object of
// the tail: unknown elsewhere. Under busy.
func (r *replicator) snapshotIn(base history.Meta, f history.File, stateAt func(uint64) (lsr.State, bool)) history.SnapshotIn {
	n, ok := r.maint.numbering[f.Key()]
	in := history.SnapshotIn{SameGeneration: ok && n == r.c.Numbering(), Compared: history.ComparedEqual}
	at, known := r.maint.times[f.Max]
	if !known && base.Head.End.TXID == f.Max {
		at, known = base.Head.End.Time, true
	}
	for _, o := range r.tail {
		if !known && o.Header.MinTXID == f.Max {
			at, known = o.Header.Time, true
		}
	}
	switch s, ok := stateAt(f.Max); {
	case !ok || s != f.Post:
		in.Compared = history.ComparedUnequal
	case !known:
		in.Compared = history.ComparedUnknown
	case at != f.Time:
		in.Compared = history.ComparedUnequal
	}
	return in
}

// forgetTimes drops the times no snapshot compares with any more: those
// before every queued snapshot, the one being read, and the last TXID
// counted, which a snapshot read next may be of. Under busy.
func (r *replicator) forgetTimes() {
	low := r.last.TXID
	if r.maint.pinned != 0 {
		low = min(low, r.maint.pinned)
	}
	queued := map[history.Key]bool{}
	for _, f := range r.maint.queue {
		if f.Level == history.Snapshot {
			low = min(low, f.Max)
			queued[f.Key()] = true
		}
	}
	maps.DeleteFunc(r.maint.times, func(t uint64, _ int64) bool { return t < low })
	maps.DeleteFunc(r.maint.numbering, func(k history.Key, _ int) bool { return !queued[k] })
}

// deleteDue deletes the keys of ds, due, and takes those it deleted off
// the table.
func (r *replicator) deleteDue(ctx context.Context, ds []deletion) error {
	gone := map[string]bool{}
	var errs []error
	for _, d := range ds {
		if err := r.client.Delete(ctx, d.key); err != nil {
			errs = append(errs, err)
			continue
		}
		gone[d.key] = true
	}
	if len(gone) > 0 {
		errs = append(errs, r.held(ctx, func() error {
			r.maint.deletes = slices.DeleteFunc(r.maint.deletes, func(d deletion) bool { return gone[d.key] })
			return nil
		}))
	}
	return errors.Join(errs...)
}

// sweepOrphans deletes the objects of the epochs before this one, and the
// log keys at or below the floor, that no version names (design 6.9 (ii)): those of a writer that stopped before
// it named them or before it deleted them, and those a late PUT made
// again. Only keys that parse as keys of this replica go. A key a version
// took off the lists less than the grace ago is in the table of deletes,
// and waits for it.
func (r *replicator) sweepOrphans(ctx context.Context, now time.Time) error {
	layout, epoch := r.com.Layout(), r.com.Epoch()
	var named map[string]bool
	var pending map[string]bool
	var floor uint64
	err := r.held(ctx, func() error {
		base := r.com.Base()
		named, floor = namedKeys(layout, base), base.Head.Floor
		pending = map[string]bool{}
		for _, d := range r.maint.deletes {
			pending[d.key] = true
		}
		return nil
	})
	if err != nil {
		return err
	}
	var errs []error
	for o, err := range r.client.List(ctx, layout.Epochs(), "") {
		if err != nil {
			errs = append(errs, err)
			break
		}
		k, err := layout.Parse(o.Key)
		if err == nil && k.Epoch >= epoch {
			// The epoch is in the key in 16 hex digits, and a list is in
			// the order of the keys: no key after it is of an epoch before.
			break
		}
		if err != nil || named[o.Key] || pending[o.Key] {
			continue
		}
		errs = append(errs, r.client.Delete(ctx, o.Key))
	}
	// The log keys at or below the floor that the head does not name: no
	// reader reads them (I15). A key above the floor is the history or its
	// tail, and stays.
	for o, err := range r.client.List(ctx, layout.Logs(), "") {
		if err != nil {
			errs = append(errs, err)
			break
		}
		k, err := layout.Parse(o.Key)
		if err == nil && k.Seq > floor {
			// In the order of the keys, of 16 hex digits: none after it is
			// at or below the floor.
			break
		}
		if err != nil || named[o.Key] || pending[o.Key] {
			continue
		}
		errs = append(errs, r.client.Delete(ctx, o.Key))
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	return r.held(ctx, func() error {
		r.maint.sweepAt = now.Add(r.sched.sweep)
		return nil
	})
}

// namedKeys is the keys m names: its manifest, the files of the manifest
// and the log objects of its runs.
func namedKeys(l history.Layout, m history.Meta) map[string]bool {
	out := map[string]bool{}
	if ref := m.Head.Manifest; ref != nil {
		out[l.Manifest(ref.Epoch, ref.N)] = true
	}
	for _, f := range m.Files() {
		out[l.Key(f.Key())] = true
	}
	for _, run := range m.Head.Runs {
		for s := run.FLo; s <= run.Hi && !run.Open(); s++ {
			out[l.Log(s)] = true
		}
	}
	return out
}

// trim is n.Trim with the chain start O, the last staged file whose name
// is synced (capture.Capturer.Durable): a start proves its staged file of
// O by the object the head names for it, so the floor stays before that
// object. A version whose floor moves passes only log objects that no
// file of the staging folder holds any more (capture.Capturer.Passing):
// the floor stops before the first one still held. The floor does not
// move when the folder cannot say.
func (r *replicator) trim(n history.Meta, rules history.Rules) (history.Meta, bool) {
	floor := func(m history.Meta) uint64 { return m.Head.Runs[0].First() - 1 }
	trimmed, cut := n.Trim(rules, r.c.Durable())
	if !cut || floor(trimmed) <= floor(n) {
		return trimmed, cut
	}
	held, err := r.c.Passing(floor(n), floor(trimmed))
	if err != nil {
		r.report(fmt.Errorf("replica: the floor stays at TXID %d: %w", floor(n), err))
		held = floor(n) + 1
	}
	if held != 0 {
		trimmed, cut = n.Trim(rules, held)
	}
	return trimmed, cut
}

// maintChange is next with the work on the replica due: the files of the
// queue it can name, and what is due to come off the lists at r.wall. It
// says whether that changed anything, and whether it names a file, and
// gives the files of the queue that can never be named. Under busy.
func (r *replicator) maintChange(base, next history.Meta) (n history.Meta, changed, names bool, void []history.File) {
	if r.maint.off != nil {
		return next, false, false, nil
	}
	rules := r.sched.rules(r.wall)
	if len(r.maint.queue) == 0 {
		// Most versions: nothing to name, and nothing due to come off the
		// lists by TrimAt, which Trim never runs ahead of.
		if at, ok := next.TrimAt(rules, r.c.Durable()); !ok || rules.Now.Before(at) {
			return next, false, false, nil
		}
	}
	n = cloneMeta(next)
	h := &n.Head
	snaps := base.Snapshots()
	oldest := snaps[0].Max
	named := map[history.Key]bool{}
	for _, f := range base.Files() {
		named[f.Key()] = true
	}
	// stateAt is the state at txid as base says it, or as this epoch
	// confirmed it.
	stateAt := func(txid uint64) (lsr.State, bool) {
		if s, ok := base.StateAt(txid); ok {
			return s, true
		}
		return r.confirmedState(txid)
	}
	added := false
	files := slices.Clone(n.Files())
	for _, f := range r.maint.queue {
		if named[f.Key()] {
			continue
		}
		if f.Max <= oldest {
			void = append(void, f)
			continue
		}
		if f.Level == history.Snapshot {
			if f.Max > base.Head.End.TXID {
				// Named in a version after the one that holds its TXID.
				continue
			}
			// Of the numbering of now, and of the state and the time the
			// history has at its TXID: a restore by time picks it for
			// that time.
			if name, err := history.Decide(r.snapshotIn(base, f, stateAt)); err != nil || !name {
				void = append(void, f)
				continue
			}
			marks, err := history.AddMark(h.Marks, history.Mark{TXID: f.Max, State: f.Post, Snapshot: true})
			if err != nil {
				void = append(void, f)
				continue
			}
			h.Marks = marks
		} else {
			pre, ok := base.StateAt(f.Min - 1)
			post, ok2 := stateAt(f.Max)
			if !ok || pre != f.Pre || !ok2 || post != f.Post {
				// The lists moved past it since it was made.
				void = append(void, f)
				continue
			}
		}
		files = append(files, f)
		added = true
	}
	n = n.WithFiles(files)
	trimmed, cut := r.trim(n, rules)
	if !added && !cut {
		return next, false, false, void
	}
	if r.opt.maintHook != nil {
		r.opt.maintHook(&trimmed)
	}
	return trimmed, true, added, void
}

// maxDelta is the most entries the delta of the head (Recent and Gone)
// holds: past it, the version names a new manifest with all its files.
// Tests change it.
var maxDelta = 64

// withMaintenance is next with the work on the replica due. A file named
// or taken off the lists goes into the delta of the head (Recent, Gone),
// and the version names a new manifest, which it uploads, only when the
// delta grows past maxDelta, or the version names an L2 or takes a
// snapshot off: a manifest a few times an hour, not one each minute. It
// says whether the work changed next. Under busy.
func (r *replicator) withMaintenance(ctx context.Context, base, next history.Meta) (history.Meta, bool, error) {
	n, changed, _, void := r.maintChange(base, next)
	r.voidQueued(void)
	r.forgetTimes()
	if !changed {
		return next, false, nil
	}
	if !rebases(base, n) {
		return n, true, nil
	}
	files := slices.Clone(n.Files())
	slices.SortFunc(files, compareKeys)
	if b := r.maint.built; b != nil && slices.Equal(b.files, files) {
		n.Manifest, n.Head.Manifest = b.man, &b.ref
		n.Head.Recent, n.Head.Gone = nil, nil
		return n, true, nil
	}
	layout, epoch := r.com.Layout(), r.com.Epoch()
	rebased, raw, err := n.Rebase(epoch, r.n.Add(1))
	if err != nil {
		return history.Meta{}, false, fmt.Errorf("%w: %w", headcas.ErrCheck, err)
	}
	ref := *rebased.Head.Manifest
	if err := r.putOnce(ctx, layout.Manifest(ref.Epoch, ref.N), raw); err != nil {
		return history.Meta{}, false, err
	}
	r.maint.built = &builtManifest{files: files, ref: ref, man: rebased.Manifest}
	return rebased, true, nil
}

// rebases says the version n after base names a new manifest: its delta
// holds more than maxDelta entries, it names an L2, or it takes a snapshot
// off the lists.
func rebases(base, n history.Meta) bool {
	if len(n.Head.Recent)+len(n.Head.Gone) > maxDelta {
		return true
	}
	before, after := map[history.Key]bool{}, map[history.Key]bool{}
	for _, f := range base.Files() {
		before[f.Key()] = true
	}
	for _, f := range n.Files() {
		after[f.Key()] = true
		if f.Level == history.L2 && !before[f.Key()] {
			return true
		}
	}
	for _, f := range base.Files() {
		if f.Level == history.Snapshot && !after[f.Key()] {
			return true
		}
	}
	return false
}

// compareKeys orders files by key, for the comparison of two lists.
func compareKeys(a, b history.File) int {
	ka, kb := a.Key(), b.Key()
	switch {
	case ka.Min != kb.Min:
		return cmpUint(ka.Min, kb.Min)
	case ka.Max != kb.Max:
		return cmpUint(ka.Max, kb.Max)
	case ka.Level != kb.Level:
		return ka.Level - kb.Level
	case ka.Epoch != kb.Epoch:
		return cmpUint(ka.Epoch, kb.Epoch)
	}
	return cmpUint(ka.N, kb.N)
}

func cmpUint(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// voidQueued takes fs out of the queue: they are never named. They are
// not deleted in this epoch (see maintConfirmed). Under busy.
func (r *replicator) voidQueued(fs []history.File) {
	if len(fs) == 0 {
		return
	}
	r.maint.queue = slices.DeleteFunc(r.maint.queue, func(f history.File) bool { return slices.Contains(fs, f) })
}

// maintFailed stops the work on the replica until the next Start: a
// version with it failed its checks, err, a bug. What it made is never
// named. Under busy.
func (r *replicator) maintFailed(err error) {
	r.maint.off = err
	r.voidQueued(slices.Clone(r.maint.queue))
	r.maint.built = nil
	r.report(fmt.Errorf("replica: a version of the head of %s with the merges, snapshots and deletes fails its checks, a bug of the replicator: they stop until the next Start, the commits go on: %w", r.store.URL, err))
}

// maintConfirmed takes conf, a version confirmed, to the work on the
// replica: the files it names leave the queue, and what it took off the
// lists is deleted the grace after. What this epoch uploaded and no
// version it confirmed named is never deleted in this epoch: a twin (a
// clone of this process with its memory, design 9) counts objects as this
// process does, can put the same bytes at the same key, take the 412 for
// its own write, and name the key in a version it confirms. The sweep of a
// later epoch deletes it, once the head it read does not name it. Under
// busy.
func (r *replicator) maintConfirmed(conf headcas.Confirmed) {
	m := &r.maint
	layout := r.com.Layout()
	due := r.sched.now().Add(r.sched.grace)
	named := map[history.Key]bool{}
	for _, f := range conf.Meta.Files() {
		named[f.Key()] = true
	}
	m.queue = slices.DeleteFunc(m.queue, func(f history.File) bool { return named[f.Key()] })
	del := func(k history.Key) {
		// Only keys that parse as keys of this replica are deleted.
		key := layout.Key(k)
		if _, err := layout.Parse(key); err == nil {
			m.deletes = append(m.deletes, deletion{key: key, due: due})
		}
	}
	for _, k := range conf.Removed {
		del(k)
	}
	m.built = nil
}

// maintDue says whether a version is due for the work on the replica
// alone: files of the queue it can name. What is due to come off the lists
// wakes no version of its own: it goes with the next version written, on a
// database that changes the one that names the next merge into L1. The
// files of the queue that can never be named leave it here, with no
// version: none named them, and a database that does not write would
// keep them, and the work they hold back, until it does. Under busy.
func (r *replicator) maintDue() bool {
	r.wall = r.sched.now()
	base := r.com.Base()
	_, _, names, void := r.maintChange(base, base)
	r.voidQueued(void)
	return names
}

// snapshotWaits says whether the queue holds a snapshot of a TXID after
// the end of the replica: the files up to it go first. Under busy.
func (r *replicator) snapshotWaits() bool {
	end := r.com.Base().Head.End.TXID
	return r.maint.off == nil && slices.ContainsFunc(r.maint.queue, func(f history.File) bool {
		return f.Level == history.Snapshot && f.Max > end
	})
}
