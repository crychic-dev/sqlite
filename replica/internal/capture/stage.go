// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package capture

import (
	"bufio"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/crc64"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/superfly/ltx"

	"github.com/liustack/sqlite/internal/replhook"
)

// The staging folder holds the LTX files captured and not yet uploaded:
// <db>-replica/ltx/0/<min>-<max>.ltx.

// StageDir is the folder of the level 0 files of the database path.
func StageDir(path string) string { return filepath.Join(path+"-replica", "ltx", "0") }

// lastStaged is the header and post-apply checksum of the staged file with
// the highest TXID, ok false when there is none. Files left from a write
// that did not finish are removed. The file is read whole, so that its
// checksums are checked.
func lastStaged(dir string) (hdr ltx.Header, post ltx.Checksum, ok bool, err error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return hdr, 0, false, err
	}
	var last string
	var min, max ltx.TXID
	for _, e := range entries {
		name := e.Name()
		if strings.HasSuffix(name, ".tmp") {
			if err := remove(filepath.Join(dir, name)); err != nil {
				return hdr, 0, false, err
			}
			continue
		}
		mn, mx, err := ltx.ParseFilename(name)
		if err != nil {
			continue
		}
		if mx > max {
			min, max, last = mn, mx, name
		}
	}
	if last == "" {
		return hdr, 0, false, nil
	}
	f, err := os.Open(filepath.Join(dir, last))
	if err != nil {
		return hdr, 0, false, err
	}
	defer f.Close()
	hdr, trailer, err := Verify(f)
	if err != nil {
		return hdr, 0, false, fmt.Errorf("the staged file %s: %w", last, err)
	}
	if hdr.MinTXID != min || hdr.MaxTXID != max {
		return hdr, 0, false, fmt.Errorf("the staged file %s holds TXIDs %s to %s", last, hdr.MinTXID, hdr.MaxTXID)
	}
	return hdr, trailer.PostApplyChecksum, true, nil
}

// walPos is where in the WAL a staged file ends: generation salt, frame end.
func walPos(h ltx.Header) (salt [8]byte, end uint32) {
	binary.BigEndian.PutUint32(salt[0:], h.WALSalt1)
	binary.BigEndian.PutUint32(salt[4:], h.WALSalt2)
	return salt, uint32((h.WALOffset - walHeaderSize + h.WALSize) / frameSize(int(h.PageSize)))
}

// setWALPos records in h that its file holds frames from+1 to to of the WAL
// generation salt (none when from == to).
func setWALPos(h *ltx.Header, salt [8]byte, from, to uint32) {
	fs := frameSize(int(h.PageSize))
	h.WALSalt1 = binary.BigEndian.Uint32(salt[0:])
	h.WALSalt2 = binary.BigEndian.Uint32(salt[4:])
	h.WALOffset = walHeaderSize + int64(from)*fs
	h.WALSize = int64(to-from) * fs
}

// stageFile writes the LTX file of header h into dir: pages calls put for
// each page in order and returns the post-apply checksum. The file is
// written to a temporary name, synced, given the time of h (the time of the file), renamed and its
// folder synced. placed is
// true once it has its name, even when the folder then fails to sync: the
// TXID is taken, and another file must not get it. size is the size of the
// file.
func stageFile(dir string, mode os.FileMode, h ltx.Header, pages func(put func(pgno uint32, data []byte) error) (ltx.Checksum, error)) (placed bool, size int64, err error) {
	name := filepath.Join(dir, ltx.FormatFilename(h.MinTXID, h.MaxTXID))
	tmp := name + ".tmp"
	// A file of that name left by a write that failed is written over.
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, mode)
	if err != nil {
		return false, 0, err
	}
	tell(ChangeCreate, tmp, "")
	err = func() error {
		w := bufio.NewWriterSize(f, 1<<20)
		enc, err := ltx.NewEncoder(w)
		if err != nil {
			return err
		}
		if err := enc.EncodeHeader(h); err != nil {
			return err
		}
		post, err := pages(func(pgno uint32, data []byte) error {
			return enc.EncodePage(ltx.PageHeader{Pgno: pgno}, data)
		})
		if err != nil {
			return err
		}
		enc.SetPostApplyChecksum(post)
		if err := enc.Close(); err != nil {
			return err
		}
		if err := w.Flush(); err != nil {
			return err
		}
		if size, err = f.Seek(0, io.SeekCurrent); err != nil {
			return err
		}
		tell(ChangeWritten, tmp, "")
		if err := f.Sync(); err != nil {
			return err
		}
		tell(ChangeSync, tmp, "")
		return nil
	}()
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		t := time.UnixMilli(h.Timestamp)
		err = os.Chtimes(tmp, t, t)
	}
	if err == nil {
		err = rename(tmp, name)
	}
	if err != nil {
		remove(tmp)
		return false, 0, err
	}
	return true, size, syncDir(dir)
}

// syncDir makes the names in dir durable. Tests make it fail.
var syncDir = syncDirFS

// pageSummer computes ltx.ChecksumPage without allocating.
type pageSummer struct {
	h   hash.Hash64
	num [4]byte
}

func newPageSummer() *pageSummer { return &pageSummer{h: crc64.New(crc64.MakeTable(crc64.ISO))} }

func (s *pageSummer) sum(pgno uint32, data []byte) ltx.Checksum {
	s.h.Reset()
	binary.BigEndian.PutUint32(s.num[:], pgno)
	s.h.Write(s.num[:])
	s.h.Write(data)
	return ltx.ChecksumFlag | ltx.Checksum(s.h.Sum64())
}

// readFull reads len(p) bytes at off, an error when the file is shorter.
func readFull(r io.ReaderAt, p []byte, off int64) error {
	_, err := r.ReadAt(p, off)
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

// stagedFiles lists the staged files of dir in TXID order, from their
// headers and trailers.
func stagedFiles(dir string) ([]StagedFile, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var files []StagedFile
	for _, e := range entries {
		min, max, err := ltx.ParseFilename(e.Name())
		if err != nil {
			continue
		}
		f, err := readStaged(filepath.Join(dir, e.Name()))
		if err != nil {
			return nil, err
		}
		if f.Min != min || f.TXID != max {
			return nil, fmt.Errorf("the staged file %s holds TXIDs %s to %s", e.Name(), f.Min, f.TXID)
		}
		files = append(files, f)
	}
	slices.SortFunc(files, func(a, b StagedFile) int { return cmp.Compare(a.TXID, b.TXID) })
	return files, nil
}

// readStaged reads the header and trailer of the staged file name.
func readStaged(name string) (StagedFile, error) {
	f, err := os.Open(name)
	if err != nil {
		return StagedFile{}, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return StagedFile{}, err
	}
	var hb [ltx.HeaderSize]byte
	var tb [ltx.TrailerSize]byte
	if st.Size() < ltx.HeaderSize+ltx.TrailerSize {
		return StagedFile{}, fmt.Errorf("the staged file %s is too short", name)
	}
	if err := readFull(f, hb[:], 0); err != nil {
		return StagedFile{}, err
	}
	if err := readFull(f, tb[:], st.Size()-ltx.TrailerSize); err != nil {
		return StagedFile{}, err
	}
	var h ltx.Header
	var t ltx.Trailer
	if err := h.UnmarshalBinary(hb[:]); err != nil {
		return StagedFile{}, fmt.Errorf("the staged file %s: %w", name, err)
	}
	if err := t.UnmarshalBinary(tb[:]); err != nil {
		return StagedFile{}, fmt.Errorf("the staged file %s: %w", name, err)
	}
	return StagedFile{Min: h.MinTXID, TXID: h.MaxTXID, Pre: h.PreApplyChecksum, Post: t.PostApplyChecksum, Time: time.UnixMilli(h.Timestamp)}, nil
}

// readHeader reads the header of the staged file name.
func readHeader(name string) (ltx.Header, error) {
	f, err := os.Open(name)
	if err != nil {
		return ltx.Header{}, err
	}
	defer f.Close()
	var hb [ltx.HeaderSize]byte
	if err := readFull(f, hb[:], 0); err != nil {
		return ltx.Header{}, err
	}
	var h ltx.Header
	if err := h.UnmarshalBinary(hb[:]); err != nil {
		return ltx.Header{}, fmt.Errorf("the staged file %s: %w", name, err)
	}
	return h, nil
}

// dropStaged removes the staged files of dir whose TXID drop says, and the
// temporary ones.
func dropStaged(dir string, drop func(ltx.TXID) bool) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		name := e.Name()
		if _, max, err := ltx.ParseFilename(name); err == nil && !drop(max) || err != nil && !strings.HasSuffix(name, ".tmp") {
			continue
		}
		if err := remove(filepath.Join(dir, name)); err != nil {
			return err
		}
	}
	return syncDir(dir)
}

// syncUp syncs the staging folder of path and each folder above it, up to
// the folder of path, so that the folders made for staging stay.
func syncUp(path string) error {
	for d := StageDir(path); ; d = filepath.Dir(d) {
		if err := syncDir(d); err != nil {
			return err
		}
		if d == filepath.Dir(path) {
			return nil
		}
	}
}

// Verify reads the LTX file in r to its end and checks it. ltx's decoder
// can panic on a damaged file (one cut less than 8 bytes after its pages
// slices out of range): that is an error here, as the file may come from
// the store.
func Verify(r io.Reader) (h ltx.Header, t ltx.Trailer, err error) {
	returned := false
	defer func() {
		if !returned {
			h, t, err = ltx.Header{}, ltx.Trailer{}, fmt.Errorf("ltx: a damaged file: %v", panicked(recover()))
		}
	}()
	dec := ltx.NewDecoder(bufio.NewReaderSize(r, 1<<20))
	err = dec.Verify()
	returned = true
	if err != nil {
		return ltx.Header{}, ltx.Trailer{}, err
	}
	return dec.Header(), dec.Trailer(), nil
}

// panicked gives what a function that did not return panicked with, as
// recover gave it: for a panic(nil) that recover gives as nil
// (GODEBUG=panicnil=1), the *runtime.PanicNilError it is by default. A
// panic is told by a flag set once the function returned, never by what
// recover gives.
func panicked(p any) any {
	if p == nil {
		return new(runtime.PanicNilError)
	}
	return p
}

// ErrStagedElsewhere is the error of TryLockStaging, and under the error
// of Open, when another process holds the lock of the staging.
var ErrStagedElsewhere = errors.New("capture: another process replicates the database")

var errStagedElsewhere = ErrStagedElsewhere

// Replicated says a process holds the lock of the staging of the database
// path, this one too: it replicates the database. A lock this process
// cannot open counts as held (replhook.Held).
func Replicated(path string) bool {
	f, err := os.OpenFile(replhook.LockFile(path), os.O_RDWR, 0)
	if err != nil {
		return !replhook.NoLock(err)
	}
	defer f.Close() // lets the lock go
	return errors.Is(lockFile(f), errStagedElsewhere)
}

// A StagingLock is the lock of the staging of a database, which one
// process holds while it stages (replhook.LockFile), the lock of its start
// (StartFile), which it holds from before it takes the first until Ready,
// and the lock that says it is ready (ReadyFile), from Ready to Unlock.
//
// A process that waits for the holder to be ready takes the lock of the
// start shared, and then finds the lock of the staging and the ready lock
// held: no process was starting, and the holder got ready. The ready lock
// is the holder's own, so that a state file left by a holder before, which
// says ready, is never taken for the one of a process that holds the lock
// of the staging and is not ready: one that failed to start and lets its
// locks go, or one killed as it started, whose locks the system lets go in
// any order.
type StagingLock struct {
	path      string
	unlock    func()   // lets the lock of the staging go, nil once it went
	ready     func()   // lets the lock of the start go, nil once it went
	readyLock *os.File // the ready lock, from Ready on
}

// Ready takes the ready lock, then lets go of the lock of the start: the
// process that holds the lock of the staging is ready, and its state file
// says so.
func (l *StagingLock) Ready() error {
	if l.ready == nil {
		return nil
	}
	f, err := takeReady(l.path)
	if err != nil {
		return err
	}
	l.readyLock = f
	l.ready()
	l.ready = nil
	return nil
}

// Unlock lets every lock go: the ready lock first, the lock of the staging,
// and the lock of the start last, so that the lock of the staging is never
// held alone by a process that never was ready. It does nothing more when
// called again.
func (l *StagingLock) Unlock() {
	if l.readyLock != nil {
		l.readyLock.Close()
		l.readyLock = nil
	}
	if l.unlock != nil {
		l.unlock()
		l.unlock = nil
	}
	if l.ready != nil {
		l.ready()
		l.ready = nil
	}
}

// takeReady takes the ready lock of the database path. A process killed
// as it held the lock of the staging may still hold it for a moment, as the
// system lets the locks of a process go one at a time: it tries for a
// second.
func takeReady(path string) (*os.File, error) {
	for deadline := time.Now().Add(time.Second); ; time.Sleep(10 * time.Millisecond) {
		f, err := takeLock(ReadyFile(path), path)
		if err == nil || !errors.Is(err, errStagedElsewhere) || time.Now().After(deadline) {
			return f, err
		}
	}
}

// StartFile is the lock of the start of the replication of the database
// path, <path>-replica/start. A process takes it before the lock of the
// staging and holds it until it is ready (StagingLock.Ready): while another
// process holds it shared, no process starts to replicate the database.
// So a process that holds it shared and finds the lock of the staging held
// knows the holder is ready, or closing, and its state file says which.
func StartFile(path string) string { return filepath.Join(path+"-replica", "start") }

// ReadyFile is the lock the process that holds the lock of the staging of
// the database path takes once it is ready, <path>-replica/ready, and
// holds until it lets the lock of the staging go.
func ReadyFile(path string) string { return filepath.Join(path+"-replica", "ready") }

// TryLockStaging takes the lock of the start and the lock of the staging
// of the database path, without waiting: the error is under
// ErrStagedElsewhere when another process holds either. Options.Locked
// gives it to Open.
func TryLockStaging(path string) (*StagingLock, error) {
	unlock, ready, err := lockStaging(path)
	if err != nil {
		return nil, err
	}
	return &StagingLock{path: path, unlock: unlock, ready: ready}, nil
}

// lockStaging takes the lock of the start, then the lock of the staging of
// the database path, which one process holds while it stages:
// <path>-replica/lock. ready lets go of the first, unlock of the second and
// then of the first, if ready did not. The locks go with the process.
func lockStaging(path string) (unlock, ready func(), err error) {
	if err := os.MkdirAll(path+"-replica", 0o755); err != nil {
		return nil, nil, err
	}
	s, err := takeLock(StartFile(path), path)
	if err != nil {
		return nil, nil, err
	}
	f, err := takeLock(replhook.LockFile(path), path)
	if err != nil {
		s.Close()
		return nil, nil, err
	}
	// The checkpoints of this process go through (replhook.CheckpointGuard).
	letGo, err := replhook.HoldStaging(f)
	if err != nil {
		f.Close()
		s.Close()
		return nil, nil, err
	}
	var once sync.Once
	ready = func() { once.Do(func() { s.Close() }) }
	return func() {
		letGo()
		f.Close()
		ready()
	}, ready, nil
}

// takeLock opens the lock file name of the database path and takes its
// lock, without waiting.
func takeLock(name, path string) (*os.File, error) {
	f, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	if err := lockFile(f); err != nil {
		f.Close()
		if errors.Is(err, errStagedElsewhere) {
			return nil, fmt.Errorf("%w: %s", err, path)
		}
		return nil, err
	}
	return f, nil
}

// lockFile takes the lock of the open lock file f, without waiting, as
// every process takes the locks of the staging (replhook.LockExclusive).
func lockFile(f *os.File) error {
	ok, err := replhook.LockExclusive(f)
	if err != nil {
		return err
	}
	if !ok {
		return errStagedElsewhere
	}
	return nil
}

// CompactDir is the folder the replicator compacts in. Open removes it.
func CompactDir(path string) string { return filepath.Join(path+"-replica", "ltx", "compact") }

// CompactDir is the folder the replicator compacts in, for the database as
// the capturer found it.
func (c *Capturer) CompactDir() string { return CompactDir(c.path) }

// dropCompactions removes what compactions killed on the way left for the
// database path, also the compact-* folders of earlier versions.
func dropCompactions(path string) error {
	parent := filepath.Dir(CompactDir(path))
	entries, err := os.ReadDir(parent)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	for _, e := range entries {
		if n := e.Name(); n == "compact" || strings.HasPrefix(n, "compact-") {
			if err := os.RemoveAll(filepath.Join(parent, n)); err != nil {
				return err
			}
		}
	}
	return nil
}

// A FillMark is what Open writes before it copies a database into an empty
// one (Plan.Fill): the state copied, and its page 1. A database copied into
// is that state but for page 1, whose schema cookie and change counter are
// those of the database before (Plan.Page1).
type FillMark struct {
	TXID  ltx.TXID
	Post  ltx.Checksum
	Page1 []byte
}

// fillName is the file of the FillMark of the database path.
func fillName(path string) string { return filepath.Join(path+"-replica", "fill") }

// fillMagic starts a FillMark file.
const fillMagic = "ltxfill1"

// WriteFill writes m for the database path, durably.
func WriteFill(path string, m FillMark) error {
	b := make([]byte, 0, len(fillMagic)+20+len(m.Page1)+8)
	b = append(b, fillMagic...)
	b = binary.BigEndian.AppendUint64(b, uint64(m.TXID))
	b = binary.BigEndian.AppendUint64(b, uint64(m.Post))
	b = binary.BigEndian.AppendUint32(b, uint32(len(m.Page1)))
	b = append(b, m.Page1...)
	b = binary.BigEndian.AppendUint64(b, crc64.Checksum(b, crc64.MakeTable(crc64.ISO)))
	name := fillName(path)
	tmp := name + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = rename(tmp, name)
	}
	if err != nil {
		remove(tmp)
		return err
	}
	return syncDir(filepath.Dir(name))
}

// ReadFill reads the FillMark of the database path: ok is false when there
// is none.
func ReadFill(path string) (m FillMark, ok bool, err error) {
	b, err := os.ReadFile(fillName(path))
	if errors.Is(err, fs.ErrNotExist) {
		return FillMark{}, false, nil
	} else if err != nil {
		return FillMark{}, false, err
	}
	bad := fmt.Errorf("capture: the mark %s is damaged", fillName(path))
	n := len(fillMagic) + 20
	if len(b) < n+8 || string(b[:len(fillMagic)]) != fillMagic {
		return FillMark{}, false, bad
	}
	size := int(binary.BigEndian.Uint32(b[n-4:]))
	if len(b) != n+size+8 || binary.BigEndian.Uint64(b[n+size:]) != crc64.Checksum(b[:n+size], crc64.MakeTable(crc64.ISO)) {
		return FillMark{}, false, bad
	}
	m.TXID = ltx.TXID(binary.BigEndian.Uint64(b[len(fillMagic):]))
	m.Post = ltx.Checksum(binary.BigEndian.Uint64(b[len(fillMagic)+8:]))
	m.Page1 = b[n : n+size]
	return m, true, nil
}

// DropFill removes the FillMark of the database path, if any, durably.
func DropFill(path string) error {
	err := os.Remove(fillName(path))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	return syncDir(filepath.Dir(fillName(path)))
}

// fullName is the file of the mark that the next stage of the database path
// is a full copy: the WAL was lost as a checkpoint went on to copy frames
// not staged into the database. It holds why, as text.
func fullName(path string) string { return filepath.Join(path+"-replica", "full") }

// writeFullMark writes the mark that the next stage of the database path is a
// full copy, for why, durably: a start that finds it stages a full copy,
// whatever the staged files and the WAL say. Its content does not count, a
// mark cut short is a mark.
func writeFullMark(path string, why error) error {
	name := fullName(path)
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	_, err = f.WriteString(why.Error())
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	return syncDir(filepath.Dir(name))
}

// readFullMark reads the mark of writeFullMark: ok is false when there is none.
func readFullMark(path string) (why string, ok bool, err error) {
	b, err := os.ReadFile(fullName(path))
	if errors.Is(err, fs.ErrNotExist) {
		return "", false, nil
	} else if err != nil {
		return "", false, err
	}
	return string(b), true, nil
}

// dropFullMark removes the mark of writeFullMark, durably.
func dropFullMark(path string) error {
	if err := os.Remove(fullName(path)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return syncDir(filepath.Dir(fullName(path)))
}

// Staged are the staged files of the database path, in TXID order (their
// headers and trailers, not checked), none when it has no staging folder.
func Staged(path string) ([]StagedFile, error) {
	files, err := stagedFiles(StageDir(path))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	return files, err
}

// SyncDir syncs the folder dir, so that what was made, renamed or removed
// in it stays after a crash.
func SyncDir(dir string) error { return syncDir(dir) }

// StagedFiles are the staged files of the capturer, in TXID order (their
// headers and trailers, not checked).
func (c *Capturer) StagedFiles() ([]StagedFile, error) { return stagedFiles(c.dir) }

// StagedAndBase are StagedFiles and Base read together, between two steps
// of the capturer, so that a file staged in between is in both or in
// neither. ctx bounds the wait for a step.
func (c *Capturer) StagedAndBase(ctx context.Context) (staged []StagedFile, txid ltx.TXID, post ltx.Checksum, err error) {
	if err := c.mu.LockCtx(ctx); err != nil {
		return nil, 0, 0, err
	}
	defer c.mu.Unlock()
	staged, err = stagedFiles(c.dir)
	return staged, c.txid, c.post, err
}
