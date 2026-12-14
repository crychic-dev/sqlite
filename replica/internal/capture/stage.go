// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package capture

import (
	"bufio"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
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

	"github.com/liustack/sqlite/internal/replhook"
	"github.com/liustack/sqlite/replica/internal/lsr"
)

// The staging folder holds the files captured and not yet uploaded, in the
// format of the replica: <db>-replica/stage/<min>-<max>.lsr, with min and
// max the TXIDs in 16 hex digits.

// StageDir is the folder of the staged files of the database path.
func StageDir(path string) string { return filepath.Join(path+"-replica", "stage") }

// FileName is the name of the staged file of TXIDs min to max.
func FileName(min, max uint64) string { return fmt.Sprintf("%016x-%016x.lsr", min, max) }

// KeptName is the name a staged file takes once its upload is confirmed,
// when it stays only for a merge to read (DoneKeeping). Nothing that
// lists the staged files reads it, and the next start removes it.
func KeptName(name string) string { return name + keptSuffix }

const keptSuffix = ".kept"

// parseName reads the TXIDs of a name of FileName.
func parseName(name string) (min, max uint64, ok bool) {
	if len(name) != 16+1+16+4 || name[16] != '-' || !strings.HasSuffix(name, ".lsr") {
		return 0, 0, false
	}
	if _, err := fmt.Sscanf(name, "%016x-%016x.lsr", &min, &max); err != nil || FileName(min, max) != name {
		return 0, 0, false
	}
	return min, max, true
}

// A StagedFile is a staged file: its header, and the state after it as its
// trailer says.
type StagedFile struct {
	Header lsr.Header
	Post   lsr.State
	Size   int64
	Name   string // the file
}

// Min and TXID are the first and last TXID of f.
func (f StagedFile) Min() uint64  { return f.Header.MinTXID }
func (f StagedFile) TXID() uint64 { return f.Header.MaxTXID }

// lastStaged is the staged file with the highest TXID, read whole so that
// it is checked, ok false when there is none. Files left from a write that
// did not finish are removed.
func lastStaged(dir string) (f StagedFile, ok bool, err error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return f, false, err
	}
	var last string
	var min, max uint64
	for _, e := range entries {
		name := e.Name()
		if strings.HasSuffix(name, ".tmp") {
			if err := remove(filepath.Join(dir, name)); err != nil {
				return f, false, err
			}
			continue
		}
		mn, mx, ok := parseName(name)
		if ok && mx > max {
			min, max, last = mn, mx, name
		}
	}
	if last == "" {
		return f, false, nil
	}
	name := filepath.Join(dir, last)
	file, err := os.Open(name)
	if err != nil {
		return f, false, err
	}
	defer file.Close()
	h, s, err := lsr.Verify(bufio.NewReaderSize(file, 1<<20))
	if err != nil {
		return f, false, fmt.Errorf("the staged file %s: %w", last, err)
	}
	if h.MinTXID != min || h.MaxTXID != max {
		return f, false, fmt.Errorf("the staged file %s holds TXIDs %d to %d", last, h.MinTXID, h.MaxTXID)
	}
	return StagedFile{Header: h, Post: s.Post, Size: s.Size, Name: name}, true, nil
}

// stageFile writes the file of header h into dir: pages calls put for each
// page in order and returns the sum of the database after it. The file is
// written to a temporary name, synced, given the time of h, renamed and its
// folder synced. Without durable it is not synced, nor its folder: a file
// that a crash need not keep. placed is true once it has its name, even when the folder
// then fails to sync: the TXID is taken, and another file must not get it.
func stageFile(dir string, mode os.FileMode, durable bool, h lsr.Header, pages func(put func(pgno uint32, data []byte) error) (lsr.Hash, error)) (placed bool, sum lsr.Summary, err error) {
	name := filepath.Join(dir, FileName(h.MinTXID, h.MaxTXID))
	tmp := name + ".tmp"
	// A file of that name left by a write that failed is written over.
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, mode)
	if err != nil {
		return false, sum, err
	}
	tell(ChangeCreate, tmp, "")
	err = func() error {
		w := stageBufs.Get().(*bufio.Writer)
		w.Reset(writer(f))
		defer func() {
			w.Reset(nil)
			stageBufs.Put(w)
		}()
		enc, err := lsr.NewEncoder(w, h)
		if err != nil {
			return err
		}
		post, err := pages(enc.WritePage)
		if err != nil {
			return err
		}
		if sum, err = enc.Finish(post); err != nil {
			return err
		}
		if err := w.Flush(); err != nil {
			return err
		}
		tell(ChangeWritten, tmp, "")
		if !durable {
			return nil
		}
		if err := syncFile(f); err != nil {
			return err
		}
		tell(ChangeSync, tmp, "")
		return nil
	}()
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		t := time.UnixMilli(h.Time)
		err = os.Chtimes(tmp, t, t)
	}
	if err == nil {
		err = rename(tmp, name)
	}
	if err != nil {
		remove(tmp)
		return false, sum, err
	}
	if !durable {
		return true, sum, nil
	}
	return true, sum, syncDir(dir)
}

// stageBufs are the buffers of 1 MiB stageFile writes through, so that
// each small file does not make and clear one of its own.
var stageBufs = sync.Pool{New: func() any { return bufio.NewWriterSize(nil, 1<<20) }}

// syncDir makes the names in dir durable. Tests make it fail.
var syncDir = syncDirFS

// readFull reads len(p) bytes at off, an error when the file is shorter.
func readFull(r io.ReaderAt, p []byte, off int64) error {
	r = reader(r)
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
		min, max, ok := parseName(e.Name())
		if !ok {
			continue
		}
		f, err := readStaged(filepath.Join(dir, e.Name()))
		if err != nil {
			return nil, err
		}
		if f.Min() != min || f.TXID() != max {
			return nil, fmt.Errorf("the staged file %s holds TXIDs %d to %d", e.Name(), f.Min(), f.TXID())
		}
		files = append(files, f)
	}
	slices.SortFunc(files, func(a, b StagedFile) int { return cmp.Compare(a.TXID(), b.TXID()) })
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
	h, post, err := lsr.ReadEnds(f, st.Size())
	if err != nil {
		return StagedFile{}, fmt.Errorf("the staged file %s: %w", name, err)
	}
	return StagedFile{Header: h, Post: post, Size: st.Size(), Name: name}, nil
}

// dropStaged removes the staged files of dir whose file drop says, and the
// temporary ones.
func dropStaged(dir string, drop func(StagedFile) bool) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		name := e.Name()
		if _, _, ok := parseName(name); ok {
			f, err := readStaged(filepath.Join(dir, name))
			if err != nil {
				return err
			}
			if !drop(f) {
				continue
			}
		} else if !strings.HasSuffix(name, ".tmp") {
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
	kept      bool     // Keep: held until the process ends, under kept
}

// kept holds the staging locks Keep keeps, until the process ends: the
// collector would close their files, and the locks would go with them.
var kept struct {
	sync.Mutex
	locks []*StagingLock
}

// Keep holds every lock of l until the process ends, whatever becomes of
// what refers to l: Unlock does nothing from then on. A replication that
// stopped keeps the lock of the staging, so that no other process of the
// machine stages the database (design 6.6).
func (l *StagingLock) Keep() {
	kept.Lock()
	defer kept.Unlock()
	if !l.kept {
		l.kept = true
		kept.locks = append(kept.locks, l)
	}
}

// LetKeptGo lets go of every lock Keep kept, as the end of the process
// does. It is for tests, which end a replication that stopped while the
// process goes on, and then remove its staging folder: windows removes no
// open file.
func LetKeptGo() {
	kept.Lock()
	locks := kept.locks
	kept.locks = nil
	for _, l := range locks {
		l.kept = false
	}
	kept.Unlock()
	for _, l := range locks {
		l.Unlock()
	}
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
// called again, nor once Keep kept l.
func (l *StagingLock) Unlock() {
	kept.Lock()
	k := l.kept
	kept.Unlock()
	if k {
		return
	}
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

// A FillMark is what Open writes before it copies a database into an empty
// one (Plan.Fill): the state copied, and its page 1. A database copied into
// is that state but for page 1, whose schema cookie and change counter are
// those of the database before (Plan.Page1).
type FillMark struct {
	Replica [16]byte
	TXID    uint64
	State   lsr.State
	Page1   []byte
}

// fillName is the file of the FillMark of the database path.
func fillName(path string) string { return filepath.Join(path+"-replica", "fill") }

// fillMagic starts a FillMark file.
const fillMagic = "lsrfill1"

// fillFixed is the bytes of a FillMark file before its page 1: the magic,
// the replica, the TXID, the state and the length of page 1.
const fillFixed = len(fillMagic) + 16 + 8 + 16 + 4 + 4 + 4

// WriteFill writes m for the database path, durably.
func WriteFill(path string, m FillMark) error {
	b := make([]byte, 0, fillFixed+len(m.Page1)+8)
	b = append(b, fillMagic...)
	b = append(b, m.Replica[:]...)
	b = binary.BigEndian.AppendUint64(b, m.TXID)
	b = binary.BigEndian.AppendUint64(b, m.State.Sum.Hi)
	b = binary.BigEndian.AppendUint64(b, m.State.Sum.Lo)
	b = binary.BigEndian.AppendUint32(b, m.State.Pages)
	b = binary.BigEndian.AppendUint32(b, m.State.PageSize)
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
	n := fillFixed
	if len(b) < n+8 || string(b[:len(fillMagic)]) != fillMagic {
		return FillMark{}, false, bad
	}
	size := int(binary.BigEndian.Uint32(b[n-4:]))
	if len(b) != n+size+8 || binary.BigEndian.Uint64(b[n+size:]) != crc64.Checksum(b[:n+size], crc64.MakeTable(crc64.ISO)) {
		return FillMark{}, false, bad
	}
	be, o := binary.BigEndian, len(fillMagic)
	copy(m.Replica[:], b[o:])
	m.TXID = be.Uint64(b[o+16:])
	m.State = lsr.State{Sum: lsr.Hash{Hi: be.Uint64(b[o+24:]), Lo: be.Uint64(b[o+32:])}, Pages: be.Uint32(b[o+40:]), PageSize: be.Uint32(b[o+44:])}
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
// not staged into the database. It holds the identity of the database file
// it was written for, and why.
func fullName(path string) string { return filepath.Join(path+"-replica", "full") }

// fileIdentity is what file a database file is, as the system knows it:
// its device and inode, on windows its volume and file index, and its
// birth time in nanoseconds since 1970, 0 when the file system keeps none.
// A file moved or copied over the name is another file, one overwritten in
// place is the same.
type fileIdentity struct {
	Dev, Ino uint64
	Birth    int64
}

// same says a and b are one file. A birth time counts when both have one:
// a new file can get the inode of one deleted.
func (a fileIdentity) same(b fileIdentity) bool {
	return a.Dev == b.Dev && a.Ino == b.Ino && (a.Birth == 0 || b.Birth == 0 || a.Birth == b.Birth)
}

// A fullMark is the mark of writeFullMark: the database file it was
// written for, where in the WAL staging ended, and why the next stage is a
// full copy.
type fullMark struct {
	file fileIdentity
	at   walPos
	why  string
}

// A walPos is where in the WAL staging ended: frames 1 to pos of the
// generation salt, cksum the checksum of frame pos. pos 0 says no frame was
// staged from the WAL.
type walPos struct {
	salt  [8]byte
	pos   uint32
	cksum [2]uint32
}

// writeFullMark writes the mark that the next stage of the database path is a
// full copy, for why, durably: a start that finds it, beside the same
// database file, stages a full copy, whatever the staged files and the WAL
// say, as long as the WAL holds what was staged from it, at (walCut). It
// is written whole under another name and then renamed: a mark there is
// whole.
func writeFullMark(path string, why error, at walPos) error {
	id, err := identify(path)
	if err != nil {
		return err
	}
	name := fullName(path)
	tmp := name + ".new"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(f, "file %d %d %d\nwal %x %d %d %d\n%s", id.Dev, id.Ino, id.Birth, at.salt, at.pos, at.cksum[0], at.cksum[1], why.Error())
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = renameFS(tmp, name)
	}
	if err != nil {
		os.Remove(tmp)
		return err
	}
	return syncDir(filepath.Dir(name))
}

// readFullMark reads the mark of writeFullMark: ok is false when there is
// none. A mark that does not read is an error: it is written whole, so
// something else changed it.
func readFullMark(path string) (m fullMark, ok bool, err error) {
	name := fullName(path)
	b, err := os.ReadFile(name)
	if errors.Is(err, fs.ErrNotExist) {
		return fullMark{}, false, nil
	} else if err != nil {
		return fullMark{}, false, err
	}
	line, rest, found := strings.Cut(string(b), "\n")
	walLine, why, found2 := strings.Cut(rest, "\n")
	if !found || !found2 {
		return fullMark{}, false, fmt.Errorf("capture: the mark of a full copy %s does not read: %q", name, b)
	}
	if _, err := fmt.Sscanf(line, "file %d %d %d", &m.file.Dev, &m.file.Ino, &m.file.Birth); err != nil {
		return fullMark{}, false, fmt.Errorf("capture: the mark of a full copy %s does not read: %q: %w", name, line, err)
	}
	var salt []byte
	if _, err := fmt.Sscanf(walLine, "wal %x %d %d %d", &salt, &m.at.pos, &m.at.cksum[0], &m.at.cksum[1]); err != nil || len(salt) != 8 {
		return fullMark{}, false, fmt.Errorf("capture: the mark of a full copy %s does not read: %q: %v", name, walLine, err)
	}
	m.at.salt = [8]byte(salt)
	m.why = why
	return m, true, nil
}

// of says the mark was written for the database file path, as it is now.
func (m fullMark) of(path string) (bool, error) {
	id, err := identify(path)
	if err != nil {
		return false, err
	}
	return m.file.same(id), nil
}

// dropFullMark removes the mark of writeFullMark, durably.
func dropFullMark(path string) error {
	if err := os.Remove(fullName(path)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return syncDir(filepath.Dir(fullName(path)))
}

// ReadStaged reads the header and the trailer of the staged file of txid
// of the database path, not checked.
func ReadStaged(path string, txid uint64) (StagedFile, error) {
	return readStaged(filepath.Join(StageDir(path), FileName(txid, txid)))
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

// readHeader reads the header of the staged file name.
func readHeader(name string) (lsr.Header, error) {
	f, err := os.Open(name)
	if err != nil {
		return lsr.Header{}, err
	}
	defer f.Close()
	h, err := lsr.ReadHeader(f)
	if err != nil {
		return lsr.Header{}, fmt.Errorf("the staged file %s: %w", name, err)
	}
	return h, nil
}

// dropKept removes the files of dir kept for a merge (KeptName): a start
// needs none of them. It also leaves one name of a staged file that a
// crash left with two (keepFS). It goes by the name alone: a file put at a
// kept name by hand while no process replicated, such as the last copy of
// another branch, goes too. Removing only files whose content the replica
// holds needs the SHA-256 of each level 0 file in the history, which the
// head does not hold yet: it comes with the protocol of sequential keys.
func dropKept(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), keptSuffix) {
			if err := remove(filepath.Join(dir, e.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}
