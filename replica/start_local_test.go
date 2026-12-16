// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/csqlite"
	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/lsr"
)

// The tests of what a start does with the database and its staging folder
// (design 6.1, 6.2): it goes on from the end of the replica where the staged
// files and the database prove it, stages a full copy where nothing does,
// and never removes a staged file the replica does not hold: those go
// aside.

// stageDir is the staging folder of the database name.
func stageDir(name string) string { return capture.StageDir(name) }

// stagedName is the path of the staged file of txid of the database name.
func stagedName(name string, txid uint64) string {
	return filepath.Join(stageDir(name), capture.FileName(txid, txid))
}

// stagedOrKept is the staged file of txid of the database name, under its
// kept name when it has that one: a file a head names that a merge reads.
func stagedOrKept(t *testing.T, name string, txid uint64) string {
	t.Helper()
	f := stagedName(name, txid)
	if _, err := os.Stat(f); errors.Is(err, os.ErrNotExist) {
		return capture.KeptName(f)
	} else if err != nil {
		t.Fatal(err)
	}
	return f
}

// asideFiles are the files in the folders aside of the database name, by
// base name.
func asideFiles(t *testing.T, name string) []string {
	t.Helper()
	var files []string
	dirs, err := os.ReadDir(filepath.Join(name+"-replica", "aside"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		t.Fatal(err)
	}
	for _, d := range dirs {
		list, err := os.ReadDir(filepath.Join(filepath.Join(name+"-replica", "aside"), d.Name()))
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range list {
			files = append(files, f.Name())
		}
	}
	slices.Sort(files)
	return files
}

// branch writes the staged file to: src with the bytes of its first page
// changed, and the same header and states: a file of another branch whose
// ends are the ones of src.
func branch(t *testing.T, src, to string) {
	t.Helper()
	b, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	d, err := lsr.NewDecoder(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	h := d.Header()
	var out bytes.Buffer
	enc, err := lsr.NewEncoder(&out, h)
	if err != nil {
		t.Fatal(err)
	}
	first := true
	for {
		p, err := d.Next()
		if err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		data := bytes.Clone(p.Data)
		if first && !h.Full {
			data[len(data)-1] ^= 0xff
			first = false
		}
		if err := enc.WritePage(p.Pgno, data); err != nil {
			t.Fatal(err)
		}
	}
	s, err := d.Summary()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := enc.Finish(s.Post.Sum); err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(out.Bytes(), b) {
		t.Fatal("the branch is the same file")
	}
	if err := os.WriteFile(to, out.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

// reencode writes the staged file to: src with its header changed by edit,
// its pages and states as they are.
func reencode(t *testing.T, src, to string, edit func(*lsr.Header)) {
	t.Helper()
	b, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	d, err := lsr.NewDecoder(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	h := d.Header()
	edit(&h)
	var out bytes.Buffer
	enc, err := lsr.NewEncoder(&out, h)
	if err != nil {
		t.Fatal(err)
	}
	for {
		p, err := d.Next()
		if err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		if err := enc.WritePage(p.Pgno, p.Data); err != nil {
			t.Fatal(err)
		}
	}
	s, err := d.Summary()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := enc.Finish(s.Post.Sum); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(to, out.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

// saveDB keeps the files of the database name, closed, and gives what
// puts them back, as a power loss that keeps none of what came after, or a
// copy put back, would.
func saveDB(t *testing.T, name string) func() {
	t.Helper()
	saved := map[string][]byte{}
	for _, suffix := range []string{"", "-wal"} {
		b, err := os.ReadFile(name + suffix)
		if errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil {
			t.Fatal(err)
		}
		saved[suffix] = b
	}
	return func() {
		t.Helper()
		for _, suffix := range []string{"", "-wal", "-shm"} {
			if err := os.Remove(name + suffix); err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
			if b, ok := saved[suffix]; ok {
				if err := os.WriteFile(name+suffix, b, 0o644); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
}

// failClose closes r with the store down, so that what was staged stays
// staged and not uploaded. The test takes the store down before the writes
// that must stay staged, else the uploader may send them first.
func failClose(t *testing.T, cnt *counter, r *testReplica) {
	t.Helper()
	was := closeTime
	closeTime = time.Second
	defer func() { closeTime = was }()
	cnt.down.Store(1)
	defer cnt.down.Store(0)
	if err := r.Close(); err == nil {
		t.Fatal("Close uploaded what it staged")
	}
}

// A database put back at the end of the replica, as a power loss under
// synchronous=NORMAL that stops exactly there leaves it, finds a staged
// file after the end that was never uploaded: the start goes on from the
// end, and the file goes aside, never removed (design 9.3 step 0, item 1).
func TestRestartAtEndKeepsUnuploaded(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	r := newReplica(t, name, cfg)
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	end := head(t, cfg).End.TXID
	putBack := saveDB(t, name)
	r = newReplica(t, name, cfg)
	cnt.down.Store(1) // what follows stays staged
	run(t, r.db, "INSERT INTO t VALUES (2)")
	failClose(t, cnt, r)
	if _, err := os.Stat(stagedName(name, end+1)); err != nil {
		t.Fatalf("the staged file after the end: %v", err)
	}
	putBack()

	var got events
	r = newReplica(t, name, cfg.with(OnEvent(got.add)))
	if files := asideFiles(t, name); !slices.Contains(files, capture.FileName(end+1, end+1)) {
		t.Fatalf("aside %v, want the file of TXID %d", files, end+1)
	}
	if e := got.wait(t, EventMovedAside); e.Dir == "" || len(e.Moved) != 1 ||
		e.Moved[0].Name != capture.FileName(end+1, end+1) || e.Moved[0].Why == "" {
		t.Fatalf("the event of the move: %+v", e)
	}
	if r.c.FullCopies() != 0 {
		t.Errorf("%d full copies", r.c.FullCopies())
	}
	run(t, r.db, "INSERT INTO t VALUES (3)")
	syncNow(t, r)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	sameAs(t, cfg, name)
}

// A staged file of the replica from before the end whose bytes are not
// those the replica holds, of another branch, is not removed once the
// start goes on: it goes aside (item 3).
func TestGoOnKeepsUnprovenOlder(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	r := newReplica(t, name, cfg)
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	older := r.Status().Uploaded
	saved := filepath.Join(t.TempDir(), "older.lsr")
	if b, err := os.ReadFile(stagedName(name, older)); err != nil {
		t.Fatal(err)
	} else if err := os.WriteFile(saved, b, 0o644); err != nil {
		t.Fatal(err)
	}
	run(t, r.db, "INSERT INTO t VALUES (2)")
	syncNow(t, r)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	// Only the file of the end stays staged, the start of the chain: a
	// file of another branch at the TXID before beside it.
	other := stagedName(name, older)
	if _, err := os.Stat(other); err == nil {
		t.Fatalf("the file of TXID %d is still staged", older)
	}
	branch(t, saved, other)
	r = newReplica(t, name, cfg)
	run(t, r.db, "INSERT INTO t VALUES (3)")
	syncNow(t, r)
	run(t, r.db, "INSERT INTO t VALUES (4)")
	syncNow(t, r)
	if got := asideFiles(t, name); !slices.Contains(got, filepath.Base(other)) {
		t.Fatalf("aside %v, want %s", got, filepath.Base(other))
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	sameAs(t, cfg, name)
}

// A start that fills an empty database removes no staged file of TXIDs up
// to the end that the replica does not hold, and uploads none after it:
// they are not of the database restored (item 4).
func TestFillKeepsUnprovenStaged(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	r := newReplica(t, name, cfg)
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	writeHeadNow(t, r)
	end := r.Status().Uploaded
	cnt.down.Store(1) // what follows stays staged
	run(t, r.db, "INSERT INTO t VALUES (2)")
	failClose(t, cnt, r)
	// A file of another branch at the end, and the file after the end
	// never uploaded.
	if err := os.Rename(stagedOrKept(t, name, end), stagedName(name, end)+".x"); err != nil {
		t.Fatal(err)
	}
	branch(t, stagedName(name, end)+".x", stagedName(name, end))
	os.Remove(stagedName(name, end) + ".x")
	for _, suffix := range []string{"", "-wal", "-shm"} {
		os.Remove(name + suffix)
	}
	before := head(t, cfg).End.TXID
	r = newReplica(t, name, cfg.with(RestoreIfEmpty()))
	if r.Status().Restores != 1 {
		t.Fatalf("%d restores", r.Status().Restores)
	}
	if h := head(t, cfg); h.End.TXID != before {
		t.Errorf("the fill uploaded staged files: the end went from %d to %d", before, h.End.TXID)
	}
	got := asideFiles(t, name)
	for _, txid := range []uint64{end, end + 1} {
		if !slices.Contains(got, capture.FileName(txid, txid)) {
			t.Errorf("aside %v, want the file of TXID %d", got, txid)
		}
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
}

// Files of another replica, of another branch, damaged or not readable,
// in the staging folder, do not stop a start: they go aside, none is
// uploaded and none removed (design 6.10 TestStageNotThisDB).
func TestStageNotThisDB(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	r := newReplica(t, name, cfg)
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	end := r.Status().Uploaded
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	foreign := filepath.Join(stageDir(name), capture.FileName(end+5, end+5))
	b, err := os.ReadFile(stagedName(name, end))
	if err != nil {
		t.Fatal(err)
	}
	// Another replica: the header names another (the file fails its
	// checks too, and goes aside all the same).
	b[20] ^= 1
	if err := os.WriteFile(foreign, b, 0o644); err != nil {
		t.Fatal(err)
	}
	unreadable := filepath.Join(stageDir(name), "notes.txt")
	if err := os.WriteFile(unreadable, []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}
	cut := filepath.Join(stageDir(name), capture.FileName(end+7, end+7))
	if err := os.WriteFile(cut, b[:100], 0o644); err != nil {
		t.Fatal(err)
	}
	r = newReplica(t, name, cfg)
	got := asideFiles(t, name)
	for _, f := range []string{foreign, unreadable, cut} {
		if !slices.Contains(got, filepath.Base(f)) {
			t.Errorf("aside %v, want %s", got, filepath.Base(f))
		}
	}
	run(t, r.db, "INSERT INTO t VALUES (2)")
	syncNow(t, r)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	sameAs(t, cfg, name)
}

// The last staged file damaged stops no start: it goes aside. The
// database goes on from the file of T when the WAL proves it, and with no
// file at T nothing proves it goes on from the end: it follows as a full
// copy (item 16).
func TestStartCorruptLastStagedFullCopy(t *testing.T) {
	for _, tc := range []struct {
		name  string
		noT   bool
		fulls int
	}{
		{"goes on from T", false, 0},
		{"no file at T", true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, cnt := countingStore(t, testConfig(t))
			name := filepath.Join(t.TempDir(), "app.db")
			setUp(t, name)
			r := newReplica(t, name, cfg)
			run(t, r.db, "INSERT INTO t VALUES (1)")
			syncNow(t, r)
			writeHeadNow(t, r)
			end := r.Status().Uploaded
			cnt.down.Store(1) // what follows stays staged
			run(t, r.db, "INSERT INTO t VALUES (2)")
			failClose(t, cnt, r)
			f := stagedName(name, end+1)
			b, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			b[len(b)/2] ^= 0xff
			if err := os.WriteFile(f, b, 0o644); err != nil {
				t.Fatal(err)
			}
			if tc.noT {
				if err := os.Remove(stagedOrKept(t, name, end)); err != nil {
					t.Fatal(err)
				}
			}
			r = newReplica(t, name, cfg)
			if r.c.FullCopies() != tc.fulls {
				t.Errorf("%d full copies, want %d", r.c.FullCopies(), tc.fulls)
			}
			if got := asideFiles(t, name); !slices.Contains(got, filepath.Base(f)) {
				t.Errorf("aside %v, want %s", got, filepath.Base(f))
			}
			syncNow(t, r)
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
			sameAs(t, cfg, name)
		})
	}
}

// A staged file in the middle of the chain whose ends read right and whose
// pages do not is found at the start, not at its upload: the chain ends
// before it, and nothing after it is uploaded. It goes aside with the files
// after it, and the database, which nothing proves goes on from the end,
// follows it as a full copy (item 23).
func TestUncheckedMiddleCannotBridgeBranches(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	r := newReplica(t, name, cfg)
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	end := r.Status().Uploaded
	cnt.down.Store(1) // what follows stays staged
	for range 3 {
		run(t, r.db, "INSERT INTO t VALUES (randomblob(3000))")
		if err := r.c.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	failClose(t, cnt, r)
	mid := stagedName(name, end+2)
	b, err := os.ReadFile(mid)
	if err != nil {
		t.Fatal(err)
	}
	b[lsr.HeaderSize+40] ^= 0xff
	if err := os.WriteFile(mid, b, 0o644); err != nil {
		t.Fatal(err)
	}
	var got events
	r = newReplica(t, name, cfg.with(OnEvent(got.add)))
	files := asideFiles(t, name)
	for _, txid := range []uint64{end + 2, end + 3} {
		if !slices.Contains(files, capture.FileName(txid, txid)) {
			t.Errorf("aside %v, want the file of TXID %d", files, txid)
		}
	}
	syncNow(t, r)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	got.mu.Lock()
	defer got.mu.Unlock()
	for _, e := range got.all {
		if e.Kind == EventFullCopy && strings.Contains(e.Err.Error(), "damaged") {
			t.Errorf("a damaged file found at its upload: %v", e.Err)
		}
	}
	if h := head(t, cfg); h.End.TXID != end+1 {
		t.Errorf("the end is TXID %d, want the full copy at %d", h.End.TXID, end+1)
	}
	sameAs(t, cfg, name)
}

// A kept file whose name says it was uploaded and whose bytes are not
// those the replica holds goes aside, never removed: the name proves
// nothing (TestKeptNameDoesNotProveForeignBranch). One whose bytes are
// the replica's is removed (TestStartDeletesMatchingKept).
func TestKeptNameDoesNotProveForeignBranch(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	r := newReplica(t, name, cfg)
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	run(t, r.db, "INSERT INTO t VALUES (2)")
	syncNow(t, r)
	end := r.Status().Uploaded
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	foreign := capture.KeptName(stagedName(name, end))
	branch(t, stagedName(name, end), foreign)
	r = newReplica(t, name, cfg)
	if got := asideFiles(t, name); !slices.Contains(got, filepath.Base(foreign)) {
		t.Fatalf("aside %v, want %s", got, filepath.Base(foreign))
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestStartDeletesMatchingKept(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	r := newReplica(t, name, cfg)
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	end := r.Status().Uploaded
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(stagedName(name, end))
	if err != nil {
		t.Fatal(err)
	}
	kept := capture.KeptName(stagedName(name, end))
	if err := os.WriteFile(kept, b, 0o644); err != nil {
		t.Fatal(err)
	}
	r = newReplica(t, name, cfg)
	if _, err := os.Stat(kept); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the kept file the replica holds: %v", err)
	}
	if got := asideFiles(t, name); len(got) != 0 {
		t.Errorf("aside %v", got)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
}

// A copy of an earlier state put back in place of the database, not by
// Restore, does not stop the start: the database goes after the end as a
// full copy, which says why, and the latest state of the replica is that
// copy (design 6.10 TestOldCopyPutBack).
func TestOldCopyPutBack(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	r := newReplica(t, name, cfg)
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	putBack := saveDB(t, name)
	r = newReplica(t, name, cfg)
	run(t, r.db, "INSERT INTO t VALUES (2)")
	syncNow(t, r)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	end := head(t, cfg).End.TXID
	putBack()
	var full []Event
	r = newReplica(t, name, cfg.with(OnEvent(func(e Event) {
		if e.Kind == EventFullCopy {
			full = append(full, e)
		}
	})))
	syncNow(t, r)
	if got := r.Status().Uploaded; got != end+1 {
		t.Errorf("uploaded to TXID %d, want the full copy at %d", got, end+1)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if len(full) != 1 || full[0].Err == nil || !strings.Contains(full[0].Err.Error(), "does not go on") {
		t.Errorf("full copies told: %v", full)
	}
	sameAs(t, cfg, name)
}

// A staging folder removed while the database had commits not uploaded
// does not stop the start: the database goes after the end as a full copy
// (design 6.10 TestStagingLost).
func TestStagingLost(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	r := newReplica(t, name, cfg)
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	writeHeadNow(t, r)
	end := r.Status().Uploaded
	cnt.down.Store(1) // what follows stays staged
	run(t, r.db, "INSERT INTO t VALUES (2)")
	failClose(t, cnt, r)
	if err := os.RemoveAll(stageDir(name)); err != nil {
		t.Fatal(err)
	}
	r = newReplica(t, name, cfg)
	if r.c.FullCopies() != 1 {
		t.Errorf("%d full copies", r.c.FullCopies())
	}
	syncNow(t, r)
	if got := r.Status().Uploaded; got != end+1 {
		t.Errorf("uploaded to TXID %d, want the full copy at %d", got, end+1)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	sameAs(t, cfg, name)
}

// A new replica, restarted before the program first changed its schema,
// has an empty database at the end of the replica: the start goes on from
// it, and restores nothing (design 6.10 TestEmptyAtTNoOption).
func TestEmptyAtTNoOption(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	r := newReplica(t, name, cfg)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	r = newReplica(t, name, cfg)
	if n := r.Status().Restores; n != 0 {
		t.Errorf("%d restores of an empty database at the end", n)
	}
	run(t, r.db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	sameAs(t, cfg, name)
}

// A restart after the replica idled past the merge of its level 0 files
// and their 30 minutes, or past Retention, proves the staged file of its
// end by its bytes: maintenance keeps the level 0 file of the end named.
// No file goes aside, and the start goes on with no full copy.
func TestRestartAfterIdleKeepsChainOrigin(t *testing.T) {
	for _, idle := range []time.Duration{31 * time.Minute, 26 * time.Hour} {
		t.Run(idle.String(), func(t *testing.T) {
			m := newMaintained(t, testConfig(t))
			for i := range 5 {
				m.commit(i, time.Second)
			}
			end := m.r.Status().Uploaded
			for passed := time.Duration(0); passed < idle; passed += time.Minute {
				m.clock.Add(time.Minute)
				m.maintain()
			}
			if err := m.r.Close(); err != nil {
				t.Fatal(err)
			}
			var got events
			r := newReplica(t, m.name, m.cfg.with(OnEvent(got.add)))
			if n := r.c.FullCopies(); n != 0 {
				t.Errorf("%d full copies", n)
			}
			if files := asideFiles(t, m.name); len(files) != 0 {
				t.Errorf("moved aside: %v", files)
			}
			run(t, r.db, "INSERT INTO t VALUES (1)")
			syncNow(t, r)
			if got := r.Status().Uploaded; got != end+1 {
				t.Errorf("the write after the restart is TXID %d, want %d", got, end+1)
			}
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
			if slices.Contains(got.kinds(), EventMovedAside) {
				t.Errorf("events %v", got.kinds())
			}
			sameAs(t, m.cfg, m.name)
		})
	}
}

// A new replica, at a new path, finds staged files of the replica before
// that were never uploaded: they go aside, never removed (design 9.3 step
// 0, item 5).
func TestCreateKeepsForeignStaged(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	r := newReplica(t, name, cfg)
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	end := r.Status().Uploaded
	cnt.down.Store(1) // what follows stays staged
	run(t, r.db, "INSERT INTO t VALUES (2)")
	failClose(t, cnt, r)
	if _, err := os.Stat(stagedName(name, end+1)); err != nil {
		t.Fatalf("the staged file after the end: %v", err)
	}

	to := moved(t, cfg, "new")
	var got events
	r = newReplica(t, name, to.with(OnEvent(got.add)))
	if files := asideFiles(t, name); !slices.Contains(files, capture.FileName(end+1, end+1)) {
		t.Fatalf("aside %v, want the file of TXID %d", files, end+1)
	}
	if e := got.wait(t, EventMovedAside); e.Dir == "" || !slices.ContainsFunc(e.Moved, func(m MovedFile) bool { return m.Name == capture.FileName(end+1, end+1) }) {
		t.Fatalf("event %+v", e)
	}
	syncNow(t, r)
	if txid := sameAs(t, to, name); txid != 1 {
		t.Fatalf("the new replica ends at TXID %d, want 1", txid)
	}
}

// A disk with files staged for another replica starts a new one at an
// empty path, and another machine makes its replica there first: the head
// of this one is refused (412), and the disk, empty, takes the other
// replica over (RestoreIfEmpty). Its staging folder was not touched before
// the head of its replica was confirmed, so what the start decides holds
// to the files there: the old file goes aside once, as of another replica,
// and the first file of the replica that was never made goes aside too,
// never removed: it may be the only copy of the database (item 21).
func TestCreateRaceKeepsStage(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	// An empty database, and the file of TXID 1 of a first replica staged.
	r := newReplica(t, name, cfg)
	syncNow(t, r)
	first := [16]byte(head(t, cfg).Replica)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	old, err := os.ReadFile(stagedName(name, 1))
	if err != nil {
		t.Fatal(err)
	}

	to := moved(t, cfg, "race")
	toA, cnt := countingStore(t, to.with(RestoreIfEmpty()))
	var once sync.Once
	cnt.put.Store(new(func(key string) {
		if strings.Contains(key, "/e/") {
			once.Do(func() {
				// The other machine makes its replica as this one uploads
				// the snapshot of its own.
				newReplica(t, filepath.Join(t.TempDir(), "app.db"), to)
			})
		}
	}))
	r = newReplica(t, name, toA)
	cnt.put.Store(nil)
	other := [16]byte(head(t, to).Replica)
	if other == first {
		t.Fatal("the other machine has the replica of the first")
	}
	replicaOf := func(path string) [16]byte {
		t.Helper()
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		st, err := f.Stat()
		if err != nil {
			t.Fatal(err)
		}
		h, _, err := lsr.ReadEnds(f, st.Size())
		if err != nil {
			t.Fatal(err)
		}
		return h.Replica
	}
	var aside, unmade int
	err = filepath.WalkDir(capture.AsideDir(name), func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if r := replicaOf(path); !bytes.Equal(b, old) && (r == first || r == other) {
			t.Errorf("aside: %s, of replica %x, not the file staged before", path, r)
		} else if !bytes.Equal(b, old) {
			unmade++
		}
		aside++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if aside != 2 || unmade != 1 {
		t.Errorf("%d files aside, %d of the replica never made, want the one staged before and the first of the replica never made", aside, unmade)
	}
	list, err := os.ReadDir(stageDir(name))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range list {
		if got := replicaOf(filepath.Join(stageDir(name), e.Name())); got != other {
			t.Errorf("staged %s of replica %x, want %x", e.Name(), got, other)
		}
	}
	syncNow(t, r)
	sameAs(t, to, name)
}

// A restart compares each staged file of a TXID up to the end with the
// object the replica names, one HEAD of the store for each. A HEAD that
// fails leaves the file as it is: the start goes on, and a later start
// judges it.
func TestStartKeptFilesHeads(t *testing.T) {
	cfg, cnt := countingStore(t, testConfig(t))
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	r := newReplica(t, name, cfg)
	const n = 20
	for i := range n {
		run(t, r.db, fmt.Sprintf("INSERT INTO t VALUES (%d)", i))
		syncNow(t, r)
	}
	end := r.Status().Uploaded
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	h := head(t, cfg)
	_, path, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	layout := history.Layout{Path: path, Replica: h.Replica}
	// The staged files of TXIDs up to the end the replica names a level 0
	// object for, by the key of that object.
	staged := map[string]string{}
	for txid := uint64(1); txid <= end; txid++ {
		for _, file := range []string{stagedName(name, txid), capture.KeptName(stagedName(name, txid))} {
			if _, err := os.Stat(file); errors.Is(err, os.ErrNotExist) {
				continue
			} else if err != nil {
				t.Fatal(err)
			}
			for _, run := range h.Runs {
				if run.Has(txid) {
					staged[layout.Log(run.Lo+txid-run.TXID)] = filepath.Base(file)
				}
			}
		}
	}
	if len(staged) < n/2 {
		t.Fatalf("%d staged files up to TXID %d the replica names, want %d or more", len(staged), end, n/2)
	}
	failKey := ""
	for k := range staged {
		if strings.HasSuffix(staged[k], ".kept") {
			failKey = k
			break
		}
	}
	if failKey == "" {
		t.Fatalf("no kept file among %v", staged)
	}
	// It lost its kept name, as in a crash before the rename: a run counts
	// such a file by its TXID, unless the start left it unproven.
	kept := staged[failKey]
	staged[failKey] = strings.TrimSuffix(kept, ".kept")
	if err := os.Rename(filepath.Join(stageDir(name), kept), filepath.Join(stageDir(name), staged[failKey])); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	heads := map[string]int{}
	f := func(key string) bool {
		mu.Lock()
		defer mu.Unlock()
		heads[key]++
		return strings.HasSuffix(key, failKey)
	}
	cnt.head.Store(&f)
	r = newReplica(t, name, cfg)
	cnt.head.Store(nil)
	for k := range staged {
		found := false
		for key := range heads {
			found = found || strings.HasSuffix(key, k)
		}
		if !found {
			t.Errorf("no HEAD of %s", k)
		}
	}
	if len(heads) != len(staged) {
		t.Errorf("HEADs of %d objects, want %d: %v", len(heads), len(staged), heads)
	}
	unproven := filepath.Join(stageDir(name), staged[failKey])
	if _, err := os.Stat(unproven); err != nil {
		t.Fatalf("the file whose HEAD failed: %v", err)
	}
	if got := asideFiles(t, name); len(got) != 0 {
		t.Errorf("aside %v", got)
	}
	run(t, r.db, "INSERT INTO t VALUES (-1)")
	syncNow(t, r)
	if _, err := os.Stat(unproven); err != nil {
		t.Fatalf("the file whose HEAD failed, after an upload: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	// The next start proves it, and removes it.
	r = newReplica(t, name, cfg)
	if _, err := os.Stat(unproven); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the file proven at the next start: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
}

// A damaged staged file of the replica before does not stop a start that
// makes a new replica: it goes aside with the other files of that replica
// before anything counts the staging (design 5.9).
func TestNewReplicaDamagedOldStaged(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	r := newReplica(t, name, cfg)
	run(t, r.db, "INSERT INTO t VALUES (1)")
	syncNow(t, r)
	end := r.Status().Uploaded
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	bad := stagedName(name, end+1)
	if err := os.WriteFile(bad, []byte("not a staged file"), 0o644); err != nil {
		t.Fatal(err)
	}
	r = newReplica(t, name, moved(t, cfg, "new"))
	if got := asideFiles(t, name); !slices.Contains(got, filepath.Base(bad)) {
		t.Fatalf("aside %v, want %s", got, filepath.Base(bad))
	}
	run(t, r.db, "INSERT INTO t VALUES (2)")
	syncNow(t, r)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
}

// A staging folder removed while the database file was checkpointed to
// the end of the replica, and its WAL still holds the frames of that end
// and of a commit after it: the file of the end is gone, and with it what
// says where in the WAL the end is. Nothing proves the database goes on
// from the end, and it goes after it as a full copy, not as the frames of
// the WAL from its start.
func TestNoProofWithoutFileAtT(t *testing.T) {
	cfg := testConfig(t)
	name := filepath.Join(t.TempDir(), "app.db")
	setUp(t, name)
	r := newReplica(t, name, cfg)
	run(t, r.db, "INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (2)")
	syncNow(t, r)
	end := r.Status().Uploaded
	// A reader of the end keeps the WAL from starting over: the
	// checkpoint of Close copies it into the database file, and the
	// commit after goes on in the same WAL.
	reader, err := csqlite.Open(name, csqlite.OpenReadWrite|csqlite.OpenNoMutex, "")
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if err := beginRead(reader); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if got := head(t, cfg).End.TXID; got != end {
		t.Fatalf("the end is TXID %d, want %d", got, end)
	}
	before := walFrames(t, name)
	outside(t, name, "INSERT INTO t VALUES (3)")
	after := walFrames(t, name)
	keep := saveDB(t, name)
	if err := reader.Exec("ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	reader.Close()
	keep()
	if before == 0 || after <= before {
		t.Fatalf("the WAL holds %d frames, then %d after the commit: want the frames of the end, and more", before, after)
	}
	at, _ := restoreTo(t, cfg, restoreAt{TXID: end})
	if a, b := readFile(t, at), readFile(t, name); !bytes.Equal(a, b) {
		t.Fatalf("the database file (%d bytes) is not the end of the replica (%d bytes)", len(b), len(a))
	}
	if err := os.RemoveAll(stageDir(name)); err != nil {
		t.Fatal(err)
	}

	var got events
	r = newReplica(t, name, cfg.with(OnEvent(got.add)))
	if n := r.c.FullCopies(); n != 1 {
		t.Errorf("%d full copies, want 1: events %v", n, got.String())
	}
	syncNow(t, r)
	if s := r.Status().Uploaded; s != end+1 {
		t.Errorf("uploaded to TXID %d, want the full copy at %d", s, end+1)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	sameAs(t, cfg, name)
}

// walFrames is the number of frames in the WAL of the database name.
func walFrames(t *testing.T, name string) int64 {
	t.Helper()
	st, err := os.Stat(name + "-wal")
	if err != nil {
		t.Fatal(err)
	}
	return (st.Size() - 32) / (4096 + 24)
}

// readFile is the content of the file name.
func readFile(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
