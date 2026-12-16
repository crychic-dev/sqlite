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
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/capture"
	"github.com/liustack/sqlite/replica/internal/lsr"
	"github.com/liustack/sqlite/replica/internal/s3"
)

// putHookStore is a store whose PUTs a test sees and changes: put, when
// set, runs before each PUT and says whether it goes to the store, and the
// error to answer after (nil for the store's answer). It counts the PUTs
// of each key.
type putHookStore struct {
	storeAPI
	mu   sync.Mutex
	puts map[string]int
	put  func(key string) (send bool, err error)
}

func (s *putHookStore) PutObject(ctx context.Context, key string, body io.ReaderAt, size int64, opt s3.PutOptions) (string, error) {
	s.mu.Lock()
	s.puts[key]++
	f := s.put
	s.mu.Unlock()
	send, err := true, error(nil)
	if f != nil {
		send, err = f(key)
	}
	if send {
		etag, perr := s.storeAPI.PutObject(ctx, key, body, size, opt)
		if perr != nil || err == nil {
			return etag, perr
		}
	}
	return "", err
}

// PutBytes is seen and changed as PutObject.
func (s *putHookStore) PutBytes(ctx context.Context, key string, b []byte, opt s3.PutOptions) (string, error) {
	s.mu.Lock()
	s.puts[key]++
	f := s.put
	s.mu.Unlock()
	send, err := true, error(nil)
	if f != nil {
		send, err = f(key)
	}
	if send {
		etag, perr := s.storeAPI.PutBytes(ctx, key, b, opt)
		if perr != nil || err == nil {
			return etag, perr
		}
	}
	return "", err
}

func (s *putHookStore) setPut(f func(key string) (bool, error)) {
	s.mu.Lock()
	s.put = f
	s.mu.Unlock()
}

func (s *putHookStore) count(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.puts[key]
}

func hookStore(t *testing.T, cfg config) (config, *putHookStore) {
	t.Helper()
	if cfg.mem == nil {
		t.Skip("changes the answers of the store in memory")
	}
	s := &putHookStore{storeAPI: cfg.api, puts: map[string]int{}}
	cfg.api = s
	return cfg, s
}

// A multipart upload of a level 0 file whose completion answered 404
// NoSuchUpload (its answer lost, then the upload gone): when the key holds
// the object, the upload went through. When the key holds nothing, the
// file goes up again (R3).
func TestMultipartNoSuchUpload(t *testing.T) {
	for _, landed := range []bool{true, false} {
		t.Run(fmt.Sprintf("landed=%v", landed), func(t *testing.T) {
			cfg, s := hookStore(t, testConfig(t))
			// Only Sync uploads: it meets the answer.
			cfg.manual = true
			name := filepath.Join(t.TempDir(), "x.db")
			r := newReplica(t, name, cfg)
			run(t, r.db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
			var once sync.Once
			s.setPut(func(key string) (bool, error) {
				fire := false
				if strings.Contains(key, "/log/") {
					once.Do(func() { fire = true })
				}
				if !fire {
					return true, nil
				}
				return landed, &s3.Error{Op: "PUT", Key: key, StatusCode: http.StatusNotFound, Code: "NoSuchUpload"}
			})
			syncNow(t, r)
			key := logKey(t, cfg, r.Status().Uploaded)
			want := 1
			if !landed {
				want = 2
			}
			if got := s.count(key); got != want {
				t.Errorf("%s put %d times, want %d", key, got, want)
			}
			sameAs(t, cfg, name)
		})
	}
}

// Writes of the head that fail send each staged file once: the objects
// count by their check reads, and the head that takes them in later names
// them as they went up.
func TestNoReupload(t *testing.T) {
	cfg, s := hookStore(t, testConfig(t))
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	s.setPut(func(key string) (bool, error) {
		if strings.HasSuffix(key, "/head") {
			return false, &s3.Error{Op: "PUT", Key: key, StatusCode: http.StatusServiceUnavailable, Code: "SlowDown"}
		}
		return true, nil
	})
	for i := range 3 {
		run(t, r.db, fmt.Sprintf("CREATE TABLE t%d(x)", i))
		syncNow(t, r)
		r.busy <- struct{}{}
		err := r.writeHead(context.Background())
		<-r.busy
		if err == nil {
			t.Fatal("a write of the head went through with every one failing")
		}
	}
	s.setPut(nil)
	writeHeadNow(t, r)
	end := r.Status().Uploaded
	if h := head(t, cfg); h.End.TXID != end {
		t.Fatalf("the head ends at TXID %d, the last counted is %d", h.End.TXID, end)
	}
	if end < 3 {
		t.Fatalf("the replica ends at TXID %d", end)
	}
	for txid := uint64(2); txid <= end; txid++ {
		if key := logKey(t, cfg, txid); s.count(key) != 1 {
			t.Errorf("%s put %d times", key, s.count(key))
		}
	}
	sameAs(t, cfg, name)
}

// An object counted is named by the head that takes it in as it went up,
// not as the staged file reads by then: the end of the staged file changed
// on the local disk in between, and the replica restores.
func TestNoReuploadStagedChanged(t *testing.T) {
	cfg, s := hookStore(t, testConfig(t))
	cfg.manual = true // only Sync uploads
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	run(t, r.db, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	s.setPut(func(key string) (bool, error) {
		if strings.HasSuffix(key, "/head") {
			return false, &s3.Error{Op: "PUT", Key: key, StatusCode: http.StatusServiceUnavailable, Code: "SlowDown"}
		}
		return true, nil
	})
	syncNow(t, r)
	s.setPut(nil)
	f, err := capture.ReadStaged(name, r.c.Durable())
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(f.Name)
	if err != nil {
		t.Fatal(err)
	}
	// A bit of the state after the file, in its trailer.
	b[len(b)-lsr.TrailerSize+8] ^= 1
	if err := os.WriteFile(f.Name, b, 0o644); err != nil {
		t.Fatal(err)
	}
	if g, err := capture.ReadStaged(name, r.c.Durable()); err != nil || g.Post == f.Post {
		t.Fatalf("the staged file reads %v, %v after the change", g.Post, err)
	}
	writeHeadNow(t, r)
	if h := head(t, cfg); h.End.TXID != r.Status().Uploaded {
		t.Fatalf("the head ends at TXID %d, the last counted is %d", h.End.TXID, r.Status().Uploaded)
	}
	sameAs(t, cfg, name)
}

// A snapshot whose upload hangs keeps no commit back: the work on the
// replica uploads it apart from the commit path, which writes the head
// round after round meanwhile (design 6.5).
func TestSnapshotDoesNotBlockCommits(t *testing.T) {
	cfg, s := hookStore(t, testConfig(t))
	cfg.Retention = time.Hour
	m := newMaintained(t, cfg)
	m.commit(0, time.Minute)
	m.clock.Add(time.Hour)
	run(t, m.r.db, "INSERT INTO t VALUES (1)")
	held, release := make(chan string, 1), make(chan struct{})
	s.setPut(func(key string) (bool, error) {
		if strings.Contains(key, "/9/") {
			held <- key
			<-release
		}
		return true, nil
	})
	done := make(chan error, 1)
	go func() {
		_, err := m.r.maintain(context.Background())
		done <- err
	}()
	select {
	case <-held:
	case err := <-done:
		t.Fatalf("the work on the replica uploaded no snapshot: %v", err)
	}
	for i := range 3 {
		run(t, m.r.db, fmt.Sprintf("INSERT INTO t VALUES (%d)", i))
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := m.r.Sync(ctx)
		cancel()
		if err != nil {
			close(release)
			t.Fatalf("Sync while the snapshot uploads: %v", err)
		}
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	sameAs(t, m.cfg, m.name)
}

// The tables of the level 0 files uploaded and confirmed keep only what a
// later version can need: an upload confirmed leaves the first, and a
// TXID merged into an L1 file leaves the second. A process that writes
// for months would grow them without end.
func TestUploadTablesShrink(t *testing.T) {
	m := newMaintained(t, testConfig(t))
	for i := range 120 {
		m.commit(i, 20*time.Second)
	}
	var tail, confirmed int
	if err := m.r.held(context.Background(), func() error {
		tail, confirmed = len(m.r.tail), len(m.r.confirmedL0s)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	end := m.r.Status().Uploaded
	t.Logf("end %d, tail %d, confirmed %d", end, tail, confirmed)
	// The head takes in the tail each minute.
	if tail > 10 {
		t.Fatalf("%d objects counted are not in the head, of %d TXIDs", tail, end)
	}
	// Commits every 20 seconds, merged each minute: a few TXIDs at most
	// are after the last L1 file.
	if confirmed > 10 {
		t.Fatalf("%d states confirmed are kept, of %d TXIDs", confirmed, end)
	}
	m.restores(end)
}

// summedStore checks that each PUT of a file of the replica gives the
// client the SHA-256 the upload checked, which is that of its bytes: the
// client signs the request with it and does not read the file to hash it.
type summedStore struct {
	storeAPI
	t       *testing.T
	checked atomic.Int64
}

func (s *summedStore) PutObject(ctx context.Context, key string, body io.ReaderAt, size int64, opt s3.PutOptions) (string, error) {
	if strings.Contains(key, "/e/") && strings.HasSuffix(key, ".lsr") || strings.Contains(key, "/log/") || strings.Contains(key, "/m/") {
		sb, ok := body.(s3.Summed)
		if !ok {
			s.t.Errorf("PUT %s: the body gives no SHA-256", key)
		} else {
			b := make([]byte, size)
			if _, err := body.ReadAt(b, 0); err != nil {
				s.t.Error(err)
			}
			got, ok := sb.SHA256(0, size)
			if !ok || got != sha256.Sum256(b) || opt.Metadata[metaSHA256] != hex.EncodeToString(got[:]) {
				s.t.Errorf("PUT %s: the body gives SHA-256 %x %v", key, got, ok)
			}
			s.checked.Add(1)
		}
	}
	return s.storeAPI.PutObject(ctx, key, body, size, opt)
}

// PutBytes checks that the SHA-256 the upload gives is that of the bytes
// it sends.
func (s *summedStore) PutBytes(ctx context.Context, key string, b []byte, opt s3.PutOptions) (string, error) {
	if !strings.Contains(key, "/log/") {
		return s.storeAPI.PutBytes(ctx, key, b, opt)
	}
	if opt.SHA256 == nil || *opt.SHA256 != sha256.Sum256(b) || opt.Metadata[metaSHA256] != hex.EncodeToString(opt.SHA256[:]) {
		s.t.Errorf("PUT %s: the SHA-256 given is not that of the bytes", key)
	}
	s.checked.Add(1)
	return s.storeAPI.PutBytes(ctx, key, b, opt)
}

func TestUploadGivesSHA256(t *testing.T) {
	cfg := testConfig(t)
	if cfg.mem == nil {
		t.Skip("looks at the PUTs of the store in memory")
	}
	s := &summedStore{storeAPI: cfg.api, t: t}
	cfg.api = s
	m := newMaintained(t, cfg)
	for i := range 6 {
		m.commit(i, 20*time.Second)
	}
	if s.checked.Load() < 7 {
		t.Fatalf("%d PUTs looked at", s.checked.Load())
	}
}

// pattern is size bytes that are a function of their offset.
type pattern int64

func (p pattern) ReadAt(b []byte, off int64) (int, error) {
	n := 0
	for ; n < len(b) && off+int64(n) < int64(p); n++ {
		x := uint64(off + int64(n))
		b[n] = byte(x*2654435761>>13) ^ byte(x>>9)
	}
	if n < len(b) {
		return n, io.EOF
	}
	return n, nil
}

// sumFile gives, in one read, the SHA-256 each request of the upload of a
// file is signed with: of the whole file in one PUT, of each part of
// s3.PartSize in parts, and of the bytes before the trailer and of the
// trailer, also with the end of a part inside the trailer.
func TestSumFile(t *testing.T) {
	for _, size := range []int64{lsr.HeaderSize + lsr.TrailerSize, 5 << 20, 2*s3.PartSize(1) + 10} {
		p := pattern(size)
		b := make([]byte, size)
		p.ReadAt(b, 0)
		s, err := sumFile(p, size)
		if err != nil {
			t.Fatal(err)
		}
		if s.whole != sha256.Sum256(b) || s.inner != sha256.Sum256(b[:size-32]) || s.tail != [32]byte(b[size-32:]) {
			t.Fatalf("%d bytes: the SHA-256 of the file or its trailer", size)
		}
		part := s3.PartSize(size)
		if size <= part {
			if sum, ok := s.SHA256(0, size); !ok || sum != s.whole {
				t.Fatalf("%d bytes in one PUT: %v", size, ok)
			}
			continue
		}
		for off := int64(0); off < size; off += part {
			n := min(part, size-off)
			if sum, ok := s.SHA256(off, n); !ok || sum != sha256.Sum256(b[off:off+n]) {
				t.Fatalf("%d bytes: the part from %d: %v", size, off, ok)
			}
		}
		if _, ok := s.SHA256(0, size); ok {
			t.Fatalf("%d bytes in parts: a SHA-256 of the whole as a request", size)
		}
	}
}

// A staged file whose bytes change after the upload checked them, before
// the PUT reads them, leaves no object of those bytes in the store: the
// request is signed with the SHA-256 checked, and the store refuses a body
// that does not have it. The next upload finds the file damaged, and a
// full copy follows.
func TestPutBodyBound(t *testing.T) {
	cfg := testConfig(t)
	cfg.manual = true
	cfg, cnt := countingStore(t, cfg)
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	run(t, r.db, "CREATE TABLE t(x)")
	syncNow(t, r)
	run(t, r.db, "INSERT INTO t VALUES (randomblob(4096))")
	if err := r.c.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	staged := stagedName(name, r.c.Durable())
	var changed atomic.Bool
	cnt.put.Store(new(func(key string) {
		if strings.Contains(key, "/log/") && changed.CompareAndSwap(false, true) {
			b, err := os.ReadFile(staged)
			if err != nil {
				t.Error(err)
				return
			}
			b[len(b)/2] ^= 0x10
			if err := os.WriteFile(staged, b, 0o644); err != nil {
				t.Error(err)
			}
		}
	}))
	r.Sync(context.Background())
	cnt.put.Store(nil)
	if !changed.Load() {
		t.Fatal("no file was changed")
	}
	syncNow(t, r)
	c, _, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range keys(t, cfg) {
		if !strings.HasSuffix(k, ".lsr") {
			continue
		}
		b, _, err := c.GetObject(context.Background(), k, 1<<30)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := lsr.Verify(bytes.NewReader(b)); err != nil {
			t.Fatalf("the store holds %s, which does not check: %v", k, err)
		}
	}
	sameAs(t, cfg, name)
}
