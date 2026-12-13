// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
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
				if strings.Contains(key, "/0/") {
					once.Do(func() { fire = true })
				}
				if !fire {
					return true, nil
				}
				return landed, &s3.Error{Op: "PUT", Key: key, StatusCode: http.StatusNotFound, Code: "NoSuchUpload"}
			})
			syncNow(t, r)
			key := l0Key(t, cfg, r.Status().Uploaded)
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

// Writes of the head that fail round after round send each level 0 file
// once: the rounds after write the head again, over the files uploaded.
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
		if err := r.Sync(context.Background()); err == nil {
			t.Fatal("Sync with every write of the head failing returned nil")
		}
	}
	s.setPut(nil)
	syncNow(t, r)
	end := r.Status().Uploaded
	if end < 3 {
		t.Fatalf("the replica ends at TXID %d", end)
	}
	for txid := uint64(2); txid <= end; txid++ {
		if key := l0Key(t, cfg, txid); s.count(key) != 1 {
			t.Errorf("%s put %d times", key, s.count(key))
		}
	}
	sameAs(t, cfg, name)
}

// A level 0 file uploaded in a round whose write of the head failed is
// named by a later round as it was uploaded, not as the staged file reads
// by then: the end of the staged file changed on the local disk in
// between, and the replica restores.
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
	if err := r.Sync(context.Background()); err == nil {
		t.Fatal("Sync with every write of the head failing returned nil")
	}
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
	if err := r.Sync(context.Background()); err != nil {
		t.Fatalf("Sync: %v", err)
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
	var uploaded, confirmed int
	if err := m.r.held(context.Background(), func() error {
		uploaded, confirmed = len(m.r.uploaded), len(m.r.confirmed)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	end := m.r.Status().Uploaded
	t.Logf("end %d, uploaded %d, confirmed %d", end, uploaded, confirmed)
	if uploaded != 0 {
		t.Fatalf("%d level 0 files uploaded and confirmed are still in the table", uploaded)
	}
	// Commits every 20 seconds, merged each minute: a few TXIDs at most
	// are after the last L1 file.
	if confirmed > 10 {
		t.Fatalf("%d states confirmed are kept, of %d TXIDs", confirmed, end)
	}
	m.restores(end)
}
