// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"iter"
	"log"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/liustack/sqlite"
	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/s3"
	"github.com/liustack/sqlite/replica/internal/s3mem"
	"github.com/liustack/sqlite/replica/internal/s3test"
)

func TestMain(m *testing.M) {
	// MinIO and the store in memory need no gap between two writes of one
	// key, as R2 does: a store given by S3_TEST_ENDPOINT keeps it.
	if os.Getenv("S3_TEST_ENDPOINT") == "" {
		headSleep = shortSleep
	}
	if name := os.Getenv(killEnvDB); name != "" {
		os.Exit(killHelper(name, os.Getenv(killEnvURL)))
	}
	if name := os.Getenv(shellEnv); name != "" {
		os.Exit(shellHelper(name))
	}
	if os.Getenv(procEnv) != "" {
		os.Exit(procHelper())
	}
	if name := os.Getenv(syncEnvDB); name != "" {
		os.Exit(syncHelper(name, os.Getenv(syncEnvURL)))
	}
	code := m.Run()
	s3test.Stop()
	os.Exit(code)
}

// config is what a test replicates with: the Store, the options, and the
// settings only tests have.
type config struct {
	URL          string
	Credentials  CredentialsProvider
	AllowHTTP    bool
	SyncInterval time.Duration
	Retention    time.Duration
	StagingLimit int64
	// OnError gets each error of the background, as it is logged.
	OnError func(error)
	// DSN opens the database, "file:<name>?<DSN>", when not "".
	DSN string
	// Options are given to Start after the others.
	Options []Option

	// mem is the store in memory the test runs on, nil on a store of S3,
	// and api what the replicator sends its requests to: mem, or a
	// wrapper of it.
	mem *s3mem.Store
	api storeAPI

	checkpointFrames uint32
	manual           bool
	// schedule changes when the work on the replica runs, and maintHook
	// what it changes in a version (options.schedule, options.maintHook).
	schedule  func(*schedule)
	maintHook func(*history.Meta)
}

func (c config) store() Store {
	s := Store{URL: c.URL, Credentials: c.Credentials, AllowHTTP: c.AllowHTTP}
	if c.api != nil {
		s.mem = c.api
	}
	return s
}

func (c config) options() []Option {
	opts := []Option{func(o *options) {
		o.checkpointFrames, o.manual, o.onError = c.checkpointFrames, c.manual, c.OnError
		o.schedule, o.maintHook = c.schedule, c.maintHook
	}}
	if c.SyncInterval > 0 {
		opts = append(opts, SyncInterval(c.SyncInterval))
	}
	if c.Retention > 0 {
		opts = append(opts, Retention(c.Retention))
	}
	if c.StagingLimit > 0 {
		opts = append(opts, StagingLimit(c.StagingLimit))
	}
	return append(opts, c.Options...)
}

// with is c with opts given to Start too.
func (c config) with(opts ...Option) config {
	c.Options = append(append([]Option(nil), c.Options...), opts...)
	return c
}

// testConfig is a config for a replica of its own on the test store, which
// stages nothing in the background: the tests call Sync. The work on the
// replica is quiet: the tests of it set a schedule of their own. The store is the
// one of package s3test when one is set, else a store in memory. t ends as
// the end of its process would (processEnds).
func testConfig(t testing.TB) config {
	t.Helper()
	processEnds(t)
	cfg := config{
		SyncInterval: time.Hour,
		OnError:      func(err error) { t.Logf("replica: %v", err) },
		schedule:     quiet,
	}
	if !s3test.Configured() {
		cfg.mem = s3mem.New()
		cfg.api = cfg.mem
		cfg.URL = "s3://test/" + strings.NewReplacer("/", "-", " ", "-").Replace(t.Name())
		return cfg
	}
	s, prefix := s3test.Store(t)
	cfg.URL = fmt.Sprintf("s3://%s/%s?endpoint=%s&region=%s", s.Bucket, strings.TrimSuffix(prefix, "/"),
		url.QueryEscape(s.Endpoint), s.Region)
	cfg.Credentials, cfg.AllowHTTP = s.Credentials, true
	return cfg
}

// moved is cfg at another path of the same store, empty.
func moved(t testing.TB, cfg config, suffix string) config {
	u, err := url.Parse(cfg.URL)
	if err != nil {
		t.Fatal(err)
	}
	u.Path += "-" + suffix
	cfg.URL = u.String()
	return cfg
}

// A testReplica is a database a test opened and replicates: Close closes
// the database, which ends replication.
type testReplica struct {
	*replicator
	db *sql.DB
}

func (r *testReplica) Close() error { return r.db.Close() }

// testStatus is Status, with the last TXID staged and the last uploaded.
type testStatus struct {
	State
	Staged, Uploaded uint64
}

func (r *testReplica) Status() testStatus {
	s := r.replicator.Status()
	return testStatus{s, r.c.Durable(), s.Latest.TXID}
}

// startReplica opens the database name and starts replicating it with
// cfg.
func startReplica(ctx context.Context, name string, cfg config) (*testReplica, error) {
	dsn := name
	if cfg.DSN != "" {
		dsn = "file:" + name + "?" + cfg.DSN
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	r, err := start(ctx, db, cfg.store(), cfg.options())
	if err != nil {
		db.Close()
		return nil, err
	}
	return &testReplica{r, db}, nil
}

// New starts replicating the database name, opened as a database the test
// does not write to.
func New(ctx context.Context, name string, cfg config) (*testReplica, error) {
	return startReplica(ctx, name, cfg)
}

func newReplica(t *testing.T, name string, cfg config) *testReplica {
	t.Helper()
	r, err := New(context.Background(), name, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	return r
}

// restoreAt picks the state a test restores: a TXID, a time, or the
// latest.
type restoreAt struct {
	TXID uint64
	At   time.Time
}

func (o restoreAt) options() []RestoreOption {
	var opts []RestoreOption
	if o.TXID != 0 {
		opts = append(opts, AtTXID(o.TXID))
	}
	if !o.At.IsZero() {
		opts = append(opts, At(o.At))
	}
	return opts
}

// restore is RestoreFile with cfg and o, giving the TXID restored.
func restoreOut(ctx context.Context, name string, cfg config, o restoreAt) (uint64, error) {
	p, err := RestoreFile(ctx, name, cfg.store(), o.options()...)
	return p.TXID, err
}

// restoreTo restores o of the replica of cfg into a new file, and gives
// it and the TXID restored.
func restoreTo(t *testing.T, cfg config, o restoreAt) (string, uint64) {
	t.Helper()
	out := filepath.Join(t.TempDir(), "restored.db")
	txid, err := restoreOut(context.Background(), out, cfg, o)
	if err != nil {
		t.Fatalf("restore %+v: %v", o, err)
	}
	return out, txid
}

func openDB(t *testing.T, name string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func run(t *testing.T, db *sql.DB, queries ...string) {
	t.Helper()
	for _, q := range queries {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
}

func syncNow(t *testing.T, r *testReplica) {
	t.Helper()
	if err := r.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// rebuild restores the latest state of the replica, with every check, and
// returns the file and its TXID.
func rebuild(t *testing.T, cfg config) (string, uint64) {
	t.Helper()
	return restoreTo(t, cfg, restoreAt{})
}

// head is the head of the replica of cfg.
func head(t *testing.T, cfg config) history.Head {
	t.Helper()
	c, path, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	raw, _, err := c.GetObject(context.Background(), path+"/head", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	h, err := history.DecodeHead(raw)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// keys are the keys of the store of cfg under the path of its replica.
func keys(t *testing.T, cfg config) []string {
	t.Helper()
	c, path, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for o, err := range c.List(context.Background(), path+"/", "") {
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, o.Key)
	}
	return out
}

// dump is the schema and rows of the database name.
func dump(t *testing.T, name string) string {
	t.Helper()
	db, err := sql.Open("sqlite", name)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var ok string
	if err := db.QueryRow("PRAGMA integrity_check").Scan(&ok); err != nil || ok != "ok" {
		t.Fatalf("%s: integrity_check %q %v", name, ok, err)
	}
	var b strings.Builder
	rows, err := db.Query("SELECT name, sql FROM sqlite_schema WHERE type = 'table' ORDER BY name")
	if err != nil {
		t.Fatal(err)
	}
	var tables []string
	for rows.Next() {
		var n, s string
		if err := rows.Scan(&n, &s); err != nil {
			t.Fatal(err)
		}
		tables = append(tables, n)
		fmt.Fprintln(&b, s)
	}
	rows.Close()
	for _, tb := range tables {
		var s sql.NullString
		if err := db.QueryRow("SELECT group_concat(hex(x), ',') FROM (SELECT x FROM " + tb + " ORDER BY rowid)").Scan(&s); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintln(&b, tb, s.String)
	}
	return b.String()
}

// sameAs checks that the latest state of the replica is the database name,
// and gives its TXID.
func sameAs(t *testing.T, cfg config, name string) uint64 {
	t.Helper()
	out, txid := rebuild(t, cfg)
	if got, want := dump(t, out), dump(t, name); got != want {
		t.Fatalf("the replica holds\n%s\nthe database\n%s", got, want)
	}
	return txid
}

// copyDB copies the database name, closed, and its staging folder, as a
// second machine made from an image of the disk would have them.
func copyDB(t *testing.T, name string) string {
	t.Helper()
	to := filepath.Join(t.TempDir(), "copy.db")
	if err := os.CopyFS(to+"-replica", os.DirFS(name+"-replica")); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(to, b, 0o644); err != nil {
		t.Fatal(err)
	}
	return to
}

// realPath is the name SQLite gives the file name.
func realPath(t *testing.T, name string) string {
	t.Helper()
	db := openDB(t, name)
	var path string
	if err := db.QueryRow("SELECT file FROM pragma_database_list WHERE name = 'main'").Scan(&path); err != nil {
		t.Fatal(err)
	}
	db.Close()
	return path
}

// lockedBuilder is a strings.Builder that OnError writes to from the
// background too.
type lockedBuilder struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *lockedBuilder) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuilder) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// A counter counts the requests to the store of a test, and fails them on
// demand.
type counter struct {
	n    atomic.Int64
	puts sync.Map // key: true
	// down makes the store fail: 1 answers 503, 2 answers nothing and does
	// nothing, 3 applies each PUT and answers nothing, and lets the other
	// requests through.
	down atomic.Int32
	// lose is how many of the next writes of an object (a PUT, the
	// completion of a multipart upload) go to the store and lose their
	// answer.
	lose atomic.Int32
	// timeout is how many of the next writes of an object go to the store
	// and answer 408, as a proxy that gave up waiting for the store does.
	timeout atomic.Int32
	// fail is how many of the next requests fail with 503.
	fail atomic.Int32
	// failWrite is how many of the next writes of an object (a PUT, the
	// completion of a multipart upload) fail with 503, the store taking
	// nothing.
	failWrite atomic.Int32
	// failPart is how many of the next parts of multipart uploads fail
	// with 503.
	failPart atomic.Int32
	// step, if set, runs for each request to a store of S3, given its step:
	// create, part, complete or abort of a multipart upload, or its method.
	step atomic.Pointer[func(step string)]
	// get, if set, runs before each GET of an object, given its key.
	get atomic.Pointer[func(key string)]
	// put, if set, runs before each PUT, given its key.
	put atomic.Pointer[func(key string)]
	// head, if set, runs before each HEAD of an object, given its key: the
	// request fails with 503 when it says so.
	head atomic.Pointer[func(key string) bool]
}

// testLog writes what it gets to the log of a test.
type testLog struct{ t testing.TB }

func (l testLog) Write(p []byte) (int, error) {
	l.t.Log(strings.TrimSuffix(string(p), "\n"))
	return len(p), nil
}

// takeLose says whether the answer of this PUT is lost, and counts it.
// takeFail says whether this request fails, and counts it.
func (cnt *counter) takeFail() bool {
	for {
		n := cnt.fail.Load()
		if n <= 0 {
			return false
		}
		if cnt.fail.CompareAndSwap(n, n-1) {
			return true
		}
	}
}

func (cnt *counter) takeLose() bool { return take(&cnt.lose) }

func (cnt *counter) takeTimeout() bool { return take(&cnt.timeout) }

// take takes one off n when it is more than 0, and says whether it did.
func take(n *atomic.Int32) bool {
	for {
		v := n.Load()
		if v <= 0 {
			return false
		}
		if n.CompareAndSwap(v, v-1) {
			return true
		}
	}
}

// countingStore puts a counter in front of the store of cfg: the faults
// of the store in memory, or a proxy in front of a store of S3.
func countingStore(t *testing.T, cfg config) (config, *counter) {
	t.Helper()
	cnt := &counter{}
	if cfg.mem != nil {
		cfg.api = &countedStore{storeAPI: cfg.api, cnt: cnt}
		cfg.mem.SetFault(func(r s3mem.Request) s3mem.Fault {
			if r.Op == "UploadPart" && take(&cnt.failPart) {
				return s3mem.Fault{Action: s3mem.Fail, Status: http.StatusServiceUnavailable, Code: "SlowDown"}
			}
			return s3mem.Fault{}
		})
		return cfg, cnt
	}
	u, err := url.Parse(cfg.URL)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	target, err := url.Parse(q.Get("endpoint"))
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	// MinIO closes a connection after some answers, such as a 412, and the
	// next request the proxy sends on it fails: the proxy answers 502, and
	// the client sends it again. The proxy says so to the test's log, not
	// to the log package, which TestNoOutput reads.
	proxy.ErrorLog = log.New(testLog{t}, "proxy: ", 0)
	// The request is signed for the proxy's host, which the store gets.
	director := proxy.Director
	proxy.Director = func(req *http.Request) {
		host := req.Host
		director(req)
		req.Host = host
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		q := req.URL.Query()
		step := req.Method
		switch {
		case q.Has("uploads"):
			step = "create"
		case q.Has("partNumber"):
			step = "part"
		case req.Method == http.MethodPost && q.Has("uploadId"):
			step = "complete"
		case req.Method == http.MethodDelete && q.Has("uploadId"):
			step = "abort"
		}
		if f := cnt.step.Load(); f != nil {
			(*f)(step)
		}
		if cnt.takeFail() || step == "part" && take(&cnt.failPart) {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		cnt.n.Add(1)
		key := strings.TrimPrefix(req.URL.Path, "/"+target.Path)
		key = strings.TrimPrefix(key, "/")
		if _, rest, ok := strings.Cut(key, "/"); ok {
			key = rest // the bucket
		}
		switch cnt.down.Load() {
		case 1:
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		case 2:
			if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
				conn.Close()
			}
			return
		case 3:
			if req.Method == http.MethodPut {
				proxy.ServeHTTP(httptest.NewRecorder(), req)
				if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
					conn.Close()
				}
				return
			}
		}
		// A write of an object: a PUT that is not a part, or the completion
		// of a multipart upload.
		write := step == http.MethodPut || step == "complete"
		if write && take(&cnt.failWrite) {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		if write && cnt.takeLose() {
			proxy.ServeHTTP(httptest.NewRecorder(), req)
			if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
				conn.Close()
			}
			return
		}
		if write && cnt.takeTimeout() {
			proxy.ServeHTTP(httptest.NewRecorder(), req)
			http.Error(w, "timeout", http.StatusRequestTimeout)
			return
		}
		if req.Method == http.MethodPut {
			cnt.puts.Store(key, true)
			if f := cnt.put.Load(); f != nil {
				(*f)(key)
			}
		}
		if f := cnt.get.Load(); f != nil && req.Method == http.MethodGet && req.URL.Query().Get("list-type") == "" {
			(*f)(key)
		}
		if f := cnt.head.Load(); f != nil && req.Method == http.MethodHead && (*f)(key) {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		proxy.ServeHTTP(w, req)
	}))
	t.Cleanup(srv.Close)
	q.Set("endpoint", srv.URL)
	u.RawQuery = q.Encode()
	cfg.URL = u.String()
	// The requests are signed for the proxy's host: a store that checks the
	// host a request was signed for, as R2 and AWS do, refuses them.
	c, path, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	for _, err := range c.List(context.Background(), path+"/", "") {
		var e *s3.Error
		if errors.As(err, &e) && e.StatusCode == http.StatusForbidden {
			t.Skipf("goes through a proxy, which this store refuses: %v", err)
		} else if err != nil {
			t.Fatal(err)
		}
		break
	}
	cnt.n.Store(0)
	return cfg, cnt
}

// countedStore is a store in memory behind a counter: the hooks of the
// counter run outside the lock of the store, and may make requests.
type countedStore struct {
	storeAPI
	cnt *counter
}

// fault is what the counter does to a request of op on key: an error to
// give before the store sees it, or after, an error to give once the store
// took it.
func (s *countedStore) fault(ctx context.Context, op, key string) (err, after error) {
	cnt := s.cnt
	cnt.n.Add(1)
	if cnt.takeFail() {
		return &s3.Error{Op: op, Key: key, StatusCode: http.StatusServiceUnavailable, Code: "SlowDown"}, nil
	}
	noAnswer := fmt.Errorf("counted: %s %s: %w", op, key, s3.ErrNoAnswer)
	switch cnt.down.Load() {
	case 1:
		return &s3.Error{Op: op, Key: key, StatusCode: http.StatusServiceUnavailable, Code: "SlowDown"}, nil
	case 2:
		return noAnswer, nil
	case 3:
		if op == "PUT" {
			return nil, noAnswer
		}
	}
	if op == "PUT" && take(&cnt.failWrite) {
		return &s3.Error{Op: op, Key: key, StatusCode: http.StatusServiceUnavailable, Code: "SlowDown"}, nil
	}
	if op == "PUT" && cnt.takeLose() {
		return nil, noAnswer
	}
	if op == "PUT" && cnt.takeTimeout() {
		return nil, &s3.Error{Op: op, Key: key, StatusCode: http.StatusRequestTimeout, Code: "RequestTimeout"}
	}
	if op == "PUT" {
		cnt.puts.Store(key, true)
		if f := cnt.put.Load(); f != nil {
			if err := hook(ctx, *f, key); err != nil {
				return err, nil
			}
		}
	}
	if f := cnt.get.Load(); f != nil && op == "GET" {
		if err := hook(ctx, *f, key); err != nil {
			return err, nil
		}
	}
	if f := cnt.head.Load(); f != nil && op == "HEAD" && (*f)(key) {
		return &s3.Error{Op: op, Key: key, StatusCode: http.StatusServiceUnavailable, Code: "SlowDown"}, nil
	}
	return nil, nil
}

// hook runs f on key, and gives up on it when ctx is done, as a client
// gives up on a request the store does not answer.
func hook(ctx context.Context, f func(string), key string) error {
	done := make(chan struct{})
	go func() {
		f(key)
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *countedStore) PutObject(ctx context.Context, key string, body io.ReaderAt, size int64, opt s3.PutOptions) (string, error) {
	err, after := s.fault(ctx, "PUT", key)
	if err != nil {
		return "", err
	}
	etag, err := s.storeAPI.PutObject(ctx, key, body, size, opt)
	if after != nil {
		return "", after
	}
	return etag, err
}

func (s *countedStore) GetObject(ctx context.Context, key string, limit int64) ([]byte, string, error) {
	if err, _ := s.fault(ctx, "GET", key); err != nil {
		return nil, "", err
	}
	return s.storeAPI.GetObject(ctx, key, limit)
}

func (s *countedStore) Get(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	if err, _ := s.fault(ctx, "GET", key); err != nil {
		return nil, err
	}
	return s.storeAPI.Get(ctx, key, off, n)
}

func (s *countedStore) Head(ctx context.Context, key string) (s3.Info, error) {
	if err, _ := s.fault(ctx, "HEAD", key); err != nil {
		return s3.Info{}, err
	}
	return s.storeAPI.Head(ctx, key)
}

func (s *countedStore) HeadOnce(ctx context.Context, key string) (s3.Info, error) {
	if err, _ := s.fault(ctx, "HEAD", key); err != nil {
		return s3.Info{}, err
	}
	return s.storeAPI.HeadOnce(ctx, key)
}

func (s *countedStore) Delete(ctx context.Context, key string) error {
	if err, _ := s.fault(ctx, "DELETE", key); err != nil {
		return err
	}
	return s.storeAPI.Delete(ctx, key)
}

func (s *countedStore) List(ctx context.Context, prefix, startAfter string) iter.Seq2[s3.Object, error] {
	if err, _ := s.fault(ctx, "LIST", prefix); err != nil {
		return func(yield func(s3.Object, error) bool) { yield(s3.Object{}, err) }
	}
	return s.storeAPI.List(ctx, prefix, startAfter)
}

func (s *countedStore) GetObjectIfNoneMatch(ctx context.Context, key, etag string, limit int64) ([]byte, string, bool, error) {
	if err, _ := s.fault(ctx, "GET", key); err != nil {
		return nil, "", false, err
	}
	return s.storeAPI.GetObjectIfNoneMatch(ctx, key, etag, limit)
}

func (s *countedStore) PutBytes(ctx context.Context, key string, b []byte, opt s3.PutOptions) (string, error) {
	err, after := s.fault(ctx, "PUT", key)
	if err != nil {
		return "", err
	}
	etag, err := s.storeAPI.PutBytes(ctx, key, b, opt)
	if after != nil {
		return "", after
	}
	return etag, err
}

func (s *countedStore) CreateMultipartUpload(ctx context.Context, key string, opt s3.PutOptions) (string, error) {
	if err, _ := s.fault(ctx, "CreateMultipartUpload", key); err != nil {
		return "", err
	}
	return s.storeAPI.CreateMultipartUpload(ctx, key, opt)
}

func (s *countedStore) UploadPart(ctx context.Context, key, uploadID string, num int, body []byte, sum [sha256.Size]byte) (string, error) {
	if err, _ := s.fault(ctx, "UploadPart", key); err != nil {
		return "", err
	}
	return s.storeAPI.UploadPart(ctx, key, uploadID, num, body, sum)
}

// CompleteMultipartUpload is the write of the object: a PUT to the
// counter.
func (s *countedStore) CompleteMultipartUpload(ctx context.Context, key, uploadID string, parts []s3.Part, ifNoneMatch bool) (string, error) {
	err, after := s.fault(ctx, "PUT", key)
	if err != nil {
		return "", err
	}
	etag, err := s.storeAPI.CompleteMultipartUpload(ctx, key, uploadID, parts, ifNoneMatch)
	if after != nil {
		return "", after
	}
	return etag, err
}

func (s *countedStore) AbortMultipartUpload(ctx context.Context, key, uploadID string) error {
	if err, _ := s.fault(ctx, "AbortMultipartUpload", key); err != nil {
		return err
	}
	return s.storeAPI.AbortMultipartUpload(ctx, key, uploadID)
}

func (s *countedStore) GetRange(ctx context.Context, key string, off, n int64) (s3.Range, error) {
	if err, _ := s.fault(ctx, "GET", key); err != nil {
		return s3.Range{}, err
	}
	return s.storeAPI.GetRange(ctx, key, off, n)
}

// logKey is the log key of the data object of txid that the head of the
// replica of cfg names, or, past its end, of its tail: a tail of data
// objects only, as one writer leaves it, one key a TXID.
func logKey(t *testing.T, cfg config, txid uint64) string {
	t.Helper()
	h := head(t, cfg)
	_, path, err := cfg.store().open()
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range h.Runs {
		if r.Has(txid) {
			return history.Layout{Path: path, Replica: h.Replica}.Log(r.Lo + txid - r.TXID)
		}
	}
	if txid > h.End.TXID {
		return history.Layout{Path: path, Replica: h.Replica}.Log(h.End.Seq + txid - h.End.TXID)
	}
	t.Fatalf("the head names no data object of TXID %d", txid)
	return ""
}

// shortSleep waits a twentieth of d, or until ctx is done.
func shortSleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d / 20)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// otherProcess skips the test when another process cannot reach the store
// of cfg: a store in memory is the test process's own.
func otherProcess(t *testing.T, cfg config) {
	t.Helper()
	if cfg.mem != nil {
		t.Skip("another process needs a store it reaches: set MINIO or S3_TEST_ENDPOINT")
	}
}

// copyDir copies the folder src to dst, as an image of a disk would. A
// file that goes while it copies, such as one a replicator writes and
// renames, is left out.
func copyDir(t *testing.T, dst, src string) {
	t.Helper()
	err := filepath.WalkDir(src, func(path string, d os.DirEntry, err error) error {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		} else if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		to := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(to, 0o755)
		}
		b, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		} else if err != nil {
			return err
		}
		return os.WriteFile(to, b, 0o644)
	})
	if err != nil {
		t.Fatal(err)
	}
}

// quiet is the schedule of the tests that are not about the work on the
// replica: no merge and no snapshot comes due while they run, so that what
// they see of the store is theirs.
func quiet(s *schedule) {
	s.l1, s.l2, s.snapshots = 1000*time.Hour, 1000*time.Hour, 1000*time.Hour
}
