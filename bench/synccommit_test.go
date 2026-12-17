// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build liustack

package bench

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica"
)

// TestSyncCommitWait measures what replica.SyncCommit costs a commit on a
// real store: how long an insert waits, and how many requests the replicator
// makes to the store a second. It runs two loads, each on a database and a
// path of its own under SYNCCOMMIT_URL: one goroutine that inserts a row in a
// loop (commits that never stop, one writer), and SYNCCOMMIT_G goroutines
// (64) that each insert in a loop (many writers share a round). Each load
// runs SYNCCOMMIT, and prints one line:
//
//	synccommit-result {"load":"one","commits_s":...,"p50_ms":...,"requests_s":...}
//
// The wait is measured around the Exec. The requests are the signed
// requests (each attempt of a PUT, GET or other call the replicator makes is
// signed once), counted over the same time as the commits. The transport is
// left alone. It skips unless SYNCCOMMIT and SYNCCOMMIT_URL are set, and takes the
// credentials of the store from AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY:
//
//	SYNCCOMMIT=60s SYNCCOMMIT_URL='s3://bucket/path?endpoint=...&region=auto' \
//	  go test -tags liustack -run '^TestSyncCommitWait$' -v
//
// SYNCCOMMIT_G sets the goroutines of the second load (64) and
// SYNCCOMMIT_PAD the bytes of each row (100).
func TestSyncCommitWait(t *testing.T) {
	run, err := time.ParseDuration(os.Getenv("SYNCCOMMIT"))
	base := os.Getenv("SYNCCOMMIT_URL")
	if err != nil || base == "" {
		t.Skip("set SYNCCOMMIT to how long each load runs, as 60s, and SYNCCOMMIT_URL to the store")
	}
	g, pad := envInt(t, "SYNCCOMMIT_G", 64), envInt(t, "SYNCCOMMIT_PAD", 100)
	for _, load := range []struct {
		name string
		g    int
	}{{"one", 1}, {"many", g}} {
		res := syncCommitLoad(t, roundURL(t, base, fmt.Sprintf("synccommit-%d-%s", time.Now().UnixNano(), load.name)), load.name, load.g, pad, run)
		b, _ := json.Marshal(res)
		t.Logf("synccommit-result %s", b)
	}
}

type syncCommitResult struct {
	Load      string  `json:"load"`
	G         int     `json:"g"`
	Seconds   float64 `json:"seconds"`
	Commits   int64   `json:"commits"`
	CommitsS  float64 `json:"commits_s"`
	P50Ms     float64 `json:"p50_ms"`
	P90Ms     float64 `json:"p90_ms"`
	P99Ms     float64 `json:"p99_ms"`
	MaxMs     float64 `json:"max_ms"`
	RequestsS float64 `json:"requests_s"`
	Errors    int64   `json:"errors"`
}

func syncCommitLoad(t *testing.T, url, name string, g, pad int, run time.Duration) syncCommitResult {
	t.Helper()
	path := filepath.Join(t.TempDir(), "app.db")
	db, err := sql.Open(DriverName, DSN(path, "FULL"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(g)
	db.SetMaxIdleConns(g)
	creds := &countingCreds{}
	if err := replica.Start(context.Background(), db, replica.Store{URL: url, Credentials: creds}, replica.SyncCommit()); err != nil {
		t.Fatal(err)
	}
	// The table is made under SyncCommit too: it is in the replica when
	// Exec returns.
	if _, err := db.Exec(`CREATE TABLE log(g INTEGER, at INTEGER, pad BLOB)`); err != nil {
		t.Fatal(err)
	}

	waits := make([][]time.Duration, g)
	var errs atomic.Int64
	var stop atomic.Bool
	var wg sync.WaitGroup
	before, start := creds.n.Load(), time.Now()
	for i := range g {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				t0 := time.Now()
				_, err := db.Exec(`INSERT INTO log VALUES (?, ?, randomblob(?))`, i, t0.UnixNano(), pad)
				d := time.Since(t0)
				if err != nil {
					errs.Add(1)
					t.Logf("insert: %v", err)
					continue
				}
				waits[i] = append(waits[i], d)
			}
		}()
	}
	time.Sleep(run)
	stop.Store(true)
	// The requests are read at the moment the load is told to stop, over
	// the time it ran, so the last waits do not dilute them.
	after, took := creds.n.Load(), time.Since(start)
	wg.Wait()

	var all []time.Duration
	for _, w := range waits {
		all = append(all, w...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	if len(all) == 0 {
		t.Fatal("no insert returned")
	}
	pct := func(p float64) float64 {
		return float64(all[min(int(p*float64(len(all))), len(all)-1)].Microseconds()) / 1e3
	}
	secs := took.Seconds()
	return syncCommitResult{
		Load: name, G: g, Seconds: secs, Commits: int64(len(all)), CommitsS: float64(len(all)) / secs,
		P50Ms: pct(0.5), P90Ms: pct(0.9), P99Ms: pct(0.99), MaxMs: float64(all[len(all)-1].Microseconds()) / 1e3,
		RequestsS: float64(after-before) / secs, Errors: errs.Load(),
	}
}

// countingCreds signs with the credentials of the environment and counts
// the signatures: the replicator asks once for each attempt of a request,
// so the count is of signed requests. It leaves the transport alone, so the
// requests go the way a program's do (HTTP/2 where the store has it).
type countingCreds struct{ n atomic.Int64 }

func (c *countingCreds) Credentials(context.Context) (replica.Credentials, error) {
	c.n.Add(1)
	return replica.Credentials{
		AccessKeyID:     os.Getenv("AWS_ACCESS_KEY_ID"),
		SecretAccessKey: os.Getenv("AWS_SECRET_ACCESS_KEY"),
		SessionToken:    os.Getenv("AWS_SESSION_TOKEN"),
	}, nil
}
