// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

import (
	"context"
	"fmt"
	"maps"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/liustack/sqlite/replica/internal/history"
	"github.com/liustack/sqlite/replica/internal/s3mem"
)

// requestKinds counts the requests to the store in memory by what they
// are for, from the key of each.
type requestKinds struct {
	mu     sync.Mutex
	layout history.Layout
	n      map[string]int
}

func (k *requestKinds) see(q s3mem.Request) {
	kind := k.kind(q)
	k.mu.Lock()
	k.n[kind]++
	k.mu.Unlock()
}

func (k *requestKinds) kind(q s3mem.Request) string {
	switch {
	case q.Op == "LIST":
		return "LIST"
	case q.Key == k.layout.Head() && q.ETag != "":
		return "GET if-none-match head"
	case q.Key == k.layout.Head():
		return q.Op + " head"
	}
	key, err := k.layout.Parse(q.Key)
	if err != nil {
		return q.Op + " other"
	}
	what := ""
	switch key.Kind {
	case history.KeyLog:
		what = "log"
	case history.KeyManifest:
		what = "manifest"
	default:
		what = map[int]string{history.L1: "L1", history.L2: "L2", history.Snapshot: "snapshot"}[key.Level]
	}
	return q.Op + " " + what
}

func (k *requestKinds) take() map[string]int {
	k.mu.Lock()
	defer k.mu.Unlock()
	out := k.n
	k.n = map[string]int{}
	return out
}

// requestsEvery is the time between two commits of TestRequestsTwoDays:
// two a minute, so that a head written for each would show. Each takes
// some milliseconds of real time.
const requestsEvery = 30 * time.Second

// raceBuild says the race detector is on (race_test.go).
var raceBuild bool

// Two days of a database committed to every requestsEvery, with the
// default schedule: a PUT and a read of the head to check it for each
// commit, the head written about once a minute with the merge into L1, a
// manifest a few times an hour, and the merges read their inputs from
// this disk, downloading none.
func TestRequestsTwoDays(t *testing.T) {
	if testing.Short() || raceBuild {
		// The counts are the same with the race detector, and the two
		// days of commits take minutes without it.
		t.Skip("two days of commits")
	}
	if runtime.GOOS != "linux" || runtime.GOARCH != "amd64" {
		// What it counts does not depend on the platform, and on a slow
		// runner its minutes take the replica package close to its timeout.
		t.Skip("counted on linux/amd64 only")
	}
	cfg := testConfig(t)
	if cfg.mem == nil {
		t.Skip("counts the requests to the store in memory")
	}
	clock := newClock()
	cfg.manual, cfg.schedule = true, clock.use
	name := filepath.Join(t.TempDir(), "x.db")
	r := newReplica(t, name, cfg)
	kinds := &requestKinds{layout: r.com.Layout(), n: map[string]int{}}
	cfg.mem.SetFault(func(q s3mem.Request) s3mem.Fault {
		kinds.see(q)
		return s3mem.Fault{}
	})
	ctx := context.Background()
	run(t, r.db, "CREATE TABLE t(x)")
	syncNow(t, r)
	kinds.take()
	// The work on the replica runs as its loop runs it: when it said it
	// is due, or when the end moved and it waits for that.
	var next time.Time
	due := true
	end := clock.Now().Add(48 * time.Hour)
	commits := 0
	for i := 0; clock.Now().Before(end); i++ {
		run(t, r.db, fmt.Sprintf("INSERT INTO t VALUES (randomblob(%d))", 100+i%7*40), "DELETE FROM t WHERE rowid % 9 = 0")
		syncNow(t, r)
		commits++
		clock.Add(requestsEvery)
		select {
		case <-r.wake:
			due = true
		default:
		}
		if due || !next.IsZero() && !clock.Now().Before(next) {
			var err error
			if next, err = r.maintain(ctx); err != nil {
				t.Fatal(err)
			}
			due = false
		}
	}
	got := kinds.take()
	var lines []string
	for _, k := range slices.Sorted(maps.Keys(got)) {
		lines = append(lines, fmt.Sprintf("%-28s %d", k, got[k]))
	}
	t.Logf("%d commits, one every %v, over 48 hours:\n%s", commits, requestsEvery, strings.Join(lines, "\n"))
	minutes, hours := 48*60, 48
	// A PUT of a log object and a read that checks it for each commit.
	if got["PUT log"] != commits || got["GET if-none-match head"] != commits {
		t.Errorf("%d PUTs of log objects and %d reads to check them for %d commits", got["PUT log"], got["GET if-none-match head"], commits)
	}
	// About a head a minute, with the merge into L1.
	if n := got["PUT head"]; n > minutes+minutes/10 {
		t.Errorf("%d PUTs of the head in %d minutes", n, minutes)
	}
	if n := got["PUT L1"]; n > minutes+minutes/10 {
		t.Errorf("%d PUTs of L1 files in %d minutes", n, minutes)
	}
	if n := got["PUT L2"]; n > hours+2 {
		t.Errorf("%d PUTs of L2 files in %d hours", n, hours)
	}
	// A manifest a few times an hour at most.
	if n := got["PUT manifest"]; n > 3*hours {
		t.Errorf("%d PUTs of manifests in %d hours", n, hours)
	}
	// A snapshot a day.
	if n := got["PUT snapshot"]; n > 3 {
		t.Errorf("%d PUTs of snapshots in %d hours", n, hours)
	}
	// The merges read the files on this disk: the staged files into L1,
	// and the L1 files this process made into L2. None is downloaded.
	if n := got["GET log"] + got["GET L1"]; n > 0 {
		t.Errorf("%d downloads of log objects and L1 files", n)
	}
	sameAs(t, cfg, name)
}
