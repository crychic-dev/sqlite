// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build !windows

package minioleft

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// deadPid is the pid of a process that has ended.
func deadPid(t *testing.T) int {
	t.Helper()
	c := exec.Command("true")
	if err := c.Run(); err != nil {
		t.Fatal(err)
	}
	return c.Process.Pid
}

// proc is a process the test started, reaped by one goroutine.
type proc struct {
	pid  int
	done chan struct{}
}

// sleeper starts a process that sleeps with args as its last arguments, as
// minio has its data directory last.
func sleeper(t *testing.T, args ...string) *proc {
	t.Helper()
	c := exec.Command("sh", append([]string{"-c", "sleep 20 & wait", "sh"}, args...)...)
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	p := &proc{pid: c.Process.Pid, done: make(chan struct{})}
	go func() { c.Wait(); close(p.done) }()
	t.Cleanup(func() { c.Process.Kill(); <-p.done })
	return p
}

func alive(p *proc) bool {
	select {
	case <-p.done:
		return false
	case <-time.After(2 * time.Second):
		return true
	}
}

func mkdir(t *testing.T, parent, name string) string {
	t.Helper()
	d := filepath.Join(parent, dirPrefix+name)
	if err := os.Mkdir(d, 0o755); err != nil {
		t.Fatal(err)
	}
	return d
}

func TestCleanStale(t *testing.T) {
	parent := t.TempDir()

	// A dead owner and a minio that still runs: both go.
	dead := mkdir(t, parent, "dead")
	m := sleeper(t, dead)
	writePids(dead, deadPid(t), m.pid)

	// A dead owner and a pid that now belongs to another program: the
	// process stays, the directory goes.
	recycled := mkdir(t, parent, "recycled")
	other := sleeper(t, "/somewhere/else")
	writePids(recycled, deadPid(t), other.pid)

	// A dead owner whose pid now belongs to the minio of a directory whose
	// name starts with this one's: that minio stays, the directory goes.
	short := mkdir(t, parent, "12")
	longer := sleeper(t, short+"3456")
	writePids(short, deadPid(t), longer.pid)

	// A minio with a command line longer than any terminal: still found.
	wide := mkdir(t, parent, "wide")
	wm := sleeper(t, strings.Repeat("x", 5000), wide)
	writePids(wide, deadPid(t), wm.pid)

	// A live owner: left alone, with its minio.
	live := mkdir(t, parent, "live")
	lm := sleeper(t, live)
	writePids(live, os.Getpid(), lm.pid)

	// No pid file yet (being made), and a directory that is not ours.
	fresh := mkdir(t, parent, "fresh")
	foreign := filepath.Join(parent, "keep")
	if err := os.Mkdir(foreign, 0o755); err != nil {
		t.Fatal(err)
	}

	cleanStale(parent)

	for _, d := range []string{dead, recycled, short, wide} {
		if _, err := os.Stat(d); !os.IsNotExist(err) {
			t.Errorf("%s was not removed (%v)", d, err)
		}
	}
	for _, d := range []string{live, fresh, foreign} {
		if _, err := os.Stat(d); err != nil {
			t.Errorf("%s was removed: %v", d, err)
		}
	}
	if alive(m) {
		t.Error("the minio of the dead owner still runs")
	}
	if !alive(other) {
		t.Error("a process that is not minio was killed")
	}
	if alive(wm) {
		t.Error("the minio with a long command line still runs")
	}
	if !alive(longer) {
		t.Error("the minio of a directory that only starts with the name was killed")
	}
	if !alive(lm) {
		t.Error("the minio of a live owner was killed")
	}
}

// When ps cannot tell what a live pid runs, the directory and the process
// stay: removing the data directory of a minio that runs would break it.
func TestCleanStaleUnknown(t *testing.T) {
	parent := t.TempDir()
	d := mkdir(t, parent, "unknown")
	m := sleeper(t, d)
	writePids(d, deadPid(t), m.pid)
	gone := mkdir(t, parent, "gone")
	writePids(gone, deadPid(t), deadPid(t))

	old := ps
	ps = filepath.Join(parent, "no-ps")
	defer func() { ps = old }()
	cleanStale(parent)

	if _, err := os.Stat(d); err != nil {
		t.Errorf("%s was removed: %v", d, err)
	}
	if !alive(m) {
		t.Error("a process ps could not tell was killed")
	}
	// A pid that runs nothing needs no ps.
	if _, err := os.Stat(gone); !os.IsNotExist(err) {
		t.Errorf("%s was not removed (%v)", gone, err)
	}
}
