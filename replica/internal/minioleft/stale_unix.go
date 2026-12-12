// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build !windows

package minioleft

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

// dirPrefix starts the name of each directory a started store makes, so that
// the next start can tell its own.
const dirPrefix = "s3test-minio-"

// pidFile is in each such directory: the pid of the test process that owns
// it and the pid of its minio, on two lines. It is written before minio
// starts (the second line empty) and again when it has.
const pidFile = "s3test.pid"

func writePids(dir string, owner, minio int) error {
	m := ""
	if minio != 0 {
		m = strconv.Itoa(minio)
	}
	return os.WriteFile(filepath.Join(dir, pidFile), []byte(fmt.Sprintf("%d\n%s\n", owner, m)), 0o644)
}

// cleanStale removes what a test process that was killed left in parent: for
// each directory of ours whose owner is gone, it stops the minio that is
// still running there and removes the directory. A directory with no pid
// file is being made by another process and is left alone.
func cleanStale(parent string) {
	ents, err := os.ReadDir(parent)
	if err != nil {
		return
	}
	for _, e := range ents {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), dirPrefix) {
			continue
		}
		dir := filepath.Join(parent, e.Name())
		b, err := os.ReadFile(filepath.Join(dir, pidFile))
		if err != nil {
			continue
		}
		f := strings.Fields(string(b))
		if len(f) == 0 {
			continue
		}
		owner, err := strconv.Atoi(f[0])
		if err != nil || owner <= 0 || running(owner) {
			continue
		}
		if len(f) > 1 {
			pid, err := strconv.Atoi(f[1])
			if err != nil || pid <= 0 {
				continue
			}
			switch minioIn(pid, dir) {
			case unknown:
				// Removing the directory under a minio that may still run
				// would make it fail in ways nobody asked for: leave both.
				continue
			case yes:
				// The pid could end and be taken by another process between
				// ps and the kill. Pids are not reused that fast, so this is
				// left as it is.
				syscall.Kill(pid, syscall.SIGKILL)
			}
		}
		os.RemoveAll(dir)
	}
}

// running reports whether a process with pid exists.
func running(pid int) bool {
	err := syscall.Kill(pid, 0)
	return err == nil || err == syscall.EPERM
}

type answer int

const (
	no answer = iota
	yes
	unknown
)

// ps is the command minioIn runs. Tests change it.
var ps = "ps"

// minioIn tells whether pid is the minio of dir: a process whose last
// argument is dir, which is how a store starts minio (its data directory).
// A pid another program took after minio ended is not, and neither is one
// whose last argument only starts with dir. When ps fails on a process that
// exists, the answer is unknown.
func minioIn(pid int, dir string) answer {
	// -ww: the whole command line, never cut to the width of a terminal.
	out, err := exec.Command(ps, "-ww", "-p", strconv.Itoa(pid), "-o", "args=").Output()
	line := strings.TrimRight(string(out), "\n")
	if err != nil || line == "" {
		if running(pid) {
			return unknown
		}
		return no
	}
	if strings.HasSuffix(line, " "+dir) {
		return yes
	}
	return no
}
