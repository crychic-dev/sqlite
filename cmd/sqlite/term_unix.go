// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build !windows

package main

import (
	"os"
	"os/signal"
	"syscall"
	"time"
)

// endSignals are the signals that end the process, which must take the
// terminal out of raw mode first. One the process started with ignored, as
// SIGHUP under nohup, is left ignored: a handler would end the process on a
// signal it was told to ignore.
func endSignals() []os.Signal {
	var sigs []os.Signal
	for _, s := range []os.Signal{syscall.SIGTERM, syscall.SIGHUP} {
		if !signal.Ignored(s) {
			sigs = append(sigs, s)
		}
	}
	return sigs
}

// reraise ends the process by sig, as it would have ended without the
// handler.
func reraise(sig os.Signal) {
	signal.Reset(sig)
	syscall.Kill(syscall.Getpid(), sig.(syscall.Signal))
	// The signal comes on its own time: exit only if it does not, as when
	// the process was started with it ignored.
	time.Sleep(time.Second)
	os.Exit(1)
}

// enableVT makes the terminal of f read the escapes the line editor
// writes, and gives what puts it back: nothing to do outside windows.
func enableVT(*os.File) func() { return func() {} }
