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

	"golang.org/x/sys/unix"
	"golang.org/x/term"
)

// terminalModes are the modes of the terminal fd for a session.
//
// While a statement runs the terminal gives what is typed as it comes, as in
// raw mode, but Ctrl-C is SIGINT and output is written as before. In the
// mode of a line at a time the terminal would edit what is typed ahead, or
// what is left of a paste of many lines: it drops the end of a line past
// 1024 bytes (macOS) or 4096 (Linux) with no word. It shows nothing of it
// then: the editor does when it reads the line.
func terminalModes(fd int) modes {
	var before *unix.Termios
	set := func(t *unix.Termios) { unix.IoctlSetTermios(fd, setTermios, t) }
	return modes{
		raw: func() error {
			if before == nil {
				t, err := unix.IoctlGetTermios(fd, getTermios)
				if err != nil {
					return err
				}
				before = t
			}
			_, err := term.MakeRaw(fd)
			return err
		},
		ahead: func() {
			t := *before
			t.Iflag &^= unix.ICRNL | unix.INLCR | unix.IGNCR | unix.ISTRIP | unix.IXON
			t.Lflag &^= unix.ICANON | unix.ECHO | unix.ECHONL | unix.IEXTEN
			t.Lflag |= unix.ISIG
			t.Cc[unix.VMIN], t.Cc[unix.VTIME] = 1, 0
			set(&t)
		},
		before: func() { set(before) },
	}
}

// hungUp says the other end of the terminal fd is closed.
func hungUp(fd int) bool {
	p := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
	n, err := unix.Poll(p, 0)
	return n > 0 && err == nil && p[0].Revents&(unix.POLLHUP|unix.POLLERR) != 0
}

// endSignals are the signals that end the process, which must put the
// terminal back in its mode first. One the process started with ignored, as
// SIGHUP under nohup, is left ignored: a handler would end the process on a
// signal it was told to ignore.
func endSignals() []os.Signal {
	var sigs []os.Signal
	for _, s := range []os.Signal{syscall.SIGTERM, syscall.SIGHUP, syscall.SIGQUIT} {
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
