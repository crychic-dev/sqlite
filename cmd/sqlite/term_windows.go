// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package main

import (
	"os"
	"syscall"

	"golang.org/x/sys/windows"
)

// endSignals are the signals that end the process, which must take the
// console out of raw mode first: Go gives SIGTERM as the console closes.
func endSignals() []os.Signal { return []os.Signal{syscall.SIGTERM} }

func reraise(os.Signal) { os.Exit(1) }

// enableVT makes the console of f read the escapes the line editor writes,
// and gives what puts it back.
func enableVT(f *os.File) func() {
	h := windows.Handle(f.Fd())
	var mode uint32
	if windows.GetConsoleMode(h, &mode) != nil {
		return func() {}
	}
	if windows.SetConsoleMode(h, mode|windows.ENABLE_VIRTUAL_TERMINAL_PROCESSING) != nil {
		return func() {}
	}
	return func() { windows.SetConsoleMode(h, mode) }
}
