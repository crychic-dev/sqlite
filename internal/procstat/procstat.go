// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package procstat reads what the system counts of the process: the CPU
// time it used, how long its threads waited for a CPU, how many of its
// page faults read the disk and how much of its memory is in RAM. The tests
// read them to tell a time the system did not run the process from one in
// which it ran, one in which it waited for the disk to page its memory in,
// and a stall in which the race detector reset its memory (for the stalls
// they record). Only tests import it.
package procstat
