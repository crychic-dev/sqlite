// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package procstat

import (
	"os"
	"syscall"
	"time"
	"unsafe"
)

// rusageInfoV4 is struct rusage_info_v4 of <sys/resource.h>. Its times
// count ticks of mach_absolute_time: nanoseconds on an Intel Mac, 125/3
// nanoseconds on Apple silicon.
type rusageInfoV4 struct {
	uuid                 [16]byte
	userTime, systemTime uint64
	_                    [2]uint64 // ri_pkg_idle_wkups, ri_interrupt_wkups
	pageins              uint64
	_                    [29]uint64 // ri_wired_size to ri_interval_max_phys_footprint
	runnableTime         uint64
}

// rusage reads the rusage_info_v4 of the process (proc_pid_rusage).
func rusage() (ri rusageInfoV4, err error) {
	// proc_info(PROC_INFO_CALL_PIDRUSAGE, pid, RUSAGE_INFO_V4, 0, &ri, 0)
	if _, _, e := syscall.Syscall6(syscall.SYS_PROC_INFO, 9, uintptr(os.Getpid()), 4, 0, uintptr(unsafe.Pointer(&ri)), 0); e != 0 {
		return ri, e
	}
	return ri, nil
}

// PageIns is how many page faults of the process read the disk so far
// (ri_pageins of proc_pid_rusage, RUSAGE_INFO_V4).
func PageIns() (int64, error) {
	ri, err := rusage()
	if err != nil {
		return 0, err
	}
	return int64(ri.pageins), nil
}

// Wait is how long the threads of the process were ready to run and
// waited for a CPU so far, all of them together, as the system counts it
// (proc_pid_rusage, RUSAGE_INFO_V4).
func Wait() (time.Duration, error) {
	ri, err := rusage()
	if err != nil {
		return 0, err
	}
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0, err
	}
	// The ticks in nanoseconds: the CPU time of the process in both.
	ticks := ri.userTime + ri.systemTime
	if ticks == 0 {
		return 0, nil
	}
	ns := float64(ru.Utime.Nano() + ru.Stime.Nano())
	return time.Duration(float64(ri.runnableTime) * ns / float64(ticks)), nil
}
