// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build unix

package queue

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"runtime/pprof"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/liustack/sqlite/internal/procstat"
)

// cpuTime is procstat.CPU, failing t when it fails.
func cpuTime(t *testing.T) time.Duration {
	t.Helper()
	d, err := procstat.CPU()
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// A Consume with nothing to do uses next to no CPU: it looks for messages
// once a second, and the commits of its own process wake it. It handles a
// message before the second that is measured and one after, so it ran all
// along. CPU time is that of the process: a second in which the Consume
// only looked for messages, for less time than the bound in all, and the
// process used more, is measured again, up to three times, or passes on a
// runner whose system calls are slow (slowSyscalls) when the process ran
// its own code for less than the bound, the system ran its calls no longer
// than it does there (maxSystem), and it started no more goroutines than
// it does elsewhere. A second in which the Consume did more fails at once.
// A failure tells where the process ran in one more second.
func TestIdleCPU(t *testing.T) {
	db := openDB(t)
	q := newQueue(t, db, "jobs")
	handled := make(chan string, 1)
	var mu sync.Mutex
	var steps []traceStep
	counting := false
	r := consume(t, q, func(_ context.Context, m *Message) error {
		handled <- string(m.Body)
		return nil
	}, consumeFunc(func(c *consumeConfig) {
		c.trace = func(step string, start time.Time, d time.Duration) {
			mu.Lock()
			if counting {
				steps = append(steps, traceStep{step, start, d})
			}
			mu.Unlock()
		}
	}))
	publish(t, q, "before")
	if b := recv(t, handled, "a message is handled before"); b != "before" {
		t.Fatalf("handled %q", b)
	}
	// Past its result, and the first round of cleanup.
	eventually(t, 5*time.Second, "the message is gone", func() bool {
		return count(t, db, `SELECT count(*) FROM `+view(defaultTable)) == 0
	})
	waitRounds()
	for n := 1; ; n++ {
		runtime.GC()
		mu.Lock()
		counting, steps = true, nil
		mu.Unlock()
		rt := readIdle(t)
		used, start := cpuTime(t), time.Now()
		time.Sleep(time.Second)
		used, wall := cpuTime(t)-used, time.Since(start)
		after := readIdle(t)
		mu.Lock()
		counting = false
		did := steps
		mu.Unlock()
		// What the Consume did, and how long it ran, which is the most
		// CPU it could use: it waits in sleep, and runs each other step on
		// one goroutine.
		var looks int
		other := false // a step other than looking and sleeping
		var ran time.Duration
		var what []string
		for _, s := range did {
			what = append(what, fmt.Sprintf("%s at %v for %v", s.step, s.start.Sub(start).Round(100*time.Microsecond), s.d.Round(100*time.Microsecond)))
			switch s.step {
			case "next":
				looks++
				ran += s.d
			case "sleep", "deadline":
			default:
				other = true
			}
		}
		t.Logf("%v of CPU in %v. The process: %s. The Consume: %s", used, wall, rt.during(after), strings.Join(what, ", "))
		if used <= wall/50 {
			break
		}
		msg := fmt.Sprintf("an idle Consume used %v of CPU in %v, want less than 2%%", used, wall)
		if other || looks > 2 || ran > wall/50 {
			t.Fatal(msg + profileSecond(t))
		}
		user, sys, started := after.user-rt.user, after.sys-rt.sys, after.created-rt.created
		if slowSyscalls && user <= wall/50 && sys <= wall*maxSystem/100 && rt.created >= 0 && started <= maxStarted {
			t.Logf("%s: the Consume only looked for messages, for %v in all, the process ran its own code for %v and started %d goroutines, and the rest, %v, is time the system took for its calls: passed on this runner", msg, ran, user, started, sys)
			break
		}
		if n == 3 {
			t.Fatal(msg + profileSecond(t))
		}
		t.Logf("%s: the Consume only looked for messages, for %v in all, and the rest is other code of the process: measured again", msg, ran)
	}
	r.alive(t)
	publish(t, q, "after")
	if b := recv(t, handled, "a message is handled after"); b != "after" {
		t.Fatalf("handled %q", b)
	}
}

// idleRuntime is what the Go runtime and the system tell of the process
// apart from the Consume: the CPU of the process in user and system mode,
// how long its threads waited for a CPU, and the free memory of the heap the runtime holds and has not given back
// to the system. Its background scavenger gives that back, at up to 1% of
// GOMAXPROCS, with a call to the system for each piece.
type idleRuntime struct {
	user, sys time.Duration
	switches  int64         // the times its threads were switched off a CPU
	created   int64         // goroutines started, -1 if not known
	wait      time.Duration // the threads of the process waited for a CPU, -1 if not known
	free      int64         // free memory of the heap not given back, bytes
	released  int64         // memory of the heap given back, bytes
}

func readIdle(t *testing.T) idleRuntime {
	t.Helper()
	s := []metrics.Sample{{Name: "/memory/classes/heap/free:bytes"}, {Name: "/memory/classes/heap/released:bytes"}, {Name: "/sched/goroutines-created:goroutines"}}
	metrics.Read(s)
	var u syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &u); err != nil {
		t.Fatal(err)
	}
	created := int64(-1)
	if s[2].Value.Kind() == metrics.KindUint64 {
		created = int64(s[2].Value.Uint64())
	}
	wait, err := procstat.Wait()
	if err != nil {
		wait = -1
	}
	return idleRuntime{
		wait:     wait,
		user:     time.Duration(u.Utime.Nano()),
		sys:      time.Duration(u.Stime.Nano()),
		switches: int64(u.Nvcsw + u.Nivcsw),
		created:  created,
		free:     int64(s[0].Value.Uint64()),
		released: int64(s[1].Value.Uint64()),
	}
}

// during says what changed from a to b.
func (a idleRuntime) during(b idleRuntime) string {
	wait := "not known"
	if a.wait >= 0 && b.wait >= 0 {
		wait = (b.wait - a.wait).String()
	}
	return fmt.Sprintf("user %v, system %v, its threads waited for a CPU %s and were switched off one %d times, %d goroutines started, free heap not given back %d KiB at the start and %d KiB at the end, heap given back %d KiB",
		b.user-a.user, b.sys-a.sys, wait, b.switches-a.switches, b.created-a.created, a.free>>10, b.free>>10, (b.released-a.released)>>10)
}

// profileSecond runs the CPU profiler for one more idle second, after the
// seconds measured, so that it costs them nothing, and gives where the
// process ran, as go tool pprof lists it, for the message of a failure.
// It samples each millisecond: the 100 a second of StartCPUProfile would
// give a handful of samples for the few tens of milliseconds to explain.
// The runtime then prints "cannot set cpu profile rate until previous
// profile has finished" as StartCPUProfile asks for its own rate, and keeps
// the one set here.
func profileSecond(t *testing.T) string {
	f, err := os.Create(filepath.Join(t.TempDir(), "cpu.pprof"))
	if err != nil {
		return fmt.Sprintf(". No CPU profile: %v", err)
	}
	runtime.SetCPUProfileRate(1000)
	if err := pprof.StartCPUProfile(f); err != nil {
		f.Close()
		return fmt.Sprintf(". No CPU profile: %v", err)
	}
	split := readIdle(t)
	used := cpuTime(t)
	time.Sleep(time.Second)
	used = cpuTime(t) - used
	about := split.during(readIdle(t))
	pprof.StopCPUProfile()
	if err := f.Close(); err != nil {
		return fmt.Sprintf(". No CPU profile: %v", err)
	}
	exe, err := os.Executable()
	if err != nil {
		return fmt.Sprintf(". The CPU profile of one more second is %s: %v", f.Name(), err)
	}
	gobin, err := exec.LookPath("go")
	if err != nil {
		return fmt.Sprintf(". The CPU profile of one more second is %s, and no go command lists it: %v", f.Name(), err)
	}
	out, err := exec.CommandContext(t.Context(), gobin, "tool", "pprof", "-top", "-nodecount=30", exe, f.Name()).CombinedOutput()
	if err != nil {
		return fmt.Sprintf(". The CPU profile of one more second is %s, go tool pprof failed: %v: %s", f.Name(), err, out)
	}
	return fmt.Sprintf(". One more second under the CPU profiler used %v (%s), and the process ran (go tool pprof -top):\n%s", used, about, out)
}

// slowSyscalls says the system calls of the runner can cost many times
// what they cost elsewhere. On the Intel Mac runners of CI, while other
// test binaries ran beside, idle seconds used 24 to 42ms of CPU, of which
// the code of the process (user time) was 5 to 8ms and the rest system
// time, mostly in the calls with which the Go runtime parks and wakes its
// threads (kevent, pthread_cond_wait, pthread_cond_signal). The same
// second uses 2 to 10ms on an M4 Mac and on linux, also beside a busy loop
// for every core and more. There, a second over the bound passes when the
// Consume only looked for messages, the process ran its own code for less
// than the bound, the system ran its calls for no longer than maxSystem,
// and it started no more goroutines than maxStarted: it ran no longer and
// woke no more often than elsewhere.
var slowSyscalls = runtime.GOOS == "darwin" && runtime.GOARCH == "amd64"

// maxStarted is the most goroutines an idle second may start on a runner
// with slow system calls. It starts 21 to 30 on an M4 Mac, arm64 and amd64
// (Rosetta), the most after the tests before it: each read of the poller
// of the driver (10 a second) starts one, and so does the release of the
// read slot of the wal-index a millisecond after each read (vfs). A timer
// that fires twice as often starts 20 more.
const maxStarted = 35

// maxSystem is the most system time an idle second may use on a runner with
// slow system calls, in percent of the second: 60ms, 1.6 times the most
// the Intel Mac runners of CI used in the seconds the test logged (16 to
// 37ms). A second that spends 200ms in system calls fails.
const maxSystem = 6
