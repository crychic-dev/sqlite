// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package queue

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liustack/sqlite"
)

// The tests of this file run the queue in processes of their own, which
// they kill. The process runs this test binary with QUEUE_TEST_HELPER
// naming one of helpers, and QUEUE_TEST_DB the database file.
const (
	helperEnv = "QUEUE_TEST_HELPER"
	dbEnv     = "QUEUE_TEST_DB"
)

func TestMain(m *testing.M) {
	if name := os.Getenv(helperEnv); name != "" {
		os.Exit(runHelper(name, os.Getenv(dbEnv)))
	}
	os.Exit(m.Run())
}

// say writes a line to the standard output, which the test reads. A line
// is one write, so that the lines of goroutines do not mix.
var sayMu sync.Mutex

func say(format string, args ...any) {
	sayMu.Lock()
	defer sayMu.Unlock()
	fmt.Fprintf(os.Stdout, format+"\n", args...)
}

func envInt(name string) int {
	n, _ := strconv.Atoi(os.Getenv(name))
	return n
}

var helpers = map[string]func(ctx context.Context, q *Queue) int{
	"crash":    crashHelper,
	"hold":     holdHelper,
	"publish":  publishHelper,
	"busy":     busyHelper,
	"prefetch": prefetchHelper,
	"lines":    linesHelper,
}

// linesHelper says "ready", and then publishes each line it reads on its
// standard input as a message. Once Publish returned it says "published B
// T", B the body and T the time on the clock in nanoseconds since 1970.
func linesHelper(ctx context.Context, q *Queue) int {
	say("ready")
	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		if err := q.Publish(ctx, []byte(in.Text())); err != nil {
			say("error %v", err)
			return 1
		}
		say("published %s %d", in.Text(), time.Now().UnixNano())
	}
	return 0
}

func runHelper(name, path string) int {
	h := helpers[name]
	if h == nil {
		say("no helper %q", name)
		return 1
	}
	// As the docs open a database.
	db, err := sqlite.Open("file:" + filepath.ToSlash(path))
	if err != nil {
		say("error %v", err)
		return 1
	}
	defer db.Close()
	ctx := context.Background()
	q, err := New(ctx, db, "jobs")
	if err != nil {
		say("error %v", err)
		return 1
	}
	return h(ctx, q)
}

// crashHelper consumes with holds of 100ms. Its handler says "taken N", N
// the attempt, and exits the process, but for the message "probe": then it
// says "probe", returns nil and stops Consume 200ms later, and the helper
// says "idle". QUEUE_TEST_ATTEMPTS sets MaxAttempts.
func crashHelper(ctx context.Context, q *Queue) int {
	opts := []ConsumeOption{timed(func(t *timing) { t.lease, t.renew = 100*time.Millisecond, 30*time.Millisecond })}
	if n := envInt("QUEUE_TEST_ATTEMPTS"); n > 0 {
		opts = append(opts, MaxAttempts(n))
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	err := q.Consume(ctx, func(_ context.Context, m *Message) error {
		if string(m.Body) == "probe" {
			say("probe")
			time.AfterFunc(200*time.Millisecond, cancel)
			return nil
		}
		say("taken %d", m.Attempt)
		os.Exit(3)
		return nil
	}, opts...)
	if err != context.Canceled {
		say("error %v", err)
		return 1
	}
	say("idle")
	return 0
}

// holdHelper consumes with one worker, so that it takes one message only,
// and holds of 2 seconds, renewed each holdRenew. Its handler says "taken"
// and waits until the process is killed.
func holdHelper(ctx context.Context, q *Queue) int {
	err := q.Consume(ctx, func(ctx context.Context, m *Message) error {
		say("taken")
		select {}
	}, Workers(1), timed(func(t *timing) { t.lease, t.renew = 2*time.Second, holdRenew }))
	say("error %v", err)
	return 1
}

// holdRenew is how often holdHelper renews its hold.
const holdRenew = 150 * time.Millisecond

// prefetchHelper consumes with one worker and Prefetch(2), and holds of 2
// seconds, renewed each holdRenew. Its handler says "taken B N", B the body
// and N the attempt. For the message "a" it then waits for a line on its
// standard input, says "returned a" and returns nil. For the others it
// waits until the process is killed.
func prefetchHelper(ctx context.Context, q *Queue) int {
	in := bufio.NewReader(os.Stdin)
	err := q.Consume(ctx, func(ctx context.Context, m *Message) error {
		say("taken %s %d", m.Body, m.Attempt)
		if string(m.Body) != "a" {
			select {}
		}
		if _, err := in.ReadString('\n'); err != nil {
			say("error %v", err)
			select {}
		}
		say("returned a")
		return nil
	}, Workers(1), Prefetch(2), timed(func(t *timing) { t.lease, t.renew = 2*time.Second, holdRenew }))
	say("error %v", err)
	return 1
}

// publishHelper publishes from 8 goroutines until it is killed, each
// message with a body of its own: alone with Publish, or with PublishTx in
// a transaction that also inserts the body into the table orders. It says
// "published B" once Publish, or the commit, returned. Meanwhile a Consume
// of 4 workers says "handled B" before its handler returns nil, and fails
// one message in four.
func publishHelper(ctx context.Context, q *Queue) int {
	failed := make(chan error, 1)
	fail := func(err error) {
		select {
		case failed <- err:
		default:
		}
	}
	go func() {
		err := q.Consume(ctx, func(ctx context.Context, m *Message) error {
			if rand.IntN(4) == 0 {
				return errors.New("fails")
			}
			say("handled %s", m.Body)
			return nil
		}, Workers(4), timed(func(t *timing) { t.backoff = func(int) time.Duration { return 10 * time.Millisecond } }))
		fail(fmt.Errorf("Consume returned %v", err))
	}()
	say("ready")
	for g := range 8 {
		go func() {
			for i := 0; ; i++ {
				body := fmt.Sprintf("%d-%d-%d", os.Getpid(), g, i)
				if i%2 == 0 {
					if err := q.Publish(ctx, []byte(body)); err != nil {
						fail(err)
						return
					}
					say("published %s", body)
					continue
				}
				err := func() error {
					tx, err := q.db.BeginTx(ctx, nil)
					if err != nil {
						return err
					}
					defer tx.Rollback() // when it fails
					if _, err := tx.Exec(`INSERT INTO orders (body) VALUES (?)`, body); err != nil {
						return err
					}
					if err := q.PublishTx(ctx, tx, []byte(body)); err != nil {
						return err
					}
					return tx.Commit()
				}()
				if err != nil {
					fail(err)
					return
				}
				say("published %s tx", body)
			}
		}()
	}
	say("error %v", <-failed)
	return 1
}

// busyHelper runs what a program that uses the queue does: 4 goroutines
// publish, 2 publish in a transaction that also writes a row of the program,
// 2 write rows of the program alone, and a Consume of 8 workers handles the
// messages, each with a write of the program. It says "ready", and starts
// once it reads a line, for QUEUE_TEST_RUN milliseconds. Each goroutine
// writes every QUEUE_TEST_EVERY_MS milliseconds on average, as fast as it
// can when it is 0.
//
// The run ends by a flag, not by a context: a call still running then runs
// to its end. The end of a context would interrupt its statement, and with
// it the others of its batch of group commit, which then fail with
// SQLITE_ABORT_ROLLBACK: what the driver does then is not what this tests.
// Consume, whose context is the only way to stop it, is stopped once no
// other call runs and the handlers no longer write.
//
// It says "published B" and "handled B" for each message, "error E" for
// each error, "late K T" for a call of kind K (publish, publishTx, handled,
// write) that began in the run and returned after its end, T after it
// began, "work A X H W" with the calls of each kind that returned in the
// run (published alone, in a transaction, handled, written), and "done"
// once it stopped.
func busyHelper(ctx context.Context, q *Queue) int {
	say("ready")
	if _, err := bufio.NewReader(os.Stdin).ReadString('\n'); err != nil {
		say("error %v", err)
		return 1
	}
	run := time.Duration(envInt("QUEUE_TEST_RUN")) * time.Millisecond
	ends := time.Now().Add(run)
	end := make(chan struct{})
	time.AfterFunc(run, func() { close(end) })
	over := func() bool {
		select {
		case <-end:
			return true
		default:
			return false
		}
	}
	every := time.Duration(envInt("QUEUE_TEST_EVERY_MS")) * time.Millisecond
	// next waits for the next turn of a goroutine, false once the run ends.
	// A turn comes every on average, after a wait drawn from half to one and
	// a half of it, so that the goroutines of the processes do not all write
	// at the same moments.
	next := func() bool {
		if every == 0 {
			return !over()
		}
		select {
		case <-time.After(every/2 + rand.N(every)):
			return !over()
		case <-end:
			return false
		}
	}
	const (
		kindPublish = iota
		kindPublishTx
		kindHandled
		kindWrite
	)
	kinds := [...]string{"publish", "publishTx", "handled", "write"}
	var errs atomic.Int64
	var work [len(kinds)]atomic.Int64
	// call runs one call of kind k, and says how it went.
	call := func(k int, f func() error) error {
		began := time.Now()
		err := f()
		if returned := time.Now(); returned.After(ends) && began.Before(ends) {
			say("late %s %v", kinds[k], returned.Sub(began).Round(100*time.Microsecond))
		} else if err == nil && returned.Before(ends) {
			work[k].Add(1)
		}
		if err != nil {
			errs.Add(1)
			say("error %s: %v", kinds[k], err)
		}
		return err
	}
	db := q.db
	// The handlers write rows of the program while writes is true. Setting
	// it false waits for the handlers that write.
	var writing sync.RWMutex
	writes := true
	cctx, stopConsume := context.WithCancel(ctx)
	defer stopConsume()
	consumed := make(chan struct{})
	go func() {
		defer close(consumed)
		err := q.Consume(cctx, func(_ context.Context, m *Message) error {
			writing.RLock()
			defer writing.RUnlock()
			if writes {
				if err := call(kindHandled, func() error {
					_, err := db.Exec(`UPDATE counts SET n = n + 1 WHERE name = 'handled'`)
					return err
				}); err != nil {
					return err
				}
			}
			say("handled %s", m.Body)
			return nil
		}, Workers(8))
		if err != context.Canceled {
			errs.Add(1)
			say("error Consume: %v", err)
		}
	}()
	// The calls have a context with no end, and wait for the write lock up
	// to the busy timeout.
	bg := context.Background()
	pid := os.Getpid()
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Go(func() {
			for i := 0; next(); i++ {
				body := fmt.Sprintf("%d-p%d-%d", pid, g, i)
				if call(kindPublish, func() error { return q.Publish(bg, []byte(body)) }) == nil {
					say("published %s", body)
				}
			}
		})
	}
	for g := range 2 {
		wg.Go(func() {
			for i := 0; next(); i++ {
				body := fmt.Sprintf("%d-t%d-%d", pid, g, i)
				err := call(kindPublishTx, func() error {
					tx, err := db.BeginTx(bg, nil)
					if err != nil {
						return err
					}
					defer tx.Rollback()
					if _, err := tx.Exec(`INSERT INTO orders (body) VALUES (?)`, body); err != nil {
						return err
					}
					if err := q.PublishTx(bg, tx, []byte(body)); err != nil {
						return err
					}
					return tx.Commit()
				})
				if err == nil {
					say("published %s", body)
				}
			}
		})
	}
	for range 2 {
		wg.Go(func() {
			for next() {
				call(kindWrite, func() error {
					_, err := db.ExecContext(bg, `UPDATE counts SET n = n + 1 WHERE name = 'written'`)
					return err
				})
			}
		})
	}
	wg.Wait()
	writing.Lock()
	writes = false
	writing.Unlock()
	stopConsume()
	<-consumed
	say("work %d %d %d %d", work[kindPublish].Load(), work[kindPublishTx].Load(), work[kindHandled].Load(), work[kindWrite].Load())
	say("done")
	if errs.Load() > 0 {
		return 1
	}
	return 0
}

// helper is a process that runs a helper.
type helper struct {
	cmd *exec.Cmd
	in  io.WriteCloser // its standard input
	// read is closed once its output is read to the end, which is when the
	// process ended. exec.Cmd.Wait closes the pipe: it must come after.
	read chan struct{}

	mu   sync.Mutex
	more *sync.Cond
	said []string
	eof  bool
}

// helperDeadline is how long a helper may run.
const helperDeadline = 3 * time.Minute

// startHelper starts the helper name on the database file path, with the
// environment variables env more.
func startHelper(t *testing.T, name, path string, env ...string) *helper {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, "-test.run=^$")
	cmd.Env = append(append(os.Environ(), helperEnv+"="+name, dbEnv+"="+path), env...)
	cmd.Stderr = os.Stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	h := &helper{cmd: cmd, in: in, read: make(chan struct{})}
	h.more = sync.NewCond(&h.mu)
	// A helper that hangs is killed, and says so, so that the test fails
	// and does not wait for it.
	late := time.AfterFunc(helperDeadline, func() {
		h.mu.Lock()
		h.said = append(h.said, fmt.Sprintf("killed: it still ran %v after it started", helperDeadline))
		h.mu.Unlock()
		cmd.Process.Kill()
	})
	go func() {
		defer close(h.read)
		defer late.Stop()
		r := bufio.NewReader(out)
		for {
			// A line cut by a kill has no end, and is left out.
			line, err := r.ReadString('\n')
			h.mu.Lock()
			if err == nil {
				h.said = append(h.said, strings.TrimSuffix(line, "\n"))
			} else {
				h.eof = true
			}
			h.more.Broadcast()
			h.mu.Unlock()
			if err != nil {
				return
			}
		}
	}()
	t.Cleanup(func() {
		cmd.Process.Kill()
		h.wait()
	})
	return h
}

// waitFor waits until the helper said n lines that start with prefix,
// failing the test if it ends first or it takes 30 seconds.
func (h *helper) waitFor(t *testing.T, prefix string, n int) {
	t.Helper()
	late := false
	timer := time.AfterFunc(30*time.Second, func() {
		h.mu.Lock()
		late = true
		h.more.Broadcast()
		h.mu.Unlock()
	})
	defer timer.Stop()
	h.mu.Lock()
	defer h.mu.Unlock()
	for {
		k := 0
		for _, l := range h.said {
			if strings.HasPrefix(l, prefix) {
				k++
			}
		}
		if k >= n {
			return
		}
		if h.eof || late {
			t.Fatalf("the helper said %d lines %q..., want %d: %q", k, prefix, n, h.said[max(0, len(h.said)-5):])
		}
		h.more.Wait()
	}
}

// begin tells the helper to start, with a line on its standard input.
func (h *helper) begin(t *testing.T) {
	t.Helper()
	if _, err := io.WriteString(h.in, "go\n"); err != nil {
		t.Fatal(err)
	}
}

// wait waits for the helper to end, and gives its exit code and what it
// said.
func (h *helper) wait() (int, []string) {
	<-h.read
	h.cmd.Wait()
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.cmd.ProcessState.ExitCode(), h.said
}

// kill kills the helper, as kill -9 does, and waits for it to end.
func (h *helper) kill() []string {
	h.cmd.Process.Kill()
	_, said := h.wait()
	return said
}

// A message whose handler makes the process exit each time is taken
// MaxAttempts times, each take counted, and then it is dead, and no
// handler gets it again. MaxAttempts is 5 here, the 20 of the docs with
// QUEUE_STRESS.
func TestCrashingHandler(t *testing.T) {
	t.Parallel()
	attempts := sized(5, 0)
	want := attempts
	if want == 0 {
		want = defaultMaxAttempts
	}
	path := filepath.Join(t.TempDir(), "q.db")
	db := openPath(t, path)
	q := newQueue(t, db, "jobs")
	publish(t, q, "boom")
	for run := 1; run <= want+1; run++ {
		if run > want {
			// The last Consume takes this one, once it runs, and not the
			// dead message. The probe is published once the last hold of
			// the message ended, so that it comes after the message in
			// the order of a take: the take of the probe makes the
			// message dead too. Before that, the Consume could take the
			// probe alone, and end while its next take, the one that
			// would make the message dead, waited for the write lock.
			eventually(t, 10*time.Second, "the last hold of the message ended", func() bool {
				return count(t, db, `SELECT count(*) FROM `+view(defaultTable)+
					` WHERE id = 1 AND state = 1 AND run_at <= CAST(round(unixepoch('subsec') * 1000) AS INTEGER)`) == 1
			})
			publish(t, q, "probe")
		}
		h := startHelper(t, "crash", path, fmt.Sprint("QUEUE_TEST_ATTEMPTS=", attempts))
		code, said := h.wait()
		if run <= want && (code != 3 || len(said) != 1 || said[0] != fmt.Sprint("taken ", run)) {
			t.Fatalf("run %d: exit code %d, said %q, want taken %d and the exit", run, code, said, run)
		}
		if run > want && (code != 0 || !slices.Equal(said, []string{"probe", "idle"})) {
			t.Fatalf("run %d: exit code %d, said %q, want only the probe", run, code, said)
		}
	}
	r := rowsOf(t, db, defaultTable, "1")
	if len(r) != 1 || r[0].state != stateDead || r[0].attempt != want || r[0].err.String != leaseEnded {
		t.Fatalf("the message: %+v, want it dead after %d attempts, with why", r, want)
	}
}

// A Consume that waits gets a message another process published within
// 300ms, also with no poll of its own: while it waits, the driver looks for
// commits of other processes each 100ms. Each message comes at another
// moment between those looks. A time past its bound is explained by the
// disk, a stall or a look that ran late (trials, pollTicks).
func TestOtherProcessWakes(t *testing.T) {
	t.Parallel()
	trials(t, func(t *testing.T, tr *trial) {
		path := filepath.Join(t.TempDir(), "q.db")
		db := openPath(t, path)
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		tr.pollTicks(t, q, nil)
		h := startHelper(t, "lines", path)
		h.waitFor(t, "ready", 1)
		got := make(chan time.Time, 1)
		consume(t, q, func(context.Context, *Message) error {
			got <- time.Now()
			return nil
		}, timed(func(t *timing) { t.poll = time.Hour }))
		for i := range 5 {
			time.Sleep(time.Duration(rand.IntN(100)) * time.Millisecond)
			if _, err := io.WriteString(h.in, fmt.Sprintln(i)); err != nil {
				t.Fatal(err)
			}
			h.waitFor(t, fmt.Sprintf("published %d ", i), 1)
			at := recv(t, got, "the message of the other process is handled")
			published := h.publishedAt(t, fmt.Sprint(i))
			t.Logf("handled %v after it was published", at.Sub(published))
			tr.late("handled after the other process published it", published, at, -time.Second, 300*time.Millisecond)
		}
	})
}

// A Follow that waits reads a message another process published within
// 300ms, as a Consume does, and does not wait for its next read, with the
// same explanations. The helper's New gives no Retain, which leaves the
// one of the queue.
func TestOtherProcessWakesFollow(t *testing.T) {
	t.Parallel()
	trials(t, func(t *testing.T, tr *trial) {
		path := filepath.Join(t.TempDir(), "q.db")
		db := openPath(t, path)
		tr.watch(t, db)
		q := newQueue(t, db, "jobs", Retain(time.Hour), limited(func(l *limits) { l.poll = time.Hour }))
		tr.pollTicks(t, q, nil)
		pos, err := q.Last(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		h := startHelper(t, "lines", path)
		h.waitFor(t, "ready", 1)
		got := make(chan time.Time, 5)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			done <- q.Follow(ctx, pos, func(ms []*Message, _ Pos) error {
				for range ms {
					got <- time.Now()
				}
				return nil
			})
		}()
		defer func() {
			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Errorf("Follow: %v", err)
			}
		}()
		for i := range 5 {
			time.Sleep(time.Duration(rand.IntN(100)) * time.Millisecond)
			if _, err := io.WriteString(h.in, fmt.Sprintln(i)); err != nil {
				t.Fatal(err)
			}
			h.waitFor(t, fmt.Sprintf("published %d ", i), 1)
			at := recv(t, got, "the message of the other process is read")
			published := h.publishedAt(t, fmt.Sprint(i))
			t.Logf("read %v after it was published", at.Sub(published))
			tr.late("read after the other process published it", published, at, -time.Second, 300*time.Millisecond)
		}
	})
}

// publishedAt is when the lines helper said it published body.
func (h *helper) publishedAt(t *testing.T, body string) time.Time {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, l := range h.said {
		if rest, ok := strings.CutPrefix(l, "published "+body+" "); ok {
			ns, err := strconv.ParseInt(rest, 10, 64)
			if err != nil {
				t.Fatalf("the helper said %q", l)
			}
			return time.Unix(0, ns)
		}
	}
	t.Fatalf("the helper did not say it published %s", body)
	return time.Time{}
}

// When the process that holds a message is killed, a Consume that waits
// takes it once its hold ends, within a second, and not at the next poll.
// A time past its bound is explained by the disk or a stall (trials).
func TestKilledHolder(t *testing.T) {
	t.Parallel()
	trials(t, func(t *testing.T, tr *trial) {
		path := filepath.Join(t.TempDir(), "q.db")
		db := openPath(t, path)
		tr.watch(t, db)
		q := newQueue(t, db, "jobs")
		publish(t, q, "x")
		h := startHelper(t, "hold", path)
		h.waitFor(t, "taken", 1)
		running, got := make(chan struct{}, 1), make(chan time.Time, 1)
		consume(t, q, func(_ context.Context, m *Message) error {
			if string(m.Body) == "y" {
				running <- struct{}{}
			} else {
				got <- time.Now()
			}
			return nil
		}, timed(func(t *timing) { t.poll = time.Hour }))
		// The Consume runs once it handled y: then it looks at x, held, and
		// waits for the hold to end, long before it does.
		publish(t, q, "y")
		recv(t, running, "the Consume handles y")
		// The hold ends at run_at, or a renewal later if one comes before the
		// kill.
		r := rowsOf(t, db, defaultTable, "CAST(body AS TEXT) = 'x'")
		if len(r) != 1 || r[0].state != stateTaken || r[0].attempt != 1 {
			t.Fatalf("before the kill: %+v, want the message held", r)
		}
		holdEnds := time.UnixMilli(r[0].runAt)
		h.kill()
		at := recv(t, got, "the message is taken again")
		t.Logf("taken %v after the hold ended", at.Sub(holdEnds))
		tr.late("taken after the hold ended", holdEnds, at, -5*time.Millisecond, holdRenew+time.Second)
	})
}

// When the process dies, the messages Prefetch took ahead and those whose
// result was not yet written come again once their hold ends, each take
// counted, as the message of the handler that ran: a, whose handler
// returned and whose result the test kept from being written, b, whose
// handler ran on the worker meanwhile, and c, taken ahead and waiting for
// it. d, never taken, comes at once.
func TestKilledPrefetch(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "q.db")
	db := openPath(t, path)
	q := newQueue(t, db, "jobs")
	for _, b := range []string{"a", "b", "c", "d"} {
		publish(t, q, b)
	}
	h := startHelper(t, "prefetch", path)
	h.waitFor(t, "taken a 1", 1)
	if got := heldBodies(t, q); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("held: %q, want a, b and c", got)
	}
	// The transaction holds the write lock of the file: the helper writes
	// nothing while it is open.
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`CREATE TABLE orders (body TEXT)`); err != nil {
		t.Fatal(err)
	}
	h.begin(t)
	h.waitFor(t, "taken b 1", 1)
	said := h.kill()
	if !slices.Contains(said, "returned a") {
		t.Fatalf("the helper said %q, want a returned", said)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	holdEnds := map[string]time.Time{}
	for _, r := range rowsOf(t, db, defaultTable, "1") {
		b := string(r.body)
		switch {
		case b == "d" && r.state == stateWaiting && r.attempt == 0:
		case b != "d" && r.state == stateTaken && r.attempt == 1:
			holdEnds[b] = time.UnixMilli(r.runAt)
		default:
			t.Fatalf("after the kill: %+v, want a, b and c held, d waiting", r)
		}
	}
	if len(holdEnds) != 3 {
		t.Fatalf("held after the kill: %v, want a, b and c", holdEnds)
	}
	type call struct {
		body    string
		attempt int
		at      time.Time
	}
	calls := make(chan call, 4)
	consume(t, q, func(_ context.Context, m *Message) error {
		calls <- call{string(m.Body), m.Attempt, time.Now()}
		return nil
	})
	for range 4 {
		c := recv(t, calls, "a message is handled")
		if c.body == "d" {
			// Found waiting, not taken, after the kill: the first take of it.
			if c.attempt != 1 {
				t.Errorf("d: attempt %d, want 1", c.attempt)
			}
			continue
		}
		ends := holdEnds[c.body]
		t.Logf("%s taken %v after its hold ended", c.body, c.at.Sub(ends))
		if c.attempt != 2 {
			t.Errorf("%s: attempt %d, want 2: the take that died counts", c.body, c.attempt)
		}
		// Not before the hold ends (a clock step of windows, 15.6ms, aside),
		// and well before a hold of the Consume, 30 seconds: the next look
		// for messages, at most a second later, finds it, also on a loaded
		// machine.
		if c.at.Before(ends.Add(-20*time.Millisecond)) || c.at.After(ends.Add(10*time.Second)) {
			t.Errorf("%s taken %v after its hold ended, want once it ended", c.body, c.at.Sub(ends))
		}
	}
}

// presentBodies gives the bodies of the messages in the table, each with its
// state.
func presentBodies(t *testing.T, db *sql.DB) map[string]int {
	t.Helper()
	rows, err := db.Query(`SELECT body, state FROM ` + view(defaultTable))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var b []byte
		var state int
		if err := rows.Scan(&b, &state); err != nil {
			t.Fatal(err)
		}
		out[string(b)] = state
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// integrity fails the test unless db passes integrity_check.
func integrity(t *testing.T, db *sql.DB) {
	t.Helper()
	var ok string
	if err := db.QueryRow(`PRAGMA integrity_check`).Scan(&ok); err != nil || ok != "ok" {
		t.Fatalf("integrity_check: %q, %v", ok, err)
	}
}

// A process killed while it publishes and consumes loses no message whose
// Publish returned: each is in the table, or a handler got it. A message
// published in a transaction comes with the row of the program the
// transaction wrote. 4 kills, 20 with QUEUE_STRESS.
func TestKillKeepsPublished(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("kills processes")
	}
	path := filepath.Join(t.TempDir(), "q.db")
	db := openPath(t, path)
	newQueue(t, db, "jobs")
	if _, err := db.Exec(`CREATE TABLE orders (body TEXT PRIMARY KEY) STRICT`); err != nil {
		t.Fatal(err)
	}
	published, handled := map[string]bool{}, map[string]bool{}
	for round := range sized(4, 20) {
		h := startHelper(t, "publish", path)
		h.waitFor(t, "published ", 200)
		time.Sleep(time.Duration(rand.IntN(50)) * time.Millisecond)
		for _, l := range h.kill() {
			switch f := strings.Fields(l); f[0] {
			case "published":
				published[f[1]] = len(f) == 3
			case "handled":
				handled[f[1]] = true
			case "ready":
			default:
				t.Fatalf("round %d: the helper said %q", round, l)
			}
		}
		integrity(t, db)
		there := presentBodies(t, db)
		orders := map[string]bool{}
		for _, b := range column(t, db, `SELECT body FROM orders`) {
			orders[b] = true
		}
		lost := 0
		for b, inTx := range published {
			if _, ok := there[b]; !ok && !handled[b] {
				lost++
				t.Errorf("round %d: %s was published and is gone, never handled", round, b)
			}
			if inTx && !orders[b] {
				t.Errorf("round %d: %s was published in a transaction whose row is gone", round, b)
			}
			if lost > 10 {
				t.FailNow()
			}
		}
		// A message published in a transaction is said once the commit
		// returned, and a kill can come between: its row of the program
		// is there from the commit on, and so must its message be.
		for b := range orders {
			if _, ok := there[b]; !ok && !handled[b] {
				t.Errorf("round %d: the row of orders of %s is there, and its message is gone, never handled", round, b)
				if lost++; lost > 10 {
					t.FailNow()
				}
			}
		}
		t.Logf("round %d: %d published, %d handled, %d in the table", round, len(published), len(handled), len(there))
	}
}

// column gives the first column of the rows of a query, as text.
func column(t *testing.T, db *sql.DB, query string, args ...any) []string {
	t.Helper()
	rows, err := db.Query(query, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// normalEvery is how often each goroutine of the busy helpers writes, on
// average, in the processes that share a database at a normal load, when
// a commit of the file takes commit: a quarter of what the file can take.
// Each helper writes from 8 goroutines, and handles about the 6 messages
// they publish, each with 3 writes (the take, the row of the program, the
// result): with 3 helpers up to 78 commits in each turn, which take a
// quarter of it when it lasts 312 commits. It is at least 200ms.
//
// The load is set from the file, not fixed: a fixed one is normal on one
// disk and more than the file can take on another. Between processes, a
// writer that finds the file locked sleeps and looks again (SQLite's busy
// handler), while the writers of the process that holds it go in turn. So
// past what the file can take, one process writes and the others wait for
// the whole run: what a commit of 10ms did to the processes of the test
// at a fixed 5 turns a second.
func normalEvery(commit time.Duration) time.Duration {
	return max(200*time.Millisecond, 312*commit)
}

// commitTime is how long a write of one row takes on db, the median of 30.
func commitTime(t *testing.T, db *sql.DB) time.Duration {
	t.Helper()
	var d timings
	for range 30 {
		start := time.Now()
		if _, err := db.Exec(`UPDATE counts SET n = n + 1 WHERE name = 'probe'`); err != nil {
			t.Fatal(err)
		}
		d = append(d, time.Since(start))
	}
	return d.at(0.5)
}

// A program that publishes, consumes and writes rows of its own gets no
// "database is locked", nor any other error: one process at full load, and
// 3 processes on one database at a normal load. Each message published is
// handled, or waits in the table. 1.5 seconds each, or 5 turns at a normal
// load if longer, 30 seconds with QUEUE_STRESS. It runs alone, and so do
// its two cases, so that the load of other tests on the disk does not
// change what the file can take while it runs.
func TestProcessesNoLocked(t *testing.T) {
	if testing.Short() {
		t.Skip("runs processes")
	}
	run := time.Duration(sized(1500, 30_000)) * time.Millisecond
	t.Run("one process at full load", func(t *testing.T) {
		busyRun(t, 1, false, run)
	})
	t.Run("three at a normal load", func(t *testing.T) {
		busyRun(t, 3, true, run)
	})
}

// Processes that all write as fast as they can on one database can get
// "database is locked": between processes SQLite's own lock and busy
// handler apply, and a writer that waits past busy_timeout gets it, as
// docs/guides/database-is-locked.md says. This runs 3 such processes, for the
// work on the driver that would let the writers of processes wait in turn.
// It runs with QUEUE_PROCESSES_FULL set.
func TestProcessesFullLoad(t *testing.T) {
	if os.Getenv("QUEUE_PROCESSES_FULL") == "" {
		t.Skip("set QUEUE_PROCESSES_FULL to run it")
	}
	busyRun(t, 3, false, time.Duration(sized(1500, 30_000))*time.Millisecond)
}

// busyRun runs n busy helpers on one database at once for run, each
// goroutine of each writing as fast as it can, or at a normal load
// (normalEvery), then for 5 turns at least. None may say an error, and
// each must publish alone and in a transaction, handle messages and write
// rows of its own in the run. Each message published is then handled, or
// waits in the table, and the rows of the program written with them are
// those of the messages published with them.
func busyRun(t *testing.T, n int, normal bool, run time.Duration) {
	path := filepath.Join(t.TempDir(), "q.db")
	db := openPath(t, path)
	newQueue(t, db, "jobs") // the tables, before the processes start
	for _, s := range []string{
		`CREATE TABLE orders (body TEXT PRIMARY KEY) STRICT`,
		`CREATE TABLE counts (name TEXT PRIMARY KEY, n INTEGER NOT NULL) STRICT`,
		`INSERT INTO counts VALUES ('handled', 0), ('written', 0), ('probe', 0)`,
	} {
		if _, err := db.Exec(s); err != nil {
			t.Fatal(err)
		}
	}
	var every time.Duration
	if normal {
		commit := commitTime(t, db)
		every = normalEvery(commit)
		run = max(run, 5*every)
		t.Logf("a commit takes %v: each goroutine writes every %v, for %v", commit, every, run)
	}
	var hs []*helper
	for range n {
		hs = append(hs, startHelper(t, "busy", path,
			fmt.Sprint("QUEUE_TEST_RUN=", run.Milliseconds()), fmt.Sprint("QUEUE_TEST_EVERY_MS=", every.Milliseconds())))
	}
	// They start at once, each set up.
	for _, h := range hs {
		h.waitFor(t, "ready", 1)
	}
	for _, h := range hs {
		h.begin(t)
	}
	published, handled := map[string]bool{}, map[string]bool{}
	inTx := map[string]bool{}
	for i, h := range hs {
		code, said := h.wait()
		var work []int
		var late []string
		for _, l := range said {
			switch f := strings.Fields(l); f[0] {
			case "published":
				published[f[1]] = true
				if strings.Contains(f[1], "-t") {
					inTx[f[1]] = true
				}
			case "handled":
				handled[f[1]] = true
			case "late":
				late = append(late, strings.Join(f[1:], " "))
			case "work":
				for _, s := range f[1:] {
					n, _ := strconv.Atoi(s)
					work = append(work, n)
				}
			case "ready", "done":
			default:
				t.Errorf("process %d said %q", i, l)
			}
		}
		if code != 0 {
			t.Errorf("process %d: exit code %d", i, code)
		}
		if len(work) != 4 {
			t.Errorf("process %d said no work: %q", i, said[max(0, len(said)-5):])
			continue
		}
		t.Logf("process %d: in the run %d published alone, %d in a transaction, %d handled, %d rows written alone. Running at its end: %q",
			i, work[0], work[1], work[2], work[3], late)
		if slices.Contains(work, 0) {
			t.Errorf("process %d did not do each kind of work in the run", i)
		}
	}
	if t.Failed() {
		t.FailNow()
	}
	integrity(t, db)
	// The processes may publish faster than they handle, so what they left
	// is looked for in the table: draining it can take longer than the run.
	// Each process gave back what it held as it stopped.
	there := presentBodies(t, db)
	lost, notWaiting := 0, 0
	for b := range published {
		state, ok := there[b]
		switch {
		case !ok && !handled[b]:
			lost++
		case ok && !handled[b] && state != stateWaiting:
			notWaiting++
		}
	}
	if lost > 0 || notWaiting > 0 {
		t.Errorf("of %d messages published, %d are neither handled nor in the table, %d left in the table do not wait",
			len(published), lost, notWaiting)
	}
	if c := count(t, db, `SELECT count(*) FROM `+view(defaultTable)+` WHERE state <> ?`, stateWaiting); c > 0 {
		t.Errorf("%d rows of the table do not wait", c)
	}
	orders := column(t, db, `SELECT body FROM orders`)
	for _, b := range orders {
		if !inTx[b] {
			t.Errorf("the row of %s was written, and its message was not published", b)
		}
	}
	if len(orders) != len(inTx) {
		t.Errorf("%d rows of orders, %d messages published with them", len(orders), len(inTx))
	}
}
