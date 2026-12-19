// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package queue

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"runtime/debug"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/liustack/sqlite/internal/queuehook"
)

// The defaults of the options of Consume.
const (
	defaultWorkers     = 10
	defaultMaxAttempts = 20
	defaultMaxRun      = 30 * time.Minute
	// defaultAheadBytes is the most bytes of bodies the messages that
	// Prefetch takes ahead hold.
	defaultAheadBytes = 16 << 20
	// maxPrefetch is the most Prefetch may be. Past 1000 a backlog drains
	// little faster, and more messages come again after a crash. Each
	// message held is a timer and a row of each renewal, and the holds of
	// the messages taken ahead end up to Prefetch milliseconds early
	// (takeAhead).
	maxPrefetch = 1000
)

const (
	// maxBackoff is the longest a message waits after its handler failed.
	maxBackoff = 24 * time.Hour
	// maxError is the most bytes of an error a row keeps.
	maxError = 4 << 10
)

// timing is how long Consume waits for what, apart from its options. Tests
// make it short.
type timing struct {
	// lease is how long a message is held from when it is taken or its
	// hold renewed, and renew how often the holds are renewed.
	lease, renew time.Duration
	// poll is the longest Consume waits before it looks for messages
	// again, for those that other processes publish.
	poll time.Duration
	// shutdown is how long the handlers have to return once ctx ends, and
	// cancelled how long those cancelled then have, so that their
	// messages are given back.
	shutdown, cancelled time.Duration
	// stuck is how long a handler cancelled at MaxRun has to return before
	// it counts as stuck.
	stuck time.Duration
	// retryWait is the first and the longest wait before a statement that
	// failed runs again. Consume never gives up on the database. The first
	// try again comes soon, as most failures are a lock held a little
	// long. The longest wait is well inside a hold, so that a result whose
	// write failed is tried several times before the hold of its message
	// ends: once the database works again, it lands before another Consume
	// may take the message and run it a second time. A try that fails
	// writes nothing, so trying each 5 seconds costs the disk nothing.
	retryWait [2]time.Duration
	// errorEvery is how often a *DatabaseError of each kind of statement
	// may go to OnError at most.
	errorEvery time.Duration
	// backoff is how long a message waits after its handler failed on
	// attempt n.
	backoff func(n int) time.Duration
}

func defaultTiming() timing {
	return timing{
		lease:      30 * time.Second,
		renew:      10 * time.Second,
		poll:       time.Second,
		shutdown:   8 * time.Second,
		cancelled:  time.Second,
		stuck:      30 * time.Second,
		retryWait:  [2]time.Duration{100 * time.Millisecond, 5 * time.Second},
		errorEvery: errorEvery,
		backoff:    func(n int) time.Duration { return backoff(n, rand.Float64()) },
	}
}

// backoff is how long a message waits after its handler failed on attempt
// n: n⁴ seconds, 10% less to 10% more as r goes from 0 to 1, and at most
// maxBackoff.
func backoff(n int, r float64) time.Duration {
	s := math.Pow(float64(n), 4) * (0.9 + 0.2*r)
	if s >= maxBackoff.Seconds() {
		return maxBackoff
	}
	return time.Duration(s * float64(time.Second))
}

type consumeConfig struct {
	sub         string
	dead        bool
	workers     int
	prefetch    int
	maxAttempts int
	maxRun      time.Duration
	onError     func(error)
	t           timing
	// aheadBytes is the most bytes of bodies the messages taken ahead
	// hold. Tests make it small.
	aheadBytes int
	// trace, when set by a test, gets when each statement of a take
	// started and how long it ran ("take"), its wait for the write lock
	// counted, and the same of each read of what it took ("fetch"), of
	// each look for when the next message is due ("next"), and of each
	// sleep before the next look ("sleep"), after how long it was to sleep at
	// most ("deadline"). It also gets each try of a renewal of the holds,
	// from the time its pace counts from ("renew", or "renew failed"), the
	// statement of each, from when it got a connection, its wait for the
	// write lock counted ("renew statement", before the try), and each
	// write that gives back messages taken ahead ("give back"). As
	// Consume ends, it gets each of its waits: the ping that confirms the
	// database closed ("ping"), stop ("stop"), the end of the loops of
	// renewal and cleanup ("loops"), and that of OnError and sqlite.Stats
	// ("end").
	trace func(step string, start time.Time, d time.Duration)
}

// ConsumeOption is an option of Consume.
type ConsumeOption interface{ consumeOption(*consumeConfig) }

type consumeFunc func(*consumeConfig)

func (f consumeFunc) consumeOption(c *consumeConfig) { f(c) }

// Workers is how many messages Consume handles at once, each in a goroutine
// of its own: 10 if not given. Without Prefetch, Consume takes a message
// only for a worker that is free, and a worker takes its next message only
// once the result of its last one is written, so it holds at most n.
func Workers(n int) ConsumeOption { return consumeFunc(func(c *consumeConfig) { c.workers = n }) }

// Prefetch lets Consume hold up to n messages more than its workers run: 0
// if not given, at most 1000. They are messages taken ahead, which wait for
// a worker in the order they came due, and messages whose handler returned
// and whose result is not yet written: the worker goes on to the next
// message while the result is written. The messages taken ahead hold at
// most 16 MiB of bodies. It drains a backlog faster when handlers take less
// than a millisecond or so, as each worker no longer waits for a write
// before its next message.
//
// The cost is in what a crash does. When the process dies, these messages
// come again once their hold ends, within 30 seconds (those taken ahead up
// to n milliseconds more, which keeps their order), as those of the
// handlers that ran: each take counts, and those whose handler returned run
// again. While they wait in this process, no other Consume takes them, also
// when its workers are free, and they may wait behind a slow handler. When
// ctx ends, those taken ahead go back at once, the take not counted, and
// Consume waits for the results being written as for the handlers that
// run. 100 is a good start for a large backlog of fast handlers: the gain
// is largest with few workers.
func Prefetch(n int) ConsumeOption { return consumeFunc(func(c *consumeConfig) { c.prefetch = n }) }

// MaxAttempts is how many times a message may be taken: 20 if not given.
// Each take counts, also when the process stops or dies before the handler
// returns, so that a message that makes the process crash stops coming. A
// message taken that many times and not handled is dead.
func MaxAttempts(n int) ConsumeOption {
	return consumeFunc(func(c *consumeConfig) { c.maxAttempts = n })
}

// MaxRun is how long a handler may run: 30 minutes if not given. Then its
// context is cancelled, and its message is no longer held for it, so that
// another Consume takes it once the hold ends. If the handler then returns
// an error, RetryIn too, the attempt is a failure. If it returns nil, the
// message is handled, and NoRetry still makes it dead.
func MaxRun(d time.Duration) ConsumeOption {
	return consumeFunc(func(c *consumeConfig) { c.maxRun = d })
}

type noRetry struct{ err error }

func (e *noRetry) Error() string {
	if e.err == nil {
		return "queue: no retry"
	}
	return e.err.Error()
}

func (e *noRetry) Unwrap() error { return e.err }

// NoRetry, returned by a handler, makes the message dead now with err as
// its error, however many attempts it has left, also once the context of
// the handler was cancelled.
func NoRetry(err error) error { return &noRetry{err} }

type retryIn struct{ d time.Duration }

func (e *retryIn) Error() string { return fmt.Sprintf("queue: retry in %v", e.d) }

// RetryIn, returned by a handler, gives the message back to be taken again
// after d, and this take does not count: for a handler that cannot do its
// work yet, as when a service it calls asks it to wait.
func RetryIn(d time.Duration) error { return &retryIn{d} }

// The causes of the end of the context of a handler.
var (
	errMaxRun   = errors.New("queue: the handler ran past MaxRun")
	errShutdown = errors.New("queue: Consume is shutting down")
	errClosed   = errors.New("queue: the database is closed")
)

// errRemoved is what Consume returns once its subscription is removed.
var errRemoved = errors.New("queue: Consume ended")

// renewHook, when set by a test, is called before each renewal of the
// holds, and the error it gives is that of the renewal.
var renewHook atomic.Pointer[func() error]

// errHoldNotRenewed is the cause of the end of the context of a handler
// whose hold would end before the next renewal could extend it.
var errHoldNotRenewed = errors.New("queue: the hold of the message could not be renewed, and would end before the next renewal: the database fails or is busy, and once the hold ends another Consume may take the message")

// errNotHeld is the cause of the end of the context of a handler whose
// message is no longer held for it.
var errNotHeld = errors.New("queue: the message is no longer held for this handler: it went to the subscriptions the queue got, it was removed with its subscription (Unsubscribe) or deleted (Delete), or its hold ended and it was taken again")

// leaseEnded is the error of a message that was taken and whose hold ended
// before its handler had a result.
const leaseEnded = "queue: taken and not handled before the hold ended: the process stopped or died, or the handler ran past MaxRun"

// Consume is Subscription.Consume on the default subscription of the
// queue, that of a queue with no named subscription. It fails once the
// queue has one: the messages go to the named subscriptions then
// (Subscribe).
func (q *Queue) Consume(ctx context.Context, h func(context.Context, *Message) error, opts ...ConsumeOption) error {
	return q.def.Consume(ctx, h, opts...)
}

// ConsumeDead is Subscription.ConsumeDead on the default subscription of
// the queue, that of a queue with no named subscription. It fails once the
// queue has one: the messages go to the named subscriptions then
// (Subscribe).
func (q *Queue) ConsumeDead(ctx context.Context, h func(context.Context, *Message) error, opts ...ConsumeOption) error {
	return q.def.ConsumeDead(ctx, h, opts...)
}

// Consume hands the messages of the subscription to h, until ctx
// ends: up to Workers at once, each in a goroutine of its own, the oldest
// first. When h returns nil, the message is handled. When h returns an
// error or panics, the message comes again after n⁴ seconds, n the number
// of times it was taken, 10% less to 10% more, and at most 24 hours. A
// message taken MaxAttempts times and not handled is dead: it is not taken
// again, and keeps its last error. NoRetry and RetryIn, returned by h, say
// otherwise.
//
// A message may be handled more than once: when the process dies after h
// did its work, or when the database fails for longer than the hold of the
// message before its result is written. Write h so that a second run does
// no harm.
//
// While h runs, its message is held for it, and no other Consume takes it.
// The context h gets ends at MaxRun, and at shutdown. It also ends once the
// message is no longer held for it, at the next renewal of the hold (each
// 10 seconds): when the queue gets its first named subscriptions and the
// message goes to them, when Unsubscribe removes its subscription, or when
// Delete deletes it. The subscriptions take the message only once the hold
// ends, 20 seconds later: a handler that stops when its context ends does
// not run it at once with theirs, as with MaxRun. And it ends 10 seconds
// before the hold would, when the hold could not be renewed by then, as
// while the database fails or is busy: once the hold ends, another Consume
// may take the message.
//
// When ctx ends, Consume takes no new message and gives the handlers up to
// 8 seconds to return. Then it cancels their contexts, gives back the
// messages of those that return an error, at once, or RetryIn, after its
// wait, as if they were not taken, and returns ctx.Err(). NoRetry and a
// panic count as at any other time. The message of a handler that does not
// return stays held for it for up to 30 seconds more, so that two handlers
// do not run it at once, and its goroutine stays. Once Consume returned, it
// writes nothing to the database: what such a handler returns later is not
// written, and its message comes again. Messages taken as ctx ended go back
// at once, the take not counted: if that write fails, OnError gets its
// error, and those still held come again once their hold ends. With
// Prefetch, the messages taken ahead also go back at once, the take not
// counted, and Consume waits for the results being written as it waits for
// the handlers.
//
// Consume returns only when it cannot go on, and never nil:
//
//   - ctx.Err(), once ctx ended.
//   - An error at once, when its options are wrong, or the subscription
//     was removed (Unsubscribe), or is the default one of a queue with a
//     named one.
//   - The error of database/sql, once the program closed the database.
//   - An error once Unsubscribe removed its subscription, also when it was
//     made again since, and once the queue of the default subscription got
//     a named one, with the error a Consume started then gets. Then it
//     ends as when ctx ends, and the contexts of the handlers that run end
//     as their messages are no longer held for them.
//   - On the queue of a table of package cdc, ErrStopped once the table
//     is no longer watched as it was when cdc.Watch gave the queue, and
//     an error once the table is not there or may have been renamed:
//     Consume checks the table as it starts and each minute, and makes its
//     triggers again when they are gone (cdc.Watch).
//
// Any other error it gives to OnError, and goes on. While the database
// fails, as it starts too, Consume tries again, 100 ms later and then twice
// as long each time up to 5 seconds, and takes messages again once the
// database works. The result of a handler is tried until it is written,
// and the holds of the messages are renewed while the database lets them.
// While each worker is held by a handler stuck past MaxRun, Consume takes
// no message and gives back those taken ahead, the take not counted, until
// one returns.
func (s *Subscription) Consume(ctx context.Context, h func(context.Context, *Message) error, opts ...ConsumeOption) error {
	return s.consume(ctx, h, false, opts)
}

// ConsumeDead hands the dead messages of the subscription to h, as Consume
// hands out the live ones: to handle them with a program, say one that
// reports them or keeps them elsewhere. When h returns nil, the dead
// message is deleted, and one with a key is kept for it as a message
// handled. When h fails, the message comes again as a live one does, its
// takes counted from 0 again. A dead message taken MaxAttempts times and
// not handled, or whose handler returns NoRetry, is given up: it stays dead
// and listed by Dead, and no ConsumeDead hands it out again. Requeue makes
// it live, and Delete or the limits on dead messages delete it.
//
// A dead message keeps why it died as its error, the Error that Dead lists
// and that h gets: the errors of h go to OnError, if one is given, and
// not to the table.
func (s *Subscription) ConsumeDead(ctx context.Context, h func(context.Context, *Message) error, opts ...ConsumeOption) error {
	return s.consume(ctx, h, true, opts)
}

// consume runs Consume, of the dead messages when dead is set.
func (s *Subscription) consume(ctx context.Context, h func(context.Context, *Message) error, dead bool, opts []ConsumeOption) error {
	q := s.q
	cfg := consumeConfig{sub: s.name, dead: dead, workers: defaultWorkers, maxAttempts: defaultMaxAttempts, maxRun: defaultMaxRun, t: defaultTiming(), aheadBytes: defaultAheadBytes}
	for _, o := range opts {
		o.consumeOption(&cfg)
	}
	switch {
	case h == nil:
		return errors.New("queue: Consume with no handler")
	case cfg.workers < 1:
		return fmt.Errorf("queue: Workers(%d): want 1 or more", cfg.workers)
	case cfg.prefetch < 0 || cfg.prefetch > maxPrefetch:
		return fmt.Errorf("queue: Prefetch(%d): want 0 to %d", cfg.prefetch, maxPrefetch)
	case cfg.maxAttempts < 1:
		return fmt.Errorf("queue: MaxAttempts(%d): want 1 or more", cfg.maxAttempts)
	case cfg.maxRun <= 0:
		return fmt.Errorf("queue: MaxRun(%v): want more than 0", cfg.maxRun)
	}
	c := &consumer{
		q: q, s: s, h: h, cfg: cfg, ctx: ctx, bg: context.WithoutCancel(ctx), sql: q.consumeSQL(cfg.dead),
		held: map[holdKey]*job{}, freed: make(chan struct{}, 1), quit: make(chan struct{}), cleaned: make(chan struct{}, 1),
		notes: newNotifier(cfg.onError, cfg.t.errorEvery),
	}
	// sqlite.Stats shows it from now on, as it reads the subscriptions too.
	removed := q.reg.Consuming(c.state)
	defer func() {
		start := time.Now()
		c.notes.end()
		removed()
		c.traceStep("end", start)
	}()
	if err := c.usable(ctx); err != nil {
		return err
	}
	// On the queue of a table of package cdc, the check of the table runs
	// as Consume starts and each every after (cdcLoop): an error that ends
	// Consume ends run as its context would, and Consume returns it.
	runCtx, stopRun := context.WithCancelCause(ctx)
	defer stopRun(nil)
	if q.cdc != nil {
		fatal, err := q.check(ctx)
		switch {
		case fatal != nil:
			return fatal
		case ctx.Err() != nil:
			return ctx.Err()
		case c.closedDB(err):
			return err
		case err != nil:
			c.failed(err, cleanStmt)
		}
	}
	renewed := make(chan struct{})
	go func() {
		defer close(renewed)
		c.renewLoop()
	}()
	cctx, endClean := context.WithCancel(c.bg)
	cleaned := make(chan struct{})
	go func() {
		defer close(cleaned)
		c.cleanLoop(cctx)
	}()
	checked := make(chan struct{})
	go func() {
		defer close(checked)
		if q.cdc != nil {
			c.cdcLoop(cctx, stopRun)
		}
	}()
	err := c.run(runCtx)
	if ctx.Err() == nil && runCtx.Err() != nil {
		err = context.Cause(runCtx)
	}
	ran := time.Now()
	endClean()
	<-cleaned
	<-checked
	<-renewed
	c.traceStep("loops", ran)
	return err
}

// cleanLoop starts a round of cleanup of the queue as Consume starts, and
// then each every, unless one runs or one started within every with the
// database of the queue. The first is not held back by the first use of
// the queue, as those of New and Publish are. The round of Consume ends
// with ctx, which ends before Consume returns: the round writes nothing
// after.
func (c *consumer) cleanLoop(ctx context.Context) {
	t := time.NewTicker(c.q.lim.every)
	defer t.Stop()
	var due, got time.Time
	for first := true; ; first = false {
		done, ok := c.q.cl.claim(c.q.lim.every, first)
		if h := c.q.hook; h != nil && h.tick != nil && !first {
			h.tick(due, got, ok)
		}
		if ok {
			err := c.q.round(ctx, "consume")
			c.q.cl.end(done)
			if c.q.cdc != nil {
				select {
				case c.cleaned <- struct{}{}:
				default:
				}
			}
			if err != nil && ctx.Err() == nil {
				c.failed(err, cleanStmt)
			}
		}
		select {
		case <-c.quit:
			return
		case due = <-t.C:
			got = time.Now()
		}
	}
}

// usable checks as Consume starts that its subscription may be used
// (Subscription.check), and fails when it may not. While the database
// fails, it tries again as run does. It gives the error of a database
// closed, and ctx.Err() once ctx ends.
func (c *consumer) usable(ctx context.Context) error {
	wait := c.cfg.t.retryWait[0]
	for {
		sctx, cancel := context.WithTimeout(ctx, c.q.wait)
		gone, err := c.s.check(sctx)
		cancel()
		switch {
		case err == nil:
			return gone
		case ctx.Err() != nil:
			return ctx.Err()
		case c.closedDB(err):
			return err
		}
		c.failed(err, readStmt)
		sleep(wait, ctx.Done(), nil, nil)
		wait = min(2*wait, c.cfg.t.retryWait[1])
	}
}

// nowMS is the time a statement runs at, in milliseconds since 1970.
// SQLite reads the clock once for each run of a statement, and in this
// driver its clock is Go's.
const nowMS = `CAST(round(unixepoch('subsec') * 1000) AS INTEGER)`

// consumeSQL is the statements of Consume.
type consumeSQL struct {
	next, take, takeAhead, fetch, release, taken, giveBack, died, renew, done, retry, again, dead string
}

// consumeSQL gives the statements of a Consume of the live messages, or of
// the dead ones when dead is set. Both go the same way, with these:
//
//   - waiting is the state of a delivery to hand out from run_at on, and
//     held that of one handed out, until run_at.
//   - attempt is the column that counts the takes.
//   - goneRunAt and goneDeadAt are the run_at and dead_at of a message
//     taken as many times as it may be, or whose handler returned NoRetry:
//     a live one is dead now, and a dead one is given up.
//
// They change only the deliveries of the subscription, by message (msg),
// and read the message for its body and when it was published.
func (q *Queue) consumeSQL(dead bool) consumeSQL {
	waiting, held, attempt := "0", "1", "attempt"
	goneRunAt, goneDeadAt := nowMS, nowMS
	// The errors of a hold that ended (take, ?7, and takeAhead, ?9), of a
	// handler that failed (retry) and of one that failed for the last time
	// (dead).
	takeErr, retryErr, deadErr := `, error = CASE WHEN state = 1 THEN ?%d ELSE error END`, `, error = ?5`, `, error = ?4`
	// The parameters of take and takeAhead, but those of mine.
	takeParams, aheadParams := 7, 9
	// What tells a message gone from one given back, of the same token.
	givenUp := ""
	if dead {
		waiting, held, attempt = "3", "4", "dead_attempt"
		goneRunAt, goneDeadAt = strconv.FormatInt(never, 10), "dead_at"
		// A dead message keeps why it died as its error (errArgs).
		takeErr, retryErr, deadErr = "", "", ""
		takeParams, aheadParams = 6, 8
		// A dead message given back keeps its token and is in state 3,
		// as one given up is: only that one is due never.
		givenUp = ` AND run_at = ` + goneRunAt
	}
	t := q.deliveries
	in := ` FROM ` + t + ` WHERE queue = ?1 AND sub = ?2 AND state = `
	// A message of subscription ?2 of queue ?1 taken is held for the take
	// until run_at. Each take has a token, chosen at random, so that a
	// result is written only while the message is held for the take that
	// handed it out: message ?1 of subscription ?2 held for token ?3.
	byToken := ` WHERE msg = ?1 AND sub = ?2 AND token = ?3 AND state = ` + held
	last := attempt + ` >= ?6`
	// Whether subscription ?2 may take messages: a named one, or the
	// default one of a queue with no named subscription. Once a queue has
	// some, what is left of the default subscription is theirs, handed over
	// a batch at a time: one that a Consume of the default subscription took
	// and handled in between, they would never get.
	open := `?2 <> '' OR NOT EXISTS (SELECT 1 FROM ` + q.subs + ` WHERE queue = ?1)`
	// Whether subscription ?2 is the one Consume was started on, declared
	// at parameter p, and, on the queue of a table of package cdc, whether
	// the table is still watched as it was then, of the generation in
	// parameter p+1, 0 for the other queues (Consume.mine). A take checks it
	// in its own statement, which may run after the subscription was removed
	// and made again, or the table watched again, since next looked. No
	// subscription is declared at the time of another of the queue
	// (declare), and no generation is that of another (package cdc).
	mine := func(p int) string {
		return fmt.Sprintf(`(?2 = '' OR EXISTS (SELECT 1 FROM %[1]s WHERE queue = ?1 AND sub = ?2 AND declared_at = ?%[3]d))
			AND (?%[4]d = 0 OR EXISTS (SELECT 1 FROM %[2]s WHERE queue = ?1 AND gen = ?%[4]d))`, q.subs, q.queues, p, p+1)
	}
	// What a take does to the messages it picks, with the error of a hold
	// that ended in parameter errAt: holds them until holdEnds, for token
	// ?3, or makes those taken ?6 times gone.
	set := func(errAt int, holdEnds string) string {
		e := takeErr
		if e != "" {
			e = fmt.Sprintf(e, errAt)
		}
		return `UPDATE ` + t + ` SET
				state = CASE WHEN ` + last + ` THEN 3 ELSE ` + held + ` END,
				` + attempt + ` = CASE WHEN ` + last + ` THEN ` + attempt + ` ELSE ` + attempt + ` + 1 END,
				token = ?3,
				run_at = CASE WHEN ` + last + ` THEN ` + goneRunAt + ` ELSE ` + holdEnds + ` END,
				dead_at = CASE WHEN ` + last + ` THEN ` + goneDeadAt + ` ELSE dead_at END` + e
	}
	// The messages that came due and those whose hold ended, up to ?5 of
	// each, the oldest first, with the columns cols, named as.
	due := func(cols, as string) string {
		return `SELECT ` + as + ` FROM (SELECT ` + cols + in + waiting + ` AND run_at <= ` + nowMS + ` ORDER BY run_at, msg LIMIT +?5)
				UNION ALL
				SELECT ` + as + ` FROM (SELECT ` + cols + in + held + ` AND run_at <= ` + nowMS + ` ORDER BY run_at, msg LIMIT +?5)`
	}
	// The messages of a JSON array of [msg, token] in parameter p.
	pairs := func(p string) string {
		return `(msg, token) IN (SELECT value ->> 0, value ->> 1 FROM json_each(` + p + `))`
	}
	return consumeSQL{
		// When the first waiting message comes due, when the first hold
		// ends, whether the subscription is still there: the default one,
		// or one declared at ?3, on a queue of generation ?4 (mine), and
		// whether it may take them.
		next: `SELECT (SELECT min(run_at)` + in + waiting + `), (SELECT min(run_at)` + in + held + `),
			` + mine(3) + `,
			` + open,
		// Holds for ?4 ms from when it runs, for token ?3, up to ?5
		// messages that came due or whose hold ended, the oldest first. A
		// message taken ?6 times is gone instead. ?7 is the error of a hold
		// that ended. The hold is counted from when the statement runs, not
		// from when it began to wait for the write lock. It takes none
		// unless the subscription may take them, checked on the few it
		// picked. The limit is +?5, not ?5: SQLite plans a LIMIT ? for the
		// value bound and compiles the statement again for each new value,
		// which would double what a take costs. It checks the subscription
		// as next does (mine).
		take: set(7, nowMS+` + ?4`) + `
			WHERE sub = ?2 AND msg IN (SELECT msg FROM (
				` + due(`msg, run_at`, `msg, run_at`) + `
				) WHERE (` + open + `) AND ` + mine(takeParams+1) + ` ORDER BY run_at, msg LIMIT +?5)`,
		// The take of a Consume with Prefetch. Of the messages take would
		// take, it takes the first ?7, for the free workers, and those after
		// them while the bodies of all the messages up to them hold ?8 bytes
		// at most, for the messages taken ahead. ?9 is the error of a hold
		// that ended. length(body) reads the length of a body, not the body.
		// The messages taken ahead wait in the order the take picked them,
		// the order they came due, and fetch gives them in the order of
		// run_at: so the hold of each ends a millisecond after that of the one
		// before it. Those of the free workers end ?4 ms from when the
		// statement runs, as those of take, and those after them up to ?5 -
		// ?7 ms later: no hold is shorter than without Prefetch.
		takeAhead: set(9, nowMS+` + ?4 + max(s.k, ?7) - ?7`) + `
			FROM (SELECT msg AS sid, k FROM (
				SELECT msg, row_number() OVER w AS k, sum(size) OVER w AS upto FROM (
					` + due(`msg, run_at, (SELECT length(body) FROM `+q.table+` WHERE id = msg) AS size`, `msg, run_at, size`) + `
					) WHERE (` + open + `) AND ` + mine(aheadParams+1) + `
				WINDOW w AS (ORDER BY run_at, msg ROWS UNBOUNDED PRECEDING)
				) WHERE k <= ?5 AND (k <= ?7 OR upto <= ?8)) AS s
			WHERE sub = ?2 AND msg = s.sid`,
		// The messages still held for token ?3, in the order of the end of
		// their holds, then of ID: takeAhead ends them in the order it picked
		// the messages, and take all at the same time. The body and when the
		// message was published are the message's.
		fetch: `SELECT d.msg, m.body, d.` + attempt + `, m.published_at, coalesce(d.error, ''), d.dead_at
			FROM ` + t + ` AS d JOIN ` + q.table + ` AS m ON m.id = d.msg
			WHERE d.queue = ?1 AND d.sub = ?2 AND d.state = ` + held + ` AND d.token = ?3 ORDER BY d.run_at, d.msg`,
		// Gives back the messages still held for token ?3, as if they were
		// not taken.
		release: `UPDATE ` + t + ` SET state = ` + waiting + `, run_at = ` + nowMS + `, ` + attempt + ` = ` + attempt + ` - 1
			WHERE queue = ?1 AND sub = ?2 AND state = ` + held + ` AND token = ?3`,
		// The messages still held for token ?3, as release left them when it
		// failed.
		taken: `SELECT msg, ` + attempt + in + held + ` AND token = ?3 ORDER BY run_at, msg`,
		// Gives back the messages of subscription ?2 of ?1, a JSON array of
		// [msg, token], still held for their tokens, as if they were not
		// taken.
		giveBack: `UPDATE ` + t + ` SET state = ` + waiting + `, run_at = ` + nowMS + `, ` + attempt + ` = ` + attempt + ` - 1
			WHERE sub = ?2 AND state = ` + held + ` AND ` + pairs("?1"),
		// The messages the take with token ?3 made gone.
		died: `SELECT msg, ` + attempt + `, error` + in + `3 AND token = ?3` + givenUp + ` ORDER BY run_at, msg`,
		// Holds for ?1 ms from when it runs the messages of subscription ?3
		// of ?2, a JSON array of [msg, token], and gives those still held.
		renew: `UPDATE ` + t + ` SET run_at = ` + nowMS + ` + ?1
			WHERE sub = ?3 AND state = ` + held + ` AND ` + pairs("?2") + `
			RETURNING msg, token`,
		// The triggers delete the message once no subscription has it to
		// handle, and keep its key.
		done:  `DELETE FROM ` + t + byToken,
		retry: `UPDATE ` + t + ` SET state = ` + waiting + `, run_at = ?4` + retryErr + byToken,
		again: `UPDATE ` + t + ` SET state = ` + waiting + `, run_at = ?4, ` + attempt + ` = ` + attempt + ` - 1` + byToken,
		dead:  `UPDATE ` + t + ` SET state = 3, run_at = ` + goneRunAt + `, dead_at = ` + goneDeadAt + deadErr + byToken,
	}
}

// consumer is a Consume that runs.
type consumer struct {
	q   *Queue
	h   func(context.Context, *Message) error
	cfg consumeConfig
	sql consumeSQL
	// s is the subscription the Consume handles: one removed and made
	// again is another.
	s *Subscription
	// ctx is the caller's context: once it ends, no handler starts, also
	// before run sees it and stops (fill).
	ctx context.Context
	// bg is the caller's context without its end: the parent of the
	// contexts of the handlers, and of the writes, which must land after
	// ctx ended.
	bg context.Context
	// quit is closed when Consume returns.
	quit chan struct{}
	// cleaned gets a value when a round of cleanup of Consume ended, on
	// the queue of a table of package cdc, for cdcLoop.
	cleaned chan struct{}

	mu sync.Mutex
	// held is the messages taken and not yet given a result in the table,
	// by id and token: a message whose hold ended may be taken again
	// while its first handler still runs.
	held map[holdKey]*job
	// busy is how many of them hold a worker: their handler runs, or
	// returned and has its result written before the worker goes on. The
	// others, Prefetch at most, were taken ahead and wait in ahead, oldest
	// first, their bodies aheadBytes long, or have their result written
	// while the worker went on. Unless Consume stops, ahead is empty while
	// a worker is free.
	busy       int
	ahead      []*job
	aheadBytes int
	// stopping is set once Consume stops: no handler starts, and ahead
	// stays empty.
	stopping bool
	// unrenewed says that the last renewal that ran failed: Consume then
	// takes no message ahead, which it could not keep held, but only for
	// the workers that are free. A renewal with no hold to renew does not
	// run, and leaves it: it is cleared by the first renewal that works,
	// which comes once a message is held again.
	unrenewed bool
	// freed gets a value when a message leaves held, or its worker.
	freed chan struct{}
	// lastErr is the last error of the database, lastErrAt when it came,
	// and errs how many came, for sqlite.Stats: kept once the database
	// works again.
	lastErr   error
	lastErrAt time.Time
	errs      int64
	// stuck is how many workers are held by a handler that is stuck
	// (job.stuck), and stuckScan when run last looked for new ones.
	stuck     int
	stuckScan time.Time
	// notes gives OnError the errors of the database and of the handlers
	// stuck, which are added with c.mu held, so that they keep their
	// order.
	notes *notifier

	// closed is set when Consume returns: a result that fails to be
	// written is not tried again. writing counts the results being
	// written that Consume waits for.
	closed  bool
	writing sync.WaitGroup
}

type holdKey struct{ id, token int64 }

// job is a message taken.
type job struct {
	m      Message
	token  int64
	start  time.Time
	ctx    context.Context
	cancel context.CancelCauseFunc
	stop   context.CancelFunc // ends ctx, and its timer of MaxRun
	// A job goes from ahead, taken ahead and waiting for a worker, to
	// running, its handler run by a worker, to returned. One taken for a
	// free worker starts running, and one that waited ahead may go to
	// returned without a worker: given back, or forgotten (unahead).
	// ahead says it waits, worker that it holds a worker, and returned
	// that its handler returned, or that it left ahead without one: then
	// neither watchHold nor renew act on it but to renew the hold of one
	// whose handler ran until its result is written. ctx and cancel are set
	// as it gets a worker, or just before: a job that is neither ahead nor
	// returned has them, and one that left ahead without a worker does not.
	ahead, worker, returned bool
	// stuck says that its handler ran past MaxRun and was found stuck
	// (findStuck), and has not returned since.
	stuck bool
	// holdEnds is when the hold of the message ends at the earliest, by
	// the clock of Go: a hold counted from just before the take or the
	// last renewal that found the message. watch cancels the handler once
	// less than a renewal is left of it, or gives back a message taken
	// ahead (watchHold).
	holdEnds time.Time
	watch    *time.Timer
}

func (j *job) key() holdKey { return holdKey{j.m.ID, j.token} }

// The statements of Consume that write run with q.write, or on a
// connection of q.onConn with the context of q.stmtCtx: a wait for a
// connection or the write lock that ends is a failure of the database, and
// once a statement runs, nothing ends it. The results are written after
// the caller's context ended. A take that waits as it ends does not run,
// and one that runs then runs to its end.

// lookCtx is the context of a statement that looks for messages: a read,
// which no other caller's write waits on. It waits for a connection up to
// q.wait, and ends with the caller's context ctx, so that Consume does not
// wait for a connection once ctx ended.
func (c *consumer) lookCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, c.q.wait)
}

// The kinds of statements of Consume, the Op of a *DatabaseError: of each,
// OnError gets at most one each errorEvery.
type stmtKind int

const (
	readStmt   stmtKind = iota // next, or the subscriptions as Consume starts
	takeStmt                   // a take
	renewStmt                  // a renewal of the holds
	resultStmt                 // the result of a handler
	cleanStmt                  // a round of cleanup
	numKinds
)

func (k stmtKind) String() string {
	return [numKinds]string{"read", "take", "renew", "result", "cleanup"}[k]
}

// failed notes that a statement of kind k failed with err, for
// sqlite.Stats, and gives it to OnError, at most one of k each errorEvery.
func (c *consumer) failed(err error, k stmtKind) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if k == renewStmt && len(c.held) == 0 {
		// The messages it would renew left as it waited: it renewed
		// nothing that matters (drop).
		return
	}
	c.count(err)
	c.notes.database(&DatabaseError{Queue: c.q.name, Sub: c.cfg.sub, Op: k.String(), Err: err, kind: k})
}

// count counts err, of a statement of the database that failed, for
// sqlite.Stats. c.mu is held.
func (c *consumer) count(err error) {
	c.lastErr, c.lastErrAt = err, time.Now()
	c.errs++
}

// findStuck marks the handlers that became stuck since it last looked, and
// tells OnError of each: they ran past MaxRun, and have not returned within
// stuck after their contexts were cancelled. It looks at most once a poll, unless
// now is set.
func (c *consumer) findStuck(now bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := time.Now()
	if !now && t.Sub(c.stuckScan) < c.cfg.t.poll {
		return
	}
	c.stuckScan = t
	var found []*job
	for _, j := range c.held {
		// Added one by one: Time.Add stops at the latest time, and the sum
		// of the durations could overflow.
		if j.worker && !j.returned && !j.stuck && !t.Before(j.start.Add(c.cfg.maxRun).Add(c.cfg.t.stuck)) {
			found = append(found, j)
		}
	}
	// In the order their time ran out: each has the same MaxRun, so the
	// oldest start first.
	slices.SortFunc(found, func(a, b *job) int {
		if d := a.start.Compare(b.start); d != 0 {
			return d
		}
		return cmp.Or(cmp.Compare(a.m.ID, b.m.ID), cmp.Compare(a.token, b.token))
	})
	for _, j := range found {
		j.stuck = true
		c.stuck++
		c.notes.add(&StuckError{Queue: c.q.name, Sub: c.cfg.sub, ID: j.m.ID, Attempt: j.m.Attempt, Started: j.start, run: j.key()})
	}
}

// state is how the Consume stands, for sqlite.Stats.
func (c *consumer) state() queuehook.ConsumeState {
	c.mu.Lock()
	defer c.mu.Unlock()
	return queuehook.ConsumeState{
		Sub: c.cfg.sub, Dead: c.cfg.dead, Workers: c.cfg.workers, Stuck: c.stuck,
		LastError: c.lastErr, LastErrorAt: c.lastErrAt, Errors: c.errs,
	}
}

// closedDB says err is that of a database the program closed. err must be
// sql.ErrConnDone, or have the error database/sql gives for a database
// closed, which it does not export: compared whole, so that an error of
// SQLite that holds its text, as one a trigger raises, is not taken for it.
// A ping of the database then confirms it: it fails the same way only once
// the database is closed.
func (c *consumer) closedDB(err error) bool {
	if !isClosed(err) {
		return false
	}
	start := time.Now()
	defer c.traceStep("ping", start)
	ctx, cancel := context.WithTimeout(c.bg, c.q.wait)
	defer cancel()
	return isClosed(c.q.db.PingContext(ctx))
}

// isClosed says whether err is, or wraps, sql.ErrConnDone or the error of
// database/sql for a database closed.
func isClosed(err error) bool {
	if err == nil {
		return false
	}
	if err == sql.ErrConnDone || err.Error() == "sql: database is closed" {
		return true
	}
	switch u := err.(type) {
	case interface{ Unwrap() error }:
		return isClosed(u.Unwrap())
	case interface{ Unwrap() []error }:
		return slices.ContainsFunc(u.Unwrap(), isClosed)
	}
	return false
}

// sleep waits for d, or until one of a, b and c is ready. A nil channel is
// never ready.
func sleep(d time.Duration, a, b, c <-chan struct{}) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-a:
	case <-b:
	case <-c:
	}
}

// run takes messages and starts their handlers until ctx ends, the
// database is closed or the subscription removed.
func (c *consumer) run(ctx context.Context) error {
	wait := c.cfg.t.retryWait[0]
	var lastNext time.Time // when next last ran
	for {
		if ctx.Err() != nil {
			return c.shutdown(ctx.Err())
		}
		free, ahead, stuck := c.slots()
		allStuck := free == 0 && past(stuck)
		c.findStuck(allStuck)
		if allStuck {
			// No worker is free until a handler stuck returns: the messages
			// taken ahead go back.
			c.giveBackAhead()
		}
		// With no worker free and nothing to take ahead, Consume takes
		// nothing. It still looks each poll whether the subscription is
		// there and the database open, also while the results of handlers
		// that returned cannot be written, and no hold is renewed.
		look := allStuck || free == 0 && ahead == 0
		if look && time.Since(lastNext) < c.cfg.t.poll {
			// Looked less than a poll ago, most often by the take that made
			// the last worker busy: wait for a worker, the poll or the
			// workers to count as stuck, so that a busy worker costs no
			// statement per message.
			until := lastNext.Add(c.cfg.t.poll)
			if !allStuck && stuck.After(time.Now()) && stuck.Before(until) {
				until = stuck
			}
			c.sleep(until, ctx.Done(), c.freed, nil)
			continue
		}
		// The signal is read before the table, so that a commit after the
		// read ends the sleep.
		_, fired := c.q.sig.Wait()
		looked := time.Now()
		lastNext = looked
		until, err := c.next(ctx)
		if c.cfg.trace != nil {
			c.cfg.trace("next", looked, time.Since(looked))
		}
		// With each worker busy, a take is only ahead: when it takes none,
		// Consume waits for a worker too.
		var freed <-chan struct{}
		took := false
		switch {
		case err != nil:
		case look:
			// Nothing to take: a worker that is free again wakes it.
			until, fired, freed = time.Now().Add(c.cfg.t.poll), nil, c.freed

		case until.IsZero():
			var taken int64
			took = true
			if taken, err = c.take(ctx, free, ahead); err == nil && taken == 0 {
				// next saw a message due that the take did not find. Most
				// often another Consume took it first. It may also be that
				// SQLite's clock is not Go's (a program can give it a
				// unixepoch of its own): Consume does not try again at
				// once, which would never end. A take only ahead also takes
				// none when the next body is longer than the bytes left to
				// the messages taken ahead: it tries again once a worker is
				// free, or at the next poll.
				until = time.Now().Add(c.cfg.t.retryWait[0])
				if free == 0 {
					until, freed = time.Now().Add(c.cfg.t.poll), c.freed
				}
			}
		}
		// Woken when the workers count as stuck: not once they do, which
		// would look again at once for as long as they are.
		if free == 0 && stuck.After(time.Now()) && !until.IsZero() && stuck.Before(until) {
			until = stuck
		}
		switch {
		case c.closedDB(err):
			return c.stop(err, errClosed)
		case errors.Is(err, errRemoved):
			// As when ctx ends, but the messages went with the subscription,
			// or to the named subscriptions the queue got: the next renewal
			// cancels the contexts of the handlers that run, and what they
			// write finds no row.
			return c.shutdown(err)
		case err != nil && ctx.Err() != nil:
			continue // the end of ctx, not a failure of the database
		case err != nil:
			k := readStmt
			if took {
				k = takeStmt
			}
			c.failed(err, k)
			sleep(wait, ctx.Done(), nil, nil)
			wait = min(2*wait, c.cfg.t.retryWait[1])
			continue
		}
		wait = c.cfg.t.retryWait[0]
		if !until.IsZero() {
			// While it sleeps on the signal, the driver also fires it for
			// commits of other processes.
			done := func() {}
			if fired != nil {
				done = c.q.sig.Watch()
			}
			c.sleep(until, ctx.Done(), fired, freed)
			done()
		}
	}
}

// sleep sleeps until until, or until one of a, b and d is ready, and tells
// the trace how long it was to sleep at most and how long it slept.
func (c *consumer) sleep(until time.Time, a, b, d <-chan struct{}) {
	slept := time.Now()
	most := time.Until(until)
	sleep(most, a, b, d)
	if c.cfg.trace != nil {
		c.cfg.trace("deadline", slept, most)
		c.cfg.trace("sleep", slept, time.Since(slept))
	}
}

// traceStep tells the trace, when a test set one, of step from start to now.
func (c *consumer) traceStep(step string, start time.Time) {
	if c.cfg.trace != nil {
		c.cfg.trace(step, start, time.Since(start))
	}
}

// past says that t is set and has come.
func past(t time.Time) bool { return !t.IsZero() && !time.Now().Before(t) }

// slots gives how many workers are free, how many messages to take ahead
// for them, and, when no worker is free, when all of them count as stuck
// if none returns before. Without Prefetch, ahead is 0. With it, ahead is
// how many more Consume may hold, once that is at least half of Prefetch,
// or a worker is free, while the messages taken ahead leave room for the
// longest body, and while the renewals work.
func (c *consumer) slots() (free, ahead int, stuck time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	free = c.cfg.workers - c.busy
	if room := c.cfg.prefetch - (len(c.held) - c.busy); room > 0 && !c.unrenewed &&
		(free > 0 || room >= (c.cfg.prefetch+1)/2) && c.aheadBytes+maxBody <= c.cfg.aheadBytes {
		ahead = room
	}
	if free > 0 {
		return free, ahead, time.Time{}
	}
	for _, j := range c.held {
		if !j.worker {
			continue
		}
		if j.returned {
			return 0, ahead, time.Time{}
		}
		// Added one by one: Time.Add stops at the latest time, and the sum
		// of the durations could overflow.
		if t := j.start.Add(c.cfg.maxRun).Add(c.cfg.t.stuck); t.After(stuck) {
			stuck = t
		}
	}
	return 0, ahead, stuck
}

// next says when to look for messages again: zero when one may be taken
// now, else when the next comes due or the next hold ends, at the latest
// after poll. It fails with errRemoved once the subscription is removed,
// also when it was declared again since, and once the queue of the default
// subscription has named ones.
func (c *consumer) next(ctx context.Context) (time.Time, error) {
	sctx, cancel := c.lookCtx(ctx)
	defer cancel()
	var waiting, held *int64
	var there, open bool
	if err := c.q.db.QueryRowContext(sctx, c.sql.next, append([]any{c.q.name, c.cfg.sub}, c.mine()...)...).Scan(&waiting, &held, &there, &open); err != nil {
		return time.Time{}, err
	}
	if !there {
		// Unwatch of package cdc removes the subscriptions of the queue of
		// its table too.
		if err := c.q.stopped(sctx, c.q.db); err != nil {
			if errors.Is(err, ErrStopped) {
				return time.Time{}, fmt.Errorf("%w: %w", errRemoved, err)
			}
			return time.Time{}, err
		}
		return time.Time{}, fmt.Errorf("%w: subscription %q of queue %q was removed (Unsubscribe), and gets no message", errRemoved, c.cfg.sub, c.q.name)
	}
	now := time.Now()
	until := now.Add(c.cfg.t.poll)
	if !open {
		// The default subscription of a queue that got named ones: it ends
		// with the error of a Consume of it started now.
		gone, err := c.s.check(sctx)
		if err != nil {
			return time.Time{}, err
		}
		if gone != nil {
			return time.Time{}, fmt.Errorf("%w: %w", errRemoved, gone)
		}
		return until, nil // they were all removed since
	}
	for _, at := range []*int64{waiting, held} {
		if at == nil {
			continue
		}
		t := time.UnixMilli(*at)
		if !t.After(now) {
			return time.Time{}, nil
		}
		if t.Before(until) {
			until = t
		}
	}
	return until, nil
}

// takeHook, when set by a test, is called by take before its statement.
var takeHook atomic.Pointer[func()]

// take takes with one statement up to free messages for the free workers
// and up to ahead more to wait for one, and starts the handlers of those
// it can. A message taken MaxAttempts times is made dead instead. It says
// how many messages the statement took or made dead. What follows the
// take, up to the start of the handlers, runs on the connection of the
// take: other callers that took the other connections of the pool do not
// keep it from giving back what it took, and a database closed meanwhile
// does not keep it from reading what it took.
func (c *consumer) take(ctx context.Context, free, ahead int) (int64, error) {
	if h := takeHook.Load(); h != nil {
		(*h)()
	}
	token := rand.Int64N(math.MaxInt64) + 1
	query, args := c.sql.take, append(c.errArgs(leaseEnded, c.q.name, c.cfg.sub, token, c.leaseMS(), free, c.cfg.maxAttempts), c.mine()...)
	if c.cfg.prefetch > 0 {
		// The messages taken ahead hold at most aheadBytes of bodies. Only
		// this take adds to them, and until it ends they only go.
		c.mu.Lock()
		left := c.cfg.aheadBytes - c.aheadBytes
		c.mu.Unlock()
		query, args = c.sql.takeAhead, append(c.errArgs(leaseEnded, c.q.name, c.cfg.sub, token, c.leaseMS(), free+ahead, c.cfg.maxAttempts, free, left), c.mine()...)
	}
	// The hold counts from when the statement runs, after this. That of a
	// message taken ahead ends up to ahead milliseconds later (takeAhead):
	// holdEnds is the earliest end.
	start := time.Now()
	holdEnds := start.Add(c.cfg.t.lease)
	var t took
	err := c.q.onConn(ctx, func(bg context.Context, conn *sql.Conn) error {
		// When ctx ends as it waits for the write lock, it does not run. Once
		// it runs, the end of ctx does not interrupt it (q.stmtCtx).
		sctx, cancel := c.q.stmtCtx(ctx)
		issued := time.Now()
		res, err := c.q.execOn(sctx, conn, query, args...)
		cancel()
		if c.cfg.trace != nil {
			c.cfg.trace("take", issued, time.Since(issued))
		}
		if err != nil {
			// The take committed nothing, so there is nothing to give back,
			// and onConn may run it on another connection.
			return err
		}
		t = c.afterTake(ctx, bg, conn, token, holdEnds, res)
		return nil
	})
	if err != nil {
		return 0, err
	}
	// The free workers start the first messages, and the others wait for
	// one. The take asked for free messages for the free workers, which
	// only grew since, and none waited for a worker while one was free: the
	// first free start. Each handler starts before the next message is
	// held, its context made before the lock, so that the first run as
	// soon as they can.
	for i, j := range t.jobs {
		j.holdEnds = holdEnds
		if i < free {
			c.prepare(j)
		}
		c.mu.Lock()
		c.hold(j)
		run := c.fill()
		c.mu.Unlock()
		c.spawn(run)
	}
	// Once their handlers started, so that their holds are renewed while
	// OnError runs.
	c.reportGone(t.died)
	if len(t.back) > 0 {
		c.reportNotGivenBack(t.back, t.backErr)
	}
	return t.n, t.err
}

// hold adds j, taken, to the messages held, to wait for a worker, and
// watches its hold. c.mu is held.
func (c *consumer) hold(j *job) {
	c.held[j.key()] = j
	j.ahead = true
	c.ahead = append(c.ahead, j)
	c.aheadBytes += len(j.m.Body)
	j.watch = time.AfterFunc(time.Until(j.holdEnds)-c.cfg.t.renew, func() { c.watchHold(j) })
}

// fill gives the workers that are free the messages taken ahead, oldest
// first, unless Consume stops or its ctx ended, and gives those it
// started, for spawn once c.mu is no longer held. A handler may end ctx
// and return before run sees it: the messages taken ahead then wait, and
// go back as Consume stops. c.mu is held.
func (c *consumer) fill() (run []*job) {
	for len(c.ahead) > 0 && c.busy < c.cfg.workers && !c.stopping && c.ctx.Err() == nil {
		j := c.ahead[0]
		c.ahead[0] = nil
		c.ahead = c.ahead[1:]
		c.aheadBytes -= len(j.m.Body)
		j.ahead = false
		if j.ctx == nil {
			c.prepare(j)
		}
		j.start, j.worker = time.Now(), true
		c.busy++
		run = append(run, j)
	}
	return run
}

// prepare makes the context of the handler of j, which ends at MaxRun.
func (c *consumer) prepare(j *job) {
	ctx, cancel := context.WithCancelCause(c.bg)
	j.ctx, j.stop = context.WithTimeoutCause(ctx, c.cfg.maxRun, errMaxRun)
	j.cancel = cancel
}

// spawn runs the handlers of run, which fill started, each in a goroutine
// of its own.
func (c *consumer) spawn(run []*job) {
	for _, j := range run {
		go c.handle(j)
	}
}

// unahead takes j, taken ahead, out of the messages that wait for a
// worker, for good: it goes to returned without a worker, and its hold is
// no longer watched. c.mu is held.
func (c *consumer) unahead(j *job) {
	i := slices.Index(c.ahead, j)
	c.ahead = slices.Delete(c.ahead, i, i+1)
	c.leave(j)
}

// leave marks j, out of ahead, as returned without a worker. Its timer may
// have fired already: watchHold then finds it returned. c.mu is held.
func (c *consumer) leave(j *job) {
	c.aheadBytes -= len(j.m.Body)
	j.ahead, j.returned = false, true
	j.watch.Stop()
}

// forget takes j, taken ahead, out of the messages held, as its message is
// no longer held for it. c.mu is held, and the caller calls wake.
func (c *consumer) forget(j *job) {
	c.unahead(j)
	c.drop(j)
}

// took is what a take did: how many messages it took or made dead, those
// it holds, to be handled, those it made dead or gave up, to be logged, and
// what failed after it.
type took struct {
	n    int64
	jobs []*job
	died []goneRow
	// back is the messages a release failed to give back with backErr,
	// to be told.
	back    []goneRow
	backErr error
	err     error
}

// afterTake does on conn what follows the take for token, whose result is
// res and whose hold ends at holdEnds: it reads the messages the take
// made dead or gave up, and those it holds, or gives these back. bg never
// ends.
func (c *consumer) afterTake(ctx, bg context.Context, conn *sql.Conn, token int64, holdEnds time.Time, res sql.Result) took {
	n, err := res.RowsAffected()
	if err != nil || n == 0 {
		return took{err: err}
	}
	t := took{n: n}
	if ctx.Err() == nil {
		start := time.Now()
		t.jobs, t.err = c.fetch(bg, conn, token)
		if c.cfg.trace != nil {
			c.cfg.trace("fetch", start, time.Since(start))
		}
	}
	// Some are gone, or may be: those not read.
	if ctx.Err() != nil || t.err != nil || int(n) > len(t.jobs) {
		if !c.cfg.dead {
			// The take committed: they read the messages that died.
			c.q.sig.Fire()
		}
		if c.cfg.onError != nil {
			// Read now, and reported once the connection went back to the
			// pool: OnError may write to the database, and its panic
			// leaves no connection taken. A Consume of the dead messages may
			// have handled and deleted one in between: OnError does not hear
			// of it. RETURNING on the take would tell each, but makes the
			// take a query, which group commit does not merge: 5% fewer
			// messages a second with Prefetch(100) and 64 workers.
			t.died, _ = c.died(bg, conn, token)
		}
	}
	// Not handled when ctx ended, the read failed, or the hold would end
	// before a renewal could extend it, as when the take ran for most of
	// it: watchHold would cancel the handlers at once. They go back at once,
	// the take not counted. Those the take made dead stay dead. A release
	// that fails is told as a *MessageError of each message, not as a take
	// that failed: the take worked.
	if ctx.Err() != nil || t.err != nil || time.Until(holdEnds) <= c.cfg.t.renew {
		t.jobs = nil
		t.back, t.backErr = c.release(conn, token)
	}
	return t
}

// leaseMS is how long a take or a renewal holds, in milliseconds.
func (c *consumer) leaseMS() int64 {
	return (c.cfg.t.lease + time.Millisecond - 1).Milliseconds()
}

// fetch reads on conn the messages still held for token. A message whose
// hold ended and that another Consume took is not.
func (c *consumer) fetch(ctx context.Context, conn *sql.Conn, token int64) ([]*job, error) {
	rows, err := conn.QueryContext(ctx, c.sql.fetch, c.q.name, c.cfg.sub, token)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var jobs []*job
	for rows.Next() {
		j := &job{token: token, m: Message{Queue: c.q.name, Sub: c.cfg.sub}}
		var published int64
		var died sql.NullInt64
		if err := rows.Scan(&j.m.ID, &j.m.Body, &j.m.Attempt, &published, &j.m.Error, &died); err != nil {
			return nil, err
		}
		j.m.PublishedAt = time.UnixMilli(published)
		if died.Valid {
			j.m.DeadAt = time.UnixMilli(died.Int64)
		}
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

// release gives back on conn the messages still held for token, as if they
// were not taken. If it fails, they come again once the hold ends, with the
// take counted: it gives them, read on conn, to tell OnError of each, and
// its error, a *notGivenBack, which sqlite.Stats counts.
func (c *consumer) release(conn *sql.Conn, token int64) ([]goneRow, error) {
	sctx, cancel := c.q.stmtCtx(c.bg)
	defer cancel()
	_, err := c.q.execOn(sctx, conn, c.sql.release, c.q.name, c.cfg.sub, token, queuehook.Wake{})
	if err == nil {
		return nil, nil
	}
	err = &notGivenBack{err}
	c.mu.Lock()
	c.count(err)
	c.mu.Unlock()
	if c.cfg.onError == nil {
		return nil, err
	}
	rows, rerr := conn.QueryContext(c.bg, c.sql.taken, c.q.name, c.cfg.sub, token)
	if rerr != nil {
		return []goneRow{{}}, err
	}
	defer rows.Close()
	var back []goneRow
	cut := false
	for rows.Next() {
		var g goneRow
		if cut = rows.Scan(&g.id, &g.attempt) != nil; cut {
			break
		}
		back = append(back, g)
	}
	if cut || rows.Err() != nil {
		// Cut short: a last message of ID 0 says the list is not complete.
		back = append(back, goneRow{})
	}
	return back, err
}

// reportNotGivenBack tells OnError of each message of back, taken and not
// run, that a give-back failed to give back with err: if it is still
// held, it comes again once its hold ends, the take counted. A message of
// ID 0 stands for those of a take that could not be read: all, or the rest
// after those before it.
func (c *consumer) reportNotGivenBack(back []goneRow, err error) {
	if c.cfg.onError == nil {
		return
	}
	for _, g := range back {
		c.cfg.onError(&MessageError{Queue: c.q.name, Sub: c.cfg.sub, ID: g.id, Attempt: g.attempt, Err: err, NotGivenBack: true})
	}
}

// notGivenBack is the error of messages taken that could not be given
// back.
type notGivenBack struct{ err error }

func (e *notGivenBack) Error() string {
	return "queue: messages taken and not handled were not given back: those still held come again once their hold ends, the take counted: " + e.err.Error()
}

func (e *notGivenBack) Unwrap() error { return e.err }

// reportGone gives OnError the messages that a take made dead, or gave up.
func (c *consumer) reportGone(died []goneRow) {
	for _, g := range died {
		c.cfg.onError(&MessageError{Queue: c.q.name, Sub: c.cfg.sub, ID: g.id, Attempt: g.attempt, Err: errors.New(g.err), Dead: true})
	}
}

// A goneRow is a message that a take made dead, or gave up.
type goneRow struct {
	id      int64
	attempt int
	err     string
}

// died reads on conn the messages that the take for token made dead, or
// gave up, up to an error.
func (c *consumer) died(ctx context.Context, conn *sql.Conn, token int64) ([]goneRow, error) {
	rows, err := conn.QueryContext(ctx, c.sql.died, c.q.name, c.cfg.sub, token)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var died []goneRow
	for rows.Next() {
		var g goneRow
		if rows.Scan(&g.id, &g.attempt, &g.err) == nil {
			if c.cfg.dead {
				g.err = deadTakenOut // the row keeps why it died
			}
			died = append(died, g)
		}
	}
	return died, rows.Err()
}

// deadTakenOut is what OnError hears of a dead message given up as it is
// taken says: most often the hold of its last take ended, but it may also
// be that a Consume before had a higher MaxAttempts.
const deadTakenOut = "queue: taken MaxAttempts times as a dead message and not handled"

// mine gives the arguments that tell the subscription of Consume and the
// generation of its queue to next, take and takeAhead, after the others.
func (c *consumer) mine() []any {
	return []any{c.s.declared, c.q.gen()}
}

// errArgs gives args, and then e for the statements of Consume that write
// the error of a message: not for a dead message, which keeps why it died
// as its error. The errors of a handler of dead messages go to OnError
// only.
func (c *consumer) errArgs(e string, args ...any) []any {
	if c.cfg.dead {
		return args
	}
	return append(args, e)
}

// handle runs the handler of j, which fill started, and writes its result.
func (c *consumer) handle(j *job) {
	var err error
	returned := false
	// In a defer, so that a handler that calls runtime.Goexit, as t.Fatal
	// does, has a result and frees its worker.
	defer func() {
		if !returned {
			err = &PanicError{Stack: debug.Stack(), Goexit: true}
		}
		cause := context.Cause(j.ctx) // before stop, which ends ctx
		j.stop()
		j.cancel(nil)
		c.finish(j, c.outcome(j, err, cause))
	}()
	err = c.call(j.ctx, j)
	returned = true
}

// watchHold cancels the handler of j once its hold would end before the
// next renewal could extend it: the renewals failed, or were too slow. It
// is then cancelled a renewal before the hold ends, so that a handler that
// stops is done before another Consume may take the message, as at MaxRun.
// While renewals extend the hold, it looks again a renewal before the new
// end. A message taken ahead that still waits for a worker then goes back
// at once, the take not counted: no handler ran it. So do, with the same
// write, the others taken ahead whose holds end no later, as those of the
// same take or renewal: their timers find them gone.
func (c *consumer) watchHold(j *job) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if j.returned {
		return
	}
	if left := time.Until(j.holdEnds); left > c.cfg.t.renew {
		j.watch.Reset(left - c.cfg.t.renew)
		return
	}
	if j.ahead {
		var back []*job
		c.ahead = slices.DeleteFunc(c.ahead, func(a *job) bool {
			if a.holdEnds.After(j.holdEnds) {
				return false
			}
			back = append(back, a)
			return true
		})
		for _, a := range back {
			c.leave(a)
		}
		if c.closed {
			for _, a := range back {
				c.drop(a)
			}
			return
		}
		c.writing.Add(1)
		go func() {
			defer c.writing.Done()
			c.giveBack(back)
		}()
		return
	}
	j.cancel(errHoldNotRenewed)
}

// giveBack gives back with one write the messages of js, taken ahead and
// out of ahead (unahead), as if they were not taken, and drops them. If
// the write fails, those still held come again once their hold ends, the
// take counted, and OnError hears of each: no handler ran them. The write
// is tried once: the renewals failed, or Consume stops. A failure is told
// as a *MessageError of each message, not as a *DatabaseError: renewals
// that fail still are. sqlite.Stats counts it.
func (c *consumer) giveBack(js []*job) {
	pairs := make([][2]int64, len(js))
	for i, j := range js {
		pairs[i] = [2]int64{j.m.ID, j.token}
	}
	list, err := json.Marshal(pairs)
	if err == nil {
		start := time.Now()
		_, err = c.q.write(c.bg, c.sql.giveBack, string(list), c.cfg.sub, queuehook.Wake{})
		if c.cfg.trace != nil {
			c.cfg.trace("give back", start, time.Since(start))
		}
	}
	if err != nil {
		err = &notGivenBack{err}
	}
	c.mu.Lock()
	for _, j := range js {
		c.drop(j)
	}
	if err != nil {
		c.count(err)
	}
	c.mu.Unlock()
	c.wake()
	if err != nil {
		back := make([]goneRow, len(js))
		for i, j := range js {
			back[i] = goneRow{id: j.m.ID, attempt: j.m.Attempt}
		}
		c.reportNotGivenBack(back, err)
	}
}

// drop takes j out of the messages held. If it held a worker, it gives the
// worker the next message taken ahead, and gives it for spawn once c.mu is
// no longer held. c.mu is held, and the caller calls wake.
func (c *consumer) drop(j *job) (run []*job) {
	delete(c.held, j.key())
	if j.worker {
		j.worker = false
		c.busy--
		run = c.fill()
	}
	return run
}

// wake tells run, and waitHeld, that a message left held, or its worker.
// Where it matters, it is called once c.mu is no longer held, so that run
// does not wake only to wait for the lock.
func (c *consumer) wake() {
	select {
	case c.freed <- struct{}{}:
	default:
	}
}

// call runs the handler, and gives a panic as an error. The handler
// returned only once returned is set: a panic(nil) that recover gives as
// nil, as with GODEBUG=panicnil=1, is a panic too. After runtime.Goexit,
// which recover does not stop, handle gives the error.
func (c *consumer) call(ctx context.Context, j *job) (err error) {
	returned := false
	defer func() {
		if !returned {
			err = &PanicError{Value: recover(), Stack: debug.Stack()}
		}
	}()
	m := j.m // the handler may change its copy
	err = c.h(ctx, &m)
	returned = true
	return err
}

// The results of a message.
const (
	done  = iota // handled
	retry        // failed: taken again from at on
	dead         // failed for the last time, or NoRetry
	again        // given back: taken again from at on, the take not counted
)

type result struct {
	kind int
	at   time.Time
	err  string // the error the row keeps
	// cause is what the handler returned, as OnError gets it.
	cause error
}

// outcome is the result of the message of j, whose handler returned err,
// with its context ended by cause, or not ended. nil handles the message
// and NoRetry makes it dead, whatever the cause. Once cancelled at
// shutdown, a handler that fails other than by a panic gives the message
// back, as it may only have stopped. Past MaxRun, the attempt failed.
func (c *consumer) outcome(j *job, err, cause error) result {
	now := time.Now()
	var nr *noRetry
	var ri *retryIn
	var p *PanicError
	isPanic := errors.As(err, &p)
	switch {
	case err == nil:
		return result{kind: done}
	case errors.As(err, &nr):
		return result{kind: dead, err: cut(err.Error()), cause: err}
	case errors.Is(cause, errShutdown) && !isPanic:
		// Given back, not counted: at once, or after the wait of RetryIn.
		if errors.As(err, &ri) {
			return result{kind: again, at: now.Add(ri.d), cause: err}
		}
		return result{kind: again, at: now, cause: err}
	case errors.Is(cause, errMaxRun):
		err = fmt.Errorf("queue: the handler ran past MaxRun (%v): %w", c.cfg.maxRun, err)
	case errors.As(err, &ri):
		return result{kind: again, at: now.Add(ri.d), cause: err}
	}
	r := result{kind: retry, err: cut(err.Error()), cause: err}
	if j.m.Attempt >= c.cfg.maxAttempts {
		r.kind = dead
	} else {
		r.at = now.Add(c.cfg.t.backoff(j.m.Attempt))
	}
	return r
}

// cut is s cut to maxError bytes, at the start of a character.
func cut(s string) string {
	if len(s) <= maxError {
		return s
	}
	i := maxError
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return s[:i]
}

// finish writes the result r of the message of j, trying again while the
// database fails, and frees its worker. It tries until the result is
// written, the program closes the database, or Consume returns: the hold of
// the message is renewed meanwhile, while the database lets it. Once
// Consume returned, it writes nothing, so that the program may close the
// database, and the message comes again once its hold ends, the take
// counted. With Prefetch, the worker goes on to the next message before the
// write, when Consume then holds at most Prefetch messages beyond those its
// workers run: there is room for one more, or the worker starts one taken
// ahead.
func (c *consumer) finish(j *job, r result) {
	defer func() {
		c.mu.Lock()
		run := c.drop(j)
		c.mu.Unlock()
		c.spawn(run)
		c.wake()
	}()
	c.mu.Lock()
	j.returned = true
	j.watch.Stop()
	j.m.Body = nil // the handler has its own Message
	if j.stuck {
		j.stuck = false
		c.stuck--
		c.notes.add(&StuckError{Queue: c.q.name, Sub: c.cfg.sub, ID: j.m.ID, Attempt: j.m.Attempt, Started: j.start, Returned: true, run: j.key()})
	}
	var run []*job
	released := false
	if c.cfg.prefetch > 0 && (len(c.held)-c.busy < c.cfg.prefetch || len(c.ahead) > 0) {
		j.worker, released = false, true
		c.busy--
		run = c.fill()
	}
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.writing.Add(1)
	c.mu.Unlock()
	c.spawn(run)
	if released {
		c.wake()
	}
	defer c.writing.Done()
	// OnError hears of it after the write, which says whether the message
	// was still held for j.
	switch n, written := c.writeResult(j, r); {
	case !written:
		c.reportNotWritten(j, r, true)
	case n == 0:
		c.reportNotWritten(j, r, false)
	default:
		c.reportResult(j, r)
	}
}

// writeResult writes the result r of the message of j, trying again while
// the database fails, until it is written, the database is closed, or
// Consume returns. It says how many rows the write changed, and whether it
// was written.
func (c *consumer) writeResult(j *job, r result) (int64, bool) {
	wait := c.cfg.t.retryWait[0]
	for {
		n, err := changed(c.write(j, r))
		if err == nil {
			return n, true
		}
		if c.closedDB(err) {
			return 0, false
		}
		c.failed(err, resultStmt)
		sleep(wait, c.quit, nil, nil)
		c.mu.Lock()
		closed := c.closed
		c.mu.Unlock()
		if closed {
			return 0, false
		}
		wait = min(2*wait, c.cfg.t.retryWait[1])
	}
}

// write writes the result r of the message of j, while it is held for j:
// it changes no row once the message is no longer held for j.
func (c *consumer) write(j *job, r result) (sql.Result, error) {
	q := c.q
	now := time.Now()
	switch r.kind {
	case done:
		return q.write(c.bg, c.sql.done, j.m.ID, c.cfg.sub, j.token)
	case retry:
		return q.write(c.bg, c.sql.retry, append(c.errArgs(r.err, j.m.ID, c.cfg.sub, j.token, runAt(now, r.at)), queuehook.Wake{})...)
	case dead:
		// A Consume of the dead messages waits for one that died.
		return q.write(c.bg, c.sql.dead, append(c.errArgs(r.err, j.m.ID, c.cfg.sub, j.token), queuehook.Wake{})...)
	default: // again
		return q.write(c.bg, c.sql.again, j.m.ID, c.cfg.sub, j.token, runAt(now, r.at), queuehook.Wake{})
	}
}

// reportNotWritten gives OnError a result that was not written: Consume
// stopped or the database was closed before it could be written (stopped),
// or the message of j was no longer held for it, as it went to the
// subscriptions the queue got, was removed or deleted, or was taken again
// once its hold ended. Whatever the result, it says only that, with what
// the handler returned.
func (c *consumer) reportNotWritten(j *job, r result, stopped bool) {
	if c.cfg.onError == nil {
		return
	}
	c.cfg.onError(&MessageError{Queue: c.q.name, Sub: c.cfg.sub, ID: j.m.ID, Attempt: j.m.Attempt, Err: r.cause, NotWritten: true, stopped: stopped})
}

// reportResult gives OnError a failure, a panic or a death.
func (c *consumer) reportResult(j *job, r result) {
	if c.cfg.onError == nil || r.kind != dead && r.kind != retry {
		return
	}
	c.cfg.onError(&MessageError{Queue: c.q.name, Sub: c.cfg.sub, ID: j.m.ID, Attempt: j.m.Attempt, Err: r.cause, Dead: r.kind == dead, RetryAt: r.at})
}

// renewLoop renews the holds of the messages held every renew, until
// Consume returns. A renewal that fails is tried again soon, not a renew
// later, when watchHold would already have cancelled the handlers: as when
// a write transaction of the program holds the write lock past
// busy_timeout. A try comes retryWait[0] after the one before it started,
// then twice as long after each, up to retryWait[1] and renew, so that an
// error that comes at once, as on a full disk, does not spin. A try that
// waited busy_timeout for the write lock already is followed by the next
// at once. When the next try would come only as watchHold cancels a
// handler whose hold it renews, or after, one more comes before that
// cancel: retryWait[0] before it, and not sooner than retryWait[0] after
// the try before it started. A cancel too close for that is passed over,
// so that each later one still gets its try. The next renewal comes renew
// after the try that worked started: a try that failed wrote nothing, so a
// failure costs no write. No try starts once Consume stops.
//
// A try that waits for the write lock past a cancel still renews the hold
// of the handler cancelled meanwhile, once: its message stays held while
// the handler may still run, and comes again a hold later. The renewals
// after leave it out until it returns.
func (c *consumer) renewLoop() {
	t := time.NewTimer(c.cfg.t.renew)
	defer t.Stop()
	wait := c.cfg.t.retryWait[0]
	for {
		select {
		case <-c.quit:
			return
		case <-t.C:
		}
		// The stop goes first when the timer is due too, as after a try that
		// waited longer than the pace.
		select {
		case <-c.quit:
			return
		default:
		}
		start := time.Now()
		err := c.renew()
		if c.cfg.trace != nil {
			step := "renew"
			if err != nil {
				step = "renew failed"
			}
			c.cfg.trace(step, start, time.Since(start))
		}
		switch {
		case err == nil:
			wait = c.cfg.t.retryWait[0]
			t.Reset(time.Until(start.Add(c.cfg.t.renew)))
			continue
		case c.closedDB(err):
			return
		}
		c.failed(err, renewStmt)
		next := start.Add(min(wait, c.cfg.t.renew))
		soonest := start.Add(c.cfg.t.retryWait[0])
		if at := c.cancelAt(soonest); !at.IsZero() && !next.Before(at) {
			// Before at, as at is after soonest.
			next = at.Add(-c.cfg.t.retryWait[0])
			if next.Before(soonest) {
				next = soonest
			}
		}
		t.Reset(time.Until(next))
		wait = min(2*wait, c.cfg.t.retryWait[1])
	}
}

// cancelAt gives the first time after after when watchHold cancels a
// handler that runs, or gives back a message taken ahead (which has no
// context yet), unless a renewal extends its hold before: a renewal before
// the hold ends. It gives the zero time when there is none. A cancel at
// after or before is left out: no try comes before it, and it would hide
// the cancel of a handler whose hold ends later, which one still can.
func (c *consumer) cancelAt(after time.Time) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	var at time.Time
	for _, j := range c.held {
		if j.returned || !j.ahead && j.ctx.Err() != nil {
			continue
		}
		if t := j.holdEnds.Add(-c.cfg.t.renew); t.After(after) && (at.IsZero() || t.Before(at)) {
			at = t
		}
	}
	return at
}

// renew renews, with one statement, the holds of the messages taken
// ahead, and of those whose handlers run with their contexts not ended, or
// returned with their results not yet written. It cancels the context of a
// handler that runs and whose message is no longer held for it, and
// forgets such a message taken ahead: the message went to the
// subscriptions the queue got, was removed with its subscription or
// deleted, or its hold ended and it was taken again. The copies of the
// subscriptions come due as the hold renewed last ends, after this
// renewal: a handler that stops when its context is cancelled does not
// run at once with theirs, as one past MaxRun does not with the next take.
func (c *consumer) renew() (err error) {
	ran := false
	defer func() {
		if ran {
			c.mu.Lock()
			resumed := c.unrenewed && err == nil
			c.unrenewed = err != nil
			c.mu.Unlock()
			// Consume may take ahead again (slots): run, which may wait
			// for a worker with each busy, looks now, not at the next poll.
			if resumed {
				c.wake()
			}
		}
	}()
	var held [][2]int64
	c.mu.Lock()
	// Nothing once Consume stops (stop sets closed, then quit): a message
	// whose result it gave up on stays held until its hold ends, not for
	// a hold more.
	for _, j := range c.held {
		if !c.closed && j.renewing() {
			held = append(held, [2]int64{j.m.ID, j.token})
		}
	}
	c.mu.Unlock()
	if len(held) == 0 {
		return nil
	}
	ran = true
	list, err := json.Marshal(held)
	if err != nil {
		return err
	}
	if h := renewHook.Load(); h != nil {
		if err := (*h)(); err != nil {
			return err
		}
	}
	var holdEnds time.Time
	renewed := make(map[holdKey]bool, len(held))
	err = c.q.onConn(c.bg, func(ctx context.Context, conn *sql.Conn) error {
		// The hold counts from when the statement runs, after this.
		began := time.Now()
		holdEnds = began.Add(c.cfg.t.lease)
		if c.cfg.trace != nil {
			defer func() { c.cfg.trace("renew statement", began, time.Since(began)) }()
		}
		// Read to the end: the renewal commits as its rows are done. A
		// query is in no batch of group commit, so no other caller can end
		// it.
		rows, err := conn.QueryContext(ctx, c.sql.renew, c.leaseMS(), string(list), c.cfg.sub)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var k holdKey
			if err := rows.Scan(&k.id, &k.token); err != nil {
				return err
			}
			renewed[k] = true
		}
		return rows.Err()
	})
	if err != nil {
		return err
	}
	// A handler that returned since may have its result written, and its
	// message gone: it is not cancelled.
	c.mu.Lock()
	for _, h := range held {
		k := holdKey{h[0], h[1]}
		j := c.held[k]
		switch {
		case j == nil:
		case renewed[k]:
			j.holdEnds = holdEnds
		case j.ahead:
			c.forget(j)
			c.wake()
		case !j.returned:
			j.cancel(errNotHeld)
		}
	}
	c.mu.Unlock()
	return nil
}

// renewing says whether renew renews the hold of j: taken ahead, a
// handler that runs with its context not ended, or one that returned with
// its result not yet written. Not one that left ahead without a handler:
// it goes back, or was forgotten. j.ctx is nil while j waits ahead, and
// stays nil unless j gets a worker. c.mu is held.
func (j *job) renewing() bool {
	return j.ahead || j.ctx != nil && (j.returned || j.ctx.Err() == nil)
}

// shutdown ends Consume with err once ctx ended or the subscription was
// removed: it waits for the handlers, cancels those that do not return,
// and waits a little more for them, so that their messages are given back.
func (c *consumer) shutdown(err error) error {
	c.halt(true)
	c.waitHeld(c.cfg.t.shutdown)
	c.cancel(errShutdown)
	c.waitHeld(c.cfg.t.cancelled)
	return c.stop(err, nil)
}

// halt starts no more handlers, and gives back at once the messages taken
// ahead, the take not counted, with one write unless write is false (the
// database is closed): then they come again once their hold ends, the take
// counted. OnError gets the error of the write.
func (c *consumer) halt(write bool) {
	c.mu.Lock()
	c.stopping = true
	c.mu.Unlock()
	if write {
		c.giveBackAhead()
		return
	}
	c.mu.Lock()
	back := c.unaheadAll()
	for _, j := range back {
		c.drop(j)
	}
	c.mu.Unlock()
	c.wake()
}

// giveBackAhead gives back at once the messages taken ahead, the take not
// counted, with one write: as Consume stops, or as each worker is stuck, as
// they would wait until a handler stuck returns. OnError gets the error of
// the write.
func (c *consumer) giveBackAhead() {
	c.mu.Lock()
	back := c.unaheadAll()
	c.mu.Unlock()
	if len(back) == 0 {
		return
	}
	c.giveBack(back)
}

// unaheadAll takes each message taken ahead out of ahead (unahead), and
// gives them. c.mu is held.
func (c *consumer) unaheadAll() []*job {
	back := c.ahead
	c.ahead = nil
	for _, j := range back {
		c.leave(j)
	}
	return back
}

// cancel cancels the contexts of the handlers that run.
func (c *consumer) cancel(cause error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, j := range c.held {
		if j.ctx != nil && !j.returned {
			j.cancel(cause)
		}
	}
}

// waitHeld waits up to d for the messages held to have their results.
func (c *consumer) waitHeld(d time.Duration) {
	end := time.Now().Add(d)
	for {
		c.mu.Lock()
		n := len(c.held)
		c.mu.Unlock()
		if n == 0 || !time.Now().Before(end) {
			return
		}
		sleep(time.Until(end), c.freed, nil, nil)
	}
}

// stop ends Consume with err, first giving back the messages taken ahead
// (halt), and cancelling the handlers that run when cause is not nil. It
// waits for the results being written, and those that come later are not
// written.
func (c *consumer) stop(err, cause error) error {
	start := time.Now()
	defer c.traceStep("stop", start)
	c.halt(cause != errClosed)
	if cause != nil {
		c.cancel(cause)
	}
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	close(c.quit)
	c.writing.Wait()
	return err
}
