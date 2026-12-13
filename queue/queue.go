// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package queue keeps queues of messages in a SQLite database opened with
// github.com/liustack/sqlite: work a request should not wait for, or should
// only start once its own writes are committed.
//
//	q, err := queue.New(ctx, db, "emails")
//	err = q.Publish(ctx, body)
//	err = q.Consume(ctx, func(ctx context.Context, m *queue.Message) error {
//		return send(ctx, m.Body) // nil: handled, an error or a panic: again later
//	})
//
// A message published and committed stays in the database file until it is
// handled. PublishTx publishes in a transaction of the program, so that the
// message is there with what else the transaction wrote, and never if it
// is rolled back.
//
// A queue gives each message to each of its named subscriptions, made with
// Subscribe, which a program handles with the methods of the Subscription
// it gives:
//
//	s, err := q.Subscribe(ctx, "send")
//	err = s.Consume(ctx, h)
//
// A queue with no named subscription has a default one, which the methods
// of the Queue handle.
//
// A queue cleans up after itself. A message that came due and is not taken
// for 7 days is dead. A dead message is deleted 30 days after it died, or
// once its subscription has 10,000 dead messages that died after it. What is
// left of a message kept for its key is deleted once the key is no longer
// kept. A process cleans up each queue it uses at most once a minute, in a
// round that runs in a goroutine of its own. Consume starts one as it
// starts, unless one started in the last minute, and one each minute
// after, and waits for its round before it returns. New, Publish and
// PublishTx start one once the process has used the queue for a minute,
// and do not wait for it: when the program closes the database, such a
// round stops, but may still end the statement it runs after Close
// returned. A round that fails stops, and the next one tries again.
package queue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"time"

	"github.com/liustack/sqlite/internal/queuecdc"
	"github.com/liustack/sqlite/internal/queuehook"
)

// defaultTable is the table of messages when New is given no Table. Its
// subscriptions are in defaultTable + "_subs".
const defaultTable = "_liustack_queue"

// maxSubscriptions is the most named subscriptions a queue has.
const maxSubscriptions = 64

// noBusyWait is how long Publish waits for a connection when the busy
// timeout of the database is 0: as long as with the busy timeout the driver
// sets when the DSN sets none.
const noBusyWait = 5 * time.Second

// The states of a delivery, a message for one subscription, as the column
// state of the table of deliveries has them. A dead message is handed out
// to a ConsumeDead as a live one is to a Consume, and is given up
// with run_at never. A delivery handled is deleted.
const (
	stateWaiting  = 0 // to be handed out from run_at on
	stateTaken    = 1 // handed out, until run_at
	stateDead     = 3 // dead: handed out as many times as it may be, or NoRetry
	stateDeadHeld = 4 // dead, handed out to a ConsumeDead until run_at
)

// never is the run_at of a dead message given up: no Consume hands it out
// again.
const never = math.MaxInt64

// Queue is one queue of a database. It is safe for use by many goroutines.
type Queue struct {
	db   *sql.DB
	name string
	// table is the table of messages, each once, deliveries the table of
	// the deliveries, a row for each message and subscription that has it
	// to handle, subs the table of subscriptions, keys the table of the
	// keys kept after their messages, queues the table of the queues, and
	// marks the table of the marks of cleanup (trimSQL), each named with
	// their database: a temporary table of the same name on a connection
	// would be found first.
	table, deliveries, subs, keys, queues, marks string

	sig *queuehook.Signal
	// reg is the queue as the driver holds it for sqlite.Stats: each round
	// of cleanup gives it the messages it counted (count).
	reg *queuehook.Queue
	// wait is how long Publish waits for a connection and the write lock,
	// the two together: the busy timeout of the database, or noBusyWait.
	wait time.Duration

	// The statements of Publish, with the names of the tables in them:
	// without a key and with one.
	publish, publishKey string

	lim limits
	// cdc is set for a queue of package cdc (cdc.go).
	cdc *queuecdc.Config
	cl  *cleaner
	// def is the default subscription, the one the methods of Queue on
	// messages handle.
	def *Subscription
	// hook, when set by a test, is told of cleanup as it runs.
	hook *cleanHook
}

// A cleanHook is told of cleanup as it runs, for a test. Each field may be
// nil.
type cleanHook struct {
	// tick: a tick of the ticker of a Consume, due at due (the time the
	// ticker sends) and received at got, and whether a round started on it.
	tick func(due, got time.Time, started bool)
	// begin and end: a round, started by a Consume or a Publish (by), as it
	// begins, and once it ended with err.
	begin func(by string)
	end   func(by string, err error)
	// run: a run of a statement of cleanup that writes, query, which began
	// to wait for a connection at start, ran for d and changed rows rows.
	run func(query string, start time.Time, d time.Duration, rows int64)
}

// limits is how long the queue keeps what, and how it cleans up. Tests make
// them short.
type limits struct {
	// keepKey is how long a message keeps its key once no subscription has
	// it to handle: from when it was handled, or deleted while dead.
	keepKey time.Duration
	// deadFor is how long a dead message is kept from when it died, and
	// maxDead how many a subscription keeps at most.
	deadFor time.Duration
	maxDead int
	// stale is how long a message that came due waits to be taken before
	// it is dead. stale and maxDead are 0 for a queue of package cdc,
	// which has neither limit.
	stale time.Duration
	// poll is the longest Follow waits before it reads again, and
	// followBytes about the most bytes of bodies it hands fn at once.
	poll        time.Duration
	followBytes int
	// every is how often a process cleans a queue up, and batch the most
	// rows one statement of cleanup changes.
	every time.Duration
	batch int
}

func defaultLimits() limits {
	return limits{
		keepKey:     24 * time.Hour,
		deadFor:     30 * 24 * time.Hour,
		maxDead:     10000,
		stale:       7 * 24 * time.Hour,
		every:       time.Minute,
		batch:       1000,
		poll:        time.Second,
		followBytes: 16 << 20,
	}
}

type config struct {
	table string
	lim   limits
	// cdc, given by package cdc, makes the queue one of its own.
	cdc *queuecdc.Config
	// retain, when given, is how long the queue keeps its messages once
	// handled.
	retain *time.Duration
}

// Option is an option of New.
type Option func(*config)

// Retain keeps each message of the queue in the database once every
// subscription of the queue handled it, for at least d from when it was
// committed: a message a long transaction published is kept from when
// the transaction committed. The cleanup of the queue then deletes it.
// Each round notes when it ran and which messages were committed by then,
// and a round deletes a message once a note that has it is older than d:
// so a message goes from d to about d plus two rounds of cleanup after
// its commit. The cleanup keeps the newest of the messages it may delete
// until a newer one may be deleted too. A message is kept whatever its
// subscriptions did with it: handled, or deleted while dead. Its key is
// free once no subscription has it to handle, as in any queue. On a queue
// with no default subscription (the queues of the change capture of this
// module, which programs do not publish to), a message published while the
// queue has no subscription never has one to handle: its key stays taken
// until the cleanup deletes it.
//
// The setting is in the database, for every process: New without Retain
// leaves it as it is, Retain(0) stops keeping messages, and the cleanup
// then deletes those kept. When processes give a queue different values,
// the last New sets it. d is kept to the millisecond, rounded up. A queue
// keeps no message by default.
func Retain(d time.Duration) Option { return func(c *config) { c.retain = &d } }

// Table names the table the queue keeps its messages in: letters, digits
// and underscores. The queue also keeps tables of that name with
// "_deliveries", "_subs", "_keys", "_queues" and "_marks" after it. The
// queues of one table share them. If not given, the table is
// _liustack_queue.
func Table(name string) Option { return func(c *config) { c.table = name } }

// New gives the queue name of the database db, which must be a database
// file opened with github.com/liustack/sqlite. It makes the tables on first
// use. Names that start with "cdc:" are kept for package cdc.
//
// A Queue has nothing to close. A round of cleanup that Publish started
// stops once the program closes the database, and the one a Consume started
// stops before Consume returns.
func New(ctx context.Context, db *sql.DB, name string, opts ...Option) (*Queue, error) {
	c := config{table: defaultTable, lim: defaultLimits()}
	for _, o := range opts {
		o(&c)
	}
	switch {
	case name == "":
		return nil, errors.New("queue: the queue has no name")
	case strings.HasPrefix(name, queuecdc.Prefix) && c.cdc == nil:
		return nil, fmt.Errorf("queue: queue %q: names that start with %q are kept for package cdc", name, queuecdc.Prefix)
	case !validTable(c.table):
		return nil, fmt.Errorf("queue: table %q: want letters, digits and underscores, not starting with a digit or with sqlite_", c.table)
	}
	if c.retain != nil && *c.retain < 0 {
		return nil, fmt.Errorf("queue: Retain(%v): want 0 or more", *c.retain)
	}
	if c.cdc != nil {
		cdcLimits(&c.lim, c.cdc)
		r := c.cdc.Retain
		c.retain = &r
	}
	m := "main." + c.table
	q := &Queue{db: db, name: name, table: m, deliveries: m + "_deliveries", subs: m + "_subs", keys: m + "_keys", queues: m + "_queues", marks: m + "_marks",
		lim: c.lim, cdc: c.cdc}
	q.def = &Subscription{q: q}
	if err := q.signal(ctx); err != nil {
		return nil, err
	}
	if err := q.setUp(ctx, c.table); err != nil {
		return nil, err
	}
	if err := q.addQueue(ctx, db, c.table); err != nil {
		return nil, err
	}
	if c.retain != nil {
		if err := q.setRetain(ctx, db, c.table, *c.retain); err != nil {
			return nil, err
		}
	}
	var ms int64
	if err := db.QueryRowContext(ctx, `PRAGMA busy_timeout`).Scan(&ms); err != nil {
		return nil, err
	}
	q.wait = time.Duration(ms) * time.Millisecond
	if q.wait <= 0 {
		// SQLite then gives up on a lock at once, and the pool would wait
		// for a connection for ever.
		q.wait = noBusyWait
	}
	// A Subscribe may have stopped before it handed them all over.
	if err := q.handOver(ctx); err != nil {
		return nil, err
	}
	// The trigger _fanout gives the message a delivery for each
	// subscription the queue has as it is published.
	// A queue whose messages are logged as New ends, as it keeps messages
	// or has no default subscription, sets logged and nonce in the INSERT
	// (queuecdc.LogValues), so that the trigger _logged has nothing to do.
	// Another leaves them to the trigger, which finds the message is not
	// logged and gives it no nonce. Both are right whatever the queue is
	// when the message is published, as another process may change it.
	logs, err := q.logs(ctx)
	if err != nil {
		return nil, err
	}
	cols, vals := "", ""
	if logs {
		cols, vals = ", logged, nonce", ", "+queuecdc.LogValues(q.queues, "?1")
	}
	q.publish = `INSERT INTO ` + q.table + ` (queue, run_at, body, published_at` + cols + `) VALUES (?1, ?2, ?3, ?4` + vals + `)`
	// The key is taken while a message with it has a subscription to handle
	// it (key_freed 0), and then in the table of keys for ?6 ms from when
	// it was freed. It is kept no more by the time the write runs, not the
	// time Publish began to wait for it.
	q.publishKey = `INSERT INTO ` + q.table + ` (queue, run_at, body, published_at, dedup_key` + cols + `)
		SELECT ?1, ?2, ?3, ?4, ?5` + vals + `
		WHERE NOT EXISTS (SELECT 1 FROM ` + q.table + ` WHERE queue = ?1 AND dedup_key = ?5 AND key_freed = 0)
			AND NOT EXISTS (SELECT 1 FROM ` + q.keys + ` WHERE queue = ?1 AND dedup_key = ?5 AND freed_at > ` + nowMS + ` - ?6)`
	// SQLite does not tell apart names of tables in other cases of ASCII
	// letters, and the name has no other letters (validTable).
	q.cl = cleanerOf(db, strings.ToLower(c.table), name, c.lim.every)
	if err := q.register(ctx, c.table); err != nil {
		return nil, err
	}
	q.startClean()
	return q, nil
}

// register gives the queue to sqlite.Stats, which lists it while db has a
// connection to its file. Last in New: a New that fails lists nothing.
func (q *Queue) register(ctx context.Context, table string) error {
	c, err := q.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer c.Close()
	return c.Raw(func(driverConn any) (err error) {
		q.reg, err = queuehook.Register(driverConn, table, q.name)
		return err
	})
}

// subsSQL gives the subscriptions of queue ?1, one in each row (sub): its
// named subscriptions, or the default one when it has none.
func (q *Queue) subsSQL() string {
	return `SELECT sub FROM ` + q.subs + ` WHERE queue = ?1
		UNION ALL SELECT '' WHERE NOT EXISTS (SELECT 1 FROM ` + q.subs + ` WHERE queue = ?1)`
}

// validTable says whether name can stand in a statement as it is.
func validTable(name string) bool {
	if name == "" || len(name) > 64 || strings.HasPrefix(strings.ToLower(name), "sqlite_") {
		return false
	}
	for i, r := range name {
		switch {
		case r == '_', 'a' <= r && r <= 'z', 'A' <= r && r <= 'Z':
		case '0' <= r && r <= '9' && i > 0:
		default:
			return false
		}
	}
	return true
}

// signal finds the signal of the file of the database, which also tells
// that the driver is the right one.
func (q *Queue) signal(ctx context.Context) error {
	if queuehook.Of == nil {
		return errors.New("queue: the database is not opened with github.com/liustack/sqlite")
	}
	c, err := q.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer c.Close()
	err = c.Raw(func(driverConn any) (err error) {
		q.sig, err = queuehook.Of(driverConn)
		return err
	})
	switch {
	case errors.Is(err, queuehook.ErrRuled), errors.Is(err, queuehook.ErrTriggerDepth):
		return fmt.Errorf("queue: %w", err)
	case err != nil:
		return fmt.Errorf("queue: %w: a queue needs a database file opened with github.com/liustack/sqlite", err)
	}
	return nil
}

// The columns of the tables, for New to tell the tables of a queue from
// others of the same names, by the name after that of the table of messages.
var columnsOf = map[string][]string{
	"":            {"id", "queue", "dedup_key", "key_freed", "published_at", "run_at", "nonce", "logged", "body"},
	"_deliveries": {"msg", "sub", "queue", "state", "run_at", "attempt", "token", "error", "dead_at", "dead_attempt"},
	"_subs":       {"queue", "sub", "declared_at", "inherits", "expired", "telling_until", "telling"},
	"_keys":       {"queue", "dedup_key", "freed_at"},
	"_queues":     {"queue", "retain", "no_default", "trimmed_to", "trim_nonce", "trim_from", "gen", "declared"},
	"_marks":      {"at", "seq"},
}

// schema gives the statements that make the tables of the queues of table,
// the table of messages, with their indexes and triggers, and the names of
// what they make by type.
//
// A message is in the table of messages once, and has a delivery, a row of
// table_deliveries, for each subscription that has it to handle: the
// default one (”), or each named one. Each delivery has the state of the
// message for its subscription. Five triggers keep the tables in step,
// whoever writes them:
//
//   - _fanout gives a message published a delivery for each named
//     subscription of its queue, or for the default one when it has none.
//   - _logged marks a message logged, and gives it its nonce, when its
//     queue keeps messages (retain) or has no default subscription and the
//     INSERT that published it did not: a reader by position reads the
//     index _log, and knows a message again by its ID and nonce. Publish
//     and the triggers of package cdc set logged and nonce in their
//     INSERT (queuecdc.LogValues), and give every message a nonce, so
//     that _logged has nothing to do for them: an UPDATE of the row they
//     just wrote would write the whole row, its body too, once more. It is
//     for an INSERT that names neither, as a trigger of the program that
//     publishes, and one SQLite gives nonce 0. Only a queue with retain above 0 may be
//     read by position: a queue with no default subscription and retain 0
//     has its messages logged, but deletes them without moving trimmed_to,
//     as every queue that keeps none. A message of any other queue is not
//     in _log, so that it costs nothing for reading by position, and its
//     nonce means nothing. A message published before its queue began to
//     keep messages stays not logged, and its ID is not above trimmed_to,
//     which the statement that began to keep them moved to the last ID
//     given: a reader by position never reads it.
//   - _done deletes a message once its last delivery is deleted, unless it
//     is logged and its queue keeps messages and has not passed it in
//     cleanup (trim_from), and then marks the key of a message it kept
//     freed (key_freed). A message not logged is never kept: cleanup finds
//     the messages it keeps in _log only.
//   - _keyfreed puts a key marked freed in table_keys, where it is kept for
//     keepKey from then on.
//   - _gone deletes the deliveries of a message deleted, by whatever
//     statement, frees its key, and notes the largest ID deleted of a
//     logged message of a queue that keeps messages (trimmed_to). It gives
//     trim_nonce a new value as it moves trimmed_to. Its WHEN
//     skips it when it has none of these to do, as after the last ack of a
//     message without a key: the DELETE of the deliveries would build a
//     temporary B-tree for nothing.
//
// _gone deletes deliveries, which fires _done, whose DELETE of the message
// then finds it gone: the triggers nest two deep. The writes of the triggers
// have no conflict clause of their own but OR REPLACE on table_keys: no
// trigger is on that table.
//
// The indexes:
//
//   - _log finds the logged messages of a queue by ID. A statement that
//     walks the messages of a queue by ID reads it, with logged in its
//     WHERE, only on a queue whose messages are logged: on another, it would
//     read the whole table.
//   - _key finds a message with a key that no subscription has handled yet,
//     for Publish to know whether the key is taken in the queue.
//   - _due finds the deliveries of a subscription by state and run_at:
//     those to hand out, oldest first (with the msg the index ends with),
//     when the next comes due, the hold that ends first, and those to clean
//     up.
//   - _dead has the dead deliveries only, by subscription and when they
//     died: to count them, list them, and delete the oldest. A delivery is
//     dead when dead_at is set.
//   - _freed finds the keys of a queue by when they were freed, for cleanup
//     to delete those kept long enough.
func schema(table string) (stmts []string, names map[string][]string) {
	d, s, k, qs, mk := table+"_deliveries", table+"_subs", table+"_keys", table+"_queues", table+"_marks"
	names = map[string][]string{
		"table":   {table, d, s, k, qs, mk},
		"index":   {table + "_log", table + "_key", table + "_due", table + "_dead", table + "_freed"},
		"trigger": {table + "_fanout", table + "_logged", table + "_done", table + "_gone", table + "_keyfreed"},
	}
	stmts = []string{
		`CREATE TABLE IF NOT EXISTS main.` + table + ` (
			id           INTEGER PRIMARY KEY AUTOINCREMENT,
			queue        TEXT    NOT NULL,
			dedup_key    TEXT,
			key_freed    INTEGER NOT NULL DEFAULT 0,
			published_at INTEGER NOT NULL,
			run_at       INTEGER NOT NULL,
			nonce        INTEGER NOT NULL DEFAULT 0,
			logged       INTEGER NOT NULL DEFAULT 0,
			body         BLOB    NOT NULL
		) STRICT`,
		`CREATE TABLE IF NOT EXISTS main.` + d + ` (
			msg          INTEGER NOT NULL,
			sub          TEXT    NOT NULL,
			queue        TEXT    NOT NULL,
			state        INTEGER NOT NULL,
			run_at       INTEGER NOT NULL,
			attempt      INTEGER NOT NULL DEFAULT 0,
			token        INTEGER NOT NULL DEFAULT 0,
			error        TEXT,
			dead_at      INTEGER,
			dead_attempt INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (msg, sub)
		) STRICT, WITHOUT ROWID`,
		`CREATE TABLE IF NOT EXISTS main.` + s + ` (
			queue       TEXT    NOT NULL,
			sub         TEXT    NOT NULL,
			declared_at INTEGER NOT NULL,
			-- 1 for the subscription the messages of the default
			-- subscription go to: the first named one of the queue.
			inherits    INTEGER NOT NULL DEFAULT 0,
			-- For a queue of package cdc, how many dead messages of the
			-- subscription expired and were not told to OnError yet.
			expired     INTEGER NOT NULL DEFAULT 0,
			-- Until when a Consume of the subscription holds that count, as
			-- it tells OnError: the others leave it until then.
			telling_until INTEGER NOT NULL DEFAULT 0,
			-- The token of that hold, chosen at random.
			telling       INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (queue, sub)
		) STRICT, WITHOUT ROWID`,
		`CREATE TABLE IF NOT EXISTS main.` + k + ` (
			queue     TEXT    NOT NULL,
			dedup_key TEXT    NOT NULL,
			freed_at  INTEGER NOT NULL,
			PRIMARY KEY (queue, dedup_key)
		) STRICT, WITHOUT ROWID`,
		`CREATE TABLE IF NOT EXISTS main.` + qs + ` (
			queue      TEXT    NOT NULL PRIMARY KEY,
			retain     INTEGER NOT NULL DEFAULT 0,
			no_default INTEGER NOT NULL DEFAULT 0,
			trimmed_to INTEGER NOT NULL DEFAULT 0,
			-- Chosen at random each time trimmed_to moves, so that a reader
			-- by position knows the move again, as it knows a message by
			-- its nonce.
			trim_nonce INTEGER NOT NULL DEFAULT 0,
			trim_from  INTEGER NOT NULL DEFAULT 0,
			-- For a queue of package cdc, the generation of the watch of its
			-- table, 0 while the table is not watched.
			gen        INTEGER NOT NULL DEFAULT 0,
			-- The declared_at of the last subscription made: the next is
			-- later, so that a subscription made again is never the one
			-- before, also when the clock reads the same or went back.
			declared   INTEGER NOT NULL DEFAULT 0
		) STRICT, WITHOUT ROWID`,
		`CREATE TABLE IF NOT EXISTS main.` + mk + ` (
			at  INTEGER NOT NULL PRIMARY KEY,
			seq INTEGER NOT NULL
		) STRICT`,
		// The tables first: setUp checks their columns before it adds the
		// rest.
		`CREATE INDEX IF NOT EXISTS main.` + table + `_log ON ` + table + `(queue, id) WHERE logged`,
		`CREATE INDEX IF NOT EXISTS main.` + table + `_key ON ` + table + `(queue, dedup_key) WHERE dedup_key IS NOT NULL AND key_freed = 0`,
		`CREATE INDEX IF NOT EXISTS main.` + table + `_due ON ` + d + `(queue, sub, state, run_at)`,
		`CREATE INDEX IF NOT EXISTS main.` + table + `_dead ON ` + d + `(queue, sub, dead_at) WHERE dead_at IS NOT NULL`,
		`CREATE INDEX IF NOT EXISTS main.` + table + `_freed ON ` + k + `(queue, freed_at)`,
		// In a trigger of main, the tables named are those of main.
		`CREATE TRIGGER IF NOT EXISTS main.` + table + `_fanout AFTER INSERT ON ` + table + ` BEGIN
			INSERT INTO ` + d + ` (msg, sub, queue, state, run_at)
			SELECT NEW.id, sub, NEW.queue, 0, NEW.run_at FROM (
				SELECT sub FROM ` + s + ` WHERE queue = NEW.queue
				UNION ALL
				SELECT '' WHERE NOT EXISTS (SELECT 1 FROM ` + s + ` WHERE queue = NEW.queue)
					AND NOT EXISTS (SELECT 1 FROM ` + qs + ` WHERE queue = NEW.queue AND no_default));
		END`,
		loggedTrigger(table),
		`CREATE TRIGGER IF NOT EXISTS main.` + table + `_done AFTER DELETE ON ` + d + `
		WHEN NOT EXISTS (SELECT 1 FROM ` + d + ` WHERE msg = OLD.msg) BEGIN
			DELETE FROM ` + table + ` WHERE id = OLD.msg AND NOT (logged AND EXISTS (
				SELECT 1 FROM ` + qs + ` WHERE queue = OLD.queue AND retain > 0 AND OLD.msg >= trim_from));
			UPDATE ` + table + ` SET key_freed = 1 WHERE id = OLD.msg AND dedup_key IS NOT NULL AND key_freed = 0;
		END`,
		`CREATE TRIGGER IF NOT EXISTS main.` + table + `_keyfreed AFTER UPDATE OF key_freed ON ` + table + `
		WHEN OLD.key_freed = 0 AND NEW.key_freed <> 0 AND OLD.dedup_key IS NOT NULL BEGIN
			INSERT OR REPLACE INTO ` + k + ` (queue, dedup_key, freed_at) VALUES (OLD.queue, OLD.dedup_key, ` + nowMS + `);
		END`,
		`CREATE TRIGGER IF NOT EXISTS main.` + table + `_gone AFTER DELETE ON ` + table + `
		WHEN EXISTS (SELECT 1 FROM ` + d + ` WHERE msg = OLD.id)
			OR OLD.dedup_key IS NOT NULL AND OLD.key_freed = 0
			OR OLD.logged AND EXISTS (SELECT 1 FROM ` + qs + ` WHERE queue = OLD.queue AND retain > 0 AND trimmed_to < OLD.id) BEGIN
			DELETE FROM ` + d + ` WHERE msg = OLD.id;
			INSERT OR REPLACE INTO ` + k + ` (queue, dedup_key, freed_at)
				SELECT OLD.queue, OLD.dedup_key, ` + nowMS + ` WHERE OLD.dedup_key IS NOT NULL AND OLD.key_freed = 0;
			UPDATE ` + qs + ` SET trimmed_to = OLD.id, trim_nonce = random()
				WHERE OLD.logged AND queue = OLD.queue AND retain > 0 AND trimmed_to < OLD.id;
		END`,
	}
	return stmts, names
}

// loggedWhen starts the condition of the trigger _logged: it has nothing to
// do for a message whose INSERT gave it a nonce (queuecdc.LogValues). The
// trigger of a file made before had no such condition, and makeTables
// makes it again.
const loggedWhen = "WHEN NEW.nonce = 0 AND "

// loggedTrigger is the trigger _logged of the table of messages table.
func loggedTrigger(table string) string {
	return `CREATE TRIGGER IF NOT EXISTS main.` + table + `_logged AFTER INSERT ON ` + table + `
		` + loggedWhen + `EXISTS (SELECT 1 FROM ` + table + `_queues WHERE queue = NEW.queue AND (retain > 0 OR no_default)) BEGIN
			UPDATE ` + table + ` SET logged = 1, nonce = random() WHERE id = NEW.id;
		END`
}

// setUp makes the tables of the queue, their indexes and triggers if they
// are not there, and checks that tables of those names are the queue's.
// table is the name of the table of messages.
func (q *Queue) setUp(ctx context.Context, table string) error {
	if there, err := tablesThere(ctx, q.db, table); err != nil || there {
		return err
	}
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := makeTables(ctx, tx, table); err != nil {
		return err
	}
	return tx.Commit()
}

// tablesThere says whether the tables of the queues of table, their
// indexes and triggers are all there, as this version makes them, and then
// checks that the tables are the queue's.
func tablesThere(ctx context.Context, db schemaDB, table string) (bool, error) {
	_, names := schema(table)
	var pairs []string
	// The arguments of the ? in the order they come in the SQL.
	args := []any{loggedWhen, table + "_logged"}
	for typ, ns := range names {
		for _, n := range ns {
			pairs = append(pairs, "(?, ?)")
			args = append(args, typ, n)
		}
	}
	var have int
	var logged bool
	if err := db.QueryRowContext(ctx, `SELECT count(*),
		coalesce((SELECT instr(sql, ?) > 0 FROM main.sqlite_schema WHERE type = 'trigger' AND name = ?), 0)
		FROM main.sqlite_schema WHERE (type, name) IN (VALUES `+strings.Join(pairs, ", ")+`)`, args...).Scan(&have, &logged); err != nil {
		return false, err
	}
	if have < len(pairs) || !logged {
		return false, nil
	}
	return true, checkTables(ctx, db, table)
}

// makeTables makes, with tx, the tables of the queues of table, their
// indexes and triggers that are not there. A trigger _logged made before
// Publish set logged and nonce itself is made again (loggedWhen): it would
// write each message it logs once more.
func makeTables(ctx context.Context, tx schemaDB, table string) error {
	stmts, names := schema(table)
	for i, s := range stmts {
		if i == len(names["table"]) {
			// A table of a name the queue uses that is not the queue's
			// gets no index or trigger.
			if err := checkTables(ctx, tx, table); err != nil {
				return err
			}
			var old bool
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM main.sqlite_schema
				WHERE type = 'trigger' AND name = ?1 AND instr(sql, ?2) = 0)`, table+"_logged", loggedWhen).Scan(&old); err != nil {
				return err
			}
			if old {
				if _, err := tx.ExecContext(ctx, `DROP TRIGGER main.`+table+`_logged`); err != nil {
					return err
				}
			}
		}
		if _, err := tx.ExecContext(ctx, s); err != nil {
			return fmt.Errorf("queue: table %s: %w", table, err)
		}
	}
	return nil
}

// A querier runs queries: the database, or a transaction of it.
type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// A schemaDB runs statements and queries: the database, or a transaction of
// it.
type schemaDB interface {
	querier
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// checkTables checks that the tables of the queues of table have the
// columns of the queue's.
func checkTables(ctx context.Context, db querier, table string) error {
	for suffix, want := range columnsOf {
		if err := checkColumns(ctx, db, table+suffix, want); err != nil {
			return err
		}
	}
	return nil
}

// checkColumns checks that table has the columns want.
func checkColumns(ctx context.Context, db querier, table string, want []string) error {
	rows, err := db.QueryContext(ctx, `SELECT name FROM pragma_table_info(?1, 'main')`, table)
	if err != nil {
		return err
	}
	defer rows.Close()
	have := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return err
		}
		have[name] = true
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, c := range want {
		if !have[c] {
			return fmt.Errorf("queue: table %s is there and is not a table of a queue: it has no column %s", table, c)
		}
	}
	return nil
}

// logs says whether the messages of the queue are logged now: whether it
// keeps messages or has no default subscription.
func (q *Queue) logs(ctx context.Context) (bool, error) {
	var logs bool
	err := q.db.QueryRowContext(ctx, `SELECT retain > 0 OR no_default FROM `+q.queues+` WHERE queue = ?1`, q.name).Scan(&logs)
	return logs, err
}

// addQueue adds the row of the queue to the table of queues, unless it is
// there. Its trimmed_to is the largest ID the table of messages ever gave
// then: a reader by position never reads a message from before the row.
// Its trim_nonce is chosen at random, as each time trimmed_to moves (Pos).
// table is the name of the table of messages.
func (q *Queue) addQueue(ctx context.Context, db schemaDB, table string) error {
	var there bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM `+q.queues+` WHERE queue = ?1)`, q.name).Scan(&there); err != nil || there {
		return err
	}
	// A queue of package cdc has no default subscription.
	_, err := db.ExecContext(ctx, `INSERT INTO `+q.queues+` (queue, trimmed_to, trim_nonce, no_default)
		VALUES (?1, coalesce((SELECT seq FROM main.sqlite_sequence WHERE name = ?2 COLLATE NOCASE), 0), random(), ?3)
		ON CONFLICT DO NOTHING`, q.name, table, q.cdc != nil)
	return err
}

// setRetain sets how long the queue keeps its messages once handled, d,
// in milliseconds rounded up. Its messages are logged from the next
// publish on (queuecdc.LogValues). As it begins to keep them, the same
// statement moves trimmed_to to the largest ID the table of messages ever
// gave, as if every message up to it were deleted: those are not logged,
// and a reader by position, which reads from trimmed_to on, must never
// take one that is missing from _log for a gap. Also when the queue has no
// default subscription, so that its messages are logged already: while it
// kept none, it deleted them without moving trimmed_to. trim_from stays:
// _done keeps no message that is not logged, and cleanup finds the logged
// ones from trim_from on, as those a queue kept before Retain(0), which a
// trim_from moved past them would leave for ever.
// It gives trim_nonce a new value as it moves trimmed_to (Pos).
// table is the name of the table of messages.
func (q *Queue) setRetain(ctx context.Context, db schemaDB, table string, d time.Duration) error {
	ms := d.Milliseconds()
	if time.Duration(ms)*time.Millisecond < d {
		ms++
	}
	// Read first: most New find it set, and need not wait for the write
	// lock.
	var have int64
	if err := db.QueryRowContext(ctx, `SELECT retain FROM `+q.queues+` WHERE queue = ?1`, q.name).Scan(&have); err != nil || have == ms {
		return err
	}
	_, err := db.ExecContext(ctx, `UPDATE `+q.queues+` SET retain = ?2,
		trimmed_to = CASE WHEN retain > 0 OR ?2 = 0 THEN trimmed_to
			ELSE max(trimmed_to, coalesce((SELECT seq FROM main.sqlite_sequence WHERE name = ?3 COLLATE NOCASE), 0)) END,
		trim_nonce = CASE WHEN retain > 0 OR ?2 = 0 THEN trim_nonce ELSE random() END
		WHERE queue = ?1 AND retain <> ?2`, q.name, ms, table)
	return err
}

// handOverSQL is the statements that hand the messages of the default
// subscription of queue ?1 in state ?2 to the subscription that inherits
// them, the first named one of the queue, up to ?3 of them (all with -1), in
// the order they would be handed out. A named subscription made after it
// gets none of them, also while they are not all handed over: what it gets
// does not depend on when it was made. copy gives that subscription a
// delivery of each, of the same message: the body stays where it is, once.
// One that waits or is held waits, due when it would have been. One held
// comes due as its hold ends, so that the subscription does not run it while
// a handler of the default subscription may still run it: the next renewal
// of that handler's Consume, before the hold ends, finds the delivery gone
// and cancels its context, what it then writes finds no row, and the
// subscription runs the message again. One dead stays dead as it is: when it
// died, how many times it was taken, its error. One dead and held stays
// held, by no take (token 0), until its hold ends: Requeue skips it until
// then, as a ConsumeDead does, so that no handler runs it while one of the
// default subscription may. A subscription that has a
// delivery of the message already, as one a write from outside the queue
// made, keeps it. drop deletes the deliveries of the default subscription,
// unless the queue has no subscription that inherits them, which copy then
// gave none of them to: their messages stay. left gives whether queue ?1 has
// a subscription that inherits, and whether its default subscription has
// messages to hand over.
type handOverSQL struct{ left, copy, drop string }

func (q *Queue) handOverSQL() handOverSQL {
	d := q.deliveries
	pick := `SELECT msg FROM ` + d + ` WHERE queue = ?1 AND sub = '' AND state = ?2 ORDER BY run_at, msg LIMIT ?3`
	heir := `SELECT 1 FROM ` + q.subs + ` WHERE queue = ?1 AND inherits <> 0`
	return handOverSQL{
		left: `SELECT EXISTS (` + heir + `),
			EXISTS (SELECT 1 FROM ` + d + ` WHERE queue = ?1 AND sub = '')`,
		// The WHERE is there also so that SQLite reads ON CONFLICT as the
		// clause of the INSERT, not of the join.
		copy: `INSERT INTO ` + d + ` (msg, sub, queue, state, run_at, attempt, error, dead_at, dead_attempt)
			SELECT m.msg, s.sub, m.queue,
				CASE WHEN m.state IN (0, 1) THEN 0 ELSE m.state END,
				m.run_at,
				CASE WHEN m.state IN (0, 1) THEN 0 ELSE m.attempt END,
				CASE WHEN m.state IN (0, 1) THEN NULL ELSE m.error END,
				m.dead_at, m.dead_attempt
			FROM ` + d + ` AS m JOIN ` + q.subs + ` AS s ON s.queue = m.queue AND s.inherits <> 0
			WHERE m.sub = '' AND m.msg IN (` + pick + `)
			ORDER BY m.run_at, m.msg
			ON CONFLICT DO NOTHING`,
		drop: `DELETE FROM ` + d + ` WHERE sub = '' AND msg IN (` + pick + `) AND EXISTS (` + heir + `)`,
	}
}

// run hands over up to n messages of the default subscription of queue in
// state, in tx, and says how many.
func (s handOverSQL) run(ctx context.Context, tx *sql.Tx, queue string, state, n int) (int64, error) {
	if _, err := tx.ExecContext(ctx, s.copy, queue, state, n, queuehook.Wake{}); err != nil {
		return 0, err
	}
	return changed(tx.ExecContext(ctx, s.drop, queue, state, n))
}

// handOver hands the messages of the default subscription that are not
// handled to the subscription that inherits them, when the queue has one:
// once the queue got its first named subscription, Subscribe does it before
// it returns, and New or a round of cleanup when a Subscribe stopped before
// it was done.
// It hands over a batch at a time, each batch copied and deleted in one
// transaction: so other writes go on in between, and each message is
// handed over once, also when processes do it at once. The dead go first:
// Requeue makes one of them wait.
func (q *Queue) handOver(ctx context.Context) error {
	s := q.handOverSQL()
	rctx, cancel := context.WithTimeout(ctx, q.wait)
	var heir, left bool
	err := q.db.QueryRowContext(rctx, s.left, q.name).Scan(&heir, &left)
	cancel()
	if err != nil || !heir || !left {
		return err
	}
	n := q.lim.batch
	for _, state := range []int{stateDead, stateDeadHeld, stateWaiting, stateTaken} {
		for {
			if h := handOverHook.Load(); h != nil {
				(*h)()
			}
			moved, err := q.handBatch(ctx, s, state, n)
			if err != nil {
				return err
			}
			if moved < int64(n) {
				break
			}
		}
	}
	return nil
}

// handBatch hands over up to n messages of the default subscription in
// state, in one transaction, and says how many.
func (q *Queue) handBatch(ctx context.Context, s handOverSQL, state, n int) (int64, error) {
	wctx, cancel := context.WithTimeout(ctx, q.wait)
	defer cancel()
	tx, err := q.db.BeginTx(wctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	moved, err := s.run(wctx, tx, q.name, state, n)
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		if errors.Is(err, sql.ErrTxDone) && wctx.Err() != nil {
			// database/sql rolled the transaction back as wctx ended, and
			// says only that it is done.
			return 0, fmt.Errorf("%w: %w", wctx.Err(), err)
		}
		return 0, err
	}
	return moved, nil
}

// handOverHook, when set by a test, is called before each batch of a
// handover. A round of cleanup may call it in a goroutine of its own.
var handOverHook atomic.Pointer[func()]

// Message is a message as a handler gets it, as Dead lists it, or as
// Follow hands it over.
type Message struct {
	// ID is the ID of the message, the same each time it is handed out, and
	// no other message of the table ever has it. The message is stored once:
	// each subscription that has it gets it with the same ID, also when a
	// queue gets its first named subscription and the messages of the
	// default subscription go to it. So a message is known by Sub and ID.
	ID int64
	// Queue is the name of the queue of the message.
	Queue string
	// Sub is the name of the subscription the message is handed out for, or
	// listed in: "" for the default one, and for Follow.
	Sub  string
	Body []byte
	// Attempt is how many times the message was taken for its
	// subscription, this time with them: 1 the first time. A take that
	// RetryIn or a shutdown gave back does not count. For ConsumeDead, it
	// is how many times the message was taken since it died, and for Dead
	// how many times it was taken before it died. For Follow, it is 0, and
	// Error is "".
	Attempt int
	// PublishedAt is when the message was published, to the millisecond.
	PublishedAt time.Time
	// Error is the error of the attempt before, "" the first time. For
	// ConsumeDead and Dead, it is why the message died: the error of its
	// last attempt, or what the queue says, such as a hold that ended or a
	// message due and not taken. ConsumeDead does not change it.
	Error string
	// DeadAt is when the message died, for ConsumeDead and Dead, to the
	// millisecond. It is the zero time for the others.
	DeadAt time.Time
	// Pos, for a message Follow hands over, is the position right after
	// it: Follow from it goes on with the next message. It is the zero Pos
	// for the others: a message a subscription hands out is no place in
	// the order of the queue, as one published before may still wait.
	Pos Pos
}
