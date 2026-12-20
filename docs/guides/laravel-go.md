---
summary: 'How to run a Laravel for Go app on this driver: the db.Driver that replaces go.laravel.com/db/sqlite, what changes for the app, the database queue of Laravel on it, the queue package inside the web process, tests, how fast it is against the SQLite driver of Laravel, and the limits'
description: 'Run a Laravel for Go app on this driver instead of go.laravel.com/db/sqlite, and choose between its database queue and the queue package.'
audience: app
order: 6
read_when:
  - Building a Laravel for Go (go.laravel.com) app on SQLite
  - Moving a Laravel for Go app from go.laravel.com/db/sqlite (modernc) to this driver
  - Choosing between Laravel's database queue and the queue package in a Laravel for Go app
  - A Laravel for Go app panics with "sql: Register called twice for driver sqlite"
  - Asked how fast a Laravel for Go app is on this driver, or how much of that is the pool
---

# Laravel for Go on this driver

[Laravel for Go](https://laravel.com/go/docs) (`go.laravel.com`) comes with a SQLite driver built on modernc.org/sqlite. This page replaces it with this driver in about 70 lines of your own code. Your queries, models, migrations and tests stay as they are. What changes:

- Writes that requests make at the same time outside a transaction commit together ([group commit](../how-it-works/group-commit.md)), and each call still returns only after its commit.
- Writers in the server wait their turn instead of failing with `database is locked` ([database-is-locked.md](database-is-locked.md)).
- Background jobs can stay in the same file. Laravel's `database` queue runs on this driver as it is, and the [queue package](../queue-and-changes/queue.md) can run inside the web server, with no Redis and no worker process.
- The app still builds with `CGO_ENABLED=0` into one static binary, and cross-compiles.

Everything here was checked in an app made from [laravel/go](https://github.com/laravel/go) with `go.laravel.com` v0.2.0, the version it pins, on Go 1.27.4, linux/amd64, with the driver at v0.5.0 and at commit `068fecc`: migrations, the query builder, the app's tests, Laravel's queue with `queue:work`, and the queue package in the server. Every code sample on this page is from that app.

## Swap the driver

Do not import `go.laravel.com/db/sqlite`. It imports modernc.org/sqlite, which registers the name `sqlite` as this driver does, and a program that imports both panics at start with `sql: Register called twice for driver sqlite`. Give Laravel a `db.Driver` of your own instead:

```sh
go get github.com/liustack/sqlite
```

```go
// bootstrap/sqlite.go
package bootstrap

import (
	"database/sql"
	"errors"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/liustack/sqlite"
	"go.laravel.com/db"
)

// sqliteDriver opens sqlite: URLs with github.com/liustack/sqlite.
type sqliteDriver struct{}

func (sqliteDriver) Schemes() []string { return []string{"sqlite"} }

// Open opens the file that cfg.URL names, relative to the base path, with
// foreign keys on. Other PRAGMAs go in the URL, such as
// sqlite:storage/database.sqlite?_pragma=synchronous(normal).
func (sqliteDriver) Open(cfg db.Config) (*sql.DB, db.Dialect, error) {
	if len(cfg.Init) > 0 {
		return nil, 0, errors.New("sqlite: put PRAGMAs in the URL as _pragma=name(value), not in Init")
	}
	path, query, _ := strings.Cut(strings.TrimPrefix(cfg.URL[len("sqlite:"):], "//"), "?")
	if path != ":memory:" && !filepath.IsAbs(path) && cfg.BasePath != "" {
		path = filepath.Join(cfg.BasePath, path)
	}
	dsn := path + "?_pragma=foreign_keys(1)"
	if query != "" {
		dsn += "&" + query
	}
	pool, err := sqlite.Open(dsn)
	if err != nil {
		return nil, 0, err
	}
	return pool, db.SQLite, nil
}

func (sqliteDriver) Failure(err error) db.Failure {
	var e *sqlite.Error
	if !errors.As(err, &e) {
		return db.OtherFailure
	}
	switch e.ExtendedCode() {
	case sqlite.CONSTRAINT_UNIQUE, sqlite.CONSTRAINT_PRIMARYKEY:
		return db.UniqueViolation
	case sqlite.CONSTRAINT_FOREIGNKEY:
		return db.ForeignKeyViolation
	case sqlite.CONSTRAINT_CHECK:
		return db.CheckViolation
	}
	switch e.Code() {
	case sqlite.BUSY, sqlite.LOCKED:
		return db.LockTimeout
	case sqlite.CANTOPEN:
		return db.ConnectionFailure
	}
	return db.OtherFailure
}

func (sqliteDriver) Code(err error) string {
	var e *sqlite.Error
	if !errors.As(err, &e) {
		return ""
	}
	return strconv.Itoa(e.ExtendedCode())
}
```

List it in `bootstrap/app.go` in place of `postgres.Driver` (and drop that import):

```go
Drivers: []db.Driver{sqliteDriver{}},
```

Point `DATABASE_URL` in `.env` at a file in a directory that exists, and run the migrations:

```ini
DATABASE_URL=sqlite:storage/database.sqlite
```

```sh
go run . migrate
```

A database file that Laravel's own driver made opens as it is. There is nothing to convert.

## What the driver changes for the app

- **The settings match Laravel's driver.** Laravel's driver turns on WAL, starts transactions with `BEGIN IMMEDIATE`, waits 5 seconds for a lock, and reads double quotes as names only. This driver does all of that by itself. Foreign keys are off in SQLite and in this driver, so `Open` turns them on in the URL, as Laravel's driver does. Laravel writes times as UTC text, and this driver reads `DATETIME` and `TIMESTAMP` columns as UTC, so Laravel's `_timezone` and `_time_format` parameters are not needed. This driver refuses parameters it does not know.
- **The pool is the driver's, not Laravel's.** `sqlite.Open` keeps up to 128 connections. Laravel's default is 10, set by `DB_MAX_CONNECTIONS`, which this `Open` does not read. Writes that come at the same time commit together only when each has a connection, so a pool of 10 would merge at most 10.
- **PRAGMAs go in `DATABASE_URL`**, as `sqlite:storage/database.sqlite?_pragma=synchronous(normal)`, and run on each new connection. A connection that runs a PRAGMA that sets something leaves group commit for the rest of its life, and `cfg.Database.Init` runs its statements on each connection that way, so `Open` refuses it.
- **Every `db.Transaction` takes the write lock at `BEGIN`.** Laravel starts each transaction as one that may write, and so it waits for the writes ahead of it and holds the lock until `COMMIT`. This was so with Laravel's driver too. Keep transactions short, and do not open one only to read. A single statement outside a transaction, such as an `Update` or `InsertGetID` of the query builder, is the kind that group commit merges.
- **Errors.** `db.FailureOf(err)` gives the same kinds as with Laravel's driver: `UniqueViolation`, `ForeignKeyViolation`, `CheckViolation`, and `LockTimeout` for `database is locked`. `Code` gives SQLite's [extended result code](https://sqlite.org/rescode.html), such as `2067` when a value breaks a unique index.

Queries are written the Laravel way and need nothing new:

```go
// Show answers GET /api/notes/{id}.
func Show(r *web.Request) *web.Response {
	id, err := r.PathInt("id")
	if err != nil {
		return web.Fail(err)
	}
	note, err := db.Table("notes").Find[Note](r, id)
	if err != nil {
		return web.Fail(err)
	}
	return web.JSON(note)
}
```

## Background jobs

There are two ways, and both keep the jobs in the database file.

| | Laravel's `database` queue | The queue package |
| :-- | :-- | :-- |
| Where jobs run | `queue:work`, a process of its own | a goroutine of the web server |
| How fast an idle worker sees a job | at its next look, every 3 seconds by default (`--sleep`) | at once in the same process |
| Tied to your write | `queue.Dispatch` inside `db.Transaction` pushes the job after the commit | `Publish` after the commit, or `PublishTx` in the same transaction as the write |
| What a job is | a Go type with a `Handle` method, with chains, batches and middleware | bytes, and a handler you give `Consume` |
| Moving to Redis or SQS later | the same code | not possible: the queue lives in SQLite |

Choose Laravel's queue when you want its chains, batches and middleware, or may move to Redis later. Choose the queue package when you want jobs handled in the server with no second process, or a message that commits in the same transaction as your write.

### Laravel's database queue

It works on this driver as it is. A job and the handler that dispatches it:

```go
// jobs/notify_note.go
type NotifyNote struct {
	NoteID int64
}

func (j NotifyNote) Handle(ctx context.Context) error {
	_, err := db.Table("notes").WhereEq("id", j.NoteID).Update(ctx, db.Values{"notified_at": time.Now()})
	return err
}
```

```go
id, err := db.TransactionValue(r, func(ctx context.Context) (int64, error) {
	id, err := db.Table("notes").InsertGetID(ctx, db.Values{"body": form.Body, "created_at": time.Now()})
	if err != nil {
		return 0, err
	}
	// Inside the transaction, Laravel pushes the job once it commits.
	_, err = queue.Dispatch(ctx, jobs.NotifyNote{NoteID: id})
	return id, err
})
```

List `NotifyNote{}` in `jobs.All` and run `go run . queue:work` beside the server. The worker is a second process that writes the same file, so it is outside the queue of writers that this driver keeps inside each process. The two meet at SQLite's own lock: see [Several processes](#several-processes) below.

### The queue package in the web server

The queue keeps its messages in two tables, `_liustack_queue` and `_liustack_queue_subs`, which it makes on first use. Do not name them `jobs` with `queue.Table`: that is Laravel's table.

Keep one `*queue.Queue` for each name on your services, made the first time it is asked for:

```go
// services/services.go
package services

import (
	"context"
	"errors"
	"sync"

	"github.com/liustack/sqlite/queue"
	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/db"
)

type Services struct {
	queues *queues
}

type queues struct {
	mu   sync.Mutex
	open map[string]*queue.Queue
}

func New(env *config.Env, app *laravel.App) Services {
	return Services{queues: &queues{open: map[string]*queue.Queue{}}}
}

func From(ctx context.Context) *Services {
	return laravel.ServicesOf[*Services](ctx)
}

// Queue gives the queue name in the application's database file, and makes
// its tables the first time.
func (s *Services) Queue(ctx context.Context, name string) (*queue.Queue, error) {
	if db.From(ctx).InTransaction() {
		// The queue writes on a connection of its own, which would wait
		// for this transaction's write lock.
		return nil, errors.New("services: use the queue outside a transaction, as in db.AfterCommit")
	}
	s.queues.mu.Lock()
	defer s.queues.mu.Unlock()
	if q, ok := s.queues.open[name]; ok {
		return q, nil
	}
	q, err := queue.New(ctx, db.From(ctx).Pool(), name)
	if err != nil {
		return nil, err
	}
	s.queues.open[name] = q
	return q, nil
}
```

`db.From(ctx).Pool()` is the `*sql.DB` that `Open` made. The check for a transaction is there because the queue writes on a connection of its own: inside `db.Transaction`, that write would wait for the write lock the transaction holds, until `busy_timeout`.

**Publish once your transaction commits**, with `db.AfterCommit`:

```go
id, err := db.TransactionValue(r, func(ctx context.Context) (int64, error) {
	id, err := db.Table("notes").InsertGetID(ctx, db.Values{"body": form.Body, "created_at": time.Now()})
	if err != nil {
		return 0, err
	}
	return id, db.AfterCommit(ctx, func(ctx context.Context) error {
		q, err := services.From(ctx).Queue(ctx, "notes")
		if err != nil {
			return err
		}
		return q.Publish(ctx, []byte(strconv.FormatInt(id, 10)))
	})
})
```

If the process dies between the commit and `Publish`, the message is lost, as a job of `queue.Dispatch` is. If `Publish` fails, the note stays committed, and `db.Transaction` reports the error instead of returning it. Outside a transaction, call `Publish` directly.

**When the message must commit with the write**, use `PublishTx` in a transaction of `database/sql`. It cannot join `db.Transaction`, as Laravel does not give out its `*sql.Tx`, so the write in it is plain SQL:

```go
q, err := services.From(r).Queue(r, "notes")
if err != nil {
	return web.Fail(err)
}
tx, err := db.From(r).Pool().BeginTx(r, nil)
if err != nil {
	return web.Fail(err)
}
defer tx.Rollback()
var id int64
err = tx.QueryRowContext(r, `INSERT INTO notes (body, created_at) VALUES (?, CURRENT_TIMESTAMP) RETURNING id`, form.Body).Scan(&id)
if err != nil {
	return web.Fail(err)
}
if err := q.PublishTx(r, tx, []byte(strconv.FormatInt(id, 10))); err != nil {
	return web.Fail(err)
}
if err := tx.Commit(); err != nil {
	return web.Fail(err)
}
return web.Created(map[string]int64{"id": id})
```

Then there is no note without its message, and no message for a note that was rolled back.

**Handle the messages in the server**, as a tick that only the server runs:

```go
// outbox/outbox.go
package outbox

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/liustack/sqlite/queue"
	"go.laravel.com/db"

	"app/services"
)

// Consume handles the messages until the process is told to stop. It runs as
// a tick of the server, so Laravel starts it again a second after it returns.
func Consume(ctx context.Context) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	// After the first signal, a second one ends the process, as in serve.
	context.AfterFunc(ctx, stop)

	q, err := services.From(ctx).Queue(ctx, "notes")
	if err != nil {
		return err
	}
	err = q.Consume(ctx, notify, queue.OnError(func(err error) {
		slog.ErrorContext(ctx, "queue notes", "err", err)
	}))
	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		return nil // told to stop
	}
	return err
}

func notify(ctx context.Context, m *queue.Message) error {
	id, err := strconv.ParseInt(string(m.Body), 10, 64)
	if err != nil {
		return queue.NoRetry(err)
	}
	_, err = db.Table("notes").WhereEq("id", id).Update(ctx, db.Values{"notified_at": time.Now()})
	return err
}
```

```go
// bootstrap/app.go, in laravel.Options
Ticks: []laravel.Tick{{
	Name:        "outbox",
	Every:       time.Second,
	Immediately: true,
	When:        laravel.Host.IsServer,
	Run:         outbox.Consume,
}},
```

The handler gets a context with your app in it, so it uses `db.Table` as a job does. Laravel cancels a tick's context only when the shutdown timeout has run out (20 seconds by default), so `Consume` listens for the stop signal itself. On `SIGTERM` it stops taking messages, gives running handlers up to 8 seconds, gives back what it holds, and returns. Laravel then closes the database. A handler that fails runs again later, and after 20 takes the message is dead: [queue.md](../queue-and-changes/queue.md) has the rules.

## Tests

The app's tests run as before. Laravel's `RefreshDatabase` opens `sqlite::memory:` for each test, which this `Open` gets with one connection that stays open, and runs the test in a transaction that it rolls back.

The queue package does not run there: it needs a file, and its writes would wait for that transaction. `Services.Queue` returns its error at once in a test, and a route that publishes in `db.AfterCommit` still answers, with the error reported. Without the check, such a request waits until the route's timeout. Test what a handler does by calling the code behind it. Laravel's queue is `sync` in the tests of a new app, so its jobs run as they are dispatched.

## Several processes

Laravel runs `queue:work`, the scheduler and `migrate` as processes beside the server. The driver's promise of no `database is locked` holds inside one process, where writers wait in order. Between processes there is only SQLite's lock. When every process is this same binary, a writer that finds the lock held tries again every millisecond and gets in at the other's next pause, so short transactions in each process get through. A long transaction in one, such as a migration that rebuilds a big table, makes the writes of the others wait, and those that wait past `busy_timeout` fail with `database is locked`. [database-is-locked.md](database-is-locked.md#when-it-can-still-come) and [migrations.md](migrations.md) say how to keep them short. Handling jobs with the queue package inside the server keeps one process fewer writing the file.

## Speed

Measured in an app like the one above, built twice with only the driver changed: Laravel's driver (modernc.org/sqlite v1.62.0, with Laravel's pool of 10 connections) and the `Open` above (this driver at commit `068fecc`, 128 connections). Both open the file in WAL mode with `synchronous=FULL`. The machine was a GCP AMD EPYC 7B13 with 4 vCPU, Go 1.27.4 and Laravel for Go v0.2.0, the server pinned to 2 cores and the load generator to the other 2, with keep-alive connections, 2 s of warm-up and 10 s measured. Each cell is the median of 5 rounds that took the drivers in turn, and no request failed.

Requests a second, and in brackets the 99th percentile of the time to answer, in ms:

| Request | Connections | This driver | Laravel's driver |
| :-- | --: | --: | --: |
| `GET`, one row by key (`Find`) | 1 | 5,166 (0.35) | 4,333 (0.41) |
| | 64 | 17,407 (30) | 13,001 (35) |
| | 256 | 17,408 (192) | 13,428 (259) |
| `POST`, insert one row (`InsertGetID`) | 1 | 1,356 (1.1) | 671 (2.0) |
| | 64 | 13,830 (9.9) | 750 (429) |
| | 256 | 12,430 (48) | 760 (1,490) |
| Mixed, 9 `GET` to 1 `POST` | 1 | 4,067 (0.85) | 2,787 (1.7) |
| | 64 | 13,775 (37) | 6,371 (48) |
| | 256 | 14,540 (158) | 6,449 (177) |

From 16 connections on, reads kept the 2 cores of the server 97 to 99% busy with either driver, so they go no faster with more connections. With the mixed requests at 64 connections, the server used 85% of its cores with this driver and 52% with Laravel's: there its inserts wait for each other.

**The pool and group commit.** Another 5 rounds gave each driver 10 and 128 connections. Inserts at 64 connections: this driver 7,146 a second with 10 and 13,538 with 128, Laravel's driver 768 with 10 and 731 with 128. So with the same pool of 10, this driver inserts 9 times as many rows a second. A factor of 2 of that shows with one connection too (1,356 against 671 above), and the rest, about 4.6, is group commit, which commits the inserts that wait at the same time as one. The pool of 128 then doubles it again (1.9 times), as a batch holds only writes that have a connection. Laravel's driver gains nothing from more connections: with 128, 5 of its inserts at 64 connections, 142 at 256 and 8 of the mixed requests at 256 failed with `database is locked` over the 5 rounds. For the mixed requests, the pool makes no difference to this driver (13,560 a second with 10, 13,806 with 128).

**Jobs.** 5,000 jobs that do nothing, published from 16 goroutines, then handled by 10 workers. Jobs a second from the first publish to the last job handled, with the start of `queue:work` included for Laravel's queue:

| Queue | `synchronous=FULL` | `synchronous=NORMAL` |
| :-- | --: | --: |
| Laravel's `database` queue on Laravel's driver | 176 | 1,902 |
| Laravel's `database` queue on this driver | 735 | 4,035 |
| The queue package | 2,341 | 13,252 |

With `synchronous=NORMAL` in the URL, inserts at 256 connections are 12,495 a second on this driver and 6,954 on Laravel's. At 64 connections and more, this driver inserts no faster than with `FULL` on 2 cores: a commit no longer waits for the disk, so fewer inserts wait to be merged (at 64 connections about 1.4 to a commit, against 18 with `FULL`), each costs more CPU, and the CPU is the limit.

How the drivers compare outside Laravel is in the [README](../../README.md#benchmarks) and [benchmarks.md](../performance/benchmarks.md).

## Limits

- **Laravel for Go is in beta.** Its releases before 1.0 may change APIs, and the `db.Driver` above is written against v0.2.0. A later release may need it changed.
- **`PublishTx` cannot join `db.Transaction`.** Publish after the commit, or write in a transaction of `database/sql`, as above.
- **`DB_MAX_CONNECTIONS` and `cfg.Database.Init` are not used.** Change the pool on the `*sql.DB` in `Open`, and put PRAGMAs in the URL.
- **Read replicas do not apply.** SQLite is one file on one machine, and every process that opens it runs on that machine.
- **The queue package is not Laravel's queue.** Its messages are not jobs of `jobs.All`, `queue:failed` and the other queue commands do not see them, and its dead messages are read with its own `Dead`, `Requeue` and `Delete`.
