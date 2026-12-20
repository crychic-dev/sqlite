---
summary: 'How to keep a queue of messages in the database with the queue package: publish with your own write, handle messages with Consume, what happens to a message when its handler fails or the process dies, dead messages, subscriptions, keeping messages after they are handled, reading them in order by position with Follow, what the queue keeps and for how long, and its limits'
description: 'Keep a queue of messages in the SQLite database: publish with your own write, handle messages with Consume, and know what happens when a handler fails.'
audience: app
order: 1
read_when:
  - Sending work to the background (emails, webhooks, calls to another service) without Redis or a broker
  - Starting work only once a write of the program is committed
  - Sending one event to several parts of a program
  - Keeping a cache, an index or a copy in step with a stream of messages, or reading the messages in order from a position (Retain, Last, Follow, ErrGap)
  - Giving every process of a program every message, where Consume gives each message to one of them
  - Asked what the queue guarantees, or what happens to a message when the process dies
  - Draining a large backlog faster (Prefetch)
  - Handling the errors of Consume (OnError), or asked when Consume returns and what to do then
  - Changing queue/, internal/queuehook or the signal in writer.go
---

# A job queue in SQLite for Go: background jobs without Redis

Package `queue` keeps messages in your database for work a request should not wait for: sending an email, calling a webhook, or calling another service. You publish a message, and your handler runs it in the background. When the handler fails, the queue runs it again later. When the process dies, the next one picks it up. A message that keeps failing is put aside as dead for you to look at.

A published message is as durable as any commit in your database. A crash or deploy does not lose it, and with the default `synchronous=FULL`, neither does a power loss. You can publish it in the same transaction as your own write, so it is there exactly when your write is. There is no broker to run. The queue is in the same file as your data, so it is in the same backup and [replica](../backup/replication.md).

A queue can also keep its messages for a while after they are handled, and any process can read them in order from a position it holds, to keep a cache or an index in step ([Keep messages, and read them in order](#keep-messages-and-read-them-in-order)).

## Use

```go
q, err := queue.New(ctx, db, "emails")
if err != nil {
	return err
}

// In a request:
if err := q.Publish(ctx, []byte("ada@example.com")); err != nil {
	return err
}

// For the life of the program, in a goroutine of its own:
err = q.Consume(ctx, func(ctx context.Context, m *queue.Message) error {
	return send(ctx, string(m.Body)) // nil: handled. An error or a panic: again later
})
```

`db` is a database opened with `sqlite.Open("app.db")` (or `sql.Open("sqlite", "app.db")`), and `"emails"` is the queue name. The package is `github.com/liustack/sqlite/queue`. `New` creates the queue tables on first use. `Consume` hands each message to the handler, up to 10 at once, each in its own goroutine, until ctx ends.

That is all most programs need. The rest of this page says what happens around it.

## Run Consume with the program

`Consume` blocks until ctx ends. Run it in a goroutine, and wait for it before the program closes the database:

```go
// run handles the messages of q with h until ctx ends, as when the program
// is told to stop (signal.NotifyContext).
func run(ctx context.Context, q *queue.Queue, h func(context.Context, *queue.Message) error) error {
	consumed := make(chan error, 1)
	go func() {
		consumed <- q.Consume(ctx, h, queue.OnError(func(err error) { slog.Error("queue", "err", err) }))
	}()

	// The rest of the program, such as an HTTP server that publishes,
	// runs in goroutines of its own.

	select {
	case err := <-consumed:
		return err // Consume cannot go on: the database was closed, or the subscription removed
	case <-ctx.Done():
		<-consumed // the handlers had their time
		return nil
	}
}
```

When ctx ends, `Consume` stops taking new messages, gives running handlers time to finish ([When the program stops](#when-the-program-stops)), and returns `ctx.Err()`. After it returns, it writes nothing, so the program can close the database.

`Consume` returns only when it cannot go on, and never returns nil:

- **ctx ended.** It returns `ctx.Err()`.
- **Its options are wrong, or it names a subscription the queue does not have.** It returns at once. Fix the call.
- **The program closed the database** before ctx ended. It returns the error of `database/sql` (`sql: database is closed`). Nothing can work on a closed `*sql.DB`: open it again and start a new `Consume`, or stop.
- **Its subscription is gone.** `Unsubscribe` removed it, even if it was declared again since. Or, if `Consume` is on the default subscription, the queue got named subscriptions. In that case it returns the same error that a `Consume` on the default subscription started after that gets. Either way, `Consume` stops as it does when ctx ends, then returns the error. Nothing is left for it to handle: start a `Consume` on a subscription the queue has, if you need one.

Nothing else stops it. When the database fails, as on a full disk, an I/O error or a write lock held too long, `Consume` tries again 100 ms later, then twice as long each time up to 5 seconds, and goes on by itself once the database works. When every worker is held by a handler stuck past `MaxRun`, it takes nothing until one returns, then goes on. It tells you of both through [`OnError`](#errors) and [`sqlite.Stats`](#stats), so there is nothing to restart.


## Publish with your own write

`PublishTx` publishes in your transaction. The message is there once the transaction commits, and never if it rolls back:

```go
// signUp saves a user and the welcome email to send, both or neither.
func signUp(ctx context.Context, db *sql.DB, q *queue.Queue, email string) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() // does nothing after Commit
	if _, err := tx.ExecContext(ctx, `INSERT INTO users(email) VALUES (?)`, email); err != nil {
		return err
	}
	if err := q.PublishTx(ctx, tx, []byte(email)); err != nil {
		return err
	}
	return tx.Commit()
}
```

There is no user without a welcome email, and no email for a user that was never saved. A queue outside the database cannot give this: the program can die between the two writes.

**Inside a transaction, use `PublishTx`, not `Publish`.** `Publish` writes on another connection outside the transaction, so it waits for the transaction to end while the transaction waits for it. It gives up after the database's busy timeout (5 seconds unless the DSN sets `busy_timeout`), with an error telling you to use `PublishTx`. That error, and the one `Requeue`, `Delete` and `Unsubscribe` give when they wait that long, match the check for overload in [database-is-locked.md](../guides/database-is-locked.md): `errors.As` into a `*sqlite.Error` and `Code() == sqlite.BUSY`.

Outside a transaction, use `Publish`: the driver commits it together with writes from other goroutines ([group commit](../how-it-works/group-commit.md)). When it returns nil, the message is committed.

## Options of Publish

| Option | What it does |
| --- | --- |
| `queue.Delay(d)` | The message is not handed out until `d` has passed. |
| `queue.At(t)` | The message is not handed out until `t`. A past time means now. |
| `queue.Dedup(key)` | Only one message with this key enters the queue. A `Publish` with a key the queue already has does nothing and returns nil. The queue keeps the key from when the message is published until 24 hours after no subscription has it to handle (it was handled, deleted while dead, or its subscription was removed). |

```go
// A reminder in a day, one for each order however often the request comes:
err = q.Publish(ctx, []byte(orderID), queue.Delay(24*time.Hour), queue.Dedup("remind "+orderID))
```

To run a dead message again, requeue it ([Dead messages](#dead-messages)). Publishing it again with its key does nothing while the queue still has the key.

A body is at most 1 MiB, and `Publish` fails at once on anything larger. Store large data in your own table inside the transaction you publish with `PublishTx`, and put its row ID in the message.

## What happens to a message

`Consume` hands out due messages oldest first. While a handler runs, its message is held so no other `Consume`, in this process or another, can take it. What the handler returns decides what happens next:

| The handler | The message | Does the take count |
| --- | --- | --- |
| returns nil | is handled and deleted (if it has a key, the key is kept without the body). | |
| returns an error or panics | comes again after a wait. The error is kept, with the stack on a panic. | yes |
| returns `queue.RetryIn(d)` | comes again after `d`. Use this when a handler cannot do its work yet, such as when a service asks it to wait. | no |
| returns `queue.NoRetry(err)` | is dead now, with `err` as its error. Use this for a message that can never work, such as one that does not parse. | |
| runs past `MaxRun` (30 minutes) | has its context cancelled. What it returns then counts as above, except `RetryIn` counts as a failure. Once the hold ends, within 30 seconds, the message can be taken again. | yes |
| never finishes: the process died or was killed | comes again once its hold ends, within 30 seconds. With [`Prefetch`](#prefetch), the same applies to messages whose result was not yet written, and to messages taken ahead (up to `n` milliseconds later). | yes |

**The waits.** After take n fails, the message waits n⁴ seconds, plus or minus 10%, at most 24 hours: a second after the first take, 16 seconds after the second, 10 minutes after the fifth, 2.8 hours after the tenth, and 24 hours from the 18th on. **After 20 takes that do not handle it, the message is dead.** Its 19 waits add up to about 5.8 days, so an outage of a few days does not kill waiting messages.

**Each take counts**, even when the process dies before the handler returns. A message that crashes the process each time it is handled stops coming after 20 takes. So can a message whose handler never ran, such as one taken ahead with [`Prefetch`](#prefetch) each time the process died: it is dead, not lost, and `Requeue` brings it back. `m.Attempt` is the take number, starting at 1. A take given back by `RetryIn` or at shutdown does not count. Neither does a message taken ahead with [`Prefetch`](#prefetch) and given back unhandled. That give-back is one write, tried once. If it fails, such as while the database is failing, the message comes again once its hold ends, and the take counts. The same happens if the write lands after the hold ended (such as when the disk is slow to sync or the write waits long for the write lock) and another Consume took the message by then: the take counts, the late write changes nothing, and that Consume handles the message as usual. `m.Error` is the error from the previous take, or `""` the first time.

**A message may be handled more than once.** What the handler writes and the queue's record that the message is handled are not in one transaction. If the process dies after the handler does its work but before the queue writes it down, the message comes again. It also comes again if the database fails for longer than the message's hold before the result is written (the hold lasts 30 seconds from its last renewal, and renewals fail too while the database fails): the queue keeps trying to write the result, and writes it once the database works if the message was not taken again by then. And it comes again if a handler keeps running after its context ends (below). Write handlers so a second run does no harm. `m.ID` stays the same each time the message comes, and the message is stored once: every subscription of the queue gets it with the same ID, also after a queue gets its first named subscriptions ([Subscriptions](#subscriptions)). So the key of a message in one subscription is the pair (`m.Sub`, `m.ID`). Use that pair as the key for what the handler writes or as the idempotency key for the service it calls. The ID alone is not enough when two subscriptions write the same table or call the same service: each would take the other's key as its own work done.

A handler that gives each of these results:

```go
// notify posts the webhook of m.
func notify(ctx context.Context, m *queue.Message) error {
	var hook struct{ URL, Body string }
	if err := json.Unmarshal(m.Body, &hook); err != nil {
		return queue.NoRetry(err) // never parses: dead now
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, hook.URL, strings.NewReader(hook.Body))
	if err != nil {
		return queue.NoRetry(err)
	}
	req.Header.Set("Idempotency-Key", m.Sub+"/"+strconv.FormatInt(m.ID, 10)) // the same each time m comes
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err // again after a wait
	}
	resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusTooManyRequests:
		return queue.RetryIn(time.Minute) // asked to wait: this take does not count
	case resp.StatusCode >= 500:
		return errors.New(resp.Status) // again after a wait
	case resp.StatusCode >= 400:
		return queue.NoRetry(errors.New(resp.Status)) // the same request fails the same way
	}
	return nil
}
```

**The handler's context** ends:

- at `MaxRun`, and when the program stops.
- within 10 seconds after the message is no longer held for it: the message went to the subscriptions the queue got, `Unsubscribe` removed its subscription, or `Delete` deleted it. Anything the handler returns after that is not written, and [`OnError`](#errors) gets a `*queue.MessageError` saying so.
- 10 seconds before its hold ends, if the hold could not be renewed by then (such as when the database is failing or another transaction holds the write lock). A failed renewal retries at once, then less and less often, so a transaction in your program that holds the write lock for less than 10 seconds does not cancel the context. A longer transaction may, and one lasting 20 seconds or more does.

In every case, the context ends at least 10 seconds before the hold does, and another handler can take the message only after the hold ends. As long as handlers stop when their context ends, two handlers never run the same message at once. Pass the handler's context to everything it calls.

## Options of Consume

| Option | What it does | If not given |
| --- | --- | --- |
| `queue.Workers(n)` | How many messages to handle at once, each in its own goroutine. Without `Prefetch`, `Consume` takes a message only when a worker is free, so it holds at most `n`. | 10 |
| `queue.Prefetch(n)` | How many extra messages `Consume` may hold beyond those its workers run: messages taken ahead, or finished messages whose result is not yet written. At most 1000. See [Prefetch](#prefetch). | 0 |
| `queue.MaxAttempts(n)` | How many times a message may be taken before it is dead. | 20 |
| `queue.MaxRun(d)` | How long a handler may run before its context is cancelled. | 30 minutes |
| `queue.OnError(f)` | A `func(error)` that gets each error `Consume` meets and goes on from: each handler failure and panic, each message that dies, each result not written, the statements of the database that fail, and each handler stuck. See [Errors](#errors). | nothing is reported or logged: the last error of a message is kept in the table, and `sqlite.Stats` shows the rest |

Give every `Consume` on the same subscription the same `MaxAttempts`. To handle a named subscription, call `Consume` on the `*queue.Subscription` that `q.Subscribe` gave ([Subscriptions](#subscriptions)). `ConsumeDead` takes the same options and hands out [dead messages](#dead-messages) instead of live ones.

## Prefetch

By default, a worker takes its next message only after the result of its last one is on disk, and `Consume` takes a message only for a free worker. Between two messages, a worker waits for two commits, and each commit waits for a disk sync. When the handler takes no time, a backlog drains at disk speed.

`queue.Prefetch(n)` lets `Consume` hold up to `n` extra messages beyond what its workers run, at most 1000. That limit combines messages taken ahead (waiting for a worker in the order they came due) and messages whose handler returned but whose result is not yet written. A worker then moves straight to the next message, already taken, while its last result is written. Messages taken ahead hold at most 16 MiB of bodies, and their holds are renewed like those of running messages. To keep their order, each hold ends a millisecond after the one before it. The first hold of a message taken ahead lasts up to `n` milliseconds longer than 30 seconds, never less.

Messages a second to drain a backlog whose handler does nothing (`BenchmarkConsume` in `queue/`), on the machine from the [comparison](../performance/queue-compared.md): a Google Cloud VM with 4 cores, where a disk sync takes 0.45 ms. Each number is the middle of 10 runs, taken in turns:

| Workers | Without `Prefetch` | `Prefetch(10)` | `Prefetch(100)` | `Prefetch(1000)` |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 822 | 4,090 | 18,928 | 31,055 |
| 16 | 5,266 | 7,852 | 21,327 | 31,196 |
| 64 | 15,645 | 16,472 | 26,430 | 30,644 |

What it costs:

- **More messages come again after a crash.** When the process dies, messages taken ahead and messages whose result was not yet written come again once their hold ends, within 30 seconds (up to `n` milliseconds more for those taken ahead), just like a message whose handler was running. Each counts as a take. Messages whose handler had already returned run a second time. Up to `n` more messages come again than without `Prefetch`, and up to `n` more run twice.
- **Other processes cannot help.** While messages wait in one process, idle workers in another process cannot take them.
- **A slow handler holds others up.** Messages taken ahead wait behind running handlers.
- **A message that crashes the process takes more down with it.** Each crash counts a take for every message the process held, including messages taken ahead that never ran. If a message crashes the process each time it is handled, messages taken with it can come back with it each time. After 20 crashes, up to `n` more messages die with it than without `Prefetch`.

[`Stats`](#stats) counts these messages in `Held`. Even if a message waiting ahead is deleted with `Delete`, removed with its subscription, or handed to the subscriptions the queue got, it can still go to a handler until the next hold renewal, within 10 seconds. That handler's context then ends, and what it returns is not written, just as when a message is no longer held for a running handler ([What happens to a message](#what-happens-to-a-message)).

Use `Prefetch` to drain a large backlog when handlers take well under a millisecond. `Prefetch(100)` is a good start. The gain is largest with few workers: with one worker, `Prefetch(10)` already drains 5 times as fast, while with 64 it gains little below 100. The maximum, 1000, gains more still, at the cost of up to 1000 messages coming again after a crash. When handlers take milliseconds, commits are a small part of their time, so more `Workers` help more.

## When the program stops

When ctx ends, `Consume` stops taking new messages and gives running handlers up to 8 seconds to return (Docker kills a container 10 seconds after asking it to stop). What a handler returns during that time counts as usual. Then `Consume` cancels their contexts and gives them one second more:

- A handler that then returns an error gives its message back at once. One that returns `RetryIn(d)` gives it back after `d`. Neither counts as a take: the handler was stopped, and the message did not fail.
- `NoRetry` and a panic count as usual, and nil handles the message.
- A handler that does not return keeps its message held until the hold ends, up to 30 seconds, so no other handler runs it at the same time. Its goroutine stays until it returns.

With `Prefetch`, messages taken ahead go back at once in one write when ctx ends, and those takes do not count. If that write fails, those messages come again once their hold ends, with the take counted though no handler ran them, and `OnError` gets a `*queue.MessageError` for each, with `NotGivenBack` set. Results still being written count as running handlers: `Consume` waits for them within the same 8 seconds and the one second after.

Then `Consume` returns `ctx.Err()`. After it returns, it writes nothing to the database: anything a late handler returns is not written, and its message comes again with the take counted. The program can close the database as soon as `Consume` returns.

`Consume` does not cut short a statement of its own that is already running when ctx ends: the driver may commit it together with writes from other goroutines, which would roll back with it. A statement still waiting for the write lock when ctx ends does not run, and `Consume` does not wait for it. If a take was already running when ctx ended, the messages it took go back at once, and the take does not count. If that write fails, those messages come again once their hold ends, with the take counted, and `OnError` gets a `*queue.MessageError` for each, with `NotGivenBack` set. If a queue statement calls a Go function of the program (such as SQLite's clock replaced with `sqlite.WithFunction`), `Consume` waits for as long as that function runs.

## Errors

`queue.OnError(f)` gives `f` each error `Consume` meets and goes on from. To log them:

```go
err = q.Consume(ctx, h, queue.OnError(func(err error) { slog.Error("queue", "err", err) }))
```

Each error is one of three types, which `errors.As` tells apart. Each has `Queue` and `Sub`, the queue and the subscription of the `Consume`:

| Type | When | What it holds |
| --- | --- | --- |
| `*queue.MessageError` | A handler returned an error or panicked, a message died, a message taken and not run could not be given back, or a result was not written: the message was no longer held for the handler, or `Consume` stopped while the database failed to take the result. | `ID` and `Attempt` of the message. `Err`, what the handler returned, a `*queue.PanicError` with the panic value and the stack for a panic, or why the message died when no handler ran. `Dead` when the message is dead now, `NotWritten` when the result was not written, `NotGivenBack` when a message taken and not run could not be given back: if it is still held, it comes again once its hold ends, its take counted, but it may not be, as when `Delete` deleted it meanwhile. `RetryAt`, when the message comes again after a failure. With `NotGivenBack`, an `ID` of 0 stands for messages whose IDs could not be read: after others, it says the list before it is not complete. |
| `*queue.DatabaseError` | A statement of the database failed, and `Consume` tries again by itself. Of each kind of statement, at most one each 5 seconds, counted from when `f` got the last one. | `Op`, the kind of statement: `read` (a look for messages or for the subscription), `take`, `renew` (a renewal of the holds), `result` (the write of the result of a handler) or `cleanup` (a round of cleanup). `Err`, the error. `Skipped`, how many statements of the same `Op` failed between the one `f` got before it and this one, and were not given to `f`. |
| `*queue.StuckError` | A handler ran past `MaxRun` and has not returned 30 seconds after its context was cancelled: once then, and once more when it returns. | `ID` and `Attempt` of the message, `Started`, when the handler started, the same on both, which tells apart two runs of a message with the same `Attempt`, as after `Requeue`, and `Returned` on the second. |

- **Without `OnError`, nothing is reported or logged.** The table keeps the last error of each message, and `sqlite.Stats` shows the last error of the database of each `Consume`, how many there were, and its stuck workers ([Stats](#stats)).
- **Errors of the database are few, and `Consume` does not say when they stop.** Of each kind of statement, `f` gets the first error at once, then at most one each 5 seconds, counted from when it got the last one, and the next one it gets says in `Skipped` how many failed in between and did not reach it. A database that keeps failing gives `f` about one error of each kind that fails each 5 seconds, however often `Consume` tries. `f` hears nothing when the database works again: then `Errors` of [`sqlite.Stats`](#stats) stops growing.
- **`f` never holds up `Consume`'s own work.** It runs with no lock of `Consume` held, and may run in several goroutines at once. A `*MessageError` comes in the goroutine of the worker, once the result of its message is written and before the worker takes its next message, or in `Consume`'s goroutine for a message a take found dead, once the handlers of that take started. A slow `f` slows the handling of messages, but never lets the hold of a message end. A `*DatabaseError` and a `*StuckError` come in a goroutine of their own, one at a time and in the order `Consume` met them, so that renewing the holds never waits for `f`.
- **While `f` does not return, few errors wait for it:** at most one of each kind of statement and 2 for each worker, so memory does not grow however long `f` takes. An error of a kind that still waits is not given to `f`, and counts in the `Skipped` of the next one of its kind. A handler that got stuck and returned before `f` heard of it is not told at all.
- **`f` may cancel the ctx of `Consume`,** which then stops as when ctx ends. It must not wait for `Consume` to return. As `Consume` returns, it waits for the call of `f` that runs and starts no new one from its own goroutine: a `*DatabaseError` or `*StuckError` still waiting is dropped, and `f` never gets it. Each result `Consume` gave up on as it returned has a `*queue.MessageError` with `NotWritten`. An `f` that never returns keeps `Consume` from returning.
- **A message a take found dead can go untold.** `Consume` reads which messages its take made dead just after the take, so that the take stays a write that group commit merges with others. If a `ConsumeDead` handles and deletes such a message in between, `f` does not hear that it died. Nothing is lost: the message died as it should, and that `Consume` handled it as any other dead message.
- **A panic in `f` is not recovered.** It ends the program, as a panic in any goroutine does.

## Dead messages

A message dies when it is taken `MaxAttempts` times without being handled, when its handler returns `NoRetry`, or when it is due for 7 days without a `Consume` taking it. A dead message is not handed out again. The queue keeps it, along with why it died, for 30 days or until you requeue or delete it.

```go
// requeueAll gives every dead message of q back to be handled again, a page
// at a time: once the bug that killed them is fixed, say.
func requeueAll(ctx context.Context, q *queue.Queue) (int, error) {
	var total int
	var after int64
	for {
		dead, err := q.Dead(ctx, 100, queue.After(after))
		if err != nil || len(dead) == 0 {
			return total, err
		}
		ids := make([]int64, len(dead))
		for i, m := range dead {
			ids[i] = m.ID
		}
		n, err := q.Requeue(ctx, ids)
		total += n
		if err != nil {
			return total, err
		}
		after = dead[len(dead)-1].ID
	}
}
```

| Call | What it does |
| --- | --- |
| `q.Dead(ctx, n, opts...)` | Lists up to `n` dead messages by ID, each with its `Body`, `Attempt` (how many times it was taken before dying), `Error` (why it died), `PublishedAt` and `DeadAt`. `queue.After(id)` lists the page after a message, and For a named subscription, call `Dead` on its `*queue.Subscription`. |
| `q.Requeue(ctx, ids)` | Puts dead messages back to be handled now as if just published: their take count resets to 0 and their error is cleared. It skips any ID that is not a dead message of the queue, and skips a dead message held by a `ConsumeDead` until that hold ends. |
| `q.Delete(ctx, ids)` | Deletes dead messages. A message with a key keeps its key for 24 hours more. It skips any ID that is not a dead message of the queue. It also deletes a dead message held by a `ConsumeDead`: that handler's context ends, and what it returns is not written. If that `ConsumeDead` took the message ahead with `Prefetch`, it can still go to a handler until the next hold renewal ([Prefetch](#prefetch)). |

`Requeue` and `Delete` act only on dead messages of the subscription they are called on: a message has the same ID in every subscription, and one subscription's dead message does not touch another's. Both work on up to 1,000 IDs per write, and return how many messages they changed, even if one of the writes fails.

**Handling dead messages with a program.** `ConsumeDead` hands a subscription's dead messages to a handler, just as regular `Consume` hands out live ones:

```go
// Keep each dead message in a table of the program, where people look at
// them, and let the queue delete it.
err = q.ConsumeDead(ctx, func(ctx context.Context, m *queue.Message) error {
	_, err := db.ExecContext(ctx, `INSERT OR IGNORE INTO failed_emails(id, body, error, died_at) VALUES (?, ?, ?, ?)`,
		m.ID, m.Body, m.Error, m.DeadAt)
	return err
})
```

- When the handler returns nil, the dead message is deleted. A message with a key keeps its key for 24 hours.
- When the handler fails, the message comes again after the same waits, with takes counted from 0 again: `m.Attempt` counts takes since it died.
- Each time, `m.Error` is why the message died and `m.DeadAt` is when it died. The handler's own failures do not change the error kept: they go to `OnError`, if one is given.
- A dead message taken `MaxAttempts` times this way without being handled, or whose handler returns `NoRetry`, is given up. `Dead` still lists it, `Stats` still counts it, no `Consume` hands it out again, and it is still deleted 30 days after it died. `Requeue` brings it back.

Nothing tells you that a message died unless you look. Give `Consume` an `OnError`, which gets a `*queue.MessageError` with `Dead` set for each message that dies, or check `Stats`.

## Subscriptions

A queue with named subscriptions gives each message to every subscription, and each handles it on its own: one event, several kinds of work.

```go
q, err := queue.New(ctx, db, "orders")
if err != nil {
	return err
}
receipt, err := q.Subscribe(ctx, "receipt")
if err != nil {
	return err
}
stock, err := q.Subscribe(ctx, "stock")
if err != nil {
	return err
}
errs := make(chan error, 2)
go func() { errs <- receipt.Consume(ctx, sendReceipt) }()
go func() { errs <- stock.Consume(ctx, updateStock) }()

// Each order goes to both: a receipt is sent, and the stock is updated.
err = q.Publish(ctx, order)
```

- `q.Subscribe(ctx, name)` makes the subscription if the queue does not have it, and gives its `*queue.Subscription`. The database keeps subscriptions until `Unsubscribe`. Every process that handles one calls `Subscribe` with the same name, and a process that only publishes needs none. `q.Subscription(ctx, name)` gives one the queue already has and fails when it has none: for a tool that looks at a subscription, so that a mistyped name does not make one nobody handles. A queue has at most 64 named subscriptions.
- A message goes to the subscriptions that exist when it is published. A subscription made later gets only messages published after it. Make all subscriptions of a queue before you publish what they must get.
- The body is stored once. Each subscription has a small row for each message, with its own takes, retries and death, and the message has the same ID in every subscription.
- Once a queue has named subscriptions, `q.Consume`, `q.ConsumeDead`, `q.Dead`, `q.Requeue` and `q.Delete` fail and say so: call them on the `*queue.Subscription`. `q.Stats` reports each subscription.
- A `Dedup` key counts for the whole queue: it is kept until no subscription has the message to handle.
- A queue made by [`cdc.Watch`](cdc.md) has no default subscription at all: its messages wait for the subscriptions you make, and go to no one while there is none.

**The first named subscription.** A queue starts with one default subscription, which `q.Consume` handles. The first time a queue gets a named subscription, all unhandled messages of the default subscription, including dead ones, go to that subscription and to it only, with the ID they had. That way, messages published before the process that made it started are not left behind. `Subscribe` hands them over one batch at a time so other writes can run in between, and returns once it finishes. If `Subscribe` stops early, such as when its ctx ends, the next `Subscribe` or cleanup round finishes the rest. From then on, the default subscription gets no messages. Any running `q.Consume` on it takes none and returns the same error a `Consume` started then would get. A message held by a handler of the default subscription moves once its hold ends, after that handler's context ends. The message may be handled twice, once as a message of the default subscription and once as one of the named subscription, but never by two handlers at once as long as handlers stop when their context ends.

**Unsubscribe.** `sub.Unsubscribe(ctx)` removes a subscription and its messages, including dead ones. A message with a key keeps its key for 24 hours. Messages published from then on do not go to that subscription. A running `Consume` on it returns an error the next time it looks for messages, even if the subscription was made again by then, and a `Consume` started on it after `Unsubscribe` fails. Its handlers' contexts end within 10 seconds, and what they return is not written. Once a queue has no named subscriptions left, messages go to the default subscription again.

- It removes messages a batch at a time so other writes can run in between. If it stops early, such as when ctx ends, the subscription stays with the remaining messages: run `Unsubscribe` again to finish.
- While messages are published faster than it removes them, it keeps running until ctx ends.
- It returns nil if the subscription is already gone, so a program can run it each time it starts.
- If the subscription is removed and made again while `Unsubscribe` runs (for example, by another process), `Unsubscribe` leaves the new one alone.

**Forgetting to `Unsubscribe` costs space.** A subscription that nobody handles any more does not grow the table forever: its messages die after 7 days and are deleted 30 days later (a subscription keeps at most 10,000 dead ones). But until then each of its messages keeps its body in the table, also when every other subscription handled it, and a queue that keeps messages ([Retain](#keep-messages-and-read-them-in-order)) cannot delete a message some subscription still has to handle. When you remove the code that handles a subscription, call `Unsubscribe` too. To find one nobody handles, watch `OldestWait` in [`Stats`](#stats): it grows.

## Stats

```go
// check fails when a message has waited more than 10 minutes to be taken,
// or some died: for a health check, or an alert.
func check(ctx context.Context, q *queue.Queue) error {
	stats, err := q.Stats(ctx)
	if err != nil {
		return err
	}
	for _, s := range stats {
		switch {
		case s.OldestWait > 10*time.Minute:
			return fmt.Errorf("queue: subscription %q: a message has waited %v", s.Sub, s.OldestWait)
		case s.Dead > 0:
			return fmt.Errorf("queue: subscription %q: %d dead messages", s.Sub, s.Dead)
		}
	}
	return nil
}
```

`Stats` returns these fields for each subscription (`Sub` is `""` for the default one):

| Field | What it counts |
| --- | --- |
| `Waiting` | Messages ready to be taken now, including those whose hold ended. |
| `Delayed` | Messages due later: published with `Delay` or `At`, given back with `RetryIn`, or waiting after their handler failed. |
| `Held` | Messages held for a `Consume`: those running in handlers and, with `Prefetch`, those taken ahead or waiting for their result to be written. |
| `Dead` | Dead messages, including those given up. |
| `OldestWait` | How long the message that came due first has waited to be taken. When it grows, no `Consume` handles the subscription, or it cannot keep up. |

`Stats` reads all subscriptions at one moment. It reads one index entry per message in the queue, so it takes longer with a large backlog: call it once a minute, not on each request.

Each cleanup round (below) counts these same fields. `sqlite.Stats()` returns what the last round counted without running a query, for each queue whose `*sql.DB` currently has a connection to the file. If two `*sql.DB` values open the same queue, it appears once ([stats.md](../reference/stats.md)).

`q.Stats` counts the messages in the table, those of every process. How each `Consume` of this process stands is in `Consumes` of `sqlite.Stats()`. It runs no query, and lists each `Consume` while it runs, so it answers while the database fails, also when no connection to the file can open:

| Field | What it says |
| --- | --- |
| `Path`, `Table`, `Queue`, `Sub`, `Dead` | The file, the table and the queue of the `Consume`, its subscription, and whether it hands out dead messages. |
| `Workers`, `StuckWorkers` | How many workers it has, and how many are held by a handler that ran past `MaxRun` and has not returned 30 seconds after its context was cancelled. When the two are equal, it takes no message. |
| `LastError`, `LastErrorAt`, `Errors` | The last error of the database it met, `nil` before the first, when it came, and how many statements of the database failed for it since it started, a give-back of messages taken and not run too, which `OnError` hears of as a `*queue.MessageError`. They stay once the database works again: an `Errors` that grows between two looks says the database fails now ([Errors](#errors)). |

## Keep messages, and read them in order

A queue deletes a message once every subscription has handled it. With `queue.Retain(d)` it keeps each message for at least `d` after it was committed, whatever its subscriptions did with it. Then any process can read the messages in order from a position it holds. Use this to keep something in step with the messages, such as a cache, a search index, a copy in another system, or a page that shows changes live ([Realtime updates](realtime.md)).

```go
q, err := queue.New(ctx, db, "orders", queue.Retain(24*time.Hour))
```

- The setting is in the database and holds for every process. `New` without `Retain` leaves it as it is, `Retain(0)` stops keeping messages (cleanup then deletes those kept), and when processes give different values, the last `New` sets it.
- Only messages published after `Retain` was set are kept. A queue that kept nothing before has nothing to read from before that.
- `d` counts from the commit, so a message a long transaction published is kept from when the transaction committed. Cleanup deletes it after `d`, within about two minutes past `d` while a `Consume` runs. But it keeps the newest message past `d` until a newer one is past `d` too ([What the queue keeps](#what-the-queue-keeps-and-for-how-long)).
- A message that some subscription still has to handle is never deleted, however old. Its key is free as for any message.
- It costs space: about the bytes of the messages published in `d`. Choose `d` as the longest a reader may be behind.

`q.Last` gives the position at the end of the queue now, and `q.Follow` hands the messages after a position to a function, oldest first, then waits for the next ones:

```go
// keepInStep keeps a copy of your data in step with the messages of q until
// ctx ends. load reads the data from your tables, and apply applies one
// message to the copy, by the key of its row.
func keepInStep(ctx context.Context, q *queue.Queue, load func(context.Context) error, apply func(*queue.Message)) error {
	for {
		pos, err := q.Last(ctx) // 1. the position
		if err != nil {
			return err
		}
		if err := load(ctx); err != nil { // 2. your data
			return err
		}
		err = q.Follow(ctx, pos, func(ms []*queue.Message, _ queue.Pos) error { // 3. the messages after the position
			for _, m := range ms {
				apply(m)
			}
			return nil
		})
		if !errors.Is(err, queue.ErrGap) {
			return err // ctx ended, or an error that starting again does not mend
		}
	}
}
```

Two rules make this correct:

- **Take the position first, then read your data.** A message committed between the two shows up twice, in the data you read and from `Follow`, so apply each message by the key of its row, and a second time does no harm. Read the data first and take the position after, and a message committed in between is in neither. "First" is meant for the snapshot: the read of your data must begin after `Last` returned. SQLite takes the snapshot of a read transaction at its first read, so a transaction that already read something before `Last` sees the state before it, and so does a cache filled before.
- **Make a new subscription before you read your data,** for the same reason: a subscription gets only messages published after it was made.

What else to know:

- **Every process that follows gets every message.** `Follow` takes nothing from the subscriptions, and no subscription waits for it. Where `Consume` gives each message to one process, `Follow` gives it to all of them. Messages come in the order of their IDs, which is the order of their commits. A message published with `Delay` or `At` is handed over when it is committed, not when it is due.
- **A message from this process comes at once,** and one from another process within about 0.1 seconds, as for `Consume` ([Several processes](#several-processes)).
- **`Follow` calls your function with no read open,** so a slow function does not keep the WAL from being checkpointed. It returns the error of your function as it is, and `ctx.Err()` when ctx ends. Each call gets a batch of messages and the position after the batch. Each message of `Follow` also has its own `m.Pos`, the position right after it. The messages of `Consume` have none.
- **`Follow` writes,** as `Publish` does: it runs the cleanup of the queue. So a database opened with `mode=ro` cannot be followed.
- **A position is a value you can keep.** `pos.String()` gives text and `queue.ParsePos` reads it back, so a program can keep its position in a file or a table, or give it to another process. The zero `Pos` is no position: get the first from `Last`. A position is good for the queue it was read from and no other.
- **Several queues in one stream.** `queue.Last(ctx, q1, q2)` and `queue.Follow(ctx, pos, fn, q1, q2)` merge queues of the same `Table` into one stream by ID, with one position for all.
- **The queue must keep messages.** `Last` and `Follow` fail for a queue with no `Retain`: it deletes a message as it is handled, and a reader would miss it.

**When `Follow` cannot give every message, it returns `queue.ErrGap`** (check with `errors.Is`). It does so when:

- the reader fell behind by more than the `Retain` of the queue, so the messages after its position were deleted,
- the database went back to an earlier state, as when an older copy of the file (with its `-wal`) was put back, the replica was restored to an earlier state, or a power loss under `synchronous=NORMAL` lost commits,
- `Retain(0)` was set after the position was read and `Retain(d)` again later, so the messages in between were not kept, or
- `queue.ResetPositions(ctx, db)` ran. Run it after you changed the messages in a way `Follow` cannot tell: a database mended with the `.recover` of the `sqlite3` shell, or messages imported or copied from another database. `queue.Table` names another table of queues.

The reader then starts again from `Last`, as `keepInStep` does: take the position, reload the data, follow. A reader that keeps up within the `Retain` never gets `ErrGap` for the first reason.

A restored or older file is told by the messages a position saw: if one of them is not there, or not the same, `Follow` says `ErrGap`. A commit that left no message in the queue is not told. The `Follow` of a queue of a table you watch with [`cdc.Watch`](cdc.md) also returns `queue.ErrStopped` once the table is no longer watched.

## What the queue keeps, and for how long

| What | How long it is kept |
| --- | --- |
| A handled message without a key | Deleted at once, unless the queue has `Retain`. |
| A message of a queue with `Retain(d)` | At least `d` from its commit, and until every subscription has handled it. Cleanup deletes it after that, within about two minutes past `d` while a `Consume` runs. It keeps the newest message past `d` until a newer one is past `d` too, so the last message of a queue that gets no more stays. |
| A handled message with a key | Its key (without the body) for 24 hours. The message itself goes as above. |
| A due message that no `Consume` takes | 7 days. Then it is dead, with the error `queue: due for 7 days and not taken: ...`. |
| A dead message | 30 days from when it died, capped at the newest 10,000 per subscription (past that, the oldest are deleted first). One with a key keeps its key for 24 hours more. |

A process cleans up each queue it uses at most once a minute, in its own goroutine. Each cleanup write changes at most 1,000 rows so other writes can run in between. `Consume` runs a round when it starts (unless one started in the last minute), then once each minute, and waits for its round before returning. `New`, `Publish`, `PublishTx` and `Follow` start a round once the process has used the queue for a minute and do not wait for it, so a publish-only program cleans up too. When the program closes the database, a round that `Publish` started stops, though it may still finish the statement it is running after `db.Close` returns. A failed round stops, and the next round tries again. A round that a `Consume` runs and that fails counts as a failure of the database for that `Consume` ([Errors](#errors)), until a round works.

SQLite reuses the pages of deleted rows, so the file stops growing once the queue stops growing. It does not shrink on its own.

## A job on a schedule

The queue has no schedule of its own. Use a ticker in your program, and use `Dedup` so only one message is published no matter how many processes run it:

```go
// publishEvery publishes a message to q once in each period of the clock,
// such as each hour, from every process that runs it. It looks 60 times
// a period. The body is when the period started.
func publishEvery(ctx context.Context, q *queue.Queue, name string, period time.Duration) {
	tick := time.NewTicker(period / 60)
	defer tick.Stop()
	for {
		start := time.Now().UTC().Truncate(period).Format(time.RFC3339Nano)
		err := q.Publish(ctx, []byte(start), queue.Dedup(name+" "+start))
		if err != nil && ctx.Err() == nil {
			log.Printf("%s at %s: %v", name, start, err) // the next tick tries again
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
```

Start it with `go publishEvery(ctx, q, "report", time.Hour)`. Each tick names its period, so every tick in that period across all processes produces the same key: the first `Publish` puts the message in, and the rest do nothing. A process that starts mid-period still publishes for that period unless another process already did. Because the key is kept until 24 hours after the message is handled, this works for periods up to a day. For longer periods, store when the job last ran in your own table.

## Several processes

Any number of processes on the same machine that open the database can publish to and consume from the same queue, such as a web server and a worker, or the old and new versions of a program during a deploy. No message is held by two processes at once: the processes that `Consume` one subscription share its messages, and each message goes to one of them. A process that calls `Follow` is another matter: every process that follows reads every message ([Keep messages, and read them in order](#keep-messages-and-read-them-in-order)).

A waiting `Consume` or `Follow` gets a message published by its own process at once, and one published by another process within about 0.1 seconds: while one waits, the driver looks for commits of other processes 10 times a second.

## The tables

A queue keeps its data in six tables, which `New` makes on first use. All queues in a database share them. These are the default names:

| Table | What it holds |
| --- | --- |
| `_liustack_queue` | The messages, one row each: the body once, its queue, when it was published and when it is due, its key. |
| `_liustack_queue_deliveries` | A row for each message and each subscription that has it to handle: waiting, held or dead, its takes and its error. |
| `_liustack_queue_subs` | The named subscriptions of each queue. |
| `_liustack_queue_keys` | The keys of messages no subscription has to handle any more, until 24 hours have passed. |
| `_liustack_queue_queues` | A row for each queue: its `Retain`, and how far its cleanup has gone. |
| `_liustack_queue_marks` | The notes cleanup uses to delete kept messages in the order of their commits. |

`queue.Table("jobs")` chooses other names: `jobs`, `jobs_deliveries`, `jobs_subs`, `jobs_keys`, `jobs_queues` and `jobs_marks`. A table name may contain letters, digits and underscores, and must not start with a digit. `New` fails if a table with one of these names already exists with different columns. Queue names that start with `cdc:` are kept for the [cdc](cdc.md) package, whose changes are messages in these tables.

You can read the tables if you like, but change them only through the queue: `Stats`, `Dead`, `Requeue`, `Delete`, `Unsubscribe` and `ResetPositions` do what a program needs.

Triggers on the message and delivery tables do the bookkeeping, so that every writer gets the same result, the `sqlite3` shell too: a message inserted gives each subscription its row, the last row of a message handled deletes the message (unless it is kept) and keeps its key, and a message deleted takes its rows with it. What follows from that:

- **Do not put triggers of your own on these tables.** A trigger that fails a queue statement can leave rows changed that the queue counts as unchanged, and one that waits keeps the queue waiting.
- **A trigger of your own may publish,** with a plain `INSERT INTO _liustack_queue (queue, body, published_at, run_at) VALUES (...)` (both times in milliseconds since 1970), as the triggers of [cdc](cdc.md) do. Write it with no conflict clause. A program's `INSERT OR REPLACE` or `INSERT OR IGNORE` into the table takes the place of the clause inside the triggers, and they then do not do what they should. Never write the deliveries table with `REPLACE`.
- **The triggers fire two deep** (a result deletes a row, which deletes the message, which deletes the rest). A connection with `sqlite.WithLimit(sqlite.LimitTriggerDepth, n)` needs `n` of 2 or more to use a queue: `New` refuses it otherwise. The same holds for a connection that writes a table watched by [cdc](cdc.md), whose trigger publishes and so fires one more trigger: with 1, such a write fails with a trigger nested too deep.
- **A connection with an authorizer cannot use a queue.** `New` refuses it, and `PublishTx` refuses its transactions ([Running SQL from an LLM or a user](../guides/untrusted-sql.md)).

## How fast

- **`Publish` is one write,** committed together with writes from other goroutines ([group commit](../how-it-works/group-commit.md)). More publishing goroutines mean more messages a second, and each call still returns only after its message is committed.
- **`PublishTx` is one statement inside your transaction,** committed with it.
- **A message with several subscriptions writes its body once,** and a row of about 50 bytes for each subscription, so another subscription does not copy the message again. What a message takes in the file, after 100,000 were published and checkpointed:

  | Body | 1 subscription | 2 | 4 | 8 |
  | --- | --- | --- | --- | --- |
  | 200 B | 290 B | 345 B | 451 B | 662 B |
  | 2 KB | 4.2 KB | 4.2 KB | 4.3 KB | 4.5 KB |

  A queue that kept a copy for each subscription, as this one did before v0.8.0, took 33 KB for a 2 KB message with 8 subscriptions, and wrote about twice as many bytes to the disk to publish it. With one subscription a message now takes about 28 bytes more than then (10% for a 200 B body, 1% for 2 KB), for the row of its subscription.
- **Handling a message costs about two writes:** one to take it (along with as many other messages as there are free workers), and one to write its result. While handlers run, one write every 10 seconds keeps all of a process's messages held.
- **A backlog drains at disk speed** when handlers take no time, because a worker waits for two commits between messages. [`Prefetch`](#prefetch) removes that wait, at a cost after a crash.
- **Open the database with `sqlite.Open`,** which keeps connections open. By default, `database/sql` keeps only 2 idle connections, so with more goroutines it keeps closing and reopening connections. If something else opened the `*sql.DB`, call `sqlite.OptimizePool(db)` for the same effect.
- **A queue that keeps messages (`Retain`) writes a little more for each message** and holds them in the file for as long as you set. Use it for the queues you read by position. `Follow` reads the messages with no write lock.
- **Your handler is the limit long before the queue is.** A handler that sends an email takes milliseconds. When handlers wait on the network, give `Consume` more `Workers`.

For how the queue compares with RabbitMQ, BullMQ and honker on the same machine, and how safe each is, see [queue-compared.md](../performance/queue-compared.md).

## Limits

- **One machine.** The queue is in a SQLite file. Programs on other machines cannot reach it.
- **At least once.** A message may be handled twice ([above](#what-happens-to-a-message)). At least once is about takes: a message is taken at least once, but its handler may never run. A message held by a process that dies, such as one taken ahead with `Prefetch` beside a message that crashes the process, dies after `MaxAttempts` takes even if no handler ran it. It is then dead, not lost: `Requeue` brings it back.
- **Order is close, not exact.** Messages come out oldest first. With several workers or several processes, and after a retry, two messages can be handled in either order.
- **No schedule of its own.** See [A job on a schedule](#a-job-on-a-schedule).
- **No priorities.** Use two queues, and give the urgent one more `Workers`.
- **A body is at most 1 MiB, and a queue has at most 64 subscriptions.** The body is stored once, and each subscription adds a small row for each message.
- **Reading by position needs `Retain`, and a position can break.** A reader that falls behind by more than `Retain`, or meets a database that went back to an earlier state, gets `queue.ErrGap` and starts again. A restore of an older file is told only by the messages a position saw: a commit that left no message in the queue and was lost with it is not told.
- **Not on a read-only database.** `Follow` runs the cleanup, which writes, so a database opened with `mode=ro` cannot be followed.
- **Holds follow the machine's clock.** If the clock jumps ahead, a hold can end early and its message can be handled twice. If it jumps back, messages come later.
- **A handler that ignores its context** keeps its worker and its goroutine until it returns. `OnError` and `StuckWorkers` tell you of it, and while every worker is held that way, `Consume` takes nothing.
