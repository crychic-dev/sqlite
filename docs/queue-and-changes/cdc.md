---
summary: 'How to have each committed change of a table handed to your code with the cdc package: what Watch gives, what a change holds, what it guarantees, the options, subscriptions and Follow, several processes, Unwatch and List, dead changes, when changes may be lost, what to watch out for, and what it costs'
description: 'Get each committed change of a table handed to your code, whichever process wrote it, and know what is guaranteed about loss, repeats and order.'
audience: app
order: 2
read_when:
  - Keeping a search index, a cache or another service in step with a table
  - Running code after each insert, update or delete of a table, whoever wrote it
  - Asked whether a change can be lost, or come twice, or out of order
  - A migration rebuilt or renamed a watched table, or OnError got ErrChangesLost
  - Giving every process of a program every change of a table (Follow)
  - Changing cdc/ or internal/queuecdc
---

# SQLite change data capture (CDC) in Go

Package `cdc` (change data capture) hands each committed change of a table to your program: each row inserted, updated or deleted, by any writer. Use it to keep a search index, a cache or another service in step with the table, without finding and changing every place that writes it, and without losing a write when the process dies.

To push changes to browsers, keep an index or a cache in step, or send mail when a status changes, see [Show changes live](realtime.md).

A change is written by a trigger, in the same statement as the row. So it is there exactly when the write is: a commit means the change is there, and a write that does not commit leaves none. The changes wait in the database until your handler has run on them, also while no process runs one.

`cdc.Watch` gives you the queue of the table. The changes are its messages, and you read them with what [the queue package](queue.md) has: a subscription with `Consume` for work that must be done once for each change, and `Follow` for every process to get every change.

## Use

```go
q, err := cdc.Watch(ctx, db, "orders")
if err != nil {
	return err
}
sub, err := q.Subscribe(ctx, "index")
if err != nil {
	return err
}

// For the life of the program, in a goroutine of its own:
err = sub.Consume(ctx, func(ctx context.Context, m *queue.Message) error {
	c, err := cdc.Decode(m)
	if errors.Is(err, cdc.ErrChangesLost) {
		return rebuild(ctx) // changes may be missing: build the index again from the table
	}
	if err != nil {
		return err
	}
	return reindex(ctx, c) // nil: handled. An error or a panic: again later
}, queue.OnError(func(err error) { slog.Error("watch orders", "err", err) }))
```

`db` is a database opened with `sqlite.Open("app.db")`, and `"orders"` is a table of it. The packages are `github.com/liustack/sqlite/cdc` and `github.com/liustack/sqlite/queue`.

`Watch` puts triggers on the table and returns once they are in place: every write that commits after it has a change. From then on the table is watched until `Unwatch`, also across restarts. Call it each time the program starts, in every process.

**The queue has no default subscription.** A change goes to the subscriptions the queue has when it is written, and to no one while it has none. Each service that wants the changes makes its own with `q.Subscribe`, and `sub.Consume` hands them to its handler, up to 10 at once, until ctx ends. It returns as `Consume` of a queue does ([Run Consume with the program](queue.md#run-consume-with-the-program)), and also when the table is no longer watched ([Unwatch and List](#unwatch-and-list)). A subscription gets the changes written after it was made, so make it before you read the table to fill an index, as [the queue page](queue.md#keep-messages-and-read-them-in-order) explains. `q.Consume` on the queue itself fails, as it has no default subscription.

## What a change holds

`cdc.Decode(m)` reads a message of the queue into a change:

```go
type Change struct {
	Op  cdc.Op          // cdc.Insert, Update or Delete
	New json.RawMessage // the row after an INSERT or UPDATE, nil for a DELETE
	Old json.RawMessage // the row before an UPDATE or DELETE, nil for an INSERT
}
```

The rest is in the message: `m.ID` is the same each time this change comes, `m.PublishedAt` is when the row was written (to the millisecond), `m.Attempt` is 1 the first time, and `m.Error` is the error of the attempt before.

`New` and `Old` are JSON objects with the columns of the primary key, `{"id":42}`, and the columns you add with `Columns`. Most handlers read the row again by its key, so that they act on the row as it is now.

Values are as SQLite has them, but for two that JSON cannot hold: a BLOB is `{"$blob":"<hex>"}`, and an infinite REAL is `{"$real":"inf"}` or `{"$real":"-inf"}`. `cdc.Values(c.New)` decodes a row into a `map[string]any` with `int64`, `float64`, `string`, `[]byte` and `nil`. To decode into a struct, use `cdc.Blob` and `cdc.Real` for such columns:

```go
var row struct {
	ID    int64
	Photo cdc.Blob // a []byte field would want base64
	Score cdc.Real // a float64 field would refuse {"$real":"inf"}
}
err := json.Unmarshal(c.New, &row)
```

## What it guarantees

- **A committed write has its change, and a write that did not commit has none.** The trigger writes the change in the statement that writes the row, so SQLite commits and rolls back both together: a transaction rolled back, a statement that failed, `ROLLBACK TO`, a crash and a power loss all leave neither. A statement that fails under `OR FAIL`, or by `RAISE(FAIL)`, keeps the rows it wrote before the failing one, as SQLite does, and those keep their changes.
- **Unless a trigger of yours stops the triggers of the package.** SQLite runs the AFTER triggers of a row one at a time, the newest first, and `RAISE(IGNORE)` in one stops the triggers after it for that row: the row is written and has no change. `RAISE(FAIL)` does the same to the row it fails on, which the statement keeps. Do not use `RAISE(IGNORE)` or `RAISE(FAIL)` in an AFTER trigger of a watched table: use `RAISE(ABORT)` or `RAISE(ROLLBACK)`, which undo the row, or do the check in a BEFORE trigger, which runs before the row is written.
- **Any writer counts:** this process, another process of the driver, and other programs such as the `sqlite3` shell.
- **At least once.** A change may come twice, as when the process dies after the handler did its work. Use (`m.Sub`, `m.ID`) to do the work once.
- **No order** for a subscription. With several workers, several processes and retries, two changes can come in either order, also two changes of one row. Read the row by its key, or compare `m.PublishedAt`. `Follow` reads in the order of the commits.
- **Nothing is dropped while it waits for a subscription.** A change waits however long no `Consume` runs. Only a dead change goes, 30 days after it died ([Dead changes](#dead-changes)), and a change with no subscription at all goes 10 minutes after its commit.
- **A change is a hint, the table is the truth.** Build what you show or copy from the table, and use changes to know when to read it again and which row. A copy kept only from changes drifts in the end ([Keep the page, the cache and the index consistent with the table](realtime.md#keep-the-page-the-cache-and-the-index-consistent-with-the-table)).

## Options of Watch

```go
q, err := cdc.Watch(ctx, db, "orders",
	cdc.On(cdc.Insert, cdc.Update), // these writes only, all three if not given
	cdc.UpdateOf("status"),         // an UPDATE only when it sets status
	cdc.When("NEW.total > 0"),      // only when this SQL holds
	cdc.Columns("status", "total"), // carried besides the primary key
)
```

- **`When`** is the `WHEN` of a trigger: it may name `NEW` (in an INSERT or UPDATE) and `OLD` (in an UPDATE or DELETE). With `NEW` in it, leave DELETE out with `On`. It may add nothing of your program: no function, collation or module of virtual tables given to the driver (`sqlite.WithFunction`, `WithAggregate`, `WithWindow`, `WithCollation`, `WithModule`). Another program that writes the table, such as the `sqlite3` shell, has none of them, and its writes would fail. What the table uses already, in a generated column, a CHECK, an index or a trigger of yours, is fine: such a program needs it anyway. `Watch` fails on an error in it, and changes nothing. `Watch` tells what the `When` adds by the names of the functions, so it misses two cases: a function of your program that a trigger of yours on the table already calls, even one that only some writes run, such as a trigger of `UPDATE OF` another column, and a function of your program that has the name of one of SQLite's own, which other programs run as SQLite's. Keep the `When` to SQLite's own functions.
- **`Watch` with the options the table has writes nothing.** With other options it changes the triggers in one transaction, and the last `Watch` wins. Give every process the same options, from the same code.
- **It takes no queue option.** The queue is set by the package: it keeps each change for 10 minutes after its commit for `Follow`, and has no default subscription. A program does not publish to it: `Publish` fails.
- **The table** must be a table of the main database with a declared primary key. A rowid is no key: `VACUUM` may change it, and a change would name another row. Views, virtual tables and temporary tables are refused. SQLite lets a primary key column hold NULL, unless it is an `INTEGER PRIMARY KEY` or the table is `WITHOUT ROWID`: two rows can then have the same key, such as `(NULL, 'b')` twice, and a change does not name one row. Declare such columns `NOT NULL`.

## Several processes, and every process getting every change

Any number of processes on the machine can `Consume` one subscription, such as two copies of a server during a deploy. Each change goes to one of them at a time. A subscription is a job: if two programs each need the change for their own work, each makes a subscription of its own.

A process that needs every change itself, such as one that clears its own cache or pushes to its own browsers, does not share. It uses `Follow` on the queue, which gives every process every change in the order of the commits:

```go
// invalidate calls drop for each change of the watched table, in every
// process that runs it, and clear when changes may have been lost.
func invalidate(ctx context.Context, q *queue.Queue, drop func(*cdc.Change), clear func()) error {
	pos, err := q.Last(ctx)
	if err != nil {
		return err
	}
	return q.Follow(ctx, pos, func(ms []*queue.Message, _ queue.Pos) error {
		for _, m := range ms {
			c, err := cdc.Decode(m)
			if errors.Is(err, cdc.ErrChangesLost) {
				clear()
				continue
			}
			if err != nil {
				return err
			}
			drop(c)
		}
		return nil
	})
}
```

`Follow` returns `queue.ErrGap` when it was too far behind or the database went back to an earlier state: take a new position and fill again from the table, as [the queue page](queue.md#keep-messages-and-read-them-in-order) shows. The queue keeps each change for 10 minutes, so a reader that is down for longer than that gets `ErrGap`. A change from this process reaches `Follow` and `Consume` at once, and one from another process within about 0.1 seconds.

## Unwatch and List

```go
err := cdc.Unwatch(ctx, db, "orders")
```

`Unwatch` stops watching the table for every process and every service. It drops the triggers in one transaction, so that a write that commits after it has no change, and marks the table as stopping. Then it deletes the changes not handled yet, the dead ones too, and in one last transaction the record of the table and **every subscription of the queue, those of other services too.** A program that only wants to stop handling the changes calls `sub.Unsubscribe` instead, and leaves the table watched.

After `Unwatch`, the `Consume`, `Follow`, `Last` and `Subscribe` of the queue return `queue.ErrStopped`, also when the table is watched again since: that is another queue, and a position read before is of the old one. A `Consume` or `Follow` that runs notices within a minute. If `Unwatch` stops part way, as when ctx ends or the process dies, the table stays stopping: `List` shows it, and `Unwatch` again, or `Watch` of the table, deletes the rest. A table that is not watched is left alone.

A watched table keeps its changes until they are handled. If you remove the code that watches a table and forget `Unwatch`, they pile up for each subscription. `cdc.List(ctx, db)` lists every watched table, and `q.Stats(ctx)` of its queue says how many changes wait for each subscription:

| Field of `cdc.Watched` | What it is |
| --- | --- |
| `Table` | The table, as the schema has it. |
| `Since` | When it was first watched, since its last `Unwatch`. |
| `Stopping` | `Unwatch` dropped the triggers and has not deleted all the changes yet. `Unwatch` again, or `Watch`, ends it. |

## Dead changes

A change whose handler failed `MaxAttempts` times, or returned `queue.NoRetry`, is dead for its subscription. It no longer comes to the handler, and stays for 30 days. List, requeue and delete them on the subscription, as for any queue ([Dead messages](queue.md#dead-messages)):

```go
dead, err := sub.Dead(ctx, 100)                 // the first 100, by ID
n, err := sub.Requeue(ctx, []int64{dead[0].ID}) // once the handler is fixed
n, err = sub.Delete(ctx, []int64{dead[1].ID})   // not wanted: deletes the change, not the row
```

Unlike a queue, the queue of a table never makes a change dead because no `Consume` took it, and keeps every dead change until it expires. A dead change that expires is deleted, and a running `Consume` of its subscription tells its `OnError`, with an error that is `cdc.ErrChangesLost`. This is told at least once: if the process dies before `OnError` returned, another `Consume` of the subscription tells it again.

## When changes may be lost

Two things make the package lose changes. Then build what you keep in step again from the table.

- **The triggers were gone.** A migration that SQLite's `ALTER TABLE` cannot do makes a new table, copies the rows, drops the old one and renames the new one. Dropping the table drops its triggers, so writes after that have no change. The record of the table says it is watched, so the next `Consume` or `Follow` check (as it starts and each minute), or `Watch` as the program starts again, makes the triggers again, and writes a message before the new changes that says changes may be lost. Each subscription gets that message once, in the place of the changes, and `Follow` reads it there. `cdc.Decode` returns an error that is `cdc.ErrChangesLost` for it, as the first example does. A migration in several transactions can leave a time with no table at all: a check then does not end `Consume` or `Follow`. `Consume` tells `OnError` that the table is not there, and both make the triggers again once it is. A message that nobody follows or subscribes to is deleted with the other changes after 10 minutes.
- **SQLite changed the triggers.** `ALTER TABLE ... RENAME COLUMN` of a column the triggers read changes them to read it under its new name, while the change still names it as before, and a `When` reads it too. With a column of the old name added, the changes carry the other column, and the `When` skips writes. The next check, or `Watch`, makes the triggers again with the same message before the new changes.
- **Dead changes expired**, 30 days after they died. `OnError` of the `Consume` of that subscription gets `cdc.ErrChangesLost` ([Dead changes](#dead-changes)).

A table renamed with `ALTER TABLE ... RENAME TO` takes its triggers with it, which go on writing its changes to the queue of the old name until the package finds them: `Watch` of any table, and the check of any `Consume` or `Follow`, drops them. From then on, while no table has the old name, the `Consume` and `Follow` of the old name return an error that says the table may have been renamed, and so does `Watch` of it, until `Unwatch` of the old name removes what is left of it. Watch the table with `Watch` under its new name. A table made again under the old name before that, as some migrations do, is watched again, with the message that says changes may be lost.

## What to watch out for

- **`REPLACE` gives an Insert.** `REPLACE` and `INSERT OR REPLACE` that hit a row, by the primary key or any unique constraint or unique index, delete it and insert a new one, but SQLite fires no DELETE trigger for that delete, unless the connection that writes has `PRAGMA recursive_triggers` on: then a Delete of the row deleted comes before the Insert. So there is one Insert, with no Update, and no Delete for the row deleted unless that pragma is on. Handle an Insert as "the row is now this". With `On(cdc.Update)` or `UpdateOf` you get nothing from such writes: use `INSERT ... ON CONFLICT DO UPDATE`, which gives an Update.
- **`New` is the row right after the statement wrote it,** which a later statement of the transaction, or a trigger of yours, may change. A trigger that sets `updated_at` after each UPDATE makes a second change, and the first has the old `updated_at`. Read the row by its key, and leave such columns out with `UpdateOf`.
- **A handler that writes the table makes changes of its own.** Leave them out with `UpdateOf` or `When`, or the handler runs on its own writes.
- **A write of many rows gives as many changes.** An `UPDATE` of a million rows writes a million changes in its transaction. Narrow them with `UpdateOf` and `When`.
- **Triggers fire two levels deep.** The trigger of the table publishes a message, and a trigger of the queue gives it to the subscriptions. A connection set with `sqlite.WithLimit(sqlite.LimitTriggerDepth, 1)` that writes a watched table fails with a trigger nested too deep. Give such a connection 2 or more.
- **A connection with an authorizer needs to allow what the triggers do** when it writes a watched table: see [Running SQL from an LLM or a user](../guides/untrusted-sql.md#writes-that-fire-the-triggers-of-the-queue-and-cdc).
- **Integers past 2^53** decoded into a `float64`, or an `any`, lose digits. Decode into an `int64`, or with `cdc.Values`, or with `json.Decoder.UseNumber`.
- **A TEXT that is not valid UTF-8** comes with U+FFFD in place of the bad bytes, as Go's JSON decodes it.
- **A BLOB is twice as long in hex.** With `sqlite.WithLimit` on `LENGTH`, a large BLOB can make the change, and so the write, too long.
- **Other programs that write the table need SQLite 3.38 or later,** for `json_object`. Older ones fail their writes to it. **A REAL keeps every digit in a change only when the writer has SQLite 3.54.0 or later.** From 3.38 to 3.53, `json_object` writes a REAL with 15 significant digits, so the change of a write from such a program, the `sqlite3` shell of macOS among them, may hold a REAL a little other than the one in the row. Read the row by its key when the exact value matters.
- **Replacing the whole database,** as a restore of the replica or the backup API does, gives no changes for the rows it brings.
- **With replication,** call `Watch` after `replica.Start`, which needs the database untouched before it.
- **`Follow` needs a writable database.** It runs cleanup and checks the triggers, which write: a database opened with `mode=ro` cannot be followed.

## The tables

The changes are messages of a queue named `cdc:<table in lower case>` in the queue's table `_liustack_queue` ([The tables](queue.md#the-tables)). `queue.New` refuses names that start with `cdc:`. The record of each watched table is a row of `_liustack_cdc`. The triggers are named `_liustack_cdc_<table in hex>_ins`, `_upd` and `_del`. Read them if you like, but change them only through the package. A migration that saves the triggers of the table and makes them again must leave these out: `Watch`, or the next check, makes them again and writes the message that says changes may be lost, where triggers made again by hand would hide that writes in between have no change.

## What it costs

Each change is one more message written in the transaction of the write, with one small row for each subscription: a statement that writes many rows of a watched table writes as many messages again. The database holds each change, about the size of the columns it carries, until every subscription has handled it, and for at least 10 minutes. The body is stored once however many subscriptions there are.

Writes to a watched table are merged by [group commit](../how-it-works/group-commit.md) as other writes are.

Measured with `BenchmarkWrite` and `BenchmarkDelivery` in `cdc/`, on a Google Cloud VM with 4 AMD EPYC 7B13 cores, where a disk sync takes 0.45 ms. The database had `synchronous=FULL`, the table had five columns, the queue had one subscription, and each call inserted one row. Each number is the middle of 3 runs of 3 seconds ([raw output](../../bench/published/cdc/linux-amd64.txt)).

| Rows written a second | No `Watch` | `Watch`, nothing consumes | `Watch`, one `Consume` running |
| --- | ---: | ---: | ---: |
| 1 goroutine | 1,650 | 1,694 | 828 |
| 64 goroutines | 48,154 | 27,031 | 24,551 |

- **One goroutine pays nothing for the change itself.** It is written in the same commit as the row, so a watched table with nobody consuming writes as fast as an unwatched one.
- **A `Consume` that keeps up halves that.** When writes come one at a time, each row also costs the consumer one more commit to take the change and record the result.
- **With 64 goroutines, a watched table takes about 44% fewer rows a second.** The rows are still committed together, about 30 to a commit as without `Watch`, but each row now writes its change too. A running `Consume` takes about 9% more off.
- **A `Follow` in the same process gets a change 0.09 ms after the insert returns,** the middle of more than 4,000 inserts made one at a time, and 99 of 100 within 0.14 ms. Counted from the start of the insert, which includes the disk sync of its commit, it is 0.67 ms and 1.6 ms.
