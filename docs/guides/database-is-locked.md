---
summary: 'Why SQLite answers database is locked, what the driver does about it, how to write your transactions so that they do not get it, when it can still come and what to do then'
description: 'Stop database is locked errors: write transactions that do not hit SQLITE_BUSY, and know what to do when the error still comes.'
audience: app
order: 1
read_when:
  - Seeing database is locked or SQLITE_BUSY
  - Deciding whether to change how transactions start (_txlock)
  - Writing a transaction that reads and then writes
  - Asked whether SQLite can take many writers at once
---

# SQLite database is locked in Go: why it happens and how to stop it

With this driver, your Go program's writers wait their turn instead of failing with `database is locked`. The driver sets this up automatically: it opens the database in WAL mode, and transactions take the write lock at `BEGIN`. Your part is to start transactions that only read as read-only and keep write transactions short. This page explains why, and what is left.

## Why SQLite says it

SQLite lets one connection write to a database at a time. If a connection tries to write while another is writing, it gets `SQLITE_BUSY`, which reads `database is locked`. With `busy_timeout` set, it sleeps and retries instead, up to that limit. With other drivers, every connection in your program races for the lock this way. Under load, one that keeps losing waits the whole timeout and fails, while the others wait a few milliseconds.

There is a second case where no timeout helps. In WAL mode, a transaction reads from a snapshot of the database. If it has read, then wants to write, and another connection has committed since it read, its snapshot is old. SQLite refuses the write at once (`SQLITE_BUSY_SNAPSHOT`) because a write from old data could undo that commit. Waiting longer does not change that.

## What the driver does

Inside one process, writers queue in Go in the order they arrive. As soon as a writer finishes, the next one gets the write lock. A write waits for the writes ahead of it, up to `busy_timeout` (5 s by default), not longer because it was unlucky. When writes outside a transaction arrive at the same time, the driver commits them together ([group commit](../how-it-works/group-commit.md)), so the queue moves faster than one commit per write. A `_pragma` in the DSN that writes the file (`user_version`, `application_id`) runs as a connection opens, and waits in the same queue.

Another process is not in that queue. Between processes, there is only SQLite's lock, which does not tell anyone when it is released. SQLite's own busy handler sleeps 1, 2, 5 and up to 100 ms between tries. Next to a process that writes all the time, the handler mostly wakes while that process holds the lock again. So when another process holds the lock, the next writer in this process retries every millisecond and gets in at the other process's next pause. It still fails once its `busy_timeout` has passed on the clock. A connection opened on another database that only attaches this file is not in the queue either, and waits as SQLite does.

## What your code does

Open the database:

```go
db, err := sqlite.Open("app.db")
```

The driver puts the file in WAL mode and starts transactions with `BEGIN IMMEDIATE`. This also happens with `sql.Open("sqlite", "app.db")`. If the database name includes `_pragma=journal_mode(delete)` or `_txlock=deferred`, the driver uses that setting instead.

**A write on its own** (`db.Exec` of an `INSERT`, `UPDATE` or `DELETE`) needs nothing more.

**A transaction that reads and then writes** waits its turn for the write lock at `BEGIN`, so nothing can commit between its read and its write, and it never fails halfway:

```go
func buy(ctx context.Context, db *sql.DB, item, qty int) error {
	tx, err := db.BeginTx(ctx, nil) // waits here for the write lock
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var stock int
	if err := tx.QueryRowContext(ctx, `SELECT stock FROM items WHERE id = ?`, item).Scan(&stock); err != nil {
		return err
	}
	if stock < qty {
		return errSoldOut
	}
	if _, err := tx.ExecContext(ctx, `UPDATE items SET stock = stock - ? WHERE id = ?`, qty, item); err != nil {
		return err
	}
	return tx.Commit()
}
```

With `_txlock=deferred` (how SQLite starts a transaction on its own), this transaction starts as a reader. Its `UPDATE` fails at once if another connection holds the write lock or has committed since the `SELECT`. When 64 goroutines call it at once, most calls fail on every driver (see [benchmarks.md](../performance/benchmarks.md#many-writers-at-once)). That is why the driver does not start transactions that way. A transaction whose first statement writes is safe either way because it takes the lock before reading anything.

**A transaction that only reads** says so:

```go
tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
```

It takes no write lock and waits for no writer. A plain `db.Begin()` takes the write lock at `BEGIN`, even if it only reads. Until it ends, every writer waits for it, and so does every other transaction started the same way. Those reads run one after another. If one runs longer than `busy_timeout`, such as a report or an export, the writers waiting for it fail with `database is locked`.

**Keep write transactions short.** A transaction holds the write lock from `BEGIN` to `COMMIT`, and every other writer waits for it. Call other services and do slow work before `BEGIN` or after `COMMIT`. A write that returns rows (`INSERT ... RETURNING`) holds the lock the same way, from the call until you read all the rows or close them. Read them at once and close them. A long schema change or backfill is such a transaction too. [migrations.md](migrations.md) explains which ones are and how to run them.

**Give the wait a deadline when you need one.** Waiting for the write lock stops when the call's context is done, returning the context's error. The same applies when waiting for a lock that another process holds.

## When it can still come

With the above, `database is locked` (`sqlite.BUSY`) means one of these:

- **Writes came faster than the disk can commit them**, for longer than `busy_timeout`. That is real overload. Answer the request with an error saying to try again later, or let fewer writes in. A longer `busy_timeout` (`_pragma=busy_timeout(10000)`) only waits longer for the same disk. Still, `busy_timeout` must be far longer than several checkpoints because a slow disk also stretches lock waits. A write waits for the running checkpoint, for the writes ahead of it, and for the checkpoints those writes trigger. Each checkpoint syncs the database file. One slow commit is enough: on a busy shared disk one sync can take seconds, and a write that waits behind a commit whose sync takes as long as `busy_timeout` fails, even with only one other writer. Divide `WAL.CheckpointTime` by `WAL.Checkpoints` from `sqlite.Stats()` to see how long one takes ([wal-growth.md](wal-growth.md#how-to-keep-it-small)).
- **Another process writes the same file**, such as a cron job, a migration or the `sqlite3` shell. The driver is meant for one process per database file, and its writer queue lives inside that process. When both processes use this driver on a WAL database, each retries every millisecond. A short transaction in either process gets the lock within a fraction of a second while the other writes at full speed, where it could otherwise wait seconds or its whole `busy_timeout`. On a disk that syncs slowly, a write from either process can still wait for a checkpoint or two because a checkpoint syncs the database file. On some Windows machines, one takes close to a second. Divide `WAL.CheckpointTime` by `WAL.Checkpoints` from `sqlite.Stats()` to see how long one takes. The driver is not meant for two processes that both write without a pause for long. The WAL may then never start over and keep growing ([wal-growth.md](wal-growth.md#when-it-still-grows)), and the waits grow with it. A long transaction is another matter. While a migration holds the write lock, such as one that builds an index or updates a large table in one transaction, every write from your server waits for it. Once a write waits past its `busy_timeout`, it fails with `database is locked`. Split a migration into short transactions of a few thousand rows each, or run it while your server is not writing. A process using another driver, the `sqlite3` shell or another tool sleeps between tries as SQLite does. While this process writes at full speed, that other process may wait its whole `busy_timeout`, with no promise about `database is locked`. SQLite's locks still keep the data safe. Give that process a `busy_timeout` too (`.timeout 5000` in the shell). Without one, the shell fails with `database is locked` at once whenever the server holds the lock. On one machine, a shell write beside a server writing 10,000 rows a second failed about one time in three without `.timeout`. With `.timeout 5000`, it never failed in 700 tries, from light load up to the server writing as fast as it could, and waited at most 2.4 seconds. Keep its transactions short.
- **The database was opened with `_txlock=deferred`, and a transaction read before it wrote.** Retry the whole transaction from `BEGIN`, not just the statement that failed. Better yet, leave `_txlock=deferred` out.
- **A transaction not marked read-only runs longer than `busy_timeout`**, such as a report or an export started with a plain `db.Begin()`. It holds the write lock the whole time. Start it with `sql.TxOptions{ReadOnly: true}`.
- **A goroutine with an open transaction writes with `db` instead of `tx`.** That write runs on another connection and waits for the lock its own transaction holds. Run every statement on `tx` until the transaction ends.
- **A connection has another database attached** (`ATTACH`). Unless marked read-only, its transactions take the write lock of every attached file when they begin, so writers to those files wait for it too.
- **`busy_timeout` is 0.** A write then fails at once whenever another holds the lock.

Check for it:

```go
var e *sqlite.Error
if errors.As(err, &e) && e.Code() == sqlite.BUSY {
	// overload, or another process
}
```

## Without WAL

With `_pragma=journal_mode(delete)`, SQLite's own rollback journal mode, a writer cannot commit while another connection reads, and a reader cannot read while a writer commits. Inside one process, the driver wakes a reader when a writer finishes and wakes the writer when the last reader finishes. Each waits for the other's work, not for a sleep to end. If writers still get in first each time, which can happen when every core is busy, a read that has waited half of `busy_timeout` goes before the next writer. A read can still get `database is locked` if a write transaction or another process holds the file longer than `busy_timeout`. WAL mode lets reads continue while one connection writes. The driver sets it unless the database name says otherwise. The journal mode stays in the database file.

## How much it changes

[benchmarks.md](../performance/benchmarks.md#many-writers-at-once) has 64 and 256 goroutines write at once for 30 s on each driver, and shows the slowest write and how many got `database is locked` on linux and on Windows.
