---
summary: 'What sqlite.Stats tells about the databases of a running program, what each number counts, how to read them, and what they leave out'
description: 'Put the numbers of the driver on a status page or into metrics, and know what each number of sqlite.Stats counts, how to read it and what it leaves out.'
audience: app
order: 1
read_when:
  - Putting the numbers of the driver on a status page, or into metrics
  - Asked what a number of sqlite.Stats counts, or why it went back to zero
  - Asked whether sqlite.Stats costs anything, or can wait for a write
  - Watching whether a Consume of package queue can reach its database, or has workers stuck
  - Changing what the driver counts (stats.go, and the counters in writer.go, conn.go and stmt.go)
---

# Monitor SQLite in a Go program

`sqlite.Stats()` shows how the databases in your process are doing: how often they commit, how long writes wait for each other, which errors came back, how big the WAL is, how much memory SQLite holds, how far behind each queue is, whether a `Consume` can reach its database, and how far replication got. It is made for a status page:

```go
http.HandleFunc("GET /debug/sqlite", func(w http.ResponseWriter, r *http.Request) {
	json.NewEncoder(w).Encode(sqlite.Stats())
})
```

It takes no argument and covers the whole process. It runs no SQL and never waits for a write: the driver counts as it runs, and `Stats` reads the counts. Calling it as often as you like slows no read or write.

## What is in it

The fields keep their Go names in JSON. A duration is a `time.Duration` (nanoseconds in JSON), and its name ends in `Time`. On Windows, the clock used for these durations moves in system timer steps of up to 15.6 ms. A single commit, wait, or checkpoint can be off by up to one step (a short one often counts 0). Only the sum over many of them is close. A size ends in `Bytes`. A counter counts from the start of the process and only grows. A gauge, marked below, shows the current value.

`Memory` reports SQLite's memory once for the whole process:

| Field | What it is |
| --- | --- |
| `InUseBytes` | Memory SQLite's heap holds now: cached pages, statements, and the rest. Freed blocks still count while the heap keeps them for reuse. A gauge. |
| `HighWaterBytes` | The most it held since the process started. |

`Files` has one entry for each database file the driver has open now, sorted by `Path`. Each has:

| Field | What it counts |
| --- | --- |
| `Writes.Commits` | Transactions that changed rows and committed: each batch of group commit, and each write or transaction that ran on its own. A transaction that only changed the schema does not count. Row changes come from SQLite's `total_changes()` for the connection. That count does not tell which database the rows were in or whether `ROLLBACK TO` undid them. So a transaction counts even if it wrote only temporary tables or `ROLLBACK TO` undid all its row changes. |
| `Writes.Merged` | Writes that ran without error in the group commit batches that `Commits` counts. |
| `Writes.CommitTime` | Time spent on those commits: the `COMMIT` of a batch or transaction, and the whole time of a write that ran alone (its commit is part of it). |
| `Writes.LockWaits` | Times a write, transaction, or the replicator found the file's write lock held and waited. |
| `Writes.LockWaitTime` | How long they waited: until they got the lock, a batch took their write, or they gave up. |
| `Writes.Busy` | Calls that returned `database is locked` (`SQLITE_BUSY`). They are in `Errors.Other` too. |
| `WAL.Checkpoints` | Checkpoints the driver ran, including failed ones: one every `wal_autocheckpoint` pages, one more when another process wrote in the meantime and the WAL did not start over, and those that start the WAL over past `_wal_limit`. |
| `WAL.CheckpointTime` | Time those checkpoints took. Writers to the file wait while they run. |
| `WAL.SizeBytes` | WAL size as the last write left it, or 0 once the driver starts it over. A gauge. |
| `Errors.Full`, `IO`, `Corrupt`, `Constraint` | Errors calls returned, by code: a full disk, a file read or write failure, a damaged file, or a failed constraint. |
| `Errors.Other`, `OtherCodes` | Every other error, and how many of each code, by its name in `codes.go`: `{"BUSY": 2, "ERROR": 5}`. |
| `Statements.Hits`, `Misses` | `Query` and `Exec` calls that reused a statement kept by their connection, and calls that prepared it ([query-cache.md](../how-it-works/query-cache.md)). |
| `Queues` | Queues from package `queue` that this process opened on the file through a `*sql.DB` with a connection to it now, by table and then name. If two `*sql.DB`s opened the same queue, it appears once with the later count. |
| `Replica` | Replication state of the file, matching `replica.Status`: `Phase` (`"replicating"`, `"following"` while another process of the machine uploads, `"stopped"` once another machine took the replica over, and so on), `Replicator`, the pid of the process that uploads (0 for none), `LatestTXID` and `LatestTime`, the newest state in the replica and when it was staged, `LagTime`, how long the oldest commit not in the replica yet has waited (a gauge, 0 when none), `PendingBytes`, staged and not uploaded (a gauge), `Error`, what keeps the replica behind (`""` when nothing does), `Restores` and `FullCopies` with `LastRestore` and `LastFullCopy` (counters since `replica.Start`), `Replica`, `Epoch`, `Lineage` and `HeadVersion`, the replica, the epoch this process writes it in, the ID of the staging folder of this machine and the version of the head confirmed last (zero in a process that follows), and `Fork`, where the history of this machine leaves the replica once another machine took it over (`""` before). In a process that follows, the numbers are the uploading process's, read from the state file beside the database. `null` when this process did not call `replica.Start` for the file. |

`Errors` counts only SQLite errors. It does not count errors from an ended context or from the driver itself, such as a transaction that already ended or an argument it cannot bind.

A queue's numbers come from its last cleanup round, which runs at most once a minute ([queue.md](../queue-and-changes/queue.md#stats)). `AsOf` shows when those numbers were counted, and stays the zero time until a round has run. A process that only publishes counts for the first time when it publishes a minute or more after opening the queue, so not at all if it stops before then. `Subs` holds what `q.Stats` returns for each subscription. For current numbers, call `q.Stats(ctx)`.

`Consumes` has one entry for each `Consume` of package `queue` running in this process, in the order they started. It does not depend on `Files`: a `Consume` is listed while it runs, also while its database fails and no connection to the file can open, as on a full disk. Each has:

| Field | What it says |
| --- | --- |
| `Path`, `Table`, `Queue` | The file of the queue, the table of its messages, and its name. |
| `Sub`, `Dead` | The subscription the `Consume` handles, `""` for the default one, and whether it hands out dead messages. |
| `Workers`, `StuckWorkers` | How many workers it has, and how many are held by a handler that ran past `MaxRun` and has not returned 30 seconds after its context was cancelled. A gauge. |
| `LastError`, `LastErrorAt`, `Errors` | The last error of the database it met, when it came, and how many statements of the database failed for it since it started, a give-back of messages taken and not run included. `LastError` is `null` before the first error, its text in JSON, and stays once the database works again. `Consume` tries again by itself after each ([queue.md](../queue-and-changes/queue.md#errors)). |

## Reading it

- A rate is the difference of a counter between two reports, divided by the time between them.
- `Stats` reads each field on its own, so the fields in one report are not from one instant. A commit that ends while `Stats` runs may appear in `Commits` and not yet in `Merged`.
- `CommitTime / Commits` is about what a commit costs. When it grows, the disk got slower.
- `LockWaitTime / LockWaits` is how long a write waits for others. When `Busy` is not 0, calls got `database is locked`: a lock stayed held past `busy_timeout`, or SQLite gave up at once, such as when `busy_timeout` is 0. See [database-is-locked.md](../guides/database-is-locked.md).
- Comparing `Merged` to `Commits` shows how much group commit merges: with one writer at a time, `Merged` stays at 0.
- `Misses` that grow as fast as `Hits` come from queries whose SQL differs each time, such as `IN` lists of different lengths.
- A `WAL.SizeBytes` that keeps growing means reads hold the WAL: see [wal-growth.md](../guides/wal-growth.md).
- A growing `OldestWaitTime` on a queue means no `Consume` is keeping up with the subscription.
- A `Consume` whose `Errors` grows between two reports cannot reach its database, or cannot run some of its statements: it tries again by itself, and `LastError` says why. One whose `StuckWorkers` equals its `Workers` takes no message until a handler returns ([queue.md](../queue-and-changes/queue.md#errors)).
- A replica whose `LagTime` and `PendingBytes` keep growing cannot reach its store, or uploads slower than the database is written: `Error` says why when it is the store.

## What it leaves out

- **Files no longer open.** A file and its numbers drop out once its last connection closes. When it opens again, its counters start from zero. A replicated file stays while its replicator runs. The pool from `sqlite.Open` closes connections idle for 5 minutes, so a database unused for that long is not listed. A queue drops out when its `*sql.DB` closes its last connection to the file.
- **Other processes.** `Stats` counts only calls from this process.
- **Some checkpoints.** `Stats` does not count checkpoints a replicator runs on a replicated file, checkpoints SQLite runs for a connection with an attached database, or a program's own `PRAGMA wal_checkpoint`.
- **The time of a few commits.** A write run with `Query` commits inside `Query` or as you read its rows: a `COMMIT` inside `Query` itself, and an `INSERT ... RETURNING` as its rows reach the end or close. It counts in `Commits` once its rows close, without its time.
- **The WAL between writes.** `WAL.SizeBytes` is 0 until this process first writes to the file in WAL mode, and then updates only when a write ends. A replicator checkpoint shows at the next write, and a file that leaves WAL mode keeps its last size.
- **Prepared statements.** `Statements` does not count a program's `*sql.Stmt`, since it is prepared once by design.
- **A file only attached.** A file attached to a connection with `ATTACH` appears while attached, and writes to it count on the connection's file.
- **Counts per SQL text.** `Stats` counts per file. To find which SQL takes the time, `sqlite.TrackSQL` and `sqlite.SQLStats` count each SQL text: its calls, rows, time, waits and the work SQLite did for it ([sql-stats.md](sql-stats.md)).
