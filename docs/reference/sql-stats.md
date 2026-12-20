---
summary: 'Which SQL makes a running program slow: how to turn on the counts per SQL text, what each number counts, how to read them, what they cost, and what they leave out'
description: 'Find which SQL makes a running program slow: turn on the counts per SQL text, read them, and know what they cost and what they leave out.'
audience: app
order: 2
read_when:
  - A program is slow and you do not know which SQL makes it slow
  - Asked whether a statement is slow by itself or waits for other writers
  - Putting sqlite.SQLStats on a debug page
  - Asked what sqlite.TrackSQL costs, on or off
  - Changing what the driver counts per SQL text (sqlstats.go, and the counts in stmt.go, conn.go and writer.go)
---

# Find the slow SQL queries in a Go SQLite program

When a program is slow and you do not know which SQL makes it slow, turn on the counts per SQL text, let the program run under its real load for a while, and read the list:

```go
sqlite.TrackSQL(true)   // every database of the process, from now on
// ... a few minutes of real traffic ...
r := sqlite.SQLStats()  // the SQL with the most time first
sqlite.TrackSQL(false)
```

Each entry is one SQL text on one database file: how often it ran, how long it took, how much of that it spent waiting for other writers, and what SQLite did for it. The list answers which SQL takes the time, and whether the SQL itself is slow or it waits.

Put it on a debug page of your own:

```go
http.HandleFunc("GET /debug/sqlite/sql", func(w http.ResponseWriter, r *http.Request) {
	json.NewEncoder(w).Encode(sqlite.SQLStats())
})
```

**The SQL is shown as your program sent it.** A program that writes values into its SQL text, such as an email address or a token, shows them on this page. Keep the page behind authentication, never on a public address.

## Turning it on and off

- `sqlite.TrackSQL(true)` turns the counts on for every database the driver opens in the process, while the program runs: no restart, no DSN option, no build tag. Turned on after it was off, the counts start from zero, and `Since` says when.
- `sqlite.TrackSQL(false)` stops counting new calls at once. A call that started while it was on is counted to its end. The counts stay readable until the next `TrackSQL(true)` or `ResetSQLStats`.
- `sqlite.ResetSQLStats()` starts the counts over from zero, on or off.

Off, each call pays one atomic load and each row one check of a field, and nothing is allocated. See [What it costs](#what-it-costs).

## What each number means

`SQLStats` returns an `SQLReport`: `On` (whether it counts now), `Since` (when these counts started), `Evicted` (texts let go to make room, see [The bound](#the-bound)) and `Statements`, the entries with the most `Time` first. It is plain data for `encoding/json`, and durations are nanoseconds in JSON, as in [sqlite.Stats](stats.md).

One entry is one SQL text on one database file. The text is the statement's own text: an `Exec` of several statements counts each under its own text, from its first character after the `;` before it.

| Field | What it counts |
| --- | --- |
| `Path` | The database file, as SQLite names it. `""` for a database in memory. |
| `SQL` | The text, exactly as the program gave it. |
| `Calls` | Calls that ran the text: `Query`, `QueryRow`, `Exec`, a `*sql.Stmt`, alone or merged by group commit. A merged write counts once, for its caller. A text that fails to prepare (a syntax error) is not counted. |
| `Errors` | Those calls that returned an error, any error: SQLite's, a context that ended, a busy timeout. |
| `RowsReturned` | Rows the program read from its queries. Rows it did not read are not counted. |
| `RowsChanged` | `RowsAffected` of each write, and the rows an `INSERT ... RETURNING` changed when run with `Query`. |
| `Time` | From when the driver got the call until it returned. For a query, until its rows were read to the end or closed, so it holds the time the program spends between rows. A query's time includes finding or preparing its statement, a write's starts once its statement is prepared. |
| `MaxTime` | The longest one call. |
| `LockWaitTime` | The part of `Time` spent waiting for the write lock of the file, held by another writer of this process, or for a merged write, waiting in the queue until a batch took it. 0 for reads. |
| `BatchTime` | For a write merged into a batch that another connection ran: the part of `Time` from when the batch took it until the batch committed. It holds the writes of the batch before it, its own run and the shared `COMMIT`. |
| `FullScanSteps` | Steps forward through a table in a full scan (`SQLITE_STMTSTATUS_FULLSCAN_STEP`). |
| `Sorts` | Sorts SQLite ran (`SQLITE_STMTSTATUS_SORT`). |
| `AutoIndexRows` | Rows put in automatic indexes that SQLite built for a join (`SQLITE_STMTSTATUS_AUTOINDEX`). |
| `VMSteps` | Steps of SQLite's virtual machine (`SQLITE_STMTSTATUS_VM_STEP`): the work of the statement, which waiting does not change. An `EXPLAIN` takes none. |
| `Reprepares` | Times SQLite prepared the statement again, after a change of the schema or for an argument that calls for another plan (`SQLITE_STMTSTATUS_REPREPARE`). |

Text longer than 4 KiB is shown as its first 4 KiB followed by a comment with its length and a hash of all of it, such as `/* 52311 bytes, hash 9f3c1a77d2e0b845 */`. Two long texts that differ only at the end stay two entries.

## Reading it

- `Time / Calls` is the mean time of a call. There is no histogram: `MaxTime` is the one longest call.
- `Time - LockWaitTime - BatchTime` is what the calls cost themselves. A write that ran alone includes its own commit there. A write that gives the write lock back first runs the writes that queued behind it as one batch and commits them, and that time is in its `Time` too.
- High `LockWaitTime` with few `VMSteps` is a fast statement that waits for others. The cause is another entry: sort by `Time` and look at the writes with the most `VMSteps`, or at a transaction that holds the lock long.
- `FullScanSteps` that grow with `Calls` are a full scan on every call. `Sorts` or `AutoIndexRows` above 0 on a hot query is work an index could save. The driver gives the counts, the program decides. `EXPLAIN QUERY PLAN` shows the plan.
- `Reprepares` that keep growing come from a schema that keeps changing, or from arguments that make SQLite plan the query again (a `LIMIT ?`, a partial index).
- Many entries that differ only in a value, and a growing `Evicted`, come from values written into the SQL text. Pass them as arguments (`?`) and each query is one entry.

## The bound

- At most 5000 texts and 4 MiB of SQL text.
- When it is full, about a tenth of the texts go to make room: those called least that no statement still open counts into. `Evicted` counts them.
- When it is full and no room is made, a new text is counted under `"(other)"` for its file until its statement closes, so the totals stay right. That happens when no text can go, when `SQLStats` or the driver is adding up the counts at that moment (a call never waits for them), and when the connection holds the write lock: inside a transaction, or while it writes. Making room there would make the writers that wait for the lock wait for that too. A statement that starts counting at the moment its text is being let go is also counted under `"(other)"` until it closes, even if its text is counted again later.
- A write merged into a batch counts its steps under its own text, even when the batch is the first to run it on its connection: its caller's call holds the text's entry. Its steps go to `"(other)"` only when its call is counted there too.
- A program that writes values into its SQL fills the list and then turns it over: memory stays bounded, `Evicted` grows, and the texts that stay are those called most.
- Memory: about 1 MiB for 5000 entries, at most 4 MiB of text, and about 180 bytes for each prepared statement that runs while it is on. A connection keeps at most 192 prepared statements of its own (see [query-cache.md](../how-it-works/query-cache.md)), and each open `*sql.Stmt` is one more.

## What it costs

- **Off:** each call pays one atomic load and each row one check of a field, and nothing is allocated. What a call returns, the locks it takes and how long it waits do not change.
- **On:** each call reads the clock twice and five counts of SQLite. On an Apple M4 a read of one row by its key takes about 65 ns more (6%), and a read of 100,000 rows nothing that can be measured. Writes cost nothing that can be measured beside their I/O. Each row costs one increment. A statement allocates 176 bytes the first time it runs while counting is on, and nothing more after: a `*sql.Stmt` and the statements the driver keeps (see [query-cache.md](../how-it-works/query-cache.md)) allocate nothing per call. A statement prepared for every call allocates them on every call: each statement of an `Exec` of several, every write on a connection that changed itself, and the other statements the driver does not keep.
- Counting never changes a result, takes no lock that a read or a write waits for, and runs no SQL. The calls of many connections share nothing: each connection writes the counts of its own statements.
- `SQLStats` adds up every text under a lock of its own that no read or write waits for. With 5000 texts it takes about 1.4 ms on an Apple M4. It is made for a person or a debug page, not for a loop.

## What it leaves out

- **Texts that differ by a value.** The driver never parses SQL, so `WHERE id = 5` and `WHERE id = 6` are two texts.
- **Plans and advice.** Use `EXPLAIN QUERY PLAN` to see how SQLite runs a query.
- **What the driver runs itself:** `BEGIN` and `COMMIT` of a `sql.Tx` (their time is in `Writes.CommitTime` of [sqlite.Stats](stats.md)), the `SAVEPOINT` of each merged write, the PRAGMAs of the DSN and checkpoints.
- **The time of a merged write's own run.** `BatchTime` holds it together with the writes before it and the `COMMIT`. `VMSteps` tells a heavy write from one that waited.
- **Minimum, percentiles and standard deviation.** Only the total and the longest call.
- **Other processes**, and databases opened by other drivers.
- **Exact short times on Windows.** The clock moves in steps of up to 15.6 ms there: sums are close, `MaxTime` and short calls are coarse.
- **More than 4 billion steps in one call.** SQLite keeps its counts in 32 bits, and the driver reads them after every call: only a call that runs for minutes can pass that.
