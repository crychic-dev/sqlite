---
summary: What the driver promises a program, the order it chooses in when two goals conflict, what it will not do even when it would be faster, and how a change is judged against that
description: 'Know what the driver promises your program, which goal wins when two conflict, and what it will not do even when that would be faster.'
audience: app
order: 2
read_when:
  - Deciding whether to run SQLite on a server with this driver
  - Proposing a change that makes the driver faster or smaller
  - Asked why the driver does not do something another driver does (yield to readers, wait to fill a batch, run C on its own stack)
---

# Running SQLite in production: what this driver promises

## What it is for

SQLite has one writer, and that does not change. What changes is who waits: the writers of a program queue in Go, in the order they came, so a write waits for the writes ahead of it and never gets `database is locked` from its neighbours. In apps and on devices, where one user writes at a time, SQLite is everywhere. On a server many requests write at once, and that error is why many Go developers keep SQLite off their servers. Here concurrent autocommit writes also share one commit, so many writers are faster than one. A program can write from many goroutines at once, keep its data in one file next to one static Go binary, and stay plain Go.

## The order

When two goals conflict, the order is:

1. **Stable and safe.** No lost write, no wrong result, no weaker commit, no new way to get `database is locked` or `SQLITE_BUSY`.
2. **Fast.**
3. **Small in memory.**

A faster change that gives up any stability or safety is not taken. A change that saves memory at the cost of speed or safety is not taken. Being conservative is the intended design, not a first version waiting to be loosened.

## What a program can count on

- **A call returns after its commit.** Group commit does not trade durability for speed: a merged write is as durable as one run alone, at the `synchronous` level the program chose.
- **A merged write gives the same result as one run alone.** Each statement runs in its own SAVEPOINT and gets its own LastInsertId and RowsAffected. When one statement fails on its own, no other statement fails. The exceptions are `changes()`, `total_changes()`, and a failure that ends the whole transaction (for example, another caller's context ending while its write runs). In that case, writes that ran before it get `SQLITE_ABORT_ROLLBACK` ([group-commit.md](../how-it-works/group-commit.md#5-how-a-merged-statement-differs-from-one-run-alone)).
- **A write that ran never runs again.** When a failure ends a whole batch, writes that already ran get `SQLITE_ABORT_ROLLBACK`. Only writes that never reached SQLite return to the queue.
- **Writers in one program do not get `database is locked` from each other** when transactions take the write lock at the start (the default unless opened with `_txlock=deferred`). They wait in arrival order. Measured counts are in [benchmarks.md](../performance/benchmarks.md#many-writers-at-once).
- **Concurrent writes do not make the WAL grow.** The driver checkpoints while holding the write lock, so with no active reader the WAL resets every 1000 pages by default, no matter how many goroutines write, and the database opens fast after a crash ([architecture.md](../how-it-works/architecture.md#automatic-checkpoints)). When reads block a reset and the WAL is 64 MiB or larger, the driver waits up to 100 ms at a time for them to finish. A read that never ends still lets the WAL grow, as in SQLite ([architecture.md](../how-it-works/architecture.md#a-limit-on-the-length-of-the-wal)), and so can overlapping short read transactions with no gap between them. See [wal-growth.md](../guides/wal-growth.md) for how to keep it small.
- **No C compiler anywhere.** Unchanged SQLite C is compiled into checked-in Go assembly. It builds with `CGO_ENABLED=0` on linux, darwin and windows for amd64 and arm64.
- **Looking at the driver costs little, and counting SQL costs almost nothing while off.** `sqlite.Stats` reads counts the driver keeps anyway and never waits for a write ([stats.md](../reference/stats.md)). `sqlite.TrackSQL`, the counts per SQL text, costs each call one atomic load and each row one check of a field while it is off, and allocates nothing. On, it changes no result and takes no lock that a read or a write waits for ([sql-stats.md](../reference/sql-stats.md)).

## What it cannot promise

- A deferred transaction that reads first and writes later can still get `database is locked` if another write commits in between. This is SQLite's rule for consistent reads, and no driver can lift it. That is why the driver defaults to `BEGIN IMMEDIATE` and uses a deferred transaction only when opened with `_txlock=deferred`.
- When the main database is in WAL mode, a commit that writes to more than one attached database (`ATTACH`) is all or nothing inside each file, not across files. After a power loss, one file may have the commit while another does not. This is SQLite's rule for WAL. A program that needs all-or-nothing commits across files opens each of those databases with `_pragma=journal_mode(delete)`.
- In a transaction of your own, a write that fails can leave part of what it did, and `Commit` then commits that part. SQLite undoes a failed statement inside a transaction only when it expects it can fail after writing, and some writes break that: a multi-row insert into a STRICT table that fails on a value of the wrong type keeps the rows before it, and an insert into an FTS5 table whose tokenizer is missing on this connection, or fails, has already written the row to the content table, so a `Commit` after the error leaves the FTS5 index corrupt. This is SQLite's behaviour with any driver. After an error in a transaction, call `Rollback`. The driver's own merged writes do not have this problem ([group-commit.md](../how-it-works/group-commit.md#4-who-gets-what-when-each-step-fails)).
- Another process writing the same file is not in the driver's queue. The two meet at SQLite's lock, as with any driver.
- A disk that cannot keep up stays a disk that cannot keep up. Writes then wait longer, and a write that waits past `busy_timeout` fails: that is overload, not bad luck.
- Many PRAGMAs take effect as SQLite reads them, before the statement runs ([SQLite's docs](https://sqlite.org/pragma.html)). As a result, an invalid PRAGMA can fail and still change the connection. This happens if you pass arguments (PRAGMAs have no parameters), follow it with a syntax error, or follow it with more statements in a query (which accepts only one statement). A `PRAGMA temp_store` that changes the setting also drops the connection's temporary tables. A PRAGMA passed to `Prepare` has already taken effect when `Prepare` returns. This is how SQLite works with any driver.

## What it will not do

Each of these was tried or weighed, and left out on purpose:

- **Share cores between readers and writers.** Who runs next is up to the Go scheduler. A yield or quota that helps writes hurts reads in ways the driver cannot see (one experiment slowed reads 180 times). Instead, the driver removes its own overhead (lock sleeps, extra system calls, false `SQLITE_BUSY`) and reports reads and writes together ([busy-cores.md](../performance/busy-cores.md)).
- **Wait to fill a batch.** The commit itself is the wait: writes that arrive during an fsync join the next batch.
- **Checkpoint outside the write lock.** That would let writers proceed during a slow flush, but a program's own `PRAGMA wal_checkpoint` could then return busy, and fast disks got slower.
- **Edit SQLite's C or the generated assembly by hand.** Compile options carry their reason. Everything SQLite needs from outside comes from a small libc or the Go host.
- **Reach into Go's internals or run C on its own stack.** Both break across Go releases, and a fault on a separate C stack ends the whole process instead of one call.
- **Judge a speedup on one build.** Where code lands in memory can hide a gain or invent one. On an AMD EPYC 7B13, the profile the engine is compiled with made `Scan` 1.7% faster in the build that ships and 10.5% faster across 16 layouts of the code. A speedup is taken only when it holds across those layouts ([measuring.md](../internals/measuring.md)).
- **Fail over by itself, or keep a database up across machines.** The replicator keeps one backup that never breaks. When a machine is lost, a person starts the program on another one and it restores. A design that switches machines by itself must be proven right in every timing, as consensus protocols are, and a mistake there breaks the backup. A program that cannot lose a write or wait for a person needs a distributed database ([replication.md](../backup/replication.md#what-it-is-for-and-what-it-is-not)).
- **Ship a feature over a known bug.** Bugs are fixed when found, no matter how rare, unless every fix costs stability.

## How a change is judged

- List every new place a caller could get `database is locked` or `SQLITE_BUSY`. Each one counts against the change.
- Measure reads and writes together on more than one machine. A gain on one side paid for by the other is not a gain.
- Write a failing test first for new behavior. Find the root cause first for a bug, and do not hide it with a fallback value.
- The rules each part must keep are in [group-commit.md](../how-it-works/group-commit.md), [query-cache.md](../how-it-works/query-cache.md) and [busy-cores.md](../performance/busy-cores.md).
