---
summary: 'What to do when one database file cannot keep up with your writes: find what limits it (the disk sync with FULL, the CPU with NORMAL), move to a faster machine first, and split into several files only with FULL and enough writers for each, with the writes a second measured on one 4-core machine and what splitting costs'
description: 'Find what limits your SQLite writes, move to a faster machine first, and split into several database files only when that pays.'
audience: app
order: 4
read_when:
  - Worried that writes will hit the ceiling of one SQLite file
  - Deciding whether to split a database into several files, and how
  - Asked how far SQLite goes on one server
  - Setting up replication, a queue or backups for a program with several database files
---

# When one SQLite file can't keep up with your writes

One SQLite file takes one writer at a time. The driver merges waiting autocommit writes into one commit (see [group-commit.md](../how-it-works/group-commit.md)). On a 4-core VM, one file did 57,000 small inserts per second with `synchronous=FULL` and over 300,000 per second with `NORMAL` (numbers below). When that is not enough, do these in order:

1. **Find what limits the writes, and scale up.** A faster disk or CPU needs no change to your program.
2. **Then split the data into several database files.** Each file has its own write lock, so writes to different files run at the same time. With `synchronous=FULL`, this raises the write rate when each file has its own writers. With `NORMAL`, it does not, and can lower it (see below).

This is about writes. Reads in WAL mode do not wait for the write lock, and one file serves reads on every core at once. On a Mac (Apple M4, 4 cores used, no writes), one file did 1.7 to 1.9 million one-row reads by key a second from 16 or 64 goroutines. At that rate, the limit was the lock on `database/sql`'s connection pool (one per `sql.DB`), not SQLite. With 8 files, reads were about 1.5 times as many. Few programs come near that, so do not split a file for reads: more cores, an index or a cache do more.

## 1. Scale up first

What limits writes depends on `synchronous`:

- **`synchronous=FULL`** (SQLite's and the driver's default) syncs the disk on every commit, so a returned commit stays on disk after a power loss. Disk sync speed is then the limit. Group commit helps by putting many writes behind one sync.
- **`synchronous=NORMAL`** syncs only when the WAL is checkpointed. A returned commit survives a program crash, but a power loss can lose the last commits. With no sync to wait for, only CPU work and system calls remain.

In the test below, on a Google Cloud VM with 4 cores and one persistent disk, 64 goroutines each inserted small rows into one file:

- With `FULL`, the disk did 1,700 syncs a second for that file, and the program wrote 57,000 rows a second, about 33 rows per sync.
- With `NORMAL`, the same program wrote 322,000 rows a second, with about 2 of the 4 cores busy.

First, check whether you need `FULL` and how fast your disk syncs. With `FULL`, a disk that syncs faster raises the ceiling without splitting anything. Choose `NORMAL` only if you can afford to lose the last commits on a power loss.

## 2. Then split into several files

The test runs one Go process with 64 or more goroutines spread across 1, 2, 4 or 8 files, each opened with its own `sqlite.Open`. Each goroutine loops on `db.Exec("INSERT INTO t(a,b) VALUES(?,?)", 42, "hello world")` for 10 seconds. Each table below shows the median of 3 runs, with the lowest and highest runs in brackets.

Machine: a Google Cloud VM, AMD EPYC 7B13 with 4 cores, Linux 7.0, Go 1.27.4, one 100 GB persistent disk. Rows a second, committed:

**64 goroutines in all, spread over the files:**

| Files | `NORMAL` | `FULL` | Disk syncs a second with `FULL` |
| --: | --: | --: | --: |
| 1 | 322k (312k to 323k) | 56.7k (54.0k to 58.0k) | 1,700 |
| 2 | 326k (318k to 327k) | 57.9k (55.9k to 58.4k) | 3,600 |
| 4 | 53.3k (53.1k to 53.4k) | 29.0k (28.9k to 29.2k) | 3,400 |
| 8 | 48.9k (48.9k to 49.6k) | 14.0k (13.9k to 14.0k) | 2,900 |

**64 goroutines for each file:**

| Files | `NORMAL` | `FULL` | Disk syncs a second with `FULL` |
| --: | --: | --: | --: |
| 1 | 302k (292k to 303k) | 52.9k (51.3k to 53.8k) | 1,600 |
| 2 | 455k (437k to 455k) | 101.7k (99.8k to 104.1k) | 3,100 |
| 4 | 73k (67k to 76k) | 122.0k (121.4k to 123.8k) | 3,500 |

What the tables show:

- **With `FULL`, splitting helps when each file has enough writers of its own.** Two files with 64 writers each wrote 1.9 times as many rows as one file, four files 2.3 times. By then the disk did 3,500 syncs a second, about twice what one file reached. That is the ceiling here: more files add nothing. With 16 writers a file, `FULL` wrote 15.6k, 28.9k, 28.9k and 28.2k rows a second for 1, 2, 4 and 8 files.
- **Splitting the same 64 writers across more files only shrinks each batch.** Syncs go up and rows per sync go down until the disk hits its limit. One file already used every sync well.
- **With `NORMAL`, more files do not write more, and 4 or more files write less.** Two files with 64 writers each wrote 1.5 times as many rows as one, and four files wrote 4 to 6 times fewer than one. The next section explains why.

These numbers are for this machine. Measure your own writes before splitting, and keep the split only if it raises them.

### Why more files can write less with `NORMAL`

Group commit merges writes only when a writer finds its file's write lock held. If the lock is free, the writer commits alone right away (see [group-commit.md](../how-it-works/group-commit.md)).

In a loop where writers never wait for anything else, once there are as many files as cores (`GOMAXPROCS`), each core ends up writing its own file. No writer finds a lock held, so every row commits alone. Once that starts, it stays that way. On the 4-core VM, it began at 4 files.

With `NORMAL`, a commit costs CPU and system calls, not a disk sync, so the work per row changes:

- Each row takes about 4 times the CPU. On a Mac (Apple M4, `GOMAXPROCS` 4, 64 goroutines, `NORMAL`), 2 files merged 15 rows per commit at 2.3 µs of CPU per row. With 4 files, no rows merged and each row took 8.7 µs. Rows a second dropped from 1.38 million to 0.36 million.
- Each row writes a 4 KiB WAL page, while a merged commit shares one page across 15 to 30 rows. The WAL fills sooner, so checkpoints run far more often: about every 1,000 rows instead of every 10,000 to 20,000. A checkpoint holds its file's write lock while it runs.

The Mac runs also showed that the CPU was not idle and the disk was not at its limit. The only cost was doing one commit per row.

### What a server that takes requests sees

A server does not run the loop above. Its handlers wait for the network between writes, so the scheduler no longer keeps each core on its own file. We measured this on the same Mac with a second process sending load over HTTP (server and client each at `GOMAXPROCS` 4, `NORMAL`, one insert per request):

- **With 256 connections and no pause between requests,** merging shrank step by step as we added files: a commit carried 14 rows with 1 file, then 7.4, 1.5 and 0.4 with 2, 4 and 8 files. Rows a second dropped from about 140,000 with 1 file to 110,000 to 120,000 with 8, a 15 to 20% drop. There was no cliff at one file per core.
- **With 64 connections and a random pause of 0 to 2 ms between requests,** the clients set the pace. Rows a second stayed the same, about 57,000, across 1, 2, 4 and 8 files.

So a server loses less than the loop, and on this machine it did not gain anything from more files either. This is one machine and one test. Measure with your own requests.

### When reads share the machine

The numbers above come from a program that only writes. Reads alongside writes use CPU and lower the ceiling. After a commit returns, a writer waits for a core before it can queue again. The next commit starts without it, so writes merge less (see [busy-cores.md](../performance/busy-cores.md#2-where-the-wait-comes-from)). On the Mac (Apple M4, `GOMAXPROCS` 4, `NORMAL`, 64 goroutines writing one file), adding 16 goroutines reading one row by key without pause cut writes from 686,000 to 76,000 rows a second. Reads reached 483,000 a second. A commit carried 22 rows without the reads and less than 1 with them. With the reads, more files did not write less: 1, 2, 4 and 8 files wrote 76,000, 84,000, 74,000 and 101,000 rows a second. The WAL grew to 64 to 128 MiB, as it does when short reads overlap without a gap (see [wal-growth.md](wal-growth.md)).

In this test every core was busy all the time, so a server with idle CPU loses less. The write ceiling of a program that only writes is not the ceiling of one that also reads: measure with your own mix of reads and writes.

## What each file costs

One `sqlite.Open` with 64 goroutines busy on it, measured in the same runs. The program had 3.7 MB resident before it opened anything:

| Files | Resident memory after the writes | After 3 s of reads | Open file descriptors (7 before) |
| --: | --: | --: | --: |
| 1 | 28.8 MB | 57.8 MB | 137 |
| 2 | 29.3 MB | 58.5 MB | 139 |
| 4 | 28.7 MB | 57.5 MB | 143 |
| 8 | 28.6 MB | 57.0 MB | 151 |

The 64 goroutines are the same in each row, so memory follows the connections in use, not the number of files. A writing connection takes about 0.4 MB, and a reading connection takes about 0.8 MB (a page cache of up to 2 MiB). With 8 files and 128 goroutines, memory was 40 MB after the writes and 97 MB after the reads. In every row above, each connection takes 2 file descriptors and each file takes 2 more.

`sqlite.Open` gives each file a pool of up to 128 connections, so 8 files can hold up to 1,024. In a program with many files, set each pool to the number of writers that file really has, such as `db.SetMaxOpenConns(16)` and `db.SetMaxIdleConns(16)`. An idle connection closes after 5 minutes and frees its memory.

## How to choose what goes in which file

- **Tables written in one transaction stay in one file.** So do tables that reference each other.
- **A queue stays with the data its `PublishTx` writes go with.** `PublishTx` publishes inside your transaction, and a transaction cannot span two files (see below). The queue's tables then stay in the same backup and replica as your data.
- **Split by domain** when parts never write together in one transaction: orders in one file, an event log or metrics in another. A log written all the time is usually the first to move out.
- **Split by tenant** when each tenant's data is self-contained: nothing joins across tenants and no transaction touches two. One file per tenant creates many files, so open them when needed, close idle ones with `db.Close`, and watch the memory numbers above.

## What splitting costs

- **No transactions across several files.** `ATTACH` lets one connection use two files, but in WAL mode SQLite commits each file separately. If the machine dies during a two-file commit, one file may have the changes and the other may not ([SQLite](https://www.sqlite.org/lang_attach.html)). The driver does not merge these writes either. Plan your data so no write needs both files.
- **No foreign keys across files.** A foreign key names its parent table without a database name, so the parent must be in the same file: `REFERENCES b.p(id)` is a syntax error. Keep the check in the program, or keep the two tables together.
- **`ATTACH` is for reads.** Once a connection runs `ATTACH`, it leaves group commit for good. Its write transactions take the write lock of every attached file, making writers on those files wait (see [database-is-locked.md](database-is-locked.md#when-it-can-still-come)). A transaction marked read-only takes no write lock, so reading two files in one transaction is fine. You cannot attach a replicated file at all.
- **One `sqlite.Open`, one `replica.Start` and one backup per file.** A replicator has its own goroutines, staging folder, URL and connection to the store (see [replication.md](../backup/replication.md#start)). After losing a machine, you restore each file on its own, so the files can be up to a second apart.
- **Joins and counts across files happen in Go.** Read each file and combine the results in your program.

## How far it goes

On the machine above, `FULL` rose from 53k rows a second with one file to 122k with four, then stopped because the disk hit its sync limit. After that, a faster disk is the next step, not more files.

With `NORMAL`, splitting one program's writes across more files on one machine does not raise the write rate, and can lower it. One file wrote 302k rows a second, two files wrote 455k when each had 64 writers, and four files wrote less than one. With `NORMAL`, stay with one file and scale up the machine. Split for data needs (a domain, a tenant, a backup of its own), not for speed.

With `FULL`, split when each file has enough writers of its own, up to the disk's sync limit. This page covers one machine.
