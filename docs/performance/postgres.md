---
summary: 'SQLite vs PostgreSQL performance for a Go program on one server: reads, writes, transactions, scans and joins measured on the same machine at the same durability, where each is faster and by how much, why, and when to choose which'
description: 'Compare SQLite and PostgreSQL for a Go program on one server: reads, writes, transactions and joins measured on one machine at the same durability.'
audience: app
order: 2
read_when:
  - Choosing between SQLite and PostgreSQL for a Go program
  - Asked whether SQLite is faster than PostgreSQL, or how this driver compares with Postgres
  - Changing something that could move these numbers, or measuring them again
---

# SQLite vs PostgreSQL performance, measured from Go

Is SQLite faster than PostgreSQL? For a Go program on one server, mostly yes, and in a few places no. We ran the same workloads, on the same rows, on this driver and on PostgreSQL 18 through [pgx](https://github.com/jackc/pgx), on one 4-core machine, with both set to lose nothing a commit has returned (and once more with both set to the faster setting that may lose the last commits on a power loss). This page gives the numbers, where each one wins, why, and when to choose which.

## In short

- **Reads by key are 13 times as fast one at a time, and 5 to 7 times as fast from many goroutines.** One read takes 3.8 µs in SQLite and 51 µs in PostgreSQL. Each query to PostgreSQL is a trip to another process and back. SQLite reads in your own process. Even PostgreSQL's own benchmark tool, written in C, waits 36 µs for a read with one client on this machine.
- **Work with many statements or many rows is 1.6 to 12 times as fast.** A transaction of 421 inserts: 7.5 times. A query that returns 400 rows: 2 times. Reading 100,000 rows: 1.6 times.
- **Writes that are on the disk before the call returns are about even.** Both wait for the disk to sync, and that wait is most of the cost. SQLite was 1.2 times as fast with one goroutine, even with 8, and 1.65 times as fast with 64 (48,700 against 29,500 inserts a second). In the first moments of a new database file, PostgreSQL is up to 2.9 times as fast (see [below](#a-new-database-file)).
- **Writes that may lose the last commits on a power loss are 1.2 to 5 times as fast.** With 64 goroutines SQLite inserted 258,000 rows a second and PostgreSQL 53,000. One writer next to 8 readers wrote 4 times as many rows.
- **PostgreSQL was faster on the join with a GROUP BY**, by 1.33 times. Both ran the same plan, and PostgreSQL ran it faster.
- **PostgreSQL does what SQLite cannot**: several machines writing one database over the network, replicas that take over when a machine fails, long write transactions that run side by side. If you need those, speed does not decide it.

## What the same durability means

Comparing speeds only makes sense when both sides promise the same thing about a commit. We measured two pairs:

| Pair | This driver | PostgreSQL | What a power loss can take |
| --- | --- | --- | --- |
| On disk | `sqlite.Open("app.db")`: WAL, `synchronous=FULL` (the default) | `synchronous_commit=on` (the default) | Nothing that a commit returned |
| Handed to the OS | `synchronous=NORMAL` (`sqlite.Open("file:app.db?_pragma=synchronous(NORMAL)")`) | `synchronous_commit=off` | The last commits. If the program crashes, SQLite loses nothing. If the PostgreSQL server crashes, it can lose the commits of about the last 0.6 s. Neither side is left corrupt |

On Linux both sides sync with `fdatasync`, and PostgreSQL kept `fsync=on` and `full_page_writes=on`. The harness checks the setting on the connections of each pool before it times anything.

## On disk: FULL against synchronous_commit=on

Each cell is the median of 8 rounds. Time per operation, and the same as a rate. The last column is how many times as fast the faster side was.

| Workload | SQLite | PostgreSQL | Faster |
| --- | --: | --: | --- |
| Read one row by key, 1 goroutine | 3.85 µs (260k/s) | 51.4 µs (19.5k/s) | SQLite 13× |
| Read one row by key, 8 goroutines | 2.37 µs (422k/s) | 13.7 µs (73k/s) | SQLite 5.8× |
| Read one row by key, 64 goroutines | 2.52 µs (397k/s) | 12.5 µs (80k/s) | SQLite 5.0× |
| Insert one row, 1 goroutine | 428 µs (2,340/s) | 512 µs (1,960/s) | SQLite 1.2× |
| Insert one row, 8 goroutines | 116 µs (8,630/s) | 122 µs (8,210/s) | about even |
| Insert one row, 64 goroutines | 20.5 µs (48,700/s) | 33.9 µs (29,500/s) | SQLite 1.65× |
| A transaction of 1 user, 20 articles, 400 comments | 2.87 ms | 21.5 ms | SQLite 7.5× |
| Find a user by email with its articles and comments (400 rows) | 452 µs | 884 µs | SQLite 2.0× |
| Read all 100,000 rows of a table | 32.6 ms | 53.6 ms | SQLite 1.6× |
| Join 10k users with 100k posts, GROUP BY, ORDER BY | 2.83 ms | 2.13 ms | **PostgreSQL 1.33×** |
| 8 goroutines read by key while 1 inserts: a read | 2.05 µs (488k/s) | 14.6 µs (68k/s) | SQLite 7.1× |
| The same: the writer | 1,460 writes/s | 1,590 writes/s | about even |

## Handed to the OS: NORMAL against synchronous_commit=off

| Workload | SQLite | PostgreSQL | Faster |
| --- | --: | --: | --- |
| Read one row by key, 1 goroutine | 3.84 µs (260k/s) | 50.3 µs (19.9k/s) | SQLite 13× |
| Read one row by key, 8 goroutines | 2.14 µs (467k/s) | 13.5 µs (74k/s) | SQLite 6.3× |
| Read one row by key, 64 goroutines | 2.55 µs (393k/s) | 12.9 µs (78k/s) | SQLite 5.1× |
| Insert one row, 1 goroutine | 38.2 µs (26,200/s) | 51.1 µs (19,600/s) | SQLite 1.34× |
| Insert one row, 8 goroutines | 13.2 µs (75,500/s) | 15.3 µs (65,200/s) | SQLite 1.16× |
| Insert one row, 64 goroutines | 3.87 µs (258,000/s) | 18.9 µs (53,000/s) | SQLite 4.9× |
| A transaction of 1 user, 20 articles, 400 comments | 1.68 ms | 20.3 ms | SQLite 12× |
| Find a user by email with its articles and comments (400 rows) | 455 µs | 885 µs | SQLite 1.95× |
| Read all 100,000 rows of a table | 32.6 ms | 53.4 ms | SQLite 1.6× |
| Join 10k users with 100k posts, GROUP BY, ORDER BY | 2.85 ms | 2.12 ms | **PostgreSQL 1.35×** |
| 8 goroutines read by key while 1 inserts: a read | 2.50 µs (400k/s) | 15.5 µs (65k/s) | SQLite 6.2× |
| The same: the writer | 28,100 writes/s | 7,030 writes/s | SQLite 4.0× |

Reads cost the same at both settings, as they should: the setting only changes what a commit waits for.

## A new database file

Each time a program opens a database after its last connection closed, SQLite starts a new WAL file, and the file grows with each commit until it holds about 1,000 pages. On Linux, a sync of a file that grew must also write its new length, which takes longer: on this disk a sync of a file that keeps its length takes about 0.45 ms and one of a file that grew about 1.2 ms. After the first checkpoint, commits write over the start of the WAL and the file stops growing. PostgreSQL makes each WAL file at its full size before writing to it, so it never pays this.

The tables above start each SQLite file with its WAL already at that size, as it is after the first thousand or so commits. Measured on a new file instead, with `synchronous=FULL` and runs of about one second:

| Workload | SQLite, new file | PostgreSQL | Faster |
| --- | --: | --: | --- |
| Insert one row, 1 goroutine | 1.48 ms | 540 µs | PostgreSQL 2.7× |
| Insert one row, 8 goroutines | 368 µs | 126 µs | PostgreSQL 2.9× |
| Insert one row, 64 goroutines | 37.4 µs | 33.1 µs | PostgreSQL 1.13× |
| 8 readers and 1 writer: the writer | 516 writes/s | 1,600 writes/s | PostgreSQL 3.1× |

With one goroutine that is about the first 1,000 commits after the program starts, or about 1.5 s here. With `NORMAL` there is no sync to wait for, and a new file costs little.

## Why

### A round trip per query

PostgreSQL is a server. Each query goes from your program through a socket to a PostgreSQL process, which wakes up, runs it and writes the answer back, and then your goroutine wakes up again. On this machine that trip costs about 35 to 50 µs per query, for a query that itself takes a few microseconds. SQLite runs inside your program: a read by key is a function call that takes 3.8 µs.

The trip is paid once per statement, so the gap grows with the number of statements:

- A transaction of 421 inserts is more than 420 round trips for PostgreSQL: 21.5 ms against 2.9 ms.
- A query that returns 400 rows is one round trip, plus the rows to encode and decode: 2 times.
- One read by key is all round trip: 13 times.

More goroutines hide part of the trip, as PostgreSQL works on other queries while one waits, so the gap shrinks to 5 or 6 times. The client and the server also share the same 4 cores: PostgreSQL's process per connection, and the work of pgx and `database/sql`, take CPU that SQLite does not need. PostgreSQL's own `pgbench` in C read 27,600 rows a second with one client and 123,000 with 8, against 19,500 and 73,000 for Go through pgx. So pgx and `database/sql` take some of it, but not most of it.

Over TCP on the same machine instead of the unix socket, reads and transactions took another 20 to 40% on PostgreSQL. Between two machines the trip is longer still.

### One writer per file against row locks

SQLite lets one transaction write a file at a time. This driver queues the writers of one file and puts the waiting autocommit writes into one commit, so 64 goroutines share one sync (see [group-commit.md](../how-it-works/group-commit.md)). PostgreSQL lets many transactions write at once, each locking only the rows it changes, and it too lets commits that arrive together share one sync of its WAL.

For short writes, both end up waiting on the same thing, the sync of the disk, and the numbers are close. With `NORMAL`, where no sync is waited for, the cost is CPU: one commit in this driver carries many rows, while PostgreSQL still does a round trip and a commit for each one. That is the 4.9 times with 64 goroutines.

What these workloads do not show is a write transaction that takes long, for example one that reads, calls another service and then writes. In SQLite it holds the write lock for its whole length, and every other writer of the file waits. In PostgreSQL, transactions that touch other rows go on. If your writes look like that, see [database-is-locked.md](../guides/database-is-locked.md) for how to keep write transactions short, or choose PostgreSQL.

### The query planner and the executor

On the join with a GROUP BY, both chose the same plan: scan the users, find each one's posts through the index on `posts.user_id`. PostgreSQL's executor ran it 1.33 times as fast. Part of the gap is this driver's engine: SQLite's C compiled to Go assembly does up to 21% more work than the same C compiled for the machine (see [benchmarks.md](benchmarks.md#against-sqlite-in-c)). For large analytic queries, PostgreSQL also has parallel workers, more ways to join, and richer statistics. We did not measure those here.

## When to choose which

Choose SQLite with this driver when:

- The program runs on one server, or one server at a time.
- Requests make many small queries: a page that runs 20 queries spends about 1 ms on round trips with PostgreSQL and almost nothing with SQLite.
- Reads are most of the work.
- You want no database server to run, update and secure. A backup is a file (see [replication.md](../backup/replication.md)).

Choose PostgreSQL when:

- Programs on several machines write the same data.
- You need a replica that takes over when the machine fails. This driver backs up the database, it does not fail over (see [philosophy.md](../start/philosophy.md)).
- Write transactions are long and many run at once.
- The work is mostly large reports over big tables, where its planner and parallel queries help.
- You need what only it has: roles and permissions per user, extensions such as PostGIS, `LISTEN/NOTIFY` across machines.

If one SQLite file cannot keep up with your writes, [scaling.md](../guides/scaling.md) has what limits it and what to do.

## How it was measured

The machine is a Google Cloud VM (t2d-standard-4): 4 cores of an AMD EPYC 7B13, 16 GB of memory, a 100 GB persistent disk with ext4, Ubuntu 26.04.1 with Linux 7.0.0-1018-gcp. System calls are slow on it, so everything that crosses a process or a file costs more than on a desktop. The program and PostgreSQL ran on the same machine and shared its cores. Nothing else ran.

| | Version and settings |
| --- | --- |
| This driver | the commit of this page, Go 1.27.4, SQLite 3.54.1. Opened with `sqlite.Open`: WAL, a pool of up to 128 connections, a page cache of 2 MB a connection |
| PostgreSQL | 18.7 from Ubuntu's package. Changed from Ubuntu's defaults: `shared_buffers=4GB` (a quarter of the memory), `effective_cache_size=12GB`. Left as they are: `max_connections=100`, `fsync=on`, `full_page_writes=on`, `wal_sync_method=fdatasync`, `commit_delay=0`, `max_wal_size=1GB`, `io_method=worker`. Reached over its unix socket |
| pgx | v5.13.0 through `database/sql` (`github.com/jackc/pgx/v5/stdlib`), a pool of up to 64 connections, all kept open, and every statement prepared |

Each side got the pool its docs suggest for this load: `sqlite.Open` sets up its own, and PostgreSQL got one connection for each of up to 64 goroutines. With 9 connections instead, which is the usual formula of two per core plus one per disk, reads were the same, inserts from 64 goroutines were 3 times as slow with `synchronous_commit=on` and 1.2 times as fast with `off`.

Both sides have the same tables and rows. The column types are the matching ones (`INTEGER` and `BIGINT`, `REAL` and `DOUBLE PRECISION`, `INTEGER` and `BOOLEAN` for a flag), with no foreign keys on either side: the driver leaves SQLite's off and PostgreSQL would check them. After filling the tables, PostgreSQL ran `VACUUM ANALYZE` and SQLite `ANALYZE`. Each workload checks what it reads.

| Workload | One operation is |
| --- | --- |
| Read one row by key | `SELECT` one row of 100,000 by its primary key, prepared |
| Insert one row | One autocommit `INSERT` from 1, 8 or 64 goroutines, each into a new table. Each returns after its commit |
| A transaction of a user | One transaction that inserts 1 user, 20 articles and 400 comments, the schema of [go-sqlite-bench](https://github.com/cvilsmeier/go-sqlite-bench) with its indexes |
| Find a user by email | Two `LEFT JOIN`s, 400 rows, on 100 users |
| Read all rows | All 100,000 rows of 4 columns, every column read |
| Join and group | 10,000 users with 100,000 posts, 250 rows back |
| Readers and a writer | 8 goroutines read by key while one more inserts without a pause |

The four settings took turns, one run of every workload each, each round starting with the next one, 8 rounds. Each run lasted about a second after Go's warm-up. The connections of a pool were opened before the clock started. The cells are the medians of benchstat, whose 95% intervals were within 10% for most cells and within 25% for the parallel ones.

The raw output, with every setting each side reported, is in [bench/published/postgres/](../../bench/published/postgres/): `linux-amd64.txt` (the tables), `linux-amd64-new-wal.txt` (a new file), `linux-amd64-tcp.txt` (TCP against the unix socket), `linux-amd64-pool9.txt` (a pool of 9) and `linux-amd64-pgbench.txt` (`pgbench` and the plan of the join).

## Run it again

You need PostgreSQL running on the same machine and a role that can create databases. The harness makes its own databases, named `lsbench_*`, and drops them as it starts.

```sh
cd bench
CGO_ENABLED=0 go test -c -o postgres/postgres.test ./postgres
# 8 rounds of the four settings, then the table
postgres/run.sh out.txt 8 sqlite-full,sqlite-normal,pg-sync,pg-async
go run golang.org/x/perf/cmd/benchstat -col /db out.txt
```

`PGBENCH_SOCKET` and `PGBENCH_TCP` are the pgx connection strings of the server (by default `host=/var/run/postgresql` and `host=127.0.0.1 port=5432 sslmode=disable`), `PGPASSWORD` its password if it needs one. `pgtcp-sync` and `pgtcp-async` are the settings over TCP. `PGBENCH_POOL=9` sets the pool of PostgreSQL, and `PGBENCH_WAL=new` leaves the WAL of each SQLite file new. Arguments after the list go to the test binary, for example `-test.bench Insert`.
