---
summary: 'How long a read or a write can wait when the program has more goroutines that compute than cores, which part of that wait is Go and which the driver, what the driver does to stay out of it, what a program can do, how to measure it, and what a change to the driver must keep'
description: 'Understand why a read or a write waits tens of milliseconds when goroutines outnumber cores, what the driver does about it and what your program can do.'
audience: app
order: 4
read_when:
  - A read or a write takes tens or hundreds of milliseconds now and then while the disk is idle
  - Running the driver on one core or two, or with more goroutines than cores
  - Writing or reading a benchmark where goroutines call the database in a loop with no pause
  - Changing a lock, a wait or a wake on the path of a transaction (internal/vfs/shm.go, writer.go, conn.go)
  - Thinking of calling runtime.Gosched in the driver
---

# When every core is busy

A goroutine that is ready to run waits for a core. While the program has more goroutines that compute than cores, that wait is most of the time of a slow call, not the database. This page says how long the wait gets, what the driver does to stay out of it, what a program can do, how to measure it, and what a change to the driver must keep.

The numbers are from an Apple M4 (darwin/arm64, Go 1.27.2) with `GOMAXPROCS` set as each row says, unless a row says linux. A write is one autocommit `INSERT` with `synchronous=NORMAL` in WAL mode.

## 1. What a program sees

| Program | Cores | Longest write |
| --- | --- | --- |
| A `net/http` server, 64 keep-alive clients from another process, 4 reads and one write in 5 requests | 1 | 6 to 34 ms at the client, 2 to 16 ms in the handler |
| 32 goroutines that call the database in a loop with no pause, 32 connections | 1 | 0.25 to 0.46 s |
| 64 such goroutines, 32 connections | 1 | 42 to 228 ms. With the execution tracer of Go on, 0.7 to 2.4 s in 5 runs of 6 |
| The same with mattn/go-sqlite3 | 1 | 0.4 to 3.3 s |
| The same with modernc.org/sqlite | 1 | 0.7 to 1.0 s |

A program that answers requests from the network waits tens of milliseconds at most. The long waits belong to loops that never pause, which is what most benchmarks are.

## 2. Where the wait comes from

**Go's time slice.** A goroutine that computes keeps its core for up to 10 ms before the runtime hands it to the next one. When N goroutines never block on one core, each waits up to N times 10 ms for its turn: with 32 goroutines, that is about a third of a second. If a call leaves the core a few times (for a file write, a sync or the end of its slice), it waits that long each time. You do not need a database to see this. On one core, 8 goroutines that only compute make a 1 µs step take up to 240 ms (161 ms on linux).

**A wake that takes the core.** When a goroutine wakes another and then blocks, it hands its core straight to the one it woke, ahead of every other waiting goroutine. `database/sql` does this when a goroutine returns a connection while others wait for one. The connection goes to a waiter, and the goroutine that returned it blocks waiting for its next connection. On one core, with more goroutines than connections and no pause between calls, a few goroutines can pass the core among themselves for seconds while the rest wait ([golang/go#73964](https://github.com/golang/go/issues/73964)). You can see this with `database/sql` and a driver that only computes: with 64 goroutines, 32 connections and one core, the longest call takes 3.5 to 4 s of a 4 s run. With two cores it drops to 40 to 61 ms.

**Fewer writes in a commit.** Group commit puts the writes that queue while a commit runs into the next one (see [group-commit.md](../how-it-works/group-commit.md)). When every core is busy, a writer whose commit just returned waits for a core before it can queue again, and that wait is far longer than a commit holds the lock. The queue is then mostly empty when the lock is handed on, and each write commits alone, paying the whole cost of a commit. On an Apple M4 with `GOMAXPROCS` 4, 64 goroutines inserting into one file put about 30 rows in each commit and wrote 870,000 rows a second. With 16 more goroutines reading without pause, a commit held less than 1 row and the writes came to 85,000 a second. With a core free the merging comes back: the same 16 readers held to 5,000 reads a second each left 27 rows in a commit.

A server does not hit this. Between requests its goroutines block on the network, and blocking on the network wakes no one.

## 3. What the driver does

A goroutine that waits for a Go mutex sleeps, and once it is woken it waits for a core like any other: milliseconds when every core is busy. So on the path of each transaction, the driver does not wait for a mutex another transaction can hold.

- A reader takes the read slot of the WAL index its process has locked by counting itself in, with one atomic step.
- The writer takes the write slot with a lock no reader takes.
- A connection requesting an exclusive slot, to write or to move a read mark, does not wait for another connection in the same process. If another connection holds, takes or releases the slot right then, the request checks the slot again for about 20 µs, and is refused if the slot is still not free.

How it is built is in [Architecture](../how-it-works/architecture.md#layers).

## 4. What the driver does not do

The driver does not give up its core (`runtime.Gosched`). A goroutine that does goes to the back of a queue served once in 61 turns, behind every goroutine that did not. On one core beside one computing goroutine, a reader that gave up its core every 64 statements ran 2 300 reads a second, compared to 420 000 to 460 000 without it. No statement count makes this safe, because the driver does not know how long a statement takes.

The driver does not share cores between readers and writers. The scheduler decides which goroutine runs next, and any rule in the driver that favours one side takes more from the other than it gives, as the reader above shows. On one linux core, a writer beside 8 readers that never pause writes 3 000 to 5 000 times a second, and beside 2 readers 14 000.

One rule does put a connection ahead of writers, to prevent an error rather than for speed. Outside WAL mode, a connection blocked by a writer goes ahead of the next writer once it has waited half its busy timeout ([Architecture](../how-it-works/architecture.md#one-writer-per-file)). Otherwise it would get `database is locked` even though the file was free between every two commits.

## 5. What a program can do

- **Give the runtime more than one core.** Waits of several seconds need one core: with `GOMAXPROCS=2`, the longest call above falls from 3.5 s to 40 to 61 ms.
- **On a single-core machine, set `GOMAXPROCS` to 2 or more.** The kernel then shares the core across threads in shorter turns than Go's 10 ms. On linux, the longest step of a computing goroutine fell from 181 ms to 33 ms.
- **Keep long computations off request goroutines,** or have them pause. Every goroutine that computes for 10 ms adds 10 ms to the round.
- **Send load from another process when measuring.** Goroutines that call the database in a loop with no pause measure Go's scheduler, in any driver.

## 6. How to measure it

Two questions need two kinds of test.

- **How much work a second.** Run goroutines that call the database in a loop with no pause. This shows how much work the driver gets done on the cores it has. It does not show how long a call takes: the longest call in such a run is the scheduler's round (section 2).
- **How long a call takes.** Send requests at a fixed rate from another process, timing each one from when it was due, not from when it was sent. Pick rates below the most the program can answer, such as 40% and 70% of it, run each rate a few times, and vary the order of what you compare from round to round. `benchrun latency` does this for each driver ([bench/README.md](../../bench/README.md#how-long-a-request-takes)).

Reads and writes are reported together. In WAL mode, a reader that sees a new commit drops the pages it holds, because they may have changed, and reads the pages on its path again. So reads fall as writes rise, in any driver: 8 readers on 10 cores read 1 000 000 times a second with no writer, 750 000 beside 2 000 writes a second, and 480 000 beside 16 000. Compare reads at the same rate of writes. A change that lets the writer commit more makes the readers read less, and that does not mean reads got slower.

## 7. What a change to the driver must keep

- On the path of each transaction, do not wait on a `sync.Mutex`, a channel or a condition that another transaction can hold up. Use an atomic step, or `TryLock` with a response for when it fails. The tests in `internal/vfs/shm_nowait_test.go` hold each mutex and check that the call still returns.
- `SQLITE_BUSY` must be real: return it only for a slot that a connection or another process holds, takes or releases. A checkpoint does not retry, and "database is locked" with no reader and no writer is a bug.
- No `runtime.Gosched` on the path of a statement.
- Measure any change to a lock or a wake with readers filling every core, at `GOMAXPROCS` 1, 2, 4 and all cores: 8 readers with one writer, 8 readers with 8 writers, and 2 readers with one writer. Speed with idle cores says nothing about it.
- Measure reads and writes together, and compare reads at the same write rate (section 6).
- No rule that shares the cores between readers and writers (section 4).
