---
summary: 'How the queue of this driver compares with RabbitMQ, BullMQ and honker on one machine: how safe each setting is, messages a second at the same safety, what each one promises, where each is the better choice, and how the numbers were taken'
description: 'Compare the queue of this driver with RabbitMQ, BullMQ and honker on one machine: how safe each is, messages a second, and what each one promises.'
audience: app
order: 3
read_when:
  - Choosing between a queue in the database and a broker such as RabbitMQ or a queue in Redis such as BullMQ
  - Asked how the queue compares with RabbitMQ, BullMQ, honker or another queue
  - Changing the queue in a way that could move these numbers, or publishing them again
---

# The queue beside RabbitMQ, BullMQ and honker

Background work has to go somewhere: into a broker, into Redis, or into a table in the database you already have. This page compares this driver's [queue](../queue-and-changes/queue.md) with three others, all run on one machine. RabbitMQ is the broker many teams reach for first. [BullMQ](https://github.com/taskforcesh/bullmq) is the queue many Node programs keep in Redis. [honker](https://github.com/russellromney/honker) also keeps its queue in SQLite. The sections below show how safe each setting is, how many messages a second each moves, and where each is the better choice.

## In short

- **At the same safety, this queue moves messages at RabbitMQ's speed, not faster everywhere:** more single pushes, about as many takes with 1 and 16 goroutines and fewer with 64, and fewer than a RabbitMQ consumer that holds 100 messages.
- **With every message on disk before the call returns, this queue pushes about two times as many messages a second, one at a time, as a RabbitMQ quorum queue or BullMQ** (1.8 to 2.7 times). It takes about as many as RabbitMQ with 1 and 16 goroutines and 0.8 times as many with 64, and 1.7 times as many as BullMQ with 64 goroutines.
- **BullMQ, as usually run, is the least safe of the four.** With the Redis setting its guide recommends, a Redis crash can lose jobs it already accepted. At any setting, this queue and honker lose nothing when a program crashes. Neither does a RabbitMQ quorum queue. See [the next section](#how-safe-each-setting-is).
- **RabbitMQ empties a backlog faster when its consumers hold many messages at once.** With 100 held on both sides, RabbitMQ empties it 1.4, 4.1 and 3.6 times as fast with 1, 16 and 64 consumers, and this queue moves a steady flow 2.2, 2.0 and 1.4 times as fast. [`Prefetch`](../queue-and-changes/queue.md#prefetch) is how `Consume` holds them. Either way, the price is up to that many messages sitting with one consumer, behind a slow handler, while others are idle. See [below](#rabbitmq-the-way-it-is-usually-run).
- **RabbitMQ and BullMQ serve programs on many machines.** This queue is a table in one file on one machine.
- **A queue in the database commits a message with your own write.** This queue and honker do that. A broker and Redis cannot.
- **honker does not get faster with more goroutines**: each write pays for its own commit. With 64 goroutines, at honker's own setting, this queue pushed 6 times as many messages a second and took 35 times as many.

## How safe each setting is

Speed means little before this is settled. The settings measured on this page fall into four levels:

| Level | What can be lost | Who is on it |
| --- | --- | --- |
| 1. On disk before the call returns | Nothing that was answered, even if power fails | This queue by default (`synchronous=FULL`). RabbitMQ with a quorum queue and confirms. BullMQ when Redis runs with `appendfsync always` |
| 2. Handed to the OS before the call returns | Nothing when the program crashes. The latest commits if power fails | This queue with `synchronous=NORMAL`. honker, which has no other setting |
| 3. Written to disk once a second | About the last second if power fails. Up to two seconds if Redis crashes while the disk is busy, because Redis answers before writing to the file | BullMQ when Redis runs with `appendfsync everysec`, which [BullMQ's guide](https://docs.bullmq.io/guide/going-to-production) recommends |
| 4. Snapshots only | Everything since the last snapshot (which can be minutes) if Redis crashes or power fails | BullMQ on Redis as released |

**Read the BullMQ numbers with care.** In the first table below, it runs at level 1. Redis itself calls that setting very slow, and few use it. At the setting its guide recommends, it sits on level 3, one level below this queue and honker at their fastest. With `NORMAL`, they lose nothing on a program crash, while Redis with `everysec` can. With Redis as released (no append-only file), it sits on level 4. Compare BullMQ's level 1 numbers with the others' level 1 numbers. Where it is faster, it is faster because it promises less.

Redis says this itself: with `always` there is [one write and one sync before the replies are sent](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/), and with `everysec` you may lose a second of data. The two seconds are in its source: while a file sync is still running, Redis holds back the write for up to two seconds and keeps answering.

## What was measured

Four loops, the same for all four:

| Loop | What a goroutine does |
| --- | --- |
| Push | sends one message and waits until it is accepted, again and again |
| Push 1000 at once | sends 1000 messages and waits once: one transaction, 1000 publishes then their confirms, or one bulk call |
| Take and confirm | takes one message and confirms it, from a queue filled before the clock starts |
| Both at once | that many goroutines push while as many take and confirm |

In this queue, the goroutines that take are the workers of one `Consume`. Messages are 100 bytes. Each loop ran three times for 3 seconds, with 1, 16 and 64 goroutines. The tables give the middle run in messages a second. The four ran one after the other within about an hour on 2026-12-11, on a machine that did nothing else.

The machine is a Google Cloud VM of the type used in the [benchmarks](benchmarks.md), with 4 AMD EPYC 7B13 cores and ext4 on a persistent disk. On that disk, syncing a file that keeps its length takes 0.45 ms with `fdatasync` and 1.1 ms with `fsync`. When the file grows, either takes 1.2 ms. Clients and servers shared the 4 cores.

| | Version | How it ran |
| --- | --- | --- |
| This queue | commit 36b54bb | WAL, one `*sql.DB` |
| RabbitMQ | 4.4.1 on Erlang 27.3.4.20 | one node with default settings, [amqp091-go](https://github.com/rabbitmq/amqp091-go) 1.17.0, one connection per producer and per consumer. Publishes are mandatory: the broker returns any message that reaches no queue |
| BullMQ | 6.7.10 with ioredis 6.1.0, on Redis 8.12.0 and Node 26.13.1 | one Redis with its append-only file on, snapshots off, and otherwise default settings. One Node process: one `Queue` that every loop adds to, and one `Worker` with concurrency matching the goroutine count of the others. Finished jobs are removed |
| honker | v0.6.0 | its extension loaded into mattn/go-sqlite3 1.14.48 by its own Go binding |

## Level 1: every message on the disk before the call returns

- **This queue**: `synchronous=FULL`, the default.
- **RabbitMQ**: a [quorum queue](https://www.rabbitmq.com/docs/quorum-queues), persistent messages, and the producer waits for the broker's confirm. Consumers confirm each message and hold one at a time (prefetch 1), as `Consume` with one worker does.
- **BullMQ**: Redis with `appendfsync always`.
- **honker**: its binding sets `synchronous=NORMAL` and has no option for another. For this table, a one-line change in the binding sets `FULL`.

| Messages a second | This queue | RabbitMQ, quorum queue | BullMQ, Redis `always` | honker, changed to `FULL` |
| --- | ---: | ---: | ---: | ---: |
| Push, 1 goroutine | 1,776 | 670 | 682 | 691 |
| Push, 16 | 11,548 | 5,540 | 5,116 | 580 |
| Push, 64 | 31,785 | 17,809 | 13,410 | 516 |
| Push 1000 at once | 104,794 | 40,252 | 18,227 | 24,695 |
| Take and confirm, 1 | 833 | 670 | 662 | 313 |
| Take and confirm, 16 | 5,436 | 5,708 | 4,159 | 306 |
| Take and confirm, 64 | 15,458 | 18,976 | 9,264 | 287 |
| Both at once, 1 | 511 | 416 | 368 | 220 |
| Both at once, 16 | 4,958 | 5,297 | 3,734 | 211 |
| Both at once, 64 | 12,930 | 12,944 | 6,990 | 135 |

What the rows say:

- **One goroutine pays for one disk sync per message, and the sync is not the same everywhere.** This driver syncs with `fdatasync`, as SQLite does when built for Linux the usual way. A reused WAL file keeps its length, giving the 0.45 ms sync. mattn/go-sqlite3, under honker, is built to call `fsync`, which also writes file timestamps: the 1.1 ms sync. Redis appends to a growing file: the 1.2 ms sync. All of these are equally safe, since `fdatasync` writes everything needed to read the data back.
- **With more goroutines, this queue, RabbitMQ and Redis all put many messages into one sync.** Here the driver's [group commit](../how-it-works/group-commit.md) does this. honker has nothing like it, so its numbers drop as you add goroutines: they take turns, and each still pays for its own sync.
- **By default, this queue writes each message's result on its own, and a worker takes its next message only after that write is on disk.** The write that takes messages takes as many as there are free workers. RabbitMQ's consumer sends its confirmation without waiting, because the protocol has no reply to it. A RabbitMQ consumer never learns when its confirmation is safe.
- **On this level, pushing 1000 at once is the fastest way in for all four.** Use it whenever messages come in groups.

## RabbitMQ the way it is usually run

Two things make RabbitMQ faster than the table above shows, and each has a price.

**Consumers that hold many messages.** With a prefetch of 100, the broker sends a consumer up to 100 messages ahead of its confirmations. RabbitMQ's documentation [recommends 100 to 300](https://www.rabbitmq.com/docs/confirms#channel-qos-prefetch-throughput). By default, `Consume` holds no messages ahead of its workers. It takes as many as it has free workers in one write, and writes each result on its own ([How fast](../queue-and-changes/queue.md#how-fast)). [`Prefetch(n)`](../queue-and-changes/queue.md#prefetch) lets it hold up to `n` more, taken ahead or with results not yet written, at the price below.

| Messages a second, 1 / 16 / 64 consumers | Take and confirm | Both at once |
| --- | ---: | ---: |
| This queue, `Consume` with 1, 16 and 64 workers | 833 / 5,436 / 15,458 | 511 / 4,958 / 12,930 |
| This queue, with `Prefetch(100)` | 19,040 / 21,967 / 25,632 | 805 / 10,415 / 18,108 |
| This queue, with `Prefetch(1000)` | 31,838 / 31,008 / 30,755 | 817 / 10,024 / 21,421 |
| RabbitMQ quorum queue, prefetch 1 | 670 / 5,708 / 18,976 | 416 / 5,297 / 12,944 |
| RabbitMQ quorum queue, prefetch 100 | 26,092 / 89,484 / 92,008 | 370 / 5,180 / 13,014 |

With prefetch 100 and 64 consumers, RabbitMQ empties a backlog 4.8 times as fast as with prefetch 1, and 6.0 times as fast as `Consume` without `Prefetch`. One consumer alone does 39 times as much. Held to the same 100 messages on both sides, RabbitMQ is 1.4, 4.1 and 3.6 times as fast as `Consume` with `Prefetch(100)`, with 1, 16 and 64 consumers. With 1000 held here, the gap is 0.8, 2.9 and 3.0 times. As in the first table, a RabbitMQ consumer sends confirmations without waiting for a reply to each. A steady flow is another matter: RabbitMQ gains nothing from prefetch there, and `Prefetch(100)` makes this queue 1.6, 2.1 and 1.4 times as fast, so with 100 held on both sides this queue moves a steady flow 2.2, 2.0 and 1.4 times as fast as RabbitMQ. All rows of the table come from the same run. The price: up to 100 messages sit with a consumer. If it dies, none are lost: they are handed out again. They also wait behind a slow handler while other consumers are idle, and more of them are handled twice. `Prefetch(100)` carries the same price for `Consume`. On this machine, it drained a backlog 23, 4.0 and 1.7 times as fast with 1, 16 and 64 workers, and each result is still on disk once written ([Prefetch](../queue-and-changes/queue.md#prefetch)).

**Classic queues.** RabbitMQ's documentation says [classic queues](https://www.rabbitmq.com/docs/classic-queues) are for cases where data safety is not a priority. One producer got 3,595 confirms a second on a disk where a sync takes at least 0.45 ms (at most 2,200 syncs a second). Those confirms did not each wait for a disk sync, so these numbers are not on level 1:

| Classic queue, 1 / 16 / 64 | Messages a second |
| --- | ---: |
| Push | 3,595 / 17,416 / 28,636 |
| Push 1000 at once | 66,956 |
| Take and confirm, prefetch 1 | 7,608 / 33,379 / 32,254 |
| Take and confirm, prefetch 100 | 56,483 / 74,123 / 57,027 |
| Both at once, prefetch 1 | 2,110 / 11,160 / 16,976 |

## Levels 2 and 3: without waiting for the disk

Here a call returns before the message reaches disk. The first two columns are on level 2: a program crash loses nothing. BullMQ's column is on level 3, the setting its guide recommends: a Redis crash can lose what it answered.

| Messages a second | This queue, `NORMAL` | honker, as it comes | BullMQ, Redis `everysec` (level 3) |
| --- | ---: | ---: | ---: |
| Push, 1 goroutine | 9,564 | 13,555 | 7,845 |
| Push, 16 | 43,420 | 12,557 | 30,296 |
| Push, 64 | 69,962 | 11,138 | 34,680 |
| Push 1000 at once | 115,913 | 26,617 | 24,935 |
| Take and confirm, 1 | 5,668 | 912 | 5,066 |
| Take and confirm, 16 | 20,494 | 1,088 | 16,267 |
| Take and confirm, 64 | 36,047 | 1,026 | 17,701 |
| Both at once, 1 | 3,699 | 927 | 5,269 |
| Both at once, 16 | 16,324 | 1,083 | 10,891 |
| Both at once, 64 | 26,624 | 1,071 | 11,709 |

honker had no failed call in any run: no `database is locked`. BullMQ's Node process used up to 83% of one core at this setting, so part of its limit here may be Node and not Redis. In the level 1 table it stayed under 55%.

### Why honker takes messages slowly

Before each claim, honker runs a statement that moves messages with no attempts left to its dead-message table (`claim_batch` in [honker_ops.rs](https://github.com/russellromney/honker/blob/350c3e596dfb88dd5cc0b8e0aba963817fbbf561/honker-core/src/honker_ops.rs)). That statement scans every ready message in the queue, so each claim costs more as more messages wait. Copies of both statements, timed on their own on one core of this machine:

| Messages waiting | The statement before the claim | The claim itself |
| ---: | ---: | ---: |
| 1 | 67 µs | 139 µs |
| 1,000 | 222 µs | 126 µs |
| 10,000 | 1.53 ms | 128 µs |

The take-and-confirm loop starts with thousands of messages waiting, so honker stays near 1,000 a second no matter how many goroutines run. With a short queue, it is several times faster.

## What each one gives you

| | This queue | RabbitMQ | BullMQ | honker |
| --- | --- | --- | --- | --- |
| Message on disk when push returns | yes, by default | yes, with a quorum queue and confirms | only with `appendfsync always` | not after a power loss |
| Nothing answered is lost on a program crash | yes | yes, with a quorum queue | not with `everysec` or Redis as released | yes |
| Confirmation on disk when it returns | yes | the consumer is not told | only with `appendfsync always` | not after a power loss |
| Message commits with your own write | yes | no | no | yes |
| Programs on other machines | no | yes | yes | no |
| Other processes on the same machine | yes, a waiting `Consume` sees their message within a second | yes | yes | yes, within milliseconds |
| Queue survives losing the machine | up to the last [replica](../backup/replication.md) upload | yes, with three or more nodes | up to what the replica received: Redis sends to replicas after answering | not on its own |
| Consumer takes many messages at once | yes, as many as `Consume` has free workers in one write, and up to `n` more with `Prefetch(n)` | yes | in the paid edition | yes |
| Routing, schedules, priorities | no | routing, one message to many queues, priorities | schedules, priorities, rate limits, jobs that wait for other jobs | priorities, schedules |
| Languages | Go | most | Node, Python, Go and more | Python, Node, Go and more |
| What you run beside your program | nothing | a broker | Redis holding every job in memory | nothing, but its Go binding needs cgo |

honker is more than a queue: it also has cross-process notifications and streams. It calls itself alpha software. This page compares only its queue.

## Which to choose

**This queue**, when the program is in Go, runs on one machine and already keeps its data in SQLite. Use it for work a request should not wait for: emails, webhooks, calls to other services. Messages commit with your data and are on disk when the call returns, with nothing new to run or back up.

**RabbitMQ**, when producers and consumers run on different machines or in different languages, when one message must reach several kinds of consumers, or when the queue must survive losing a machine without a gap.

**BullMQ**, when the program is in Node, already runs Redis, and needs schedules, rate limits and jobs that depend on jobs out of the box. Decide first what a lost job costs. Run Redis with `always` for the numbers in the first table, or run it with `everysec` and accept that a crash can lose the last seconds of jobs.

**honker**, when the program is not in Go, or when you want its notifications and streams, and the load is a few hundred messages a second.

## What these numbers do not say

- RabbitMQ ran as one node. In production, a quorum queue has three or more nodes on separate machines. Each publish then waits for the network too, and in return the queue survives losing a machine.
- BullMQ ran in one single-threaded Node process. Several processes can do more, up to what Redis does on its one thread. This page did not measure BullMQ's Go library or its PostgreSQL backend.
- Every server ran with default settings apart from the ones named above. Nobody tuned any of the four.
- The loops do nothing with a message. A handler that sends an email takes milliseconds, and then all four are faster than the work.
- The numbers were not checked against PerfTest, RabbitMQ's own load tool.

## Run it yourself

See [bench/queue/README.md](../../bench/queue/README.md) for the four programs, the scripts that build and run them, and how to read their output. The outputs behind these tables are in `bench/published/queue/`.
