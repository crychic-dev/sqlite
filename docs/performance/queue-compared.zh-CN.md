---
summary: '这个驱动的队列和 RabbitMQ、BullMQ、honker 在同一台机器上比：每种设置有多安全，同等安全下每秒多少条消息，各自保证什么，各自适合什么场合，数字是怎么测的'
description: '在同一台机器上比较本驱动的队列和 RabbitMQ、BullMQ、honker：安全性、每秒消息数和各自的承诺。'
audience: app
order: 3
translatedFrom: 4f7eb3654e53
read_when:
  - 在数据库里的队列、RabbitMQ 这样的 broker、BullMQ 这样放在 Redis 里的队列之间做选择
  - 被问到这个队列和 RabbitMQ、BullMQ、honker 或别的队列比怎么样
  - 改队列时可能动到这些数字，或者要重新发布它们
---

# 队列和 RabbitMQ、BullMQ、honker 放在一起比 {#the-queue-beside-rabbitmq-bullmq-and-honker}

后台任务总得有个地方放：放进一个 broker，放进 Redis，或者放进你已经在用的数据库里的一张表。这一页把这个驱动的[队列](../queue-and-changes/queue.zh-CN.md)和另外三家放在一起比：RabbitMQ（很多团队首先想到的 broker），[BullMQ](https://github.com/taskforcesh/bullmq)（很多 Node 程序放在 Redis 里的队列），[honker](https://github.com/russellromney/honker)（也把队列放在 SQLite 里）。四家在同一台机器上跑。下面说清每一家在每种设置下有多安全，给出每秒的消息数，再说各自适合什么场合。

## 先说结论 {#in-short}

- **同样安全时，这个队列和 RabbitMQ 是一个速度级别，不是处处更快：** 单条推送更多，取走在 1 个和 16 个 goroutine 时大约持平，64 个时更少，也比一次拿 100 条的 RabbitMQ 消费者少。
- **每条消息都落盘再返回时，一条一条推的话，这个队列每秒推进去的消息大约是 RabbitMQ quorum 队列或 BullMQ 的两倍**（1.8 到 2.7 倍）。取出来的在 1 个和 16 个 goroutine 时和 RabbitMQ 差不多，64 个时是它的 0.8 倍，64 个 goroutine 时是 BullMQ 的 1.7 倍。
- **BullMQ 按平常的跑法，是四家里最不安全的。** 用它的指南推荐的 Redis 设置时，Redis 崩溃可能丢掉它已经收下的任务。这个队列和 honker 在任何设置下，程序崩溃都不丢东西，RabbitMQ 的 quorum 队列也一样。见[下一节](#how-safe-each-setting-is)。
- **RabbitMQ 的消费者一次拿很多条时，清积压更快。** 两边每个消费者都拿着 100 条时，用 1、16、64 个消费者，RabbitMQ 清积压的速度分别是这个队列的 1.4、4.1 和 3.6 倍，而处理持续的流量，这个队列的速度分别是 RabbitMQ 的 2.2、2.0 和 1.4 倍。[`Prefetch`](../queue-and-changes/queue.zh-CN.md#prefetch) 就是 `Consume` 多拿的办法。两边的代价一样：最多那么多条压在一个消费者手里，排在慢的处理函数后面，别的消费者却闲着。见[下文](#rabbitmq-the-way-it-is-usually-run)。
- **RabbitMQ 和 BullMQ 能服务很多台机器上的程序。** 这个队列是一台机器上一个文件里的一张表。
- **放在数据库里的队列，消息能和你自己的写入一起提交。** 这个队列和 honker 都能做到，broker 和 Redis 做不到。
- **honker 加 goroutine 不会变快**：它的每次写入都要自己付一次提交。64 个 goroutine、用 honker 自己的设置时，这个队列每秒推的消息是它的 6 倍，取的是 35 倍。

## 每种设置有多安全 {#how-safe-each-setting-is}

这件事不先说清，速度没什么意义。这一页测到的设置分四档：

| 档 | 可能丢什么 | 谁在这一档 |
| --- | --- | --- |
| 1. 落盘了调用才返回 | 已经答复的一条都不丢，断电也不丢 | 这个队列的默认设置（`synchronous=FULL`）。RabbitMQ 用 quorum 队列加确认。BullMQ 在 Redis 设成 `appendfsync always` 时 |
| 2. 交给操作系统了调用才返回 | 程序崩溃什么都不丢。断电会丢最近的几次提交 | 这个队列设成 `synchronous=NORMAL`。honker，它没有别的设置 |
| 3. 每秒往盘上写一次 | 断电丢大约最后一秒。Redis 自己崩溃而且磁盘正忙的时候，最多丢两秒：这时 Redis 还没往文件里写任何东西就先答复了 | BullMQ 在 Redis 设成 `appendfsync everysec` 时，[BullMQ 的指南](https://docs.bullmq.io/guide/going-to-production)推荐的就是这个 |
| 4. 只有快照 | Redis 崩溃或断电时，丢掉上一次快照之后的所有东西，可能是好几分钟 | BullMQ 用出厂设置的 Redis |

**BullMQ 的数字要小心读。** 下面第一张表里它跑在第 1 档，这个设置 Redis 自己都说非常慢，很少有人这么跑。用它自己的指南推荐的设置时它在第 3 档，比这个队列和 honker 最快的设置还低一档：这两家用 `NORMAL` 时程序崩溃什么都不丢，Redis 用 `everysec` 时会丢。而出厂设置的 Redis 不开追加日志文件，在第 4 档。所以 BullMQ 第 1 档的数字要和别家第 1 档的数字比，它那些更快的数字要按实际情况读：更快是因为保证得更少。

这是 Redis 自己说的：`always` 时[在发出答复之前做一次写入和一次刷盘](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)，`everysec` 时可能丢一秒的数据。那两秒在它的源码里：文件的上一次刷盘还没结束时，Redis 把写入压住最多两秒，同时照常答复。

## 测了什么 {#what-was-measured}

四个循环，四家一样：

| 循环 | 一个 goroutine 做什么 |
| --- | --- |
| 推 | 发一条消息，等到它被收下，一遍一遍重复 |
| 一次推 1000 条 | 发 1000 条再等一次：一个事务，1000 次发布之后等它们的确认，或者一次批量调用 |
| 取加确认 | 取一条消息并确认它，队列在计时开始前就填好了 |
| 边推边取 | 这么多个 goroutine 推，同样多个取加确认 |

这个队列里取消息的 goroutine 就是一个 `Consume` 的 worker。消息 100 字节。每个循环跑 3 秒，跑三次，分别用 1、16、64 个 goroutine，表里是中间那次，单位是每秒消息数。四家在 2026-12-11 一家接一家跑，前后大约一个小时，机器上没有别的活。

机器是 Google Cloud 上的一台虚拟机，型号和[基准测试](benchmarks.zh-CN.md)用的一样：AMD EPYC 7B13 的 4 个核，持久盘上的 ext4。在这块盘上，文件长度不变时刷盘一次，用 `fdatasync` 是 0.45 ms，用 `fsync` 是 1.1 ms。文件变长了的话，两种都是 1.2 ms。客户端和服务端共用这 4 个核。

| | 版本 | 怎么跑的 |
| --- | --- | --- |
| 这个队列 | 提交 36b54bb | WAL，一个 `*sql.DB` |
| RabbitMQ | 4.4.1，Erlang 27.3.4.20 | 单节点，出厂设置，[amqp091-go](https://github.com/rabbitmq/amqp091-go) 1.17.0，每个生产者和每个消费者各用一条连接。发布带 mandatory 标记：消息到不了任何队列的话，broker 会把它退回来 |
| BullMQ | 6.7.10 加 ioredis 6.1.0，Redis 8.12.0，Node 26.13.1 | 一个 Redis，开了追加日志文件，关了快照，其余是出厂设置。一个 Node 进程：所有循环往同一个 `Queue` 里加，一个 `Worker`，它的并发数就是别家的 goroutine 数。完成的任务会删掉 |
| honker | v0.6.0 | 它自己的 Go 绑定把扩展加载进 mattn/go-sqlite3 1.14.48 |

## 第 1 档：每条消息都落盘再返回 {#level-1-every-message-on-the-disk-before-the-call-returns}

- **这个队列**：`synchronous=FULL`，默认值。
- **RabbitMQ**：[quorum 队列](https://www.rabbitmq.com/docs/quorum-queues)，持久消息，生产者等 broker 的确认。消费者逐条确认，一次只拿一条（prefetch 为 1），和只有一个 worker 的 `Consume` 一样。
- **BullMQ**：Redis 设成 `appendfsync always`。
- **honker**：它的绑定把 `synchronous=NORMAL` 写死了，没有选项可以改。为了这张表，把绑定改了一行，让它设成 `FULL`。

| 每秒消息数 | 这个队列 | RabbitMQ，quorum 队列 | BullMQ，Redis `always` | honker，改成 `FULL` |
| --- | ---: | ---: | ---: | ---: |
| 推，1 个 goroutine | 1,776 | 670 | 682 | 691 |
| 推，16 个 | 11,548 | 5,540 | 5,116 | 580 |
| 推，64 个 | 31,785 | 17,809 | 13,410 | 516 |
| 一次推 1000 条 | 104,794 | 40,252 | 18,227 | 24,695 |
| 取加确认，1 个 | 833 | 670 | 662 | 313 |
| 取加确认，16 个 | 5,436 | 5,708 | 4,159 | 306 |
| 取加确认，64 个 | 15,458 | 18,976 | 9,264 | 287 |
| 边推边取，1 个 | 511 | 416 | 368 | 220 |
| 边推边取，16 个 | 4,958 | 5,297 | 3,734 | 211 |
| 边推边取，64 个 | 12,930 | 12,944 | 6,990 | 135 |

这几行说明了什么：

- **一个 goroutine 每发一条消息就要付一次刷盘，而各家的刷盘并不一样。** 这个驱动用 `fdatasync` 刷盘，SQLite 在 Linux 上按常规方式编译时也是这样，而反复使用的 WAL 文件长度不变：这就是 0.45 ms 的那种刷盘。honker 底下的 mattn/go-sqlite3 编出来调的是 `fsync`，它还要写文件的时间戳：这就是 1.1 ms 的那种。Redis 是往一个不断变长的文件后面追加：这就是 1.2 ms 的那种。这几种一样安全，因为读回数据需要的东西 `fdatasync` 都会写下去。
- **goroutine 多了以后，这个队列、RabbitMQ 和 Redis 都能把很多条消息放进一次刷盘。** 在这里靠的是驱动的[合并提交](../how-it-works/group-commit.zh-CN.md)。honker 没有这样的东西，所以 goroutine 越多它的数字越低：大家轮流写，每个还是要付自己的那次刷盘。
- **不加设置时，这个队列每条消息的结果各写一次，结果落盘了，worker 才去取下一条。** 领消息的那次写入，空闲的 worker 有几个就领几条。RabbitMQ 的消费者把确认发出去就不等了：协议里没有对它的应答。所以 RabbitMQ 的消费者永远不知道自己的确认什么时候算安全。
- **在这一档，一次推 1000 条是四家各自最快的入队方式。** 消息成批来的时候都该这么用。

## RabbitMQ 平常的跑法 {#rabbitmq-the-way-it-is-usually-run}

有两件事能让 RabbitMQ 比上面那张表更快，每件都有代价。

**消费者一次拿很多条。** prefetch 为 100 时，broker 会在消费者确认之前先发给它最多 100 条。RabbitMQ 的文档[建议 100 到 300](https://www.rabbitmq.com/docs/confirms#channel-qos-prefetch-throughput)。不加设置时，这个队列的 `Consume` 不在 worker 之外多拿消息：空闲的 worker 有几个，就用一次写入领几条，每条的结果各写一次（[速度](../queue-and-changes/queue.zh-CN.md#how-fast)）。[`Prefetch(n)`](../queue-and-changes/queue.zh-CN.md#prefetch) 让它在这之外最多再拿 `n` 条，有的先拿着等 worker，有的处理完了结果还没写，代价见下文。

| 每秒消息数，1 / 16 / 64 个消费者 | 取加确认 | 边推边取 |
| --- | ---: | ---: |
| 这个队列，`Consume` 用 1、16、64 个 worker | 833 / 5,436 / 15,458 | 511 / 4,958 / 12,930 |
| 这个队列，加 `Prefetch(100)` | 19,040 / 21,967 / 25,632 | 805 / 10,415 / 18,108 |
| 这个队列，加 `Prefetch(1000)` | 31,838 / 31,008 / 30,755 | 817 / 10,024 / 21,421 |
| RabbitMQ quorum 队列，prefetch 1 | 670 / 5,708 / 18,976 | 416 / 5,297 / 12,944 |
| RabbitMQ quorum 队列，prefetch 100 | 26,092 / 89,484 / 92,008 | 370 / 5,180 / 13,014 |

prefetch 为 100、64 个消费者时，RabbitMQ 清积压的速度是 prefetch 为 1 时的 4.8 倍，是不加 `Prefetch` 的 `Consume` 的 6.0 倍。单独一个消费者是 39 倍。两边都只拿 100 条时，用 1、16、64 个消费者，RabbitMQ 的速度分别是加了 `Prefetch(100)` 的 `Consume` 的 1.4、4.1 和 3.6 倍。这边拿 1000 条的话，倍数是 0.8、2.9 和 3.0。和第一张表一样，RabbitMQ 的消费者把确认发出去，不逐个等应答。持续的流量是另一回事：RabbitMQ 在那里加了 prefetch 也没有变快，而 `Prefetch(100)` 让这个队列的速度分别变成 1.6、2.1 和 1.4 倍，所以两边都拿 100 条时，这个队列处理持续流量的速度是 RabbitMQ 的 2.2、2.0 和 1.4 倍。表里所有的行出自同一次运行。代价是：一个消费者手上最多放着 100 条消息。消费者死了它们不会丢，会重新发出去，但是别的消费者闲着的时候，它们得排在一个慢的处理函数后面等，被处理两次的消息也更多。`Prefetch(100)` 让一个 `Consume` 付同样的代价，在这台机器上，1、16、64 个 worker 时清积压的速度分别是不加设置时的 23 倍、4.0 倍和 1.7 倍，每个结果写完了照样在盘上（[Prefetch](../queue-and-changes/queue.zh-CN.md#prefetch)）。

**classic 队列。** RabbitMQ 的文档说 [classic 队列](https://www.rabbitmq.com/docs/classic-queues)适合数据安全不是首要考虑的场合。一个生产者每秒拿到了 3,595 个确认，而这块盘上一次刷盘至少 0.45 ms，也就是每秒最多刷 2,200 次。所以这些确认并不是每个都等了一次刷盘，这些数字不在第 1 档：

| classic 队列，1 / 16 / 64 | 每秒消息数 |
| --- | ---: |
| 推 | 3,595 / 17,416 / 28,636 |
| 一次推 1000 条 | 66,956 |
| 取加确认，prefetch 1 | 7,608 / 33,379 / 32,254 |
| 取加确认，prefetch 100 | 56,483 / 74,123 / 57,027 |
| 边推边取，prefetch 1 | 2,110 / 11,160 / 16,976 |

## 第 2 档和第 3 档：不等磁盘 {#levels-2-and-3-without-waiting-for-the-disk}

这里调用返回时消息还没到盘上。前两列在第 2 档：程序崩溃什么都不丢。BullMQ 那一列在第 3 档，也就是它的指南推荐的设置：Redis 崩溃可能丢掉它已经答复的东西。

| 每秒消息数 | 这个队列，`NORMAL` | honker，原样 | BullMQ，Redis `everysec`（第 3 档） |
| --- | ---: | ---: | ---: |
| 推，1 个 goroutine | 9,564 | 13,555 | 7,845 |
| 推，16 个 | 43,420 | 12,557 | 30,296 |
| 推，64 个 | 69,962 | 11,138 | 34,680 |
| 一次推 1000 条 | 115,913 | 26,617 | 24,935 |
| 取加确认，1 个 | 5,668 | 912 | 5,066 |
| 取加确认，16 个 | 20,494 | 1,088 | 16,267 |
| 取加确认，64 个 | 36,047 | 1,026 | 17,701 |
| 边推边取，1 个 | 3,699 | 927 | 5,269 |
| 边推边取，16 个 | 16,324 | 1,083 | 10,891 |
| 边推边取，64 个 | 26,624 | 1,071 | 11,709 |

honker 每一轮都没有失败的调用：没有出现 `database is locked`。BullMQ 的 Node 进程在这个设置下最多用到一个核的 83%，所以它在这里的上限有一部分可能是 Node，不是 Redis。在第 1 档那张表里它一直低于 55%。

### honker 取消息为什么慢 {#why-honker-takes-messages-slowly}

每次领取之前，honker 先跑一条语句，把重试次数用完的消息移到它的死信表里（[honker_ops.rs](https://github.com/russellromney/honker/blob/350c3e596dfb88dd5cc0b8e0aba963817fbbf561/honker-core/src/honker_ops.rs) 里的 `claim_batch`）。这条语句要把队列里所有可以领取的消息看一遍，所以等着的消息越多，一次领取就越贵。把这两条语句照抄出来，在这台机器的一个核上分开计时：

| 等着的消息 | 领取之前的那条语句 | 领取本身 |
| ---: | ---: | ---: |
| 1 | 67 µs | 139 µs |
| 1,000 | 222 µs | 126 µs |
| 10,000 | 1.53 ms | 128 µs |

取加确认这个循环开始时有几千条消息等着，所以不管多少个 goroutine，honker 在那里都停在每秒 1,000 条上下。队列短的时候它能快好几倍。

## 各家给你什么 {#what-each-one-gives-you}

| | 这个队列 | RabbitMQ | BullMQ | honker |
| --- | --- | --- | --- | --- |
| 推返回时消息已在盘上 | 是，原样就是 | 是，要用 quorum 队列加确认 | 只有 `appendfsync always` 时是 | 断电后不保证 |
| 程序崩溃时已答复的一条不丢 | 是 | 是，要用 quorum 队列 | `everysec` 时不是，出厂设置的 Redis 也不是 | 是 |
| 确认返回时确认已在盘上 | 是 | 消费者得不到通知 | 只有 `appendfsync always` 时是 | 断电后不保证 |
| 消息和你自己的写入一起提交 | 能 | 不能 | 不能 | 能 |
| 别的机器上的程序 | 不行 | 行 | 行 | 不行 |
| 同一台机器上别的进程 | 行，等着的 `Consume` 一秒内看到它们的消息 | 行 | 行 | 行，几毫秒内 |
| 机器没了队列还在 | 到[副本](../backup/replication.zh-CN.md)最后一次上传为止 | 在，要三个或更多节点 | 到副本已经收到的为止：Redis 是先答复再发给副本 | 它自己做不到 |
| 一个消费者一次取很多条 | 能，一个 `Consume` 一次写入领走和空闲 worker 一样多的消息，用 `Prefetch(n)` 时再多领最多 `n` 条 | 能 | 付费版能 | 能 |
| 路由、定时、优先级 | 没有 | 路由、一条消息发到多个队列、优先级 | 定时、优先级、限速、等别的任务完成再跑的任务 | 优先级、定时 |
| 语言 | Go | 大多数语言 | Node、Python、Go 等 | Python、Node、Go 等 |
| 程序旁边还要跑什么 | 什么都不用 | 一个 broker | 一个 Redis，所有任务都放在它的内存里 | 什么都不用，但它的 Go 绑定需要 cgo |

honker 不只是队列：它还有跨进程的通知和流。它说自己是 alpha 软件。这里只比了它的队列。

## 怎么选 {#which-to-choose}

**这个队列**：程序是 Go 写的，跑在一台机器上，数据本来就放在 SQLite 里。要做的是请求不该等的那些事：发邮件、调 webhook、调别的服务。你得到的是和数据一起提交、调用返回时已在盘上的消息，而且不用多跑一样东西，也不用多备份一样东西。

**RabbitMQ**：生产者和消费者在不同的机器上，或者用不同的语言。一条消息要送到好几种消费者手里。或者机器坏了队列也不能断档。

**BullMQ**：程序是 Node 写的，本来就跑着一个 Redis，想要现成的定时、限速和互相依赖的任务。先想清楚丢一个任务的代价：要么 Redis 用 `always`，速度就是第一张表里的数字。要么用 `everysec`，接受一次崩溃可能丢掉最后几秒的任务。

**honker**：程序不是 Go 写的，或者你想要它的通知和流，而且负载是每秒几百条消息。

## 这些数字没有说明什么 {#what-these-numbers-do-not-say}

- RabbitMQ 是单节点跑的。生产环境里 quorum 队列有三个或更多节点，在不同的机器上：那时每次发布还要等网络，换来的是坏一台机器队列还在。
- BullMQ 跑在一个 Node 进程里，它只有一个线程。多开几个进程能做得更多，上限是 Redis 那一个线程能做的。BullMQ 的 Go 库和它的 PostgreSQL 后端没有测。
- 每个服务端用的都是出厂设置，上面点了名的那几项除外。四家都没有人调优。
- 这些循环拿到消息什么都不做。一个发邮件的处理函数要几毫秒，那时四家都比活本身快。
- 这些数字没有用 RabbitMQ 自己的压测工具 PerfTest 核对过。

## 自己跑一遍 {#run-it-yourself}

四个程序、编译和运行它们的脚本、怎么读它们的输出，都在 [bench/queue/README.md](../../bench/queue/README.md) 里。这些表背后的原始输出在 `bench/published/queue/`。
