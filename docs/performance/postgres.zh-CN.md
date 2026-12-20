---
summary: '一台服务器上的 Go 程序，SQLite 和 PostgreSQL 性能对比：在同一台机器、同样的持久性下实测读、写、事务、全表扫描和联表，哪边快、快多少、为什么，以及什么时候选哪个'
description: '比较一台服务器上 Go 程序用 SQLite 和 PostgreSQL 的表现：在同一台机器、同样的持久性下测读、写、事务和连接查询。'
audience: app
order: 2
translatedFrom: ff434f80a1e5
read_when:
  - 给 Go 程序在 SQLite 和 PostgreSQL 之间做选择
  - 被问到 SQLite 是不是比 PostgreSQL 快，或者这个驱动和 Postgres 比怎么样
  - 改了可能影响这些数字的东西，或者要重新测
---

# SQLite 和 PostgreSQL 性能对比：从 Go 实测 {#sqlite-vs-postgresql-performance-measured-from-go}

SQLite 比 PostgreSQL 快吗？对一台服务器上的 Go 程序来说，大多数地方是，少数地方不是。我们在一台 4 核机器上，用同样的数据跑同样的负载，一边是这个驱动，一边是通过 [pgx](https://github.com/jackc/pgx) 连的 PostgreSQL 18，两边都设成提交返回了就不丢（另外又按两边更快、断电可能丢最后几次提交的设置各测了一遍）。这篇给出数字、各自赢在哪、为什么，以及什么时候选哪个。

## 结论 {#in-short}

- **按主键读一行，一次一个快 13 倍，多个 goroutine 一起读快 5 到 7 倍。** SQLite 读一行 3.8 µs，PostgreSQL 51 µs。每条发给 PostgreSQL 的查询都要去另一个进程走一趟再回来，SQLite 就在你自己的进程里读。连 PostgreSQL 自带的 C 写的压测工具，在这台机器上单个客户端读一行也要等 36 µs。
- **语句多或行多的活快 1.6 到 12 倍。** 一个插 421 行的事务快 7.5 倍，返回 400 行的查询快 2 倍，读 10 万行快 1.6 倍。
- **调用返回前已经落盘的写入，两边差不多。** 两边都在等磁盘同步，大部分时间花在这上面。1 个 goroutine 时 SQLite 快 1.2 倍，8 个时打平，64 个时快 1.65 倍（每秒插入 48,700 行对 29,500 行）。一个新数据库文件刚开始的那一阵，PostgreSQL 最多快 2.9 倍（见[下文](#a-new-database-file)）。
- **断电可能丢最后几次提交的写入，SQLite 快 1.2 到 5 倍。** 64 个 goroutine 时 SQLite 每秒插入 25.8 万行，PostgreSQL 5.3 万行。8 个读者旁边的 1 个写者，写入的行数是 4 倍。
- **带 GROUP BY 的联表查询 PostgreSQL 更快**，快 1.33 倍。两边用的是同一个查询计划，PostgreSQL 执行得更快。
- **有些事 PostgreSQL 能做，SQLite 做不了**：多台机器通过网络写同一个数据库，机器挂了副本自动顶上，很长的写事务同时跑。需要这些的话，速度说了不算。

## 同样的持久性指什么 {#what-the-same-durability-means}

两边对一次提交的承诺一样，比速度才有意义。我们测了两组：

| 组 | 这个驱动 | PostgreSQL | 断电会丢什么 |
| --- | --- | --- | --- |
| 已落盘 | `sqlite.Open("app.db")`：WAL，`synchronous=FULL`（默认） | `synchronous_commit=on`（默认） | 已经返回的提交一个都不丢 |
| 已交给操作系统 | `synchronous=NORMAL`（`sqlite.Open("file:app.db?_pragma=synchronous(NORMAL)")`） | `synchronous_commit=off` | 最后几次提交。程序崩溃时 SQLite 什么都不丢。PostgreSQL 服务器崩溃时，可能丢掉大约最后 0.6 秒的提交。两边都不会损坏 |

在 Linux 上两边都用 `fdatasync` 同步，PostgreSQL 保持 `fsync=on` 和 `full_page_writes=on`。测试程序计时前会在每个连接池的连接上检查这个设置。

## 已落盘：FULL 对 synchronous_commit=on {#on-disk-full-against-synchronous_commiton}

每格是 8 轮的中位数，给出每次操作的时间，括号里换算成每秒次数。最后一列是快的一边快几倍。

| 负载 | SQLite | PostgreSQL | 谁快 |
| --- | --: | --: | --- |
| 按主键读一行，1 个 goroutine | 3.85 µs（26 万/秒） | 51.4 µs（1.95 万/秒） | SQLite 13 倍 |
| 按主键读一行，8 个 goroutine | 2.37 µs（42.2 万/秒） | 13.7 µs（7.3 万/秒） | SQLite 5.8 倍 |
| 按主键读一行，64 个 goroutine | 2.52 µs（39.7 万/秒） | 12.5 µs（8 万/秒） | SQLite 5.0 倍 |
| 插入一行，1 个 goroutine | 428 µs（2,340/秒） | 512 µs（1,960/秒） | SQLite 1.2 倍 |
| 插入一行，8 个 goroutine | 116 µs（8,630/秒） | 122 µs（8,210/秒） | 差不多 |
| 插入一行，64 个 goroutine | 20.5 µs（48,700/秒） | 33.9 µs（29,500/秒） | SQLite 1.65 倍 |
| 一个事务写 1 个用户、20 篇文章、400 条评论 | 2.87 ms | 21.5 ms | SQLite 7.5 倍 |
| 按邮箱找一个用户和它的文章、评论（400 行） | 452 µs | 884 µs | SQLite 2.0 倍 |
| 读一张表的全部 10 万行 | 32.6 ms | 53.6 ms | SQLite 1.6 倍 |
| 1 万用户联 10 万帖子，GROUP BY，ORDER BY | 2.83 ms | 2.13 ms | **PostgreSQL 1.33 倍** |
| 8 个 goroutine 按主键读，同时 1 个插入：读 | 2.05 µs（48.8 万/秒） | 14.6 µs（6.8 万/秒） | SQLite 7.1 倍 |
| 同上：写者 | 1,460 次写/秒 | 1,590 次写/秒 | 差不多 |

## 已交给操作系统：NORMAL 对 synchronous_commit=off {#handed-to-the-os-normal-against-synchronous_commitoff}

| 负载 | SQLite | PostgreSQL | 谁快 |
| --- | --: | --: | --- |
| 按主键读一行，1 个 goroutine | 3.84 µs（26 万/秒） | 50.3 µs（1.99 万/秒） | SQLite 13 倍 |
| 按主键读一行，8 个 goroutine | 2.14 µs（46.7 万/秒） | 13.5 µs（7.4 万/秒） | SQLite 6.3 倍 |
| 按主键读一行，64 个 goroutine | 2.55 µs（39.3 万/秒） | 12.9 µs（7.8 万/秒） | SQLite 5.1 倍 |
| 插入一行，1 个 goroutine | 38.2 µs（26,200/秒） | 51.1 µs（19,600/秒） | SQLite 1.34 倍 |
| 插入一行，8 个 goroutine | 13.2 µs（75,500/秒） | 15.3 µs（65,200/秒） | SQLite 1.16 倍 |
| 插入一行，64 个 goroutine | 3.87 µs（258,000/秒） | 18.9 µs（53,000/秒） | SQLite 4.9 倍 |
| 一个事务写 1 个用户、20 篇文章、400 条评论 | 1.68 ms | 20.3 ms | SQLite 12 倍 |
| 按邮箱找一个用户和它的文章、评论（400 行） | 455 µs | 885 µs | SQLite 1.95 倍 |
| 读一张表的全部 10 万行 | 32.6 ms | 53.4 ms | SQLite 1.6 倍 |
| 1 万用户联 10 万帖子，GROUP BY，ORDER BY | 2.85 ms | 2.12 ms | **PostgreSQL 1.35 倍** |
| 8 个 goroutine 按主键读，同时 1 个插入：读 | 2.50 µs（40 万/秒） | 15.5 µs（6.5 万/秒） | SQLite 6.2 倍 |
| 同上：写者 | 28,100 次写/秒 | 7,030 次写/秒 | SQLite 4.0 倍 |

两种设置下读的开销一样，本该如此：这个设置只改变提交要等什么。

## 新的数据库文件 {#a-new-database-file}

程序在最后一个连接关掉之后再打开数据库，SQLite 会新建一个 WAL 文件，这个文件随每次提交变长，直到大约 1,000 页。在 Linux 上，同步一个变长了的文件还要把新长度也写下去，所以更慢：这块盘上同步一个长度不变的文件大约 0.45 ms，变长了的大约 1.2 ms。第一次 checkpoint 之后，提交从 WAL 开头覆盖着写，文件不再变长。PostgreSQL 的每个 WAL 文件都是先建成完整大小再写，所以没有这笔开销。

上面的表里，每个 SQLite 文件开始时 WAL 就已经是这个大小，也就是前一千次左右提交之后的样子。如果改测新文件，用 `synchronous=FULL`，每次大约跑一秒：

| 负载 | SQLite，新文件 | PostgreSQL | 谁快 |
| --- | --: | --: | --- |
| 插入一行，1 个 goroutine | 1.48 ms | 540 µs | PostgreSQL 2.7 倍 |
| 插入一行，8 个 goroutine | 368 µs | 126 µs | PostgreSQL 2.9 倍 |
| 插入一行，64 个 goroutine | 37.4 µs | 33.1 µs | PostgreSQL 1.13 倍 |
| 8 个读者加 1 个写者：写者 | 516 次写/秒 | 1,600 次写/秒 | PostgreSQL 3.1 倍 |

1 个 goroutine 时，这大约是程序启动后的前 1,000 次提交，在这里约 1.5 秒。用 `NORMAL` 不用等同步，新文件几乎没有额外开销。

## 为什么 {#why}

### 每条查询一次往返 {#a-round-trip-per-query}

PostgreSQL 是个服务器。每条查询从你的程序经过 socket 到 PostgreSQL 的一个进程，那个进程醒来、执行、把结果写回来，然后你的 goroutine 再醒来。在这台机器上，这一趟每条查询要 35 到 50 µs 左右，而查询本身只要几微秒。SQLite 在你的程序里面跑：按主键读一行就是一次函数调用，3.8 µs。

这一趟每条语句都要走，所以语句越多差距越大：

- 一个插 421 行的事务，对 PostgreSQL 是 420 多次往返：21.5 ms 对 2.9 ms。
- 返回 400 行的查询是一次往返，加上这些行的编码和解码：2 倍。
- 按主键读一行几乎全是往返：13 倍。

goroutine 多了能藏住一部分往返，因为一条查询在路上时 PostgreSQL 可以处理别的，差距就缩到 5、6 倍。客户端和服务器还共用这 4 个核：PostgreSQL 每个连接一个进程，再加上 pgx 和 `database/sql` 的活，都要占 CPU，SQLite 不需要这些。PostgreSQL 自带的 C 写的 `pgbench`，1 个客户端每秒读 27,600 行，8 个客户端 123,000 行，Go 通过 pgx 是 19,500 和 73,000 行。所以 pgx 和 `database/sql` 占了一部分，但不是大头。

在同一台机器上改走 TCP 而不是 unix socket，PostgreSQL 的读和事务又多花 20% 到 40%。跨两台机器，这一趟还要更长。

### 一个文件一个写者，对行锁 {#one-writer-per-file-against-row-locks}

SQLite 一个文件同一时刻只让一个事务写。这个驱动把同一个文件的写者排好队，把排队等着的自动提交写入合成一次提交，所以 64 个 goroutine 共用一次同步（见 [group-commit.zh-CN.md](../how-it-works/group-commit.zh-CN.md)）。PostgreSQL 让很多事务同时写，每个只锁自己改的行，一起到达的提交也会共用一次 WAL 同步。

短的写入，两边最后都在等同一件事，也就是磁盘同步，所以数字接近。用 `NORMAL` 时不等同步，开销在 CPU 上：这个驱动一次提交带很多行，PostgreSQL 每行还是一次往返加一次提交。64 个 goroutine 时的 4.9 倍就是这么来的。

这些负载没测到的，是耗时长的写事务，比如先读、再调别的服务、然后写。在 SQLite 里它从头到尾拿着写锁，这个文件的其他写者都得等。在 PostgreSQL 里，改别的行的事务照常进行。如果你的写入是这样的，看 [database-is-locked.zh-CN.md](../guides/database-is-locked.zh-CN.md) 怎么把写事务写短，或者选 PostgreSQL。

### 查询计划和执行 {#the-query-planner-and-the-executor}

带 GROUP BY 的联表查询，两边选了同一个计划：扫描用户，再通过 `posts.user_id` 上的索引找每个用户的帖子。PostgreSQL 的执行器跑得快 1.33 倍。差距有一部分来自这个驱动的引擎：SQLite 的 C 编译成 Go 汇编，比同样的 C 按本机编译最多多做 21% 的活（见 [benchmarks.zh-CN.md](benchmarks.zh-CN.md#against-sqlite-in-c)）。对大的分析查询，PostgreSQL 还有并行查询、更多的联表方式和更细的统计信息。这些这里没有测。

## 什么时候选哪个 {#when-to-choose-which}

这些情况选 SQLite 加这个驱动：

- 程序跑在一台服务器上，或者同一时刻只有一台。
- 一个请求要发很多条小查询：一个页面发 20 条查询，用 PostgreSQL 光往返就要 1 ms 左右，用 SQLite 几乎为零。
- 大部分活是读。
- 不想再运维一个数据库服务器（安装、升级、加固）。备份就是一个文件（见 [replication.zh-CN.md](../backup/replication.zh-CN.md)）。

这些情况选 PostgreSQL：

- 多台机器上的程序写同一份数据。
- 需要机器挂了副本自动顶上。这个驱动负责备份数据库，不做自动切换（见 [philosophy.zh-CN.md](../start/philosophy.zh-CN.md)）。
- 写事务很长，而且很多同时跑。
- 主要是在大表上跑大报表，它的查询计划和并行查询能帮上忙。
- 需要只有它有的东西：按用户的角色和权限，PostGIS 这类扩展，跨机器的 `LISTEN/NOTIFY`。

如果一个 SQLite 文件跟不上你的写入，[scaling.zh-CN.md](../guides/scaling.zh-CN.md) 讲了限制在哪、该怎么办。

## 怎么测的 {#how-it-was-measured}

机器是一台 Google Cloud VM（t2d-standard-4）：AMD EPYC 7B13 的 4 个核，16 GB 内存，100 GB 的 persistent disk，ext4，Ubuntu 26.04.1，Linux 7.0.0-1018-gcp。这台机器上系统调用很慢，所以凡是跨进程、碰文件的事，都比在台式机上贵。程序和 PostgreSQL 跑在同一台机器上，共用它的核。没有跑别的东西。

| | 版本和设置 |
| --- | --- |
| 这个驱动 | 本页所在的 commit，Go 1.27.4，SQLite 3.54.1。用 `sqlite.Open` 打开：WAL，连接池最多 128 个连接，每个连接 2 MB 页缓存 |
| PostgreSQL | Ubuntu 软件包里的 18.7。相对 Ubuntu 默认配置改了：`shared_buffers=4GB`（内存的四分之一），`effective_cache_size=12GB`。保持原样：`max_connections=100`，`fsync=on`，`full_page_writes=on`，`wal_sync_method=fdatasync`，`commit_delay=0`，`max_wal_size=1GB`，`io_method=worker`。通过 unix socket 连接 |
| pgx | v5.13.0，通过 `database/sql`（`github.com/jackc/pgx/v5/stdlib`），连接池最多 64 个连接，全部保持打开，每条语句都预编译 |

两边的连接池都按各自文档对这种负载的建议给：`sqlite.Open` 自己配好，PostgreSQL 给最多 64 个 goroutine 每个一个连接。如果改成 9 个连接（常用公式：每核两个加每块盘一个），读一样，64 个 goroutine 插入时 `synchronous_commit=on` 慢 3 倍，`off` 快 1.2 倍。

两边的表和数据一样。列类型取对应的（`INTEGER` 对 `BIGINT`，`REAL` 对 `DOUBLE PRECISION`，标志位 `INTEGER` 对 `BOOLEAN`），两边都没有外键：驱动让 SQLite 的外键保持关闭，PostgreSQL 有的话会检查。填完数据后，PostgreSQL 跑了 `VACUUM ANALYZE`，SQLite 跑了 `ANALYZE`。每个负载都会检查读到的内容。

| 负载 | 一次操作是 |
| --- | --- |
| 按主键读一行 | 从 10 万行里按主键 `SELECT` 一行，预编译 |
| 插入一行 | 1、8 或 64 个 goroutine 各做一次自动提交的 `INSERT`，每次插进一张新表。每次都等提交完成才返回 |
| 一个用户的事务 | 一个事务插入 1 个用户、20 篇文章、400 条评论，用 [go-sqlite-bench](https://github.com/cvilsmeier/go-sqlite-bench) 的表结构和索引 |
| 按邮箱找用户 | 两个 `LEFT JOIN`，400 行，共 100 个用户 |
| 读全部行 | 4 列的 10 万行全部读出，每列都读 |
| 联表分组 | 1 万用户联 10 万帖子，返回 250 行 |
| 读者和写者 | 8 个 goroutine 按主键读，另一个不停地插入 |

四种设置轮流跑，每轮每种设置把所有负载各跑一遍，每轮从下一种设置开始，一共 8 轮。每次跑在 Go 预热之后大约一秒。连接池的连接在开始计时前就打开了。表里是 benchstat 给的中位数，它的 95% 置信区间大多数格在 10% 以内，并发的格在 25% 以内。

原始输出，连同两边报告的每个设置，在 [bench/published/postgres/](../../bench/published/postgres/)：`linux-amd64.txt`（上面的表），`linux-amd64-new-wal.txt`（新文件），`linux-amd64-tcp.txt`（TCP 对 unix socket），`linux-amd64-pool9.txt`（9 个连接的池），`linux-amd64-pgbench.txt`（`pgbench` 和联表查询的计划）。

## 自己再跑一遍 {#run-it-again}

需要在同一台机器上跑着 PostgreSQL，以及一个能建数据库的角色。测试程序自己建名为 `lsbench_*` 的数据库，启动时先把它们删掉。

```sh
cd bench
CGO_ENABLED=0 go test -c -o postgres/postgres.test ./postgres
# 四种设置跑 8 轮，然后出表
postgres/run.sh out.txt 8 sqlite-full,sqlite-normal,pg-sync,pg-async
go run golang.org/x/perf/cmd/benchstat -col /db out.txt
```

`PGBENCH_SOCKET` 和 `PGBENCH_TCP` 是服务器的 pgx 连接串（默认 `host=/var/run/postgresql` 和 `host=127.0.0.1 port=5432 sslmode=disable`），需要密码时用 `PGPASSWORD`。`pgtcp-sync` 和 `pgtcp-async` 是走 TCP 的两种设置。`PGBENCH_POOL=9` 设置 PostgreSQL 的连接池大小，`PGBENCH_WAL=new` 让每个 SQLite 文件的 WAL 保持全新。列表后面的参数传给测试程序，比如 `-test.bench Insert`。
