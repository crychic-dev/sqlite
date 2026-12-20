---
summary: '驱动和 mattn/go-sqlite3（cgo）、modernc.org/sqlite、ncruces/go-sqlite3 比有多快（linux/amd64 和 darwin/arm64），许多写入者同时写时有多少写入会报 database is locked（linux、Windows x64 和 Arm），和 C 版 SQLite 的比较，复制的代价，以及这些数字是怎么测的'
description: '看这个驱动和 mattn、modernc、ncruces 的驱动比有多快，以及并发写入有多少会报 database is locked。'
audience: app
order: 1
translatedFrom: fc4c8c58ff2b
read_when:
  - 被问到驱动有多快，或者和别的驱动比怎么样
  - 改了查询或提交路径上的东西，要重新测量
  - 发布数字
---

# Go SQLite 驱动基准测试：mattn、modernc、ncruces {#go-sqlite-driver-benchmarks-mattn-modernc-ncruces}

测试内容、设置和运行方法见 [bench/README.md](../../bench/README.md)。简单说：WAL，`synchronous=NORMAL`（`InsertParallelFull` 用 `FULL`），每个基准一个 `*sql.DB`，每次用自己的新文件，所有驱动都核对过相同的设置。有几项照搬 [cvilsmeier/go-sqlite-bench](https://github.com/cvilsmeier/go-sqlite-bench)，每一项都核对读出来的结果。各驱动轮流跑，每轮每个基准各跑一次，每轮换下一个驱动先跑，这样机器上的其他负载对大家的影响一样。每格是各轮的中位数，`±` 是它的 95% 置信区间。每行最好的那个，区间和别的驱动都不重叠时才加粗。表格由 `bench/cmd/benchrun` 从 `bench/published/` 生成，不手写。

| 驱动 | 版本 | 构建方式 |
| --- | --- | --- |
| 本驱动 | 见每节的提交 | C 编译成 Go 汇编，`CGO_ENABLED=0` |
| mattn/go-sqlite3 | v1.14.52 | cgo |
| modernc.org/sqlite | v1.61.1 | C 翻译成 Go |
| ncruces/go-sqlite3 | v0.36.0 | SQLite 先编成 wasm，再由 wasm2go 翻译成 Go |

## linux/amd64 {#linuxamd64}

一台 Google Cloud 虚拟机（t2d-standard-4），AMD EPYC 7B13，4 个核，每核一个线程。它上面系统调用很慢（`getppid` 要 415 ns），所以凡是加锁、写文件的操作都比台式机贵。磁盘是虚拟机的持久磁盘：一次带 fsync 的提交约 1.2 ms。

### 单线程 {#one-thread}

`GOMAXPROCS=1`，绑在一个核上。并发场景的 goroutine 在上面轮流跑。

<!-- bench:linux-amd64-1thread -->
提交 `1a16efb`，Go 1.27.4，AMD EPYC 7B13，Linux 7.0.0-1018-gcp x86_64，GOMAXPROCS 1，共 1 个线程，2026-12-17。取 6 轮的中位数，± 是它的 95% 置信区间。负载（1、5、15 分钟）开始前 0.34 0.13 0.05，结束后 1.22 1.26 0.90。

每次操作的耗时，越低越好：

| 基准 | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| Insert | 23.0 µs ±12% | 22.7 µs ±3% | 25.7 µs ±1% | 23.6 µs ±1% |
| InsertTx | **1.44 ms** ±1% | 1.60 ms ±1% | 2.13 ms ±2% | 1.81 ms ±4% |
| Point | **3.86 µs** ±1% | 7.34 µs ±1% | 9.24 µs ±1% | 7.02 µs ±1% |
| Scan | **34.5 ms** ±8% | 82.4 ms ±1% | 76.4 ms ±2% | 54.0 ms ±0% |
| Aggregate | 2.84 ms ±1% | 2.83 ms ±1% | 4.77 ms ±0% | 4.75 ms ±3% |
| PointParallel | **3.81 µs** ±3% | 7.27 µs ±1% | 9.16 µs ±1% | 7.09 µs ±1% |
| InsertParallel/g=1 | 22.9 µs ±1% | 22.6 µs ±1% | 25.8 µs ±3% | 23.9 µs ±1% |
| InsertParallel/g=8 | 23.1 µs ±1% | 21.7 µs ±13% | 25.6 µs ±5% | 24.6 µs ±1% |
| InsertParallel/g=64 | **21.1 µs** ±1% | **21.1 µs** ±9% | 29.9 µs ±6% | 29.1 µs ±6% |
| InsertParallelFull/g=1 | 1.18 ms ±5% | 1.19 ms ±8% | 1.22 ms ±10% | 1.22 ms ±9% |
| InsertParallelFull/g=8 | **299 µs** ±9% | 2.54 ms ±48% | 2.87 ms ±13% | 1.22 ms ±7% |
| InsertParallelFull/g=64 | **28.3 µs** ±8% | 3.87 ms ±31% | 9.18 ms ±70% | 1.34 ms ±10% |
| DirectPoint | **3.63 µs** ±2% | 12.1 µs ±1% | 16.3 µs ±1% | 13.4 µs ±2% |
| DirectReadTx | **9.96 µs** ±4% | 31.3 µs ±2% | 44.3 µs ±2% | 39.9 µs ±2% |
| DirectInsert | **22.9 µs** ±1% | 25.9 µs ±2% | 31.2 µs ±3% | 29.6 µs ±2% |
| DirectWriteTx | **24.1 µs** ±0% | 28.4 µs ±1% | 35.0 µs ±1% | 32.2 µs ±2% |
| Real/insert | **1.55 ms** ±1% | 1.74 ms ±2% | 2.21 ms ±1% | 2.06 ms ±1% |
| Real/query | **471 µs** ±31% | 859 µs ±1% | 1.10 ms ±1% | 821 µs ±1% |
| Many/n=10 | **8.78 µs** ±1% | 16.2 µs ±1% | 17.5 µs ±0% | 14.0 µs ±2% |
| Many/n=100 | **58.8 µs** ±3% | 105 µs ±1% | 102 µs ±1% | 80.7 µs ±1% |
| Many/n=1000 | **570 µs** ±8% | 990 µs ±1% | 946 µs ±1% | 767 µs ±1% |
| Large/size=50k | 2.25 ms ±1% | **2.05 ms** ±3% | 2.36 ms ±2% | 2.28 ms ±1% |
| Large/size=200k | 8.93 ms ±2% | 8.15 ms ±10% | 9.09 ms ±4% | 9.11 ms ±2% |
| Readers/g=2 | **34.5 ms** ±2% | 81.8 ms ±2% | 78.3 ms ±2% | 54.8 ms ±1% |
| Readers/g=4 | **34.6 ms** ±1% | 82.9 ms ±2% | 78.2 ms ±3% | 54.8 ms ±0% |
| Readers/g=8 | **34.8 ms** ±3% | 83.3 ms ±3% | 79.3 ms ±2% | 55.2 ms ±1% |
| ReadWrite | **2.74 µs** ±6% | 4.21 µs ±9% | 6.69 µs ±4% | 8.14 µs ±2% |
| Like | 9.19 ms ±2% | **8.83 ms** ±2% | 18.5 ms ±0% | 20.8 ms ±1% |
| NameIndex | **5.91 µs** ±3% | 9.00 µs ±4% | 10.9 µs ±1% | 9.71 µs ±4% |
| 几何平均 | 196 µs | 358 µs | 441 µs | 353 µs |

速率，越高越好：

| 基准 | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| Large/size=50k | 2222 MB/s ±1% | **2440 MB/s** ±3% | 2122 MB/s ±2% | 2191 MB/s ±1% |
| Large/size=200k | 2240 MB/s ±2% | 2455 MB/s ±9% | 2199 MB/s ±4% | 2195 MB/s ±2% |
| ReadWrite | 5986 writes/s ±30% | 3827 writes/s ±33% | 8072 writes/s ±28% | 5119 writes/s ±15% |

每次操作的内存分配次数，越低越好：

| 基准 | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| Insert | **5** | 6 | 7 | **5** |
| InsertTx | 5.50k | 6.51k | 7.50k | **4.76k** |
| Point | **15** | 19 | 31 | 18 |
| Scan | **400k** | 800k | 800k | **400k** |
| Aggregate | **1.01k** | 2.00k | 2.01k | **1.01k** |
| PointParallel | **14** | 18 | 30 | 18 |
| InsertParallel/g=1 | **5** | **5** | 6 | **5** |
| InsertParallel/g=8 | **5** | 6 | 7 | 6 |
| InsertParallel/g=64 | **5** | 6 | 7 | 7 |
| InsertParallelFull/g=1 | **4** | 5 | 6 | 5 |
| InsertParallelFull/g=8 | 9 | **6** | 7 | 15 |
| InsertParallelFull/g=64 | **10** | 18 | 48 | 104 |
| DirectPoint | **13** | 34 | 30 | 20 |
| DirectReadTx | **62** | 131 | 115 | 85 |
| DirectInsert | **4** | 8 | 7 | 7 |
| DirectWriteTx | **12** | 22 | 17 | 14 |
| Real/insert | 4.21k | 4.63k | 5.04k | **2.95k** |
| Real/query | **4.41k** | 7.90k | 7.93k | 4.44k |
| Many/n=10 | **58** | 78 | 90 | 67 |
| Many/n=100 | **508** | 708 | 720 | 517 |
| Many/n=1000 | **5.75k** | 8.50k | 8.51k | 5.76k |
| Large/size=50k | **408** | 608 | 620 | 417 |
| Large/size=200k | **408** | 608 | 620 | 417 |
| Readers/g=2 | **400k** | 800k | 800k | **400k** |
| Readers/g=4 | **400k** | 800k | 800k | **400k** |
| Readers/g=8 | **400k** | 800k | 800k | **400k** |
| ReadWrite | **15** | 19 | 31 | 19 |
| Like | **10** | 12 | 18 | 12 |
| NameIndex | **13** | 14 | 21 | 14 |

<!-- /bench:linux-amd64-1thread -->

### 全部 4 个核 {#all-4-cores}

机器上没有别的任务。只跑用多个 goroutine 的场景。

<!-- bench:linux-amd64-4threads -->
提交 `1a16efb`，Go 1.27.4，AMD EPYC 7B13，Linux 7.0.0-1018-gcp x86_64，GOMAXPROCS 4，共 4 个线程，2026-12-17。取 12 轮的中位数，± 是它的 95% 置信区间。负载（1、5、15 分钟）开始前 0.45 1.02 0.84，结束后 2.34 2.18 1.72。

每次操作的耗时，越低越好：

| 基准 | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| PointParallel | **1.33 µs** ±46% | 2.03 µs ±19% | 3.44 µs ±2% | 2.05 µs ±1% |
| InsertParallel/g=1 | 23.1 µs ±0% | 22.9 µs ±0% | 24.4 µs ±1% | 23.0 µs ±1% |
| InsertParallel/g=8 | **9.80 µs** ±5% | 21.8 µs ±7% | 25.6 µs ±3% | 23.1 µs ±2% |
| InsertParallel/g=64 | **3.25 µs** ±4% | 22.2 µs ±4% | 28.6 µs ±3% | 27.4 µs ±1% |
| InsertParallelFull/g=1 | 1.16 ms ±6% | 1.19 ms ±3% | 1.19 ms ±2% | 1.19 ms ±2% |
| InsertParallelFull/g=8 | **290 µs** ±8% | 1.71 ms ±8% | 1.78 ms ±9% | 1.19 ms ±3% |
| InsertParallelFull/g=64 | **25.7 µs** ±4% | 23.4 ms ±21% | 18.5 ms ±22% | 1.28 ms ±3% |
| Readers/g=2 | **16.8 ms** ±1% | 38.6 ms ±1% | 38.8 ms ±1% | 28.2 ms ±0% |
| Readers/g=4 | **8.87 ms** ±2% | 20.1 ms ±2% | 20.6 ms ±7% | 14.6 ms ±5% |
| Readers/g=8 | **8.75 ms** ±3% | 20.3 ms ±2% | 20.2 ms ±2% | 14.6 ms ±2% |
| ReadWrite | **2.26 µs** ±7% | 3.64 µs ±4% | 6.73 µs ±10% | 3.89 µs ±43% |
| 几何平均 | 109 µs | 414 µs | 472 µs | 291 µs |

速率，越高越好：

| 基准 | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| ReadWrite | **42351 writes/s** ±5% | 15981 writes/s ±7% | 4579 writes/s ±7% | 27415 writes/s ±5% |

每次操作的内存分配次数，越低越好：

| 基准 | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| PointParallel | **14** | 18 | 30 | 19 |
| InsertParallel/g=1 | **5** | **5** | 6 | **5** |
| InsertParallel/g=8 | 9 | **6** | 7 | **6** |
| InsertParallel/g=64 | 10 | **6** | 7 | 7 |
| InsertParallelFull/g=1 | **4** | 5 | 6 | 5 |
| InsertParallelFull/g=8 | 9 | **6** | 7 | 15 |
| InsertParallelFull/g=64 | **10** | 44 | 54 | 91 |
| Readers/g=2 | **400k** | 800k | 800k | **400k** |
| Readers/g=4 | **400k** | 800k | 800k | **400k** |
| Readers/g=8 | **400k** | 800k | 800k | **400k** |
| ReadWrite | **15** | 19 | 31 | 19 |

<!-- /bench:linux-amd64-4threads -->

## darwin/arm64 {#darwinarm64}

<!-- bench:darwin-arm64 -->
提交 `3c2a8c7`，Go 1.27.5，Apple M4，Darwin 24.3.0 arm64，GOMAXPROCS 10，共 10 个线程，2026-12-13。取 10 轮的中位数，± 是它的 95% 置信区间。负载（1、5、15 分钟）开始前 9.74 8.88 7.01，结束后 3.65 3.50 3.65。

每次操作的耗时，越低越好：

| 基准 | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| Insert | 6.11 µs ±3% | 5.89 µs ±3% | 7.22 µs ±2% | 6.94 µs ±3% |
| InsertTx | **473 µs** ±2% | 546 µs ±2% | 731 µs ±1% | 560 µs ±1% |
| Point | **1.10 µs** ±1% | 1.94 µs ±2% | 2.78 µs ±2% | 2.04 µs ±2% |
| Scan | **13.8 ms** ±1% | 29.5 ms ±1% | 29.7 ms ±1% | 20.4 ms ±7% |
| Aggregate | 1.26 ms ±2% | **1.12 ms** ±1% | 2.61 ms ±1% | 1.84 ms ±4% |
| PointParallel | **1.10 µs** ±2% | 1.47 µs ±1% | 1.70 µs ±2% | 2.32 µs ±2% |
| InsertParallel/g=1 | 6.10 µs ±2% | **5.89 µs** ±3% | 7.28 µs ±3% | 7.00 µs ±2% |
| InsertParallel/g=8 | **3.07 µs** ±3% | 6.67 µs ±7% | 7.85 µs ±2% | 40.5 µs ±8% |
| InsertParallel/g=64 | **1.16 µs** ±2% | 9.48 µs ±4% | 4.83 ms ±97% | 80.7 µs ±6% |
| InsertParallelFull/g=1 | 61.4 µs ±116% | 40.3 µs ±212% | 89.1 µs ±74% | 45.8 µs ±78% |
| InsertParallelFull/g=8 | **12.1 µs** ±95% | 71.2 µs ±48% | 41.7 µs ±116% | 49.6 µs ±7% |
| InsertParallelFull/g=64 | **1.66 µs** ±50% | 98.8 µs ±33% | 24.9 ms ±33% | 86.4 µs ±5% |
| DirectPoint | **1.04 µs** ±2% | 3.68 µs ±2% | 5.29 µs ±1% | 4.18 µs ±2% |
| DirectReadTx | **4.93 µs** ±2% | 14.0 µs ±1% | 18.3 µs ±1% | 15.9 µs ±1% |
| DirectInsert | **6.08 µs** ±3% | 7.10 µs ±1% | 9.05 µs ±5% | 8.51 µs ±2% |
| Real/insert | 568 µs ±3% | 565 µs ±1% | 1.00 ms ±2% | 728 µs ±4% |
| Real/query | **203 µs** ±0% | 366 µs ±3% | 556 µs ±1% | 340 µs ±1% |
| Many/n=10 | **2.72 µs** ±1% | 4.83 µs ±2% | 5.29 µs ±1% | 4.42 µs ±1% |
| Many/n=100 | **19.2 µs** ±0% | 34.3 µs ±2% | 32.9 µs ±1% | 26.6 µs ±1% |
| Many/n=1000 | **189 µs** ±1% | 338 µs ±1% | 319 µs ±1% | 251 µs ±1% |
| Large/size=50k | 844 µs ±1% | **828 µs** ±2% | 908 µs ±4% | 874 µs ±1% |
| Large/size=200k | 3.54 ms ±2% | **3.34 ms** ±2% | 3.76 ms ±2% | 3.61 ms ±2% |
| Readers/g=2 | **7.47 ms** ±3% | 15.7 ms ±1% | 15.7 ms ±2% | 11.0 ms ±2% |
| Readers/g=4 | **4.88 ms** ±1% | 9.85 ms ±1% | 9.97 ms ±7% | 7.15 ms ±2% |
| Readers/g=8 | **4.48 ms** ±14% | 8.54 ms ±2% | 8.45 ms ±6% | 6.06 ms ±2% |
| ReadWrite | **1.58 µs** ±2% | 2.51 µs ±3% | 2.38 µs ±2% | 5.09 µs ±4% |
| Like | 4.65 ms ±1% | **4.48 ms** ±2% | 11.6 ms ±3% | 9.48 ms ±4% |
| NameIndex | **1.87 µs** ±2% | 2.54 µs ±3% | 3.38 µs ±4% | 2.84 µs ±2% |
| 几何平均 | 50.1 µs | 93.3 µs | 174 µs | 112 µs |

速率，越高越好：

| 基准 | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| Large/size=50k | 5926 MB/s ±1% | **6042 MB/s** ±2% | 5505 MB/s ±4% | 5722 MB/s ±1% |
| Large/size=200k | 5655 MB/s ±2% | **5992 MB/s** ±2% | 5313 MB/s ±2% | 5545 MB/s ±2% |
| ReadWrite | **47074 writes/s** ±5% | 19629 writes/s ±2% | 28684 writes/s ±2% | 19817 writes/s ±3% |

每次操作的内存分配次数，越低越好：

| 基准 | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| Insert | 7 | 6 | 7 | **5** |
| InsertTx | 6.50k | 6.51k | 7.50k | **4.76k** |
| Point | **15** | 19 | 31 | 18 |
| Scan | **400k** | 800k | 800k | **400k** |
| Aggregate | **1.01k** | 2.00k | 2.01k | **1.01k** |
| PointParallel | **14** | 18 | 30 | 19 |
| InsertParallel/g=1 | 6 | **5** | 6 | **5** |
| InsertParallel/g=8 | 11 | **6** | 7 | **6** |
| InsertParallel/g=64 | 11 | **6** | 19 | 8 |
| InsertParallelFull/g=1 | 6 | 5 | 6 | 5 |
| InsertParallelFull/g=8 | 10 | **6** | 7 | **6** |
| InsertParallelFull/g=64 | 11 | **6** | 77 | 8 |
| DirectPoint | **13** | 34 | 30 | 19 |
| DirectReadTx | **62** | 131 | 114 | 85 |
| DirectInsert | **7** | 8 | **7** | **7** |
| Real/insert | 4.65k | 4.65k | 5.06k | **2.97k** |
| Real/query | **4.41k** | 7.90k | 7.93k | 4.44k |
| Many/n=10 | **58** | 78 | 90 | 67 |
| Many/n=100 | **508** | 708 | 720 | 517 |
| Many/n=1000 | **5.75k** | 8.50k | 8.51k | 5.76k |
| Large/size=50k | **408** | 608 | 620 | 417 |
| Large/size=200k | **408** | 608 | 621 | 417 |
| Readers/g=2 | **400k** | 800k | 800k | **400k** |
| Readers/g=4 | **400k** | 800k | 800k | **400k** |
| Readers/g=8 | **400k** | 800k | 800k | **400k** |
| ReadWrite | **15** | 19 | 31 | 19 |
| Like | **10** | 12 | 18 | 12 |
| NameIndex | **13** | 14 | 21 | 14 |

<!-- /bench:darwin-arm64 -->

## 很多写者同时写 {#many-writers-at-once}

`bench/contention_test.go` 里的 `TestContention` 让 64 或 256 个 goroutine 同时写，每个驱动每项跑 30 秒，每个驱动的 `busy_timeout` 都是 5 秒，数一数有多少次写报了 `database is locked`。转账是一个事务，先读两行再改它们。事务里做的事，是程序拿着写锁在事务里花的时间，就像程序在两条语句之间算点东西。每一项都检查余额加起来没变。`benchrun contention` 在每个驱动上跑它（见 [bench/README.md](../../bench/README.md)）。

<!-- bench:contention-linux-amd64 -->
提交 `1a16efb`，Go 1.27.4，cgo with gcc (Ubuntu 15.2.0-16ubuntu1) 15.2.0，AMD EPYC 7B13，Linux 7.0.0-1018-gcp x86_64，GOMAXPROCS 4，共 4 个线程，2026-12-17。负载（1、5、15 分钟）开始前 0.31 1.46 1.50，结束后 2.91 2.42 1.97。

**最慢的一次写**（一个事务，或一条自动提交的语句），以及每项 30 秒里有多少次写报 `database is locked`：

| 负载 | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| 64 个 goroutine 同时各插入一行 | 19.3 ms | 4.77 s | 4.23 s | 81.1 ms |
| 事务，64 个 goroutine，deferred | 1.50 s，6513527 次锁错误 | 1.52 s，3738500 次锁错误 | 72.7 ms，2125419 次锁错误 | 2.31 s，2666721 次锁错误 |
| 事务，64 个 goroutine，`_txlock=immediate` | 20.8 ms | 4.73 s | 3.23 s | 174 ms |
| 事务，64 个 goroutine，immediate，每个事务里做 2 ms 的事 | 159 ms | 5.01 s，42 次锁错误 | 5.01 s，91 次锁错误 | 1.74 s |
| 事务，64 个 goroutine，deferred，第一条就写，每个事务里做 2 ms 的事 | 155 ms | 4.94 s，23 次锁错误 | 5.01 s，30 次锁错误 | 1.82 s |
| 事务，64 个 goroutine，immediate，`synchronous=FULL` | 90.3 ms | 5.01 s，272 次锁错误 | 5.01 s，258 次锁错误 | 4.24 s |
| 事务，256 个 goroutine，immediate，每个事务里做 1 ms 的事 | 316 ms | 5.01 s，254 次锁错误 | 5.07 s，207 次锁错误 | 4.54 s，1 次锁错误 |

**每秒完成的写**，所有 goroutine 加起来：

| 负载 | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| 64 个 goroutine 同时各插入一行 | 348k writes/s | 49488 writes/s | 35177 writes/s | 31544 writes/s |
| 事务，64 个 goroutine，deferred | 4772 writes/s | 2568 writes/s | 1733 writes/s | 1430 writes/s |
| 事务，64 个 goroutine，`_txlock=immediate` | 20231 writes/s | 14029 writes/s | 9540 writes/s | 9531 writes/s |
| 事务，64 个 goroutine，immediate，每个事务里做 2 ms 的事 | 444 writes/s | 380 writes/s | 392 writes/s | 368 writes/s |
| 事务，64 个 goroutine，deferred，第一条就写，每个事务里做 2 ms 的事 | 443 writes/s | 378 writes/s | 380 writes/s | 338 writes/s |
| 事务，64 个 goroutine，immediate，`synchronous=FULL` | 1959 writes/s | 816 writes/s | 828 writes/s | 1866 writes/s |
| 事务，256 个 goroutine，immediate，每个事务里做 1 ms 的事 | 883 writes/s | 709 writes/s | 729 writes/s | 665 writes/s |

**WAL 最大到多大**。WAL 一直涨，说明检查点拷回去的比写进来的少，剩下那部分写入还没付出代价：

| 负载 | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| 64 个 goroutine 同时各插入一行 | 3.96 MiB | 5.75 GiB | 4.09 GiB | 3.66 GiB |
| 事务，64 个 goroutine，deferred | 160 MiB | 487 MiB | 328 MiB | 262 MiB |
| 事务，64 个 goroutine，`_txlock=immediate` | 3.93 MiB | 2.60 GiB | 1.78 GiB | 1.78 GiB |
| 事务，64 个 goroutine，immediate，每个事务里做 2 ms 的事 | 3.93 MiB | 35.7 MiB | 19.0 MiB | 41.4 MiB |
| 事务，64 个 goroutine，deferred，第一条就写，每个事务里做 2 ms 的事 | 3.94 MiB | 86.4 MiB | 42.4 MiB | 105 MiB |
| 事务，64 个 goroutine，immediate，`synchronous=FULL` | 3.93 MiB | 4.42 MiB | 4.90 MiB | 3.98 MiB |
| 事务，256 个 goroutine，immediate，每个事务里做 1 ms 的事 | 3.93 MiB | 137 MiB | 140 MiB | 129 MiB |

<!-- /bench:contention-linux-amd64 -->

- **先读后写的 deferred 事务**在每个驱动上大多数都失败。WAL 模式下这种事务不能等写锁：别的写者一提交，它读到的快照就旧了。这种事务用 `_txlock=immediate` 开始。
- **用 `_txlock=immediate`，或者第一条语句就写**，本驱动没有一次写报 `database is locked`，最慢的一次 20.8 到 316 ms。同一个进程里的写者按到达顺序排队，一次写只等排在它前面的写。别的驱动里写者去抢 SQLite 的锁，两次尝试之间睡得越来越久：大多数写很快就过去了，少数几次一输再输，直到 busy timeout。5 个这样的场景里 mattn 有 4 个出现写这样失败，modernc 只有一个场景没有，ncruces 有一个（256 个 goroutine 时，只有一次写），而大多数写只等了几毫秒。
- **等待分得均匀**，所以写者排队时本驱动的中位数更长：每个事务里做 2 ms 的事时，中位数 144 ms，mattn 和 modernc 4.7 到 7.8 ms，第 99 百分位 155 到 157 ms，它们 2.5 到 3.0 秒。
- **每秒完成的写**：事务比 mattn 多 17% 到 44%，`synchronous=FULL` 下是 2.4 倍，自动提交的插入是 7.0 倍，因为组提交把它们合成一次提交。
- **别的驱动的 WAL 涨到了几 GB**，在这台机器上 30 秒内：mattn 自动提交插入时 5.75 GiB，`_txlock=immediate` 时 2.60 GiB，modernc 和 ncruces 1.78 到 4.09 GiB。SQLite 只在没有连接读 WAL 的那一刻把它从头写，而它们的 64 个写者全在 SQLite 里面，要么在事务中，要么在 busy handler 里重试，这一刻等不来。数据不会丢，但负载停了文件也不缩，一直占着磁盘。这样插入 30 秒后崩溃，再打开时第一次读，mattn 的库在 WAL 已进页缓存时要 2.2 秒，不在时 33 秒，modernc 是 1.7 秒和 19 秒，本驱动是 2.3 ms 和 63 ms（`TestReopenAfterCrash`，见 [bench/README.md](../../bench/README.md)）。本驱动在写者进 SQLite 之前就让它们排队，每 1000 帧把 WAL 从头写：WAL 一直不到 4 MiB，deferred 事务时到了 160 MiB，因为 64 个叠在一起的读占满了 SQLite 的读者槽，到 64 MiB 上限时从头写可能失败（见 [architecture.zh-CN.md](../how-it-works/architecture.zh-CN.md#a-limit-on-the-length-of-the-wal)）。在 10 核的 Apple M4 上 mattn 的 WAL 只到 12 MiB，所以涨到多大取决于机器。

### 在 Windows 上 {#on-windows}

同一个测试跑在 GitHub 的 Windows runner 上，`windows-2025`（x64）和 `windows-11-arm`（Arm），每种架构所有驱动在同一台 runner 上跑，由 `bench-windows` 工作流运行（见 [bench/README.md](../../bench/README.md)）。mattn 的 cgo 在 x64 上用 runner 自带的 MinGW gcc 编译，在 Arm 上用 llvm-mingw，因为 Arm runner 的 gcc 只能编出 x86-64。x64 上数据库放在 runner 的工作盘上：它的系统盘在一个 job 的某几分钟里刷一次盘要等好几秒，这几秒落在当时正在跑的那个驱动头上。这些 runner 是共享的虚拟机，时间在两次运行之间比上面那台 linux 机器波动大。要看的是 `database is locked` 的次数。

<!-- bench:contention-windows-amd64 -->
提交 `d75c3b2`，Go 1.27.4，cgo with gcc (x86_64-posix-seh-rev1, Built by MinGW-Builds project) 15.2.0，INTEL(R) XEON(R) PLATINUM 8573C，Windows 10.0.26100.33828 amd64，GOMAXPROCS 4，共 4 个线程，2026-12-01。

**最慢的一次写**（一个事务，或一条自动提交的语句），以及每项 30 秒里有多少次写报 `database is locked`：

| 负载 | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| 64 个 goroutine 同时各插入一行 | 394 ms | 5.62 s，19 次锁错误 | 5.21 s，35 次锁错误 | 184 ms |
| 事务，64 个 goroutine，deferred | 796 ms，4002092 次锁错误 | 1.99 s，2332760 次锁错误 | 76.4 ms，403372 次锁错误 | 945 ms，2359655 次锁错误 |
| 事务，64 个 goroutine，`_txlock=immediate` | 35.0 ms | 5.50 s，107 次锁错误 | 5.02 s，103 次锁错误 | 1.03 s |
| 事务，64 个 goroutine，immediate，每个事务里做 2 ms 的事 | 180 ms | 5.52 s，292 次锁错误 | 5.03 s，322 次锁错误 | 4.45 s，4 次锁错误 |
| 事务，64 个 goroutine，deferred，第一条就写，每个事务里做 2 ms 的事 | 206 ms | 5.53 s，260 次锁错误 | 5.02 s，301 次锁错误 | 4.73 s |
| 事务，64 个 goroutine，immediate，`synchronous=FULL` | 134 ms | 5.50 s，199 次锁错误 | 5.02 s，269 次锁错误 | 1.36 s |
| 事务，256 个 goroutine，immediate，每个事务里做 1 ms 的事 | 434 ms | 5.58 s，1193 次锁错误 | 5.02 s，1205 次锁错误 | 4.90 s，14 次锁错误 |

**每秒完成的写**，所有 goroutine 加起来：

| 负载 | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| 64 个 goroutine 同时各插入一行 | 253k writes/s | 41790 writes/s | 38171 writes/s | 25587 writes/s |
| 事务，64 个 goroutine，deferred | 2827 writes/s | 4299 writes/s | 1711 writes/s | 1668 writes/s |
| 事务，64 个 goroutine，`_txlock=immediate` | 10834 writes/s | 14911 writes/s | 13228 writes/s | 12038 writes/s |
| 事务，64 个 goroutine，immediate，每个事务里做 2 ms 的事 | 398 writes/s | 396 writes/s | 414 writes/s | 439 writes/s |
| 事务，64 个 goroutine，deferred，第一条就写，每个事务里做 2 ms 的事 | 389 writes/s | 394 writes/s | 413 writes/s | 435 writes/s |
| 事务，64 个 goroutine，immediate，`synchronous=FULL` | 2597 writes/s | 3546 writes/s | 3165 writes/s | 2650 writes/s |
| 事务，256 个 goroutine，immediate，每个事务里做 1 ms 的事 | 641 writes/s | 634 writes/s | 742 writes/s | 711 writes/s |

**WAL 最大到多大**。WAL 一直涨，说明检查点拷回去的比写进来的少，剩下那部分写入还没付出代价：

| 负载 | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| 64 个 goroutine 同时各插入一行 | 3.96 MiB | 14.0 MiB | 14.4 MiB | 29.0 MiB |
| 事务，64 个 goroutine，deferred | 224 MiB | 779 MiB | 322 MiB | 313 MiB |
| 事务，64 个 goroutine，`_txlock=immediate` | 3.93 MiB | 7.51 MiB | 7.58 MiB | 7.07 MiB |
| 事务，64 个 goroutine，immediate，每个事务里做 2 ms 的事 | 3.93 MiB | 3.98 MiB | 4.16 MiB | 4.18 MiB |
| 事务，64 个 goroutine，deferred，第一条就写，每个事务里做 2 ms 的事 | 3.94 MiB | 4.02 MiB | 4.04 MiB | 5.73 MiB |
| 事务，64 个 goroutine，immediate，`synchronous=FULL` | 3.93 MiB | 3.94 MiB | 3.95 MiB | 4.17 MiB |
| 事务，256 个 goroutine，immediate，每个事务里做 1 ms 的事 | 3.93 MiB | 4.04 MiB | 4.05 MiB | 4.83 MiB |

<!-- /bench:contention-windows-amd64 -->

<!-- bench:contention-windows-arm64 -->
提交 `d75c3b2`，Go 1.27.4，cgo with clang version 23.1.5 (https://github.com/llvm/llvm-project.git 392dfff97d29b59d77e5cac6d4b6ef2585fe7117)，Cobalt 100，Windows 10.0.26200.9974 arm64，GOMAXPROCS 4，共 4 个线程，2026-12-01。

**最慢的一次写**（一个事务，或一条自动提交的语句），以及每项 30 秒里有多少次写报 `database is locked`：

| 负载 | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| 64 个 goroutine 同时各插入一行 | 36.2 ms | 5.49 s，6 次锁错误 | 5.05 s，4 次锁错误 | 161 ms |
| 事务，64 个 goroutine，deferred | 1.41 s，4493488 次锁错误 | 1.87 s，2914808 次锁错误 | 20.8 ms，508268 次锁错误 | 1.41 s，3246278 次锁错误 |
| 事务，64 个 goroutine，`_txlock=immediate` | 162 ms | 5.52 s，145 次锁错误 | 5.02 s，111 次锁错误 | 728 ms |
| 事务，64 个 goroutine，immediate，每个事务里做 2 ms 的事 | 172 ms | 5.59 s，233 次锁错误 | 5.02 s，336 次锁错误 | 5.00 s，209 次锁错误 |
| 事务，64 个 goroutine，deferred，第一条就写，每个事务里做 2 ms 的事 | 172 ms | 5.57 s，243 次锁错误 | 5.03 s，331 次锁错误 | 4.97 s，209 次锁错误 |
| 事务，64 个 goroutine，immediate，`synchronous=FULL` | 50.1 ms | 5.54 s，228 次锁错误 | 5.02 s，91 次锁错误 | 850 ms |
| 事务，256 个 goroutine，immediate，每个事务里做 1 ms 的事 | 412 ms | 5.62 s，1048 次锁错误 | 5.02 s，1222 次锁错误 | 4.41 s |

**每秒完成的写**，所有 goroutine 加起来：

| 负载 | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| 64 个 goroutine 同时各插入一行 | 274k writes/s | 40096 writes/s | 33214 writes/s | 18597 writes/s |
| 事务，64 个 goroutine，deferred | 1408 writes/s | 4643 writes/s | 2266 writes/s | 1196 writes/s |
| 事务，64 个 goroutine，`_txlock=immediate` | 9636 writes/s | 13784 writes/s | 10720 writes/s | 10333 writes/s |
| 事务，64 个 goroutine，immediate，每个事务里做 2 ms 的事 | 405 writes/s | 404 writes/s | 422 writes/s | 400 writes/s |
| 事务，64 个 goroutine，deferred，第一条就写，每个事务里做 2 ms 的事 | 402 writes/s | 400 writes/s | 421 writes/s | 399 writes/s |
| 事务，64 个 goroutine，immediate，`synchronous=FULL` | 2883 writes/s | 3458 writes/s | 2922 writes/s | 2749 writes/s |
| 事务，256 个 goroutine，immediate，每个事务里做 1 ms 的事 | 660 writes/s | 663 writes/s | 798 writes/s | 687 writes/s |

**WAL 最大到多大**。WAL 一直涨，说明检查点拷回去的比写进来的少，剩下那部分写入还没付出代价：

| 负载 | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| 64 个 goroutine 同时各插入一行 | 3.95 MiB | 12.2 MiB | 12.5 MiB | 25.8 MiB |
| 事务，64 个 goroutine，deferred | 143 MiB | 844 MiB | 426 MiB | 218 MiB |
| 事务，64 个 goroutine，`_txlock=immediate` | 3.93 MiB | 8.94 MiB | 5.25 MiB | 6.37 MiB |
| 事务，64 个 goroutine，immediate，每个事务里做 2 ms 的事 | 3.93 MiB | 3.96 MiB | 3.96 MiB | 4.00 MiB |
| 事务，64 个 goroutine，deferred，第一条就写，每个事务里做 2 ms 的事 | 3.94 MiB | 3.98 MiB | 4.01 MiB | 4.58 MiB |
| 事务，64 个 goroutine，immediate，`synchronous=FULL` | 3.93 MiB | 3.94 MiB | 3.99 MiB | 4.66 MiB |
| 事务，256 个 goroutine，immediate，每个事务里做 1 ms 的事 | 3.93 MiB | 3.98 MiB | 4.10 MiB | 5.87 MiB |

<!-- /bench:contention-windows-arm64 -->

- **用 `_txlock=immediate`，或者第一条语句就写**，本驱动在 x64 和 Arm 上都没有一次写报 `database is locked`，最慢的一次 35.0 到 434 ms。mattn 和 modernc 在每一项这样的场景里都有写因此失败，ncruces 有三项：x64 上 256 个 goroutine 时（14 次），每个事务里做 2 ms 的事时（x64 上 4 次，Arm 上两项各 209 次）。
- **短事务在 Windows 上比 mattn 慢。**用 `_txlock=immediate` 且事务里不做事时，本驱动在 x64 上每秒 10834 次，Arm 上 9636 次，mattn 是 14911 和 13784 次，而在 linux 上本驱动比 mattn 多（20231 对 14029）。本驱动的写者按顺序轮流拿锁，所以几乎每个事务都在一个没做上一次提交的连接上跑，SQLite 会丢掉这个连接的页缓存，把页重新读一遍，这在 Windows 上比 linux 上贵。用 mattn 时，刚提交的连接接着写，别的连接在 SQLite 的 busy handler 里睡着，所以它的缓存一直是热的，它在 x64 上有 107 次写、Arm 上有 145 次写报了 `database is locked`。事务里做 1 或 2 ms 的事时几个驱动持平：x64 上本驱动每秒 389 到 641 次写，mattn 394 到 634 次，Arm 上 402 到 660 次对 400 到 663 次。
- **自动提交的插入**由组提交合并，仍然最多：x64 上每秒 253k 次，Arm 上 274k 次，mattn 是 41790 和 40096 次。
- **别的驱动的 WAL** 在插入用例里到了 12.2 到 29.0 MiB，本驱动 4 MiB：这一轮这两台 runner 的盘都快，上面 linux 那台机器上同一用例到了几 GB。用 deferred 事务时，本驱动的 WAL 在 x64 上到了 224 MiB，在 Arm 上到了 143 MiB，别的驱动 218 到 844 MiB（见 [wal-growth.zh-CN.md](../guides/wal-growth.zh-CN.md)）。

## 复制 {#replication}

[复制](../backup/replication.zh-CN.md)在程序里复制每次提交，所以 CPU 花在程序自己的进程里。`replica` 里的 `BenchmarkGroupCommit` 让 8 个或 64 个 goroutine 同时插入，每次一行（WAL，`synchronous=NORMAL`），分别关掉和打开复制。存储是同一台机器另一个核上的 MinIO，它的开销不落在基准的核上，就像存储在别的机器上时一样。

Go 1.27.4，AMD EPYC 7B13（4 核，没有超线程），Linux 7.0.0-1018-gcp。两组都是提交 `1a16efb`，2026-12-17，一组接着一组跑，在 GCP B 上，数据库放在它的均衡型持久化磁盘（SSD）上。负载开始前和结束后：单核 0.42 和 1.22，三核 0.48 和 2.01。每组跑 6 轮，用 benchstat 比较（`~` 表示和噪声分不开）。原始输出在 [bench/published/replica/](../../bench/published/replica/)。

单核（`GOMAXPROCS=1`，在核 0 上，MinIO 在核 3）：

```
              关复制          开复制
g=8           24.03µ ± 2%    24.06µ ± 0%        ~ (p=0.258 n=6)
g=64          22.07µ ± 1%    23.02µ ± 1%   +4.32% (p=0.002 n=6)
geomean       23.03µ         23.54µ        +2.20%
```

三核（`GOMAXPROCS=3`，在核 0 到 2 上，MinIO 在核 3）：

```
              关复制          开复制
g=8           10.03µ ± 4%    10.77µ ± 3%   +7.36% (p=0.002 n=6)
g=64          3.236µ ± 5%    3.524µ ± 11%  +8.88% (p=0.002 n=6)
geomean       5.697µ         6.160µ        +8.12%
```

也就是说，所有活都在一个核上时，开复制后每次插入最多多花 4% 的时间，三核上多花 7% 到 9%。用 MinIO 二进制自己跑一遍，把它绑在基准以外的核上（linux 上 `MINIO` 可以指向一个执行 `taskset -c 3 minio "$@"` 的脚本，测试本身用 `taskset -c 0` 跑）：

```sh
MINIO=<minio> go test ./replica -run '^$' -bench GroupCommit -benchtime 3s -count 6
```

## 和 C 版 SQLite 比 {#against-sqlite-in-c}

同一份 SQLite 3.54.1，用 `engine/sqlite.c` 里的编译选项，由 clang `-O2` 编成直接调用 C API 的 C 程序。负载和四列各是什么见 [bench/README.md](../../bench/README.md#against-sqlite-in-c)。简单说：SQLite(C) 和 liustack/sqlite(直接调用) 把每条语句编译一次，反复执行，直接调 C API 或驱动本身。两列 (database/sql) 像普通程序一样读写：每个读者一个 `*sql.Conn`，用 `QueryRowContext`，每次写用 `db.Exec`。mattn 通过 cgo 跑 SQLite 的 C。

### linux/amd64 {#linuxamd64-1}

<!-- bench:native-linux-amd64 -->
提交 `e6b1daf`，Go 1.27.4，clang version 22.1.8 (https://github.com/llvm/llvm-project ca7933e47d3a3451d81e72ac174dcb5aa28b59d1)，AMD EPYC 7B13，Linux 7.0.0-1018-gcp x86_64，GOMAXPROCS 4，共 4 个线程，2026-12-16。取 10 轮的中位数，± 是它的 95% 置信区间。负载（1、5、15 分钟）开始前 2.58 2.42 1.85，结束后 5.60 4.82 4.37。

**引擎计算速度**：每项工作在一条连接、`:memory:` 上花的时间，越短越好。最后一列是 liustack/sqlite 比 C 多花的时间：

| 基准 | SQLite(C) | liustack/sqlite | 比 C 慢 |
| :-- | --: | --: | --: |
| 一条语句插入 100 万行 | **460 ms** ±2% | 525 ms ±2% | +14% |
| 给 100 万个文本建索引 | **392 ms** ±0% | 399 ms ±1% | +2% |
| 排序 100 万个文本 | **3.85 s** ±1% | 4.38 s ±1% | +14% |
| 100 万行分 1000 组求平均 | **310 ms** ±0% | 377 ms ±2% | +22% |
| 30 万行按主键连 100 万行的表 | **72.5 ms** ±6% | 86.0 ms ±5% | +19% |
| 递归 CTE 走 200 万步 | **447 ms** ±1% | 492 ms ±2% | +10% |
| 100 万个文本做 LIKE 和字符串函数 | **85.1 ms** ±1% | 93.4 ms ±0% | +10% |
| 生成并读取 30 万个 JSON 对象 | **414 ms** ±1% | 511 ms ±1% | +23% |
| 100 万个数算 sqrt、sin、log、pow | **164 ms** ±3% | 196 ms ±1% | +20% |
| 20 万篇文档里做 4 次 FTS5 搜索 | **2.92 ms** ±2% | 3.42 ms ±1% | +17% |
| 几何平均 | 203 ms | 233 ms | +15% |

**吞吐量**：所有线程加起来每秒完成多少次读或写，文件是 WAL 模式、10 万行，越高越好：

| 基准 | SQLite(C) | liustack/sqlite(直接调用) | liustack/sqlite(database/sql) | mattn(database/sql) |
| :-- | --: | --: | --: | --: |
| 1 个线程，每次按主键读一行 | 194k reads/s ±1% | **389k reads/s** ±1% | 298k reads/s ±1% | 107k reads/s ±1% |
| 8 个线程，每次按主键读一行 | 1294k reads/s ±11% | 1341k reads/s ±5% | 1060k reads/s ±10% | 492k reads/s ±8% |
| 64 个线程，每次按主键读一行 | 1117k reads/s ±10% | **1368k reads/s** ±6% | 980k reads/s ±4% | 495k reads/s ±7% |
| 1 个线程，每次按主键读一行，整个文件在缓存里 | 246k reads/s ±2% | **828k reads/s** ±4% | 523k reads/s ±3% | 122k reads/s ±1% |
| 8 个线程，每次按主键读一行，整个文件在缓存里 | 1776k reads/s ±1% | **2536k reads/s** ±6% | 1463k reads/s ±15% | 530k reads/s ±7% |
| 64 个线程，每次按主键读一行，整个文件在缓存里 | 1496k reads/s ±10% | **2239k reads/s** ±8% | 1431k reads/s ±12% | 370k reads/s ±5% |
| 8 个线程照上面读，同时另有 8 个线程在写 | 1243k reads/s ±11% | 1135k reads/s ±8% | 714k reads/s ±10% | 176k reads/s ±4% |
| 8 个线程，每次插入一行，同时另有 8 个线程在读 | 2290 writes/s ±23% | 16661 writes/s ±10% | **29007 writes/s** ±10% | 16224 writes/s ±6% |
| 64 个线程，每次插入一行，`synchronous=FULL` | 886 writes/s ±6% | 59754 writes/s ±2% | 59569 writes/s ±3% | 905 writes/s ±8% |

<!-- /bench:native-linux-amd64 -->

### darwin/arm64 {#darwinarm64-1}

<!-- bench:native-darwin-arm64 -->
提交 `3c2a8c7`，Go 1.27.5，Homebrew clang version 22.1.8，Apple M4，Darwin 24.3.0 arm64，GOMAXPROCS 10，共 10 个线程，2026-12-13。取 10 轮的中位数，± 是它的 95% 置信区间。负载（1、5、15 分钟）开始前 2.85 2.64 2.35，结束后 11.43 9.16 7.09。

**引擎计算速度**：每项工作在一条连接、`:memory:` 上花的时间，越短越好。最后一列是 liustack/sqlite 比 C 多花的时间：

| 基准 | SQLite(C) | liustack/sqlite | 比 C 慢 |
| :-- | --: | --: | --: |
| 一条语句插入 100 万行 | **189 ms** ±2% | 240 ms ±4% | +27% |
| 给 100 万个文本建索引 | 201 ms ±1% | 204 ms ±1% | +2% |
| 排序 100 万个文本 | **1.54 s** ±2% | 1.74 s ±2% | +13% |
| 100 万行分 1000 组求平均 | **144 ms** ±1% | 193 ms ±2% | +34% |
| 30 万行按主键连 100 万行的表 | **35.8 ms** ±0% | 46.3 ms ±0% | +29% |
| 递归 CTE 走 200 万步 | **198 ms** ±1% | 241 ms ±0% | +22% |
| 100 万个文本做 LIKE 和字符串函数 | **46.5 ms** ±1% | 47.3 ms ±1% | +2% |
| 生成并读取 30 万个 JSON 对象 | **210 ms** ±1% | 231 ms ±0% | +10% |
| 100 万个数算 sqrt、sin、log、pow | **67.1 ms** ±1% | 89.3 ms ±1% | +33% |
| 20 万篇文档里做 4 次 FTS5 搜索 | **1.25 ms** ±1% | 1.83 ms ±1% | +46% |
| 几何平均 | 93.1 ms | 113 ms | +21% |

**吞吐量**：所有线程加起来每秒完成多少次读或写，文件是 WAL 模式、10 万行，越高越好：

| 基准 | SQLite(C) | liustack/sqlite(直接调用) | liustack/sqlite(database/sql) | mattn(database/sql) |
| :-- | --: | --: | --: | --: |
| 1 个线程，每次按主键读一行 | 675k reads/s ±1% | **1088k reads/s** ±3% | 840k reads/s ±2% | 329k reads/s ±1% |
| 8 个线程，每次按主键读一行 | 939k reads/s ±3% | 1590k reads/s ±2% | 1586k reads/s ±3% | 785k reads/s ±4% |
| 64 个线程，每次按主键读一行 | 766k reads/s ±5% | 1487k reads/s ±1% | 1454k reads/s ±4% | 688k reads/s ±4% |
| 1 个线程，每次按主键读一行，整个文件在缓存里 | 896k reads/s ±1% | **2059k reads/s** ±1% | 1437k reads/s ±2% | 400k reads/s ±0% |
| 8 个线程，每次按主键读一行，整个文件在缓存里 | 1400k reads/s ±3% | **3920k reads/s** ±0% | 3130k reads/s ±2% | 873k reads/s ±4% |
| 64 个线程，每次按主键读一行，整个文件在缓存里 | 1129k reads/s ±9% | **3152k reads/s** ±3% | 2586k reads/s ±3% | 757k reads/s ±3% |
| 8 个线程照上面读，同时另有 8 个线程在写 | 599k reads/s ±6% | 583k reads/s ±3% | 574k reads/s ±4% | 320k reads/s ±5% |
| 8 个线程，每次插入一行，同时另有 8 个线程在读 | 18183 writes/s ±2% | **81591 writes/s** ±2% | 76094 writes/s ±3% | 18474 writes/s ±3% |
| 64 个线程，每次插入一行，`synchronous=FULL` | 19228 writes/s ±43% | 550k writes/s ±3% | 553k writes/s ±2% | 41613 writes/s ±10% |

<!-- /bench:native-darwin-arm64 -->

从表里能看出：

- **引擎内部的计算**在 linux 上最多比 C 多花 23% 的时间，在 darwin 上最多 46%，几何平均分别是 15% 和 21%，建索引和 `LIKE` 与 C 相差不超过 10%：C 编成的 Go 汇编接近 clang 为本机生成的代码，但不如它。引擎用的还是 musl 的字符串和数学函数，数学函数编译时不开 fused multiply-add，这样每个平台算出的每一位都相同，而 C 程序用的是系统自带的。
- **单个读者**比 C 快：liustack/sqlite(直接调用) 每秒读的行数是 C 的 1.6 到 3.4 倍。C 里每次读都要用一次 `fcntl` 拿 WAL 的读锁，再用一次还回去，除非进程里另一个连接正拿着。liustack/sqlite 在最后一个读者离开后把锁多留约一毫秒，下一次读就不用系统调用（见 `internal/vfs`）。linux 虚拟机上系统调用最贵。
- **多个读者**在 linux 上读的行数和 C 一样多或更多：liustack/sqlite(直接调用) 是 C 的 1.0 到 1.5 倍。这时 C 的读者之间共用读锁，也不用系统调用，所以单个读者时的优势少了一部分。darwin 上领先得更多，是 C 的 1.7 到 2.8 倍：那里 C 的读者约一半时间在等进程里管 WAL 锁的那把 pthread 互斥锁，几个线程一抢，macOS 就让它们进内核睡眠。liustack/sqlite 的读者只用一步原子操作加入进程已经拿着的锁，不等任何互斥锁。
- **通过 `database/sql`** 读比 liustack/sqlite(直接调用) 最多多花 72% 的时间，darwin 上 8 个以上读者时差不多，差的是 `database/sql` 自己的开销，linux 上 8 个以上读者时这让 liustack/sqlite 是 C 的 82% 到 96%。mattn 也要付这份开销，外加一次 cgo 调用。连接会留着读查询的语句，所以每次查询不用重新编译（见 [docs/how-it-works/architecture.md](../how-it-works/architecture.zh-CN.md#statements-kept-for-queries)）。用 `*sql.Stmt` 的话每次查询都要拿 `*sql.DB` 的锁，在 `*sql.Conn` 上准备的也一样，所以基准里不用它。
- **读者旁边有写者**时，直接调用 liustack/sqlite 读出的行数在 linux 上是 C 的 91%（两边的区间有重叠），darwin 上 97%，通过 `database/sql` 在 linux 上是 57%，darwin 上 96%。旁边的写者插入的行数在 linux 上是 C 的 7.3 到 13 倍，darwin 上 4.2 到 4.5 倍。写者提交得越多，读者读得越少，换哪个驱动都一样：读者看到新的提交，就把手上的页丢掉重新读（见 [busy-cores.zh-CN.md](busy-cores.zh-CN.md#6-how-to-measure-it)）。mattn 同样通过 `database/sql`，在 linux 上插入的行数约是本驱动的一半，读的行数约四分之一。
- **写**是组提交起作用的地方：一次提交带上很多次插入，所以 64 个写者加 `synchronous=FULL` 时（C 的每个写者都要等自己的 fsync），liustack/sqlite 插入的行数是 C 的 28 到 67 倍。有读者在旁边时是 C 的 4.2 到 13 倍。

## 数字说明了什么 {#what-the-numbers-say}

- **读**比 cgo 快：按主键读一行用一半左右的时间（linux 上 3.86 µs，别的驱动 7.02 到 9.24 µs），读 10 万行 34 ms，别的 54 到 82 ms，查一个用户和他的 400 条评论 471 µs，别的 821 µs 到 1.10 ms。调用引擎就是普通的 Go 调用，不用跨 cgo，而且同进程里另一个读正在进行或刚结束时，读事务不在内核里加锁（见 `internal/vfs`）。
- **多个写者**是组提交显出效果的地方：从 8 个写者起，一次提交带上许多条插入。64 个写者时每条插入 3.25 µs，别的驱动 22.2 到 28.6 µs（4 线程）。`synchronous=FULL` 下提交越贵差距越大：64 个写者时每条插入 25.7 µs，别的驱动 1.28 到 23.4 ms。在 Mac 上，modernc 在 64 个写者时把时间花在 SQLite 的忙等处理里，写者等得越久，它每次睡得越长。一个文件的写入不够用时，[scaling.zh-CN.md](../guides/scaling.zh-CN.md) 讲了是什么限制了它，以及多个文件能带来什么。
- **写者旁边的读者**（ReadWrite，4 线程）：本驱动给读者的服务最快（每次读 2.26 µs，别的 3.64 到 6.73 µs），写者也写得最多（每秒 4.24 万次，ncruces 2.74 万次，mattn 1.60 万次）。
- **单个写者**（Insert）两台机器上都和 mattn 接近。时间花在写 WAL 和 SQLite 协议要求的加锁上，每个驱动的系统调用都一样。
- **连表加分组**（Aggregate）全是引擎内部的计算，在 linux 上和 cgo 用时一样，在 darwin 上多用 12%：引擎是同一份 C，由 LLVM 编译，变成的 Go 汇编接近 clang 为本机生成的代码，但还不如它。
- **大文本**在 linux 上比 mattn 慢 10%（100 行 200 KB 的文本 8.93 ms，mattn 8.15 ms），和 modernc、ncruces 差不多。darwin 上 mattn 读得快 6%，本驱动和 ncruces 一样快，比 modernc 快。
- **内存分配**：数字直接拷进 `Scan` 的目标（`driver.RowsColumnScanner`，Go 1.27），不装进接口，所以扫描的分配次数是 mattn 和 modernc 的一半。
- **和 C 版 SQLite 比**，引擎内部的计算几何平均多花 15%（linux）和 21%（darwin）的时间。单个读者比 C 快，因为读不用为锁做系统调用。linux 上多个读者直接调用 liustack/sqlite 时读的行数和 C 一样多或更多，通过 `database/sql` 是 C 的 82% 到 96%。64 个写者靠组提交插入的行数是 C 的 28 到 67 倍。linux 上读者旁边有写者时，直接调用读的行数是 C 的 91%，通过 `database/sql` 是 57%，写者插入的行数是 C 的 7.3 到 13 倍。
- **linux 上的 Point** 每次查询都含一次 `fstat`，每个驱动都一样：WAL 为空时（夹具刚拷出来就是这样），SQLite 在每次读开始时读一次数据库文件的大小。这台虚拟机上一次系统调用约 0.8 µs，这一行 linux 和 darwin 的差距大半来自这里。

## 自己再跑一遍 {#running-them-again}

在安静的机器上 `make bench`，用 `benchrun publish` 生成 `bench/published/` 里的一组数据，再 `make bench-docs` 写出表格。步骤和选项见 [bench/README.md](../../bench/README.md)。在共用机器上，单线程的测试绑到一个核上跑（`taskset`、`GOMAXPROCS=1`），并发的测试只在没有别的任务时跑。
