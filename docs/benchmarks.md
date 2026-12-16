---
summary: 'How fast the driver is against mattn/go-sqlite3 (cgo), modernc.org/sqlite and ncruces/go-sqlite3, on linux/amd64 and darwin/arm64, how many writes get database is locked when many write at once (on linux and on Windows x64 and Arm), against SQLite in C, what replication costs, and how the numbers were taken'
read_when:
  - Asked how fast the driver is, or how it compares with other drivers
  - Changing something on the path of a query or a commit, to measure it again
  - Publishing numbers
audience: users
---

# Go SQLite driver benchmarks: mattn, modernc, ncruces

English · [简体中文](benchmarks.zh-CN.md)

The workloads, the settings and how to run them are in [bench/README.md](../bench/README.md). In short: WAL, `synchronous=NORMAL` (`InsertParallelFull`: `FULL`), one `*sql.DB` per benchmark, a file of its own each time, the same settings checked on every driver. Several workloads follow [cvilsmeier/go-sqlite-bench](https://github.com/cvilsmeier/go-sqlite-bench), and every workload checks what it reads. The drivers took turns, one run of every benchmark each, each round starting with the next driver, so that other load on the machine fell on all of them alike. Each cell is the median of the rounds and `±` its 95% confidence interval. The best of a row is in bold when its interval overlaps no other driver's. The tables are written by `bench/cmd/benchrun` from `bench/published/`, never by hand.

| Driver | Version | Built with |
| --- | --- | --- |
| this driver | the commit of each section | C compiled to Go assembly, `CGO_ENABLED=0` |
| mattn/go-sqlite3 | v1.14.52 | cgo |
| modernc.org/sqlite | v1.61.1 | C translated to Go |
| ncruces/go-sqlite3 | v0.36.0 | SQLite as wasm, translated to Go by wasm2go |

## linux/amd64

A Google Cloud VM (t2d-standard-4), AMD EPYC 7B13, 4 cores with one thread each. System calls are slow on it (`getppid` takes 415 ns), so everything that locks or writes a file costs more than on a desktop. The disk is a persistent disk of the VM: a commit with its fsync takes about 1.2 ms.

### One thread

`GOMAXPROCS=1`, pinned to one core. The goroutines of the parallel workloads take turns on it.

<!-- bench:linux-amd64-1thread -->
Commit `e6b1daf`, Go 1.27.4, AMD EPYC 7B13, Linux 7.0.0-1018-gcp x86_64, GOMAXPROCS 1 of 1 threads, 2026-12-16. The median of 6 runs, ± is its 95% confidence interval. Load average (1, 5, 15 minutes) before: 0.41 1.55 2.12, after: 1.12 1.20 1.50.

Time per op, lower is better:

| Benchmark | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| Insert | 23.0 µs ±1% | 22.8 µs ±3% | 25.9 µs ±2% | 23.5 µs ±1% |
| InsertTx | **1.40 ms** ±1% | 1.59 ms ±1% | 2.12 ms ±0% | 1.81 ms ±1% |
| Point | **3.78 µs** ±1% | 7.32 µs ±2% | 9.39 µs ±2% | 7.03 µs ±1% |
| Scan | **34.5 ms** ±1% | 80.3 ms ±3% | 80.2 ms ±4% | 54.0 ms ±1% |
| Aggregate | 2.84 ms ±1% | 2.82 ms ±1% | 4.90 ms ±1% | 4.71 ms ±1% |
| PointParallel | **3.77 µs** ±1% | 7.22 µs ±1% | 9.24 µs ±4% | 7.05 µs ±1% |
| InsertParallel/g=1 | 22.9 µs ±1% | 22.7 µs ±3% | 25.6 µs ±2% | 23.5 µs ±2% |
| InsertParallel/g=8 | 23.4 µs ±3% | 19.3 µs ±23% | 25.9 µs ±6% | 24.2 µs ±5% |
| InsertParallel/g=64 | 21.0 µs ±1% | 21.1 µs ±11% | 30.1 µs ±9% | 29.3 µs ±3% |
| InsertParallelFull/g=1 | 1.18 ms ±16% | 1.17 ms ±12% | 1.22 ms ±3% | 1.17 ms ±5% |
| InsertParallelFull/g=8 | **300 µs** ±6% | 2.57 ms ±21% | 2.90 ms ±15% | 1.19 ms ±3% |
| InsertParallelFull/g=64 | **26.9 µs** ±10% | 3.99 ms ±19% | 9.44 ms ±36% | 1.35 ms ±7% |
| DirectPoint | **3.61 µs** ±1% | 12.1 µs ±1% | 16.1 µs ±1% | 13.2 µs ±1% |
| DirectReadTx | **9.76 µs** ±1% | 31.1 µs ±3% | 43.3 µs ±2% | 39.7 µs ±2% |
| DirectInsert | **23.0 µs** ±2% | 25.8 µs ±3% | 30.9 µs ±2% | 28.7 µs ±2% |
| DirectWriteTx | **24.2 µs** ±3% | 28.0 µs ±2% | 34.8 µs ±2% | 31.8 µs ±1% |
| Real/insert | **1.51 ms** ±1% | 1.74 ms ±1% | 2.19 ms ±1% | 2.05 ms ±1% |
| Real/query | **480 µs** ±3% | 869 µs ±1% | 1.10 ms ±3% | 820 µs ±1% |
| Many/n=10 | **8.79 µs** ±2% | 16.1 µs ±1% | 18.2 µs ±4% | 14.0 µs ±0% |
| Many/n=100 | **59.1 µs** ±2% | 105 µs ±2% | 109 µs ±4% | 80.6 µs ±1% |
| Many/n=1000 | **580 µs** ±1% | 1.00 ms ±2% | 1.02 ms ±5% | 767 µs ±1% |
| Large/size=50k | 2.27 ms ±7% | **2.06 ms** ±6% | 2.36 ms ±13% | 2.27 ms ±2% |
| Large/size=200k | 9.00 ms ±5% | **8.02 ms** ±4% | 9.16 ms ±4% | 9.10 ms ±2% |
| Readers/g=2 | **34.5 ms** ±2% | 81.7 ms ±4% | 80.7 ms ±1% | 54.8 ms ±1% |
| Readers/g=4 | **34.5 ms** ±4% | 83.3 ms ±1% | 80.7 ms ±2% | 54.9 ms ±1% |
| Readers/g=8 | **34.7 ms** ±2% | 84.3 ms ±1% | 81.9 ms ±1% | 55.4 ms ±1% |
| ReadWrite | **2.67 µs** ±4% | 4.27 µs ±7% | 6.68 µs ±6% | 7.99 µs ±1% |
| Like | 9.30 ms ±2% | **8.79 ms** ±1% | 20.6 ms ±1% | 20.7 ms ±0% |
| NameIndex | **5.91 µs** ±2% | 9.00 µs ±2% | 11.1 µs ±2% | 9.50 µs ±1% |
| geomean | 195 µs | 357 µs | 448 µs | 351 µs |

Rates, higher is better:

| Benchmark | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| Large/size=50k | 2203 MB/s ±6% | **2422 MB/s** ±5% | 2120 MB/s ±12% | 2198 MB/s ±2% |
| Large/size=200k | 2221 MB/s ±5% | **2495 MB/s** ±4% | 2185 MB/s ±4% | 2199 MB/s ±2% |
| ReadWrite | 6079 writes/s ±17% | 4192 writes/s ±28% | 7954 writes/s ±17% | 4821 writes/s ±10% |

Allocations per op, lower is better:

| Benchmark | liustack/sqlite | mattn | modernc | ncruces |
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
| InsertParallelFull/g=64 | **10** | 19 | 37 | 104 |
| DirectPoint | **13** | 34 | 30 | 20 |
| DirectReadTx | **62** | 131 | 115 | 85 |
| DirectInsert | **4** | 8 | 7 | 7 |
| DirectWriteTx | **12** | 22 | 17 | 14 |
| Real/insert | 4.21k | 4.63k | 5.04k | **2.95k** |
| Real/query | **4.41k** | 7.91k | 7.93k | 4.44k |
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

### All 4 cores

Nothing else running on the machine. Only the workloads that use several goroutines.

<!-- bench:linux-amd64-4threads -->
Commit `e6b1daf`, Go 1.27.4, AMD EPYC 7B13, Linux 7.0.0-1018-gcp x86_64, GOMAXPROCS 4 of 4 threads, 2026-12-16. The median of 12 runs, ± is its 95% confidence interval. Load average (1, 5, 15 minutes) before: 0.33 1.66 2.64, after: 1.87 2.10 2.34.

Time per op, lower is better:

| Benchmark | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| PointParallel | **1.32 µs** ±6% | 2.05 µs ±5% | 3.61 µs ±10% | 2.10 µs ±7% |
| InsertParallel/g=1 | 23.2 µs ±0% | 23.0 µs ±0% | 24.7 µs ±1% | 22.9 µs ±1% |
| InsertParallel/g=8 | **9.93 µs** ±5% | 21.8 µs ±7% | 25.3 µs ±3% | 23.1 µs ±2% |
| InsertParallel/g=64 | **3.33 µs** ±8% | 22.3 µs ±4% | 29.7 µs ±3% | 27.7 µs ±3% |
| InsertParallelFull/g=1 | 1.22 ms ±4% | 1.21 ms ±5% | 1.24 ms ±7% | 1.21 ms ±4% |
| InsertParallelFull/g=8 | **294 µs** ±4% | 1.71 ms ±3% | 1.72 ms ±6% | 1.23 ms ±5% |
| InsertParallelFull/g=64 | **26.7 µs** ±2% | 23.4 ms ±9% | 19.1 ms ±29% | 1.28 ms ±5% |
| Readers/g=2 | **16.4 ms** ±1% | 38.7 ms ±1% | 39.8 ms ±1% | 28.0 ms ±1% |
| Readers/g=4 | **8.67 ms** ±2% | 21.1 ms ±5% | 21.5 ms ±9% | 14.5 ms ±2% |
| Readers/g=8 | **8.58 ms** ±4% | 20.8 ms ±3% | 20.9 ms ±5% | 14.6 ms ±3% |
| ReadWrite | **2.23 µs** ±14% | 3.67 µs ±25% | 6.72 µs ±15% | 3.54 µs ±12% |
| geomean | 109 µs | 419 µs | 482 µs | 290 µs |

Rates, higher is better:

| Benchmark | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| ReadWrite | **41139 writes/s** ±3% | 14681 writes/s ±6% | 4826 writes/s ±9% | 27479 writes/s ±3% |

Allocations per op, lower is better:

| Benchmark | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| PointParallel | **14** | 18 | 30 | 19 |
| InsertParallel/g=1 | **5** | **5** | 6 | **5** |
| InsertParallel/g=8 | 9 | **6** | 7 | **6** |
| InsertParallel/g=64 | 10 | **6** | 7 | 7 |
| InsertParallelFull/g=1 | **4** | 5 | 6 | 5 |
| InsertParallelFull/g=8 | 9 | **6** | 7 | 15 |
| InsertParallelFull/g=64 | **10** | 44 | 54 | 90 |
| Readers/g=2 | **400k** | 800k | 800k | **400k** |
| Readers/g=4 | **400k** | 800k | 800k | **400k** |
| Readers/g=8 | **400k** | 800k | 800k | **400k** |
| ReadWrite | **15** | 19 | 31 | 19 |

<!-- /bench:linux-amd64-4threads -->

## darwin/arm64

<!-- bench:darwin-arm64 -->
Commit `3c2a8c7`, Go 1.27.5, Apple M4, Darwin 24.3.0 arm64, GOMAXPROCS 10 of 10 threads, 2026-12-13. The median of 10 runs, ± is its 95% confidence interval. Load average (1, 5, 15 minutes) before: 9.74 8.88 7.01, after: 3.65 3.50 3.65.

Time per op, lower is better:

| Benchmark | liustack/sqlite | mattn | modernc | ncruces |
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
| geomean | 50.1 µs | 93.3 µs | 174 µs | 112 µs |

Rates, higher is better:

| Benchmark | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| Large/size=50k | 5926 MB/s ±1% | **6042 MB/s** ±2% | 5505 MB/s ±4% | 5722 MB/s ±1% |
| Large/size=200k | 5655 MB/s ±2% | **5992 MB/s** ±2% | 5313 MB/s ±2% | 5545 MB/s ±2% |
| ReadWrite | **47074 writes/s** ±5% | 19629 writes/s ±2% | 28684 writes/s ±2% | 19817 writes/s ±3% |

Allocations per op, lower is better:

| Benchmark | liustack/sqlite | mattn | modernc | ncruces |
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

## Many writers at once

`TestContention` in `bench/contention_test.go` has 64 or 256 goroutines write at once, 30 s for each case on each driver, with `busy_timeout` 5 s for every driver, and counts the writes that got `database is locked`. A transfer is a transaction that reads two rows and updates them. Work inside a transaction is time the program spends there holding the write lock, as a program that computes something between its statements does. Each case checks that the balances still add up. `benchrun contention` runs it on every driver (see [bench/README.md](../bench/README.md)).

<!-- bench:contention-linux-amd64 -->
Commit `e6b1daf`, Go 1.27.4, cgo with gcc (Ubuntu 15.2.0-16ubuntu1) 15.2.0, AMD EPYC 7B13, Linux 7.0.0-1018-gcp x86_64, GOMAXPROCS 4 of 4 threads, 2026-12-16. Load average (1, 5, 15 minutes) before: 5.60 4.82 4.37, after: 3.20 2.63 3.07.

**The slowest write** (a transaction, or an autocommit statement), and how many writes got `database is locked`, in 30 s of each:

| Workload | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| Insert one row, 64 goroutines at once | 12.9 ms | 4.87 s | 2.93 s | 86.0 ms |
| Transactions, 64 goroutines, deferred | 1.40 s, 6565565 locked | 1.26 s, 3844451 locked | 50.2 ms, 2056443 locked | 1.30 s, 2639583 locked |
| Transactions, 64 goroutines, `_txlock=immediate` | 19.0 ms | 4.83 s | 4.03 s | 152 ms |
| Transactions, 64 goroutines, immediate, 2 ms of work in each | 157 ms | 5.01 s, 74 locked | 5.02 s, 29 locked | 1.90 s |
| Transactions, 64 goroutines, deferred, a write first, 2 ms of work in each | 156 ms | 4.94 s, 34 locked | 5.01 s, 38 locked | 1.98 s |
| Transactions, 64 goroutines, immediate, `synchronous=FULL` | 93.9 ms | 5.01 s, 243 locked | 5.01 s, 259 locked | 4.30 s |
| Transactions, 256 goroutines, immediate, 1 ms of work in each | 313 ms | 5.01 s, 245 locked | 5.08 s, 213 locked | 4.35 s |

**Writes done per second**, all goroutines together:

| Workload | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| Insert one row, 64 goroutines at once | 346k writes/s | 49899 writes/s | 35659 writes/s | 31738 writes/s |
| Transactions, 64 goroutines, deferred | 3809 writes/s | 2516 writes/s | 1835 writes/s | 1515 writes/s |
| Transactions, 64 goroutines, `_txlock=immediate` | 20233 writes/s | 14019 writes/s | 9890 writes/s | 9813 writes/s |
| Transactions, 64 goroutines, immediate, 2 ms of work in each | 444 writes/s | 382 writes/s | 376 writes/s | 350 writes/s |
| Transactions, 64 goroutines, deferred, a write first, 2 ms of work in each | 442 writes/s | 376 writes/s | 379 writes/s | 341 writes/s |
| Transactions, 64 goroutines, immediate, `synchronous=FULL` | 1933 writes/s | 818 writes/s | 782 writes/s | 1876 writes/s |
| Transactions, 256 goroutines, immediate, 1 ms of work in each | 881 writes/s | 698 writes/s | 731 writes/s | 693 writes/s |

**The largest WAL** while the case ran. A WAL that keeps growing means the checkpoints copied less than was written, and the writes have not paid for the rest yet:

| Workload | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| Insert one row, 64 goroutines at once | 3.96 MiB | 5.80 GiB | 4.14 GiB | 3.69 GiB |
| Transactions, 64 goroutines, deferred | 204 MiB | 476 MiB | 348 MiB | 277 MiB |
| Transactions, 64 goroutines, `_txlock=immediate` | 3.93 MiB | 2.60 GiB | 1.84 GiB | 1.83 GiB |
| Transactions, 64 goroutines, immediate, 2 ms of work in each | 3.93 MiB | 61.6 MiB | 37.0 MiB | 67.6 MiB |
| Transactions, 64 goroutines, deferred, a write first, 2 ms of work in each | 3.94 MiB | 101 MiB | 63.8 MiB | 106 MiB |
| Transactions, 64 goroutines, immediate, `synchronous=FULL` | 3.93 MiB | 5.76 MiB | 4.23 MiB | 4.01 MiB |
| Transactions, 256 goroutines, immediate, 1 ms of work in each | 3.93 MiB | 134 MiB | 141 MiB | 134 MiB |

<!-- /bench:contention-linux-amd64 -->

- **Deferred transactions that read before they write** fail most of the time with every driver. In WAL mode such a transaction cannot wait for the write lock: once another writer commits, the snapshot it read is old. Start them with `_txlock=immediate`.
- **With `_txlock=immediate`, or a first statement that writes,** no write of this driver got `database is locked`, and the slowest took 19.0 to 313 ms. Writers of one process wait for each other in a queue, in the order they came, so a write waits for the writes ahead of it and no more. With the other drivers they race for SQLite's lock and sleep longer and longer between tries: most writes get through fast, and a few lose again and again until the busy timeout. mattn had writes fail that way in 4 of the 5 such cases, modernc in all but one, and ncruces once (1 write, with 256 goroutines), while most writes waited a few milliseconds.
- **The waits are spread evenly**, so the median is longer with this driver where writers queue: with 2 ms of work in each transaction, 143 ms against 5.9 to 6.1 ms with mattn and modernc, and the 99th percentile 156 ms against 2.4 to 2.8 s.
- **Writes per second** are 16 to 44% higher than mattn's in transactions, 2.4 times with `synchronous=FULL`, and 6.9 times for autocommit inserts, which group commit merges.
- **The WAL of the other drivers grew to gigabytes** in 30 s on this machine: 5.80 GiB for mattn with autocommit inserts and 2.60 GiB with `_txlock=immediate`, 1.83 to 4.14 GiB for modernc and ncruces. SQLite starts the WAL over only at a moment when no connection reads it, and their 64 writers are all inside SQLite, in a transaction or retrying in the busy handler, so that moment does not come. Nothing is lost, but the file keeps its disk space after the load stops. After 30 s of such inserts and a crash, the first read of mattn's database took 2.2 s with the WAL in the page cache and 33 s without, modernc's 1.7 s and 19 s, against 2.3 ms and 63 ms for this driver (`TestReopenAfterCrash`, see [bench/README.md](../bench/README.md)). This driver queues its writers before they enter SQLite and starts the WAL over each 1000 frames: it stayed under 4 MiB, and reached 204 MiB with deferred transactions, whose 64 overlapping reads keep every reader slot of SQLite taken and so can hold off the start over at the 64 MiB limit (see [architecture.md](architecture.md#a-limit-on-the-length-of-the-wal)). On an Apple M4 with 10 cores mattn's WAL stayed at 12 MiB, so how far it grows depends on the machine.

### On Windows

The same test on GitHub's Windows runners, `windows-2025` (x64) and `windows-11-arm` (Arm), every driver on one runner per architecture, run by the `bench-windows` workflow (see [bench/README.md](../bench/README.md)). mattn's cgo is built with the runner's MinGW gcc on x64 and with llvm-mingw on Arm, because the gcc of the Arm runner builds only x86-64. On x64 the databases are on the runner's work disk: on its system disk a flush waited seconds at some minutes of a job, which fell on whichever driver ran then. These runners are shared virtual machines, so their times move more from run to run than those of the linux machine above. The counts of `database is locked` are the part to read.

<!-- bench:contention-windows-amd64 -->
Commit `d75c3b2`, Go 1.27.4, cgo with gcc (x86_64-posix-seh-rev1, Built by MinGW-Builds project) 15.2.0, INTEL(R) XEON(R) PLATINUM 8573C, Windows 10.0.26100.33828 amd64, GOMAXPROCS 4 of 4 threads, 2026-12-01.

**The slowest write** (a transaction, or an autocommit statement), and how many writes got `database is locked`, in 30 s of each:

| Workload | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| Insert one row, 64 goroutines at once | 394 ms | 5.62 s, 19 locked | 5.21 s, 35 locked | 184 ms |
| Transactions, 64 goroutines, deferred | 796 ms, 4002092 locked | 1.99 s, 2332760 locked | 76.4 ms, 403372 locked | 945 ms, 2359655 locked |
| Transactions, 64 goroutines, `_txlock=immediate` | 35.0 ms | 5.50 s, 107 locked | 5.02 s, 103 locked | 1.03 s |
| Transactions, 64 goroutines, immediate, 2 ms of work in each | 180 ms | 5.52 s, 292 locked | 5.03 s, 322 locked | 4.45 s, 4 locked |
| Transactions, 64 goroutines, deferred, a write first, 2 ms of work in each | 206 ms | 5.53 s, 260 locked | 5.02 s, 301 locked | 4.73 s |
| Transactions, 64 goroutines, immediate, `synchronous=FULL` | 134 ms | 5.50 s, 199 locked | 5.02 s, 269 locked | 1.36 s |
| Transactions, 256 goroutines, immediate, 1 ms of work in each | 434 ms | 5.58 s, 1193 locked | 5.02 s, 1205 locked | 4.90 s, 14 locked |

**Writes done per second**, all goroutines together:

| Workload | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| Insert one row, 64 goroutines at once | 253k writes/s | 41790 writes/s | 38171 writes/s | 25587 writes/s |
| Transactions, 64 goroutines, deferred | 2827 writes/s | 4299 writes/s | 1711 writes/s | 1668 writes/s |
| Transactions, 64 goroutines, `_txlock=immediate` | 10834 writes/s | 14911 writes/s | 13228 writes/s | 12038 writes/s |
| Transactions, 64 goroutines, immediate, 2 ms of work in each | 398 writes/s | 396 writes/s | 414 writes/s | 439 writes/s |
| Transactions, 64 goroutines, deferred, a write first, 2 ms of work in each | 389 writes/s | 394 writes/s | 413 writes/s | 435 writes/s |
| Transactions, 64 goroutines, immediate, `synchronous=FULL` | 2597 writes/s | 3546 writes/s | 3165 writes/s | 2650 writes/s |
| Transactions, 256 goroutines, immediate, 1 ms of work in each | 641 writes/s | 634 writes/s | 742 writes/s | 711 writes/s |

**The largest WAL** while the case ran. A WAL that keeps growing means the checkpoints copied less than was written, and the writes have not paid for the rest yet:

| Workload | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| Insert one row, 64 goroutines at once | 3.96 MiB | 14.0 MiB | 14.4 MiB | 29.0 MiB |
| Transactions, 64 goroutines, deferred | 224 MiB | 779 MiB | 322 MiB | 313 MiB |
| Transactions, 64 goroutines, `_txlock=immediate` | 3.93 MiB | 7.51 MiB | 7.58 MiB | 7.07 MiB |
| Transactions, 64 goroutines, immediate, 2 ms of work in each | 3.93 MiB | 3.98 MiB | 4.16 MiB | 4.18 MiB |
| Transactions, 64 goroutines, deferred, a write first, 2 ms of work in each | 3.94 MiB | 4.02 MiB | 4.04 MiB | 5.73 MiB |
| Transactions, 64 goroutines, immediate, `synchronous=FULL` | 3.93 MiB | 3.94 MiB | 3.95 MiB | 4.17 MiB |
| Transactions, 256 goroutines, immediate, 1 ms of work in each | 3.93 MiB | 4.04 MiB | 4.05 MiB | 4.83 MiB |

<!-- /bench:contention-windows-amd64 -->

<!-- bench:contention-windows-arm64 -->
Commit `d75c3b2`, Go 1.27.4, cgo with clang version 23.1.5 (https://github.com/llvm/llvm-project.git 392dfff97d29b59d77e5cac6d4b6ef2585fe7117), Cobalt 100, Windows 10.0.26200.9974 arm64, GOMAXPROCS 4 of 4 threads, 2026-12-01.

**The slowest write** (a transaction, or an autocommit statement), and how many writes got `database is locked`, in 30 s of each:

| Workload | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| Insert one row, 64 goroutines at once | 36.2 ms | 5.49 s, 6 locked | 5.05 s, 4 locked | 161 ms |
| Transactions, 64 goroutines, deferred | 1.41 s, 4493488 locked | 1.87 s, 2914808 locked | 20.8 ms, 508268 locked | 1.41 s, 3246278 locked |
| Transactions, 64 goroutines, `_txlock=immediate` | 162 ms | 5.52 s, 145 locked | 5.02 s, 111 locked | 728 ms |
| Transactions, 64 goroutines, immediate, 2 ms of work in each | 172 ms | 5.59 s, 233 locked | 5.02 s, 336 locked | 5.00 s, 209 locked |
| Transactions, 64 goroutines, deferred, a write first, 2 ms of work in each | 172 ms | 5.57 s, 243 locked | 5.03 s, 331 locked | 4.97 s, 209 locked |
| Transactions, 64 goroutines, immediate, `synchronous=FULL` | 50.1 ms | 5.54 s, 228 locked | 5.02 s, 91 locked | 850 ms |
| Transactions, 256 goroutines, immediate, 1 ms of work in each | 412 ms | 5.62 s, 1048 locked | 5.02 s, 1222 locked | 4.41 s |

**Writes done per second**, all goroutines together:

| Workload | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| Insert one row, 64 goroutines at once | 274k writes/s | 40096 writes/s | 33214 writes/s | 18597 writes/s |
| Transactions, 64 goroutines, deferred | 1408 writes/s | 4643 writes/s | 2266 writes/s | 1196 writes/s |
| Transactions, 64 goroutines, `_txlock=immediate` | 9636 writes/s | 13784 writes/s | 10720 writes/s | 10333 writes/s |
| Transactions, 64 goroutines, immediate, 2 ms of work in each | 405 writes/s | 404 writes/s | 422 writes/s | 400 writes/s |
| Transactions, 64 goroutines, deferred, a write first, 2 ms of work in each | 402 writes/s | 400 writes/s | 421 writes/s | 399 writes/s |
| Transactions, 64 goroutines, immediate, `synchronous=FULL` | 2883 writes/s | 3458 writes/s | 2922 writes/s | 2749 writes/s |
| Transactions, 256 goroutines, immediate, 1 ms of work in each | 660 writes/s | 663 writes/s | 798 writes/s | 687 writes/s |

**The largest WAL** while the case ran. A WAL that keeps growing means the checkpoints copied less than was written, and the writes have not paid for the rest yet:

| Workload | liustack/sqlite | mattn | modernc | ncruces |
| :-- | --: | --: | --: | --: |
| Insert one row, 64 goroutines at once | 3.95 MiB | 12.2 MiB | 12.5 MiB | 25.8 MiB |
| Transactions, 64 goroutines, deferred | 143 MiB | 844 MiB | 426 MiB | 218 MiB |
| Transactions, 64 goroutines, `_txlock=immediate` | 3.93 MiB | 8.94 MiB | 5.25 MiB | 6.37 MiB |
| Transactions, 64 goroutines, immediate, 2 ms of work in each | 3.93 MiB | 3.96 MiB | 3.96 MiB | 4.00 MiB |
| Transactions, 64 goroutines, deferred, a write first, 2 ms of work in each | 3.94 MiB | 3.98 MiB | 4.01 MiB | 4.58 MiB |
| Transactions, 64 goroutines, immediate, `synchronous=FULL` | 3.93 MiB | 3.94 MiB | 3.99 MiB | 4.66 MiB |
| Transactions, 256 goroutines, immediate, 1 ms of work in each | 3.93 MiB | 3.98 MiB | 4.10 MiB | 5.87 MiB |

<!-- /bench:contention-windows-arm64 -->

- **With `_txlock=immediate`, or a first statement that writes,** no write of this driver got `database is locked` on x64 or on Arm, and the slowest took 35.0 to 434 ms. mattn and modernc had writes fail that way in every such case, ncruces in three: with 256 goroutines on x64 (14), and with 2 ms of work in each transaction (4 on x64, 209 in each of the two cases on Arm).
- **Short transactions are slower than mattn's on Windows.** With `_txlock=immediate` and nothing done inside, this driver does 10834 a second on x64 and 9636 on Arm, mattn 14911 and 13784, where on linux this driver does more than mattn (20233 against 14019). This driver's writers take the lock in turn, so almost every transaction runs on a connection that did not make the last commit, and SQLite drops that connection's page cache and reads the pages again, which costs more on Windows than on linux. With mattn the connection that just committed goes again while the others sleep in SQLite's busy handler, so its cache stays warm, and 107 of its writes on x64 and 145 on Arm got `database is locked`. With 1 or 2 ms of work in each transaction the drivers are even: 389 to 641 writes a second for this driver against 394 to 634 for mattn on x64, and 402 to 660 against 400 to 663 on Arm.
- **Autocommit inserts**, which group commit merges, are still the most: 253k a second on x64 and 274k on Arm, against 41790 and 40096 for mattn.
- **The WAL of the other drivers** reached 12.2 to 29.0 MiB in the insert case, against 4 MiB for this driver: the disks of these runners were fast in this run, and on the linux machine above the same case reached gigabytes. With deferred transactions this driver's reached 224 MiB on x64 and 143 MiB on Arm, the others' 218 to 844 MiB (see [wal-growth.md](wal-growth.md)).

## Replication

[Replication](replication.md) copies each commit inside the program, so it costs CPU in the program's process. `BenchmarkGroupCommit` in `replica` inserts one row per call from 8 or 64 goroutines at once (WAL, `synchronous=NORMAL`), with replication off and on. The store is a MinIO on another core of the same machine, so that its work does not fall on the benchmark's, as a store on another machine's would not.

Go 1.27.4, AMD EPYC 7B13 (4 cores, no SMT), Linux 7.0.0-1018-gcp. Both runs are of commit `e6b1daf` on 2026-12-16, one after the other, on GCP B with the databases on its balanced persistent disk (an SSD). Load average before and after: 0.40 and 1.53 for one core, 1.53 and 2.12 for three. 6 runs each, compared with benchstat (`~` is no difference it can tell from noise). The raw output is in [bench/published/replica/](../bench/published/replica/).

One core (`GOMAXPROCS=1` on core 0, MinIO on core 3):

```
              replica off    replica on
g=8           23.64µ ± 1%    24.14µ ± 1%   +2.14% (p=0.002 n=6)
g=64          22.02µ ± 0%    23.12µ ± 1%   +5.00% (p=0.002 n=6)
geomean       22.81µ         23.63µ        +3.56%
```

Three cores (`GOMAXPROCS=3` on cores 0 to 2, MinIO on core 3):

```
              replica off    replica on
g=8           10.25µ ± 3%    10.72µ ± 2%   +4.59% (p=0.002 n=6)
g=64          3.339µ ± 6%    3.546µ ± 3%   +6.18% (p=0.026 n=6)
geomean       5.849µ         6.164µ        +5.39%
```

So an insert costs the same with replication on when one core does all the work (no difference benchstat can tell from noise), and 7% to 11% more on three cores. Run it with a MinIO binary, pinned away from the benchmark (on linux, `MINIO` can name a script that runs `taskset -c 3 minio "$@"`, and the test runs under `taskset -c 0`):

```sh
MINIO=<minio> go test ./replica -run '^$' -bench GroupCommit -benchtime 3s -count 6
```

## Against SQLite in C

The same SQLite 3.54.1 with the options of `engine/sqlite.c`, built by clang `-O2` into a C program that calls the C API itself. The workloads and the four columns are in [bench/README.md](../bench/README.md#against-sqlite-in-c). In short: SQLite(C) and liustack/sqlite(direct) prepare each statement once and run it again and again, calling the C API or the driver itself. The two columns (database/sql) read and write as a program would: a `*sql.Conn` for each reader with `QueryRowContext`, and `db.Exec` for each write. mattn runs SQLite's C through cgo.

### linux/amd64

<!-- bench:native-linux-amd64 -->
Commit `e6b1daf`, Go 1.27.4, clang version 22.1.8 (https://github.com/llvm/llvm-project ca7933e47d3a3451d81e72ac174dcb5aa28b59d1), AMD EPYC 7B13, Linux 7.0.0-1018-gcp x86_64, GOMAXPROCS 4 of 4 threads, 2026-12-16. The median of 10 runs, ± is its 95% confidence interval. Load average (1, 5, 15 minutes) before: 2.58 2.42 1.85, after: 5.60 4.82 4.37.

**How fast the engine computes.** The time each job takes on one connection to `:memory:`, lower is better. The last column is how much longer liustack/sqlite takes than C:

| Benchmark | SQLite(C) | liustack/sqlite | slower than C |
| :-- | --: | --: | --: |
| Insert 1M rows in one statement | **460 ms** ±2% | 525 ms ±2% | +14% |
| Index 1M texts | **392 ms** ±0% | 399 ms ±1% | +2% |
| Sort 1M texts | **3.85 s** ±1% | 4.38 s ±1% | +14% |
| Average 1M rows in 1000 groups | **310 ms** ±0% | 377 ms ±2% | +22% |
| Join 300k rows to a table of 1M on its key | **72.5 ms** ±6% | 86.0 ms ±5% | +19% |
| Recursive CTE of 2M steps | **447 ms** ±1% | 492 ms ±2% | +10% |
| LIKE and string functions on 1M texts | **85.1 ms** ±1% | 93.4 ms ±0% | +10% |
| Build and read 300k JSON objects | **414 ms** ±1% | 511 ms ±1% | +23% |
| sqrt, sin, log and pow of 1M numbers | **164 ms** ±3% | 196 ms ±1% | +20% |
| 4 FTS5 searches in 200k documents | **2.92 ms** ±2% | 3.42 ms ±1% | +17% |
| geomean | 203 ms | 233 ms | +15% |

**Throughput.** Reads or writes done per second by all threads together, on a file of 100k rows in WAL mode, higher is better:

| Benchmark | SQLite(C) | liustack/sqlite(direct) | liustack/sqlite(database/sql) | mattn(database/sql) |
| :-- | --: | --: | --: | --: |
| 1 thread, each reads one row by key | 194k reads/s ±1% | **389k reads/s** ±1% | 298k reads/s ±1% | 107k reads/s ±1% |
| 8 threads, each reads one row by key | 1294k reads/s ±11% | 1341k reads/s ±5% | 1060k reads/s ±10% | 492k reads/s ±8% |
| 64 threads, each reads one row by key | 1117k reads/s ±10% | **1368k reads/s** ±6% | 980k reads/s ±4% | 495k reads/s ±7% |
| 1 thread, each reads one row by key, whole file in cache | 246k reads/s ±2% | **828k reads/s** ±4% | 523k reads/s ±3% | 122k reads/s ±1% |
| 8 threads, each reads one row by key, whole file in cache | 1776k reads/s ±1% | **2536k reads/s** ±6% | 1463k reads/s ±15% | 530k reads/s ±7% |
| 64 threads, each reads one row by key, whole file in cache | 1496k reads/s ±10% | **2239k reads/s** ±8% | 1431k reads/s ±12% | 370k reads/s ±5% |
| 8 threads read as above while 8 others write | 1243k reads/s ±11% | 1135k reads/s ±8% | 714k reads/s ±10% | 176k reads/s ±4% |
| 8 threads, each inserts one row, while 8 others read | 2290 writes/s ±23% | 16661 writes/s ±10% | **29007 writes/s** ±10% | 16224 writes/s ±6% |
| 64 threads, each inserts one row, `synchronous=FULL` | 886 writes/s ±6% | 59754 writes/s ±2% | 59569 writes/s ±3% | 905 writes/s ±8% |

<!-- /bench:native-linux-amd64 -->

### darwin/arm64

<!-- bench:native-darwin-arm64 -->
Commit `3c2a8c7`, Go 1.27.5, Homebrew clang version 22.1.8, Apple M4, Darwin 24.3.0 arm64, GOMAXPROCS 10 of 10 threads, 2026-12-13. The median of 10 runs, ± is its 95% confidence interval. Load average (1, 5, 15 minutes) before: 2.85 2.64 2.35, after: 11.43 9.16 7.09.

**How fast the engine computes.** The time each job takes on one connection to `:memory:`, lower is better. The last column is how much longer liustack/sqlite takes than C:

| Benchmark | SQLite(C) | liustack/sqlite | slower than C |
| :-- | --: | --: | --: |
| Insert 1M rows in one statement | **189 ms** ±2% | 240 ms ±4% | +27% |
| Index 1M texts | 201 ms ±1% | 204 ms ±1% | +2% |
| Sort 1M texts | **1.54 s** ±2% | 1.74 s ±2% | +13% |
| Average 1M rows in 1000 groups | **144 ms** ±1% | 193 ms ±2% | +34% |
| Join 300k rows to a table of 1M on its key | **35.8 ms** ±0% | 46.3 ms ±0% | +29% |
| Recursive CTE of 2M steps | **198 ms** ±1% | 241 ms ±0% | +22% |
| LIKE and string functions on 1M texts | **46.5 ms** ±1% | 47.3 ms ±1% | +2% |
| Build and read 300k JSON objects | **210 ms** ±1% | 231 ms ±0% | +10% |
| sqrt, sin, log and pow of 1M numbers | **67.1 ms** ±1% | 89.3 ms ±1% | +33% |
| 4 FTS5 searches in 200k documents | **1.25 ms** ±1% | 1.83 ms ±1% | +46% |
| geomean | 93.1 ms | 113 ms | +21% |

**Throughput.** Reads or writes done per second by all threads together, on a file of 100k rows in WAL mode, higher is better:

| Benchmark | SQLite(C) | liustack/sqlite(direct) | liustack/sqlite(database/sql) | mattn(database/sql) |
| :-- | --: | --: | --: | --: |
| 1 thread, each reads one row by key | 675k reads/s ±1% | **1088k reads/s** ±3% | 840k reads/s ±2% | 329k reads/s ±1% |
| 8 threads, each reads one row by key | 939k reads/s ±3% | 1590k reads/s ±2% | 1586k reads/s ±3% | 785k reads/s ±4% |
| 64 threads, each reads one row by key | 766k reads/s ±5% | 1487k reads/s ±1% | 1454k reads/s ±4% | 688k reads/s ±4% |
| 1 thread, each reads one row by key, whole file in cache | 896k reads/s ±1% | **2059k reads/s** ±1% | 1437k reads/s ±2% | 400k reads/s ±0% |
| 8 threads, each reads one row by key, whole file in cache | 1400k reads/s ±3% | **3920k reads/s** ±0% | 3130k reads/s ±2% | 873k reads/s ±4% |
| 64 threads, each reads one row by key, whole file in cache | 1129k reads/s ±9% | **3152k reads/s** ±3% | 2586k reads/s ±3% | 757k reads/s ±3% |
| 8 threads read as above while 8 others write | 599k reads/s ±6% | 583k reads/s ±3% | 574k reads/s ±4% | 320k reads/s ±5% |
| 8 threads, each inserts one row, while 8 others read | 18183 writes/s ±2% | **81591 writes/s** ±2% | 76094 writes/s ±3% | 18474 writes/s ±3% |
| 64 threads, each inserts one row, `synchronous=FULL` | 19228 writes/s ±43% | 550k writes/s ±3% | 553k writes/s ±2% | 41613 writes/s ±10% |

<!-- /bench:native-darwin-arm64 -->

What the tables show:

- **Work inside the engine** takes up to 23% longer than in C on linux and up to 46% on darwin, 15% and 21% in the geometric mean, and within 10% of C for an index build or `LIKE`: the Go assembly the C becomes is close to, but not as good as, what clang makes for the machine. The engine also uses musl's string and math functions, the math ones built without fused multiply-add so that every target gives the same bits, where the C program uses the system's.
- **One reader** is faster than in C: liustack/sqlite(direct) reads 1.6 to 3.4 times as many rows a second. In C each read takes the WAL read lock with `fcntl` and gives it back with another, unless another connection of the process holds it. liustack/sqlite keeps the lock about a millisecond after the last reader leaves, so the next read makes no system call (see `internal/vfs`). A system call costs most on the linux VM.
- **Many readers** on linux read more rows than in C: liustack/sqlite(direct) reads 1.0 to 1.5 times as many. C's readers share the lock without system calls too, so part of the lead of one reader is gone. On darwin it stays further ahead, at 1.7 to 2.8 times: there C's readers spend about half their time waiting on the pthread mutex that guards the WAL locks of the process, which macOS puts to sleep in the kernel when threads contend for it. liustack/sqlite's readers join a lock the process holds with one atomic step, and wait for no mutex.
- **Through `database/sql`** a read takes up to 72% more time than liustack/sqlite(direct), and about the same on darwin with 8 readers or more: that is the work of `database/sql` itself, and with 8 readers or more on linux it leaves liustack/sqlite at 82 to 96% of C. mattn pays the same and a cgo call on top. The connection keeps the statement of a read query, so the query is not prepared again each time (see [docs/architecture.md](architecture.md#statements-kept-for-queries)). A `*sql.Stmt` would take the lock of the `*sql.DB` on every query, even one prepared on a `*sql.Conn`, which is why the benchmark uses none.
- **Readers next to writers** read about as many rows as C's when they call liustack/sqlite directly (101% on linux, where the two intervals overlap, and 97% on darwin), and through `database/sql` 65% on linux and 96% on darwin. The writers beside them insert 8.0 to 12 times as many rows as C's on linux and 4.2 to 4.5 times on darwin. The more the writers commit, the less the readers read, with any driver: a reader that sees a new commit drops the pages it holds and reads them again (see [busy-cores.md](busy-cores.md#6-how-to-measure-it)). mattn, through `database/sql` too, inserts about half as many rows on linux and reads about a quarter as many.
- **Writes** are where group commit shows: one commit carries many inserts, so with 64 writers and `synchronous=FULL`, where each of C's writers waits for its own fsync, liustack/sqlite inserts 28 to 67 times as many rows. Next to readers it inserts 4.2 to 13 times as many as C.

## What the numbers say

- **Reads** are faster than with cgo: one row by key in about half the time (3.78 µs against 7.03 to 9.39 µs on linux), 100k rows in 34 ms against 54 to 80 ms, a user with its 400 comments in 480 µs against 820 µs to 1.10 ms. A call into the engine is a plain Go call, with no cgo crossing, and a read transaction takes no lock in the kernel when another read of the process is running or just ended (see `internal/vfs`).
- **Many writers** are where group commit shows: from 8 writers up, one commit carries many inserts. At 64 writers an insert costs 3.33 µs against 22.3 to 29.7 µs with the other drivers (4 threads). With `synchronous=FULL` the gap grows with the cost of a commit: at 64 writers an insert costs 26.7 µs against 1.28 to 23.4 ms. On the Mac, modernc at 64 writers spends its time in SQLite's busy handler, whose sleeps grow the longer a writer waits. When one file's writes are not enough, [scaling.md](scaling.md) has what limits them and what several files give.
- **Readers next to a writer** (ReadWrite, 4 threads): this driver serves the readers fastest (2.23 µs a read against 3.54 to 6.72 µs) and its writer writes the most (41.1k writes a second, against 27.5k with ncruces and 14.7k with mattn).
- **One writer** (Insert) is close to mattn on both machines. The time goes to the WAL write and the locks SQLite's protocol asks for, the same system calls for every driver.
- **Join and group** (Aggregate), which is all work inside the engine, takes as long as with cgo on linux and 12% longer on darwin: the engine is the same C, compiled by LLVM, and the Go assembly it becomes is close to, but not as good as, what clang makes for the machine.
- **Large text values** are read 12% slower than with mattn on linux (100 rows of 200 KB in 9.00 ms against 8.02 ms) and about as fast as with modernc and ncruces. On darwin mattn reads them 6% faster, and this driver is as fast as ncruces and faster than modernc.
- **Allocations**: a number is copied straight into the `Scan` destination (`driver.RowsColumnScanner`, Go 1.27), without boxing it in an interface, so a scan allocates half as often as with mattn and modernc.
- **Against SQLite in C**, work inside the engine takes 13% (linux) and 21% (darwin) longer in the geometric mean. One reader is faster than C, as a read makes no system call for its lock. Many readers on linux read more rows than C's calling liustack/sqlite directly, and 85 to 98% through `database/sql`. With group commit, 64 writers insert 28 to 69 times as many rows. Readers next to writers on linux read 101% of C's rows calling liustack/sqlite directly and 65% through `database/sql`, with writers that insert 8.0 to 12 times as many.
- **Point on linux** includes one `fstat` per query, for every driver: when the WAL is empty, as it is in a fresh copy of the fixture, SQLite reads the size of the database file at the start of each read. A system call costs about 0.8 µs on this VM, which is most of the gap between linux and darwin in that row.

## Running them again

`make bench` on a quiet machine, `benchrun publish` to make a set of `bench/published/`, then `make bench-docs` to write the tables. The steps and the options are in [bench/README.md](../bench/README.md). On a shared machine, pin the single-thread runs to one core (`taskset`, `GOMAXPROCS=1`) and take the parallel runs only when nothing else runs.
