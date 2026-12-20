# The queue beside RabbitMQ, BullMQ and honker: how to run it

The numbers of [docs/performance/queue-compared.md](../../docs/performance/queue-compared.md) come from four programs that run the same four loops, each against one product:

| Directory | Runs | Against |
| --- | --- | --- |
| `liustack/` | the benchmarks of package `queue` (`queue/bench_test.go`), with a Prefetch of 0, 100 and 1000 for `Consume` and `Through` | this driver |
| `rabbitmq/` | `rabbit_test.go` with [amqp091-go](https://github.com/rabbitmq/amqp091-go) | a RabbitMQ node on the same machine |
| `bullmq/` | `bench.mjs` with [BullMQ](https://github.com/taskforcesh/bullmq) for Node | a Redis on the same machine |
| `honker/` | `honker_test.go` with honker's Go binding | [honker](https://github.com/russellromney/honker)'s extension, loaded into mattn/go-sqlite3 |

The loops: `Push` (one message at a time, each call waited for), `PushTx` or `PushBatch` (1000 messages, then one wait), `PopAck` (take one, confirm it) and `Through` (pushing and taking at once). Messages are 100 bytes. `Push`, `PopAck` and `Through` run with 1, 16 and 64 goroutines. In package `queue` since v0.3 they are `Publish`, `PublishTx`, `Consume` (a Consume of 1, 16 or 64 workers, each result a write of its own) and `Through` (as many goroutines publish as Consume has workers). Producers and consumers connect before the clock starts. What is left inside it is small against 3 seconds: closing the connections, the one connection of RabbitMQ's `PushBatch`, and what a worker of BullMQ or honker sets up as it starts.

Everything lives in a work directory you name. Nothing is installed on the machine, and deleting the directory removes it all. The scripts are for linux/amd64. Put the work directory on a real disk: on a memory file system a sync costs nothing and the numbers mean nothing.

## This driver

```sh
go test -c -o "$W/queue.test" ./queue
QUEUE_COMMIT=$(git rev-parse --short HEAD) bench/queue/liustack/run.sh "$W" > liustack.txt
bench/queue/liustack/prefetch.sh "$W" > liustack-prefetch.txt
```

`prefetch.sh` runs `BenchmarkConsume` with a Prefetch of 0, 10, 100 and 1000, in turns, for 10 rounds. It is the table of [docs/queue-and-changes/queue.md](../../docs/queue-and-changes/queue.md#prefetch).

## RabbitMQ

`setup.sh` downloads Erlang and RabbitMQ and checks their hashes. `run.sh` starts the broker with the settings it is released with, runs the benchmarks against a quorum queue and a classic queue, with a prefetch of 1 and of 100, and stops the broker.

```sh
bench/queue/rabbitmq/setup.sh "$W"
(cd bench/queue/rabbitmq && go test -c -o "$W/rabbit.test" .)
bench/queue/rabbitmq/run.sh "$W" > rabbitmq.txt
```

## BullMQ

BullMQ's first library is the one for Node, so this benchmark is the one program here that is not in Go. `setup.sh` needs gcc and make. It downloads Node, builds the Redis server from its source and installs BullMQ from the lock file. `run.sh` starts Redis with its append-only file, runs `bench.mjs` with `appendfsync always` (Redis answers a write after it is on the disk) and with `appendfsync everysec`, and stops Redis.

```sh
bench/queue/bullmq/setup.sh "$W"
bench/queue/bullmq/run.sh "$W" > bullmq.txt
```

One Node process has one `Queue` that every loop adds to, and one `Worker` whose concurrency is the number of goroutines of the other three. The last column of a line is the share of one core the Node process used: near 100, Node is the limit and not Redis.

## honker

`build.sh` needs gcc and git. It downloads a Go and a Rust into the work directory, builds honker's extension at v0.6.0, and builds the benchmarks against a copy of honker's Go binding. The binding sets `synchronous=NORMAL` and has no option for another, so the copy has one change: with `HONKER_SYNC=full` in the environment it sets `FULL`. `run.sh` runs both.

```sh
bench/queue/honker/build.sh "$W"
bench/queue/honker/run.sh "$W" > honker.txt
```

`TestProbeParts` in `probe_test.go` times the statements of one claim on their own, with 1, 1000 and 10000 messages waiting:

```sh
HONKER_EXT="$W/out/libhonker_ext.so" "$W/out/honker.test" -test.run TestProbeParts -test.v
```

## Reading the output

Each run prints `go test -bench` lines with a `msg/s` column, three for each benchmark. `median.sh` prints the middle one of each, under its file and the setting it ran with:

```sh
bench/queue/median.sh liustack.txt rabbitmq.txt bullmq.txt honker.txt
```

The outputs behind the published tables are in `bench/published/queue/`, the one of `TestProbeParts` too. Run the four one after the other on a machine that does nothing else: they use every core.
