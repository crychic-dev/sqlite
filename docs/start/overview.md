---
summary: 'What liustack/sqlite is, who it is for, how to install and open a database, how these docs are organized and where to start'
description: 'liustack/sqlite is a pure Go SQLite driver without cgo for database/sql. See what it gives a Go program, how to open a database, and where to read next.'
audience: app
order: 1
read_when:
  - Looking for a SQLite driver for Go that needs no cgo and no C compiler
  - Meeting liustack/sqlite for the first time and wondering what it is and whether it fits
  - Not sure which doc to read first, or where to find a topic
---

# liustack/sqlite docs

liustack/sqlite is the fastest cgo-free SQLite driver out there, fully compatible with Go's `database/sql`. Real-time backup to Cloudflare R2 is built in, which keeps your app stable and reliable on a single VPS. Concurrent writes wait their turn, so `database is locked` means real overload, never bad luck.

It is for Go programs that keep their data in SQLite and want to stay pure Go: one static binary, cross-compiled from any machine, no C compiler in the build or in the container. Until now that meant giving up speed. Here the cgo driver is the one that falls behind.

liustack/sqlite is at v0.3. The APIs may still change before v1.

## A first look

```sh
go get github.com/liustack/sqlite
```

```go
import "github.com/liustack/sqlite"

db, err := sqlite.Open("app.db")
```

`db` is a `*sql.DB` of `database/sql`, and what a server needs is already chosen: WAL mode, `BEGIN IMMEDIATE`, a busy timeout and a pool of connections.

## How the docs are organized

- [Start](principles.md): what the driver promises a program, and whether one server with SQLite is enough for it.
- [Guides](../guides/database-is-locked.md): step by step help for what a program on SQLite runs into, such as locked errors, schema changes, a growing WAL file and SQL from untrusted sources.
- [Queues and changes](../queue-and-changes/queue.md): message queues in the database, the changes of a table handed to your code, and realtime updates for browsers.
- [Backup and replication](../backup/replication.md): keeping a live copy of the database in S3-compatible storage and restoring it.
- [Performance](../performance/benchmarks.md): how fast the driver is, and how it compares with other drivers, PostgreSQL and message brokers.
- [How it works](../how-it-works/architecture.md): how the driver works inside: its layers, group commit and the statements it keeps.
- [Reference](../reference/stats.md): what the numbers the driver reports mean, and which SQLite and Go versions the code comes from.

## What you should know first

- **Go and `database/sql`.** The driver is a `database/sql` driver, so the way you open a database, run queries and use transactions is the way you already know. It works with Go 1.26.6 and every Go 1.27 patch release.
- **No cgo, no C compiler.** It builds with `CGO_ENABLED=0` and cross-compiles like ordinary Go code, on linux, darwin and windows, on amd64 and arm64. A build for any other target stops at compile time with an error that names the supported ones.
- **A new minor release of Go waits to be checked.** A patch release of Go works the day it comes out. Only a new minor release stops the build until the driver is checked against it. [Go versions](../reference/upstream.md#go-versions) says why and how to build before then.
- **SQLite itself.** One file, one writer at a time. The driver queues the writers of a program in Go, so you do not have to.

## Next steps

- [Running SQLite in production: what this driver promises](principles.md): what to count on, and what it will not trade for speed.
- [SQLite database is locked in Go](../guides/database-is-locked.md): how to write transactions that never get the error.
- [Back up SQLite to S3 or Cloudflare R2](../backup/replication.md): a copy of the database, restored on a new machine.
- [A job queue in SQLite for Go](../queue-and-changes/queue.md): background jobs without Redis.
