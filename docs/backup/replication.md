---
summary: 'How to keep a copy of a database in S3-compatible storage with the replica package, bring it back on a new machine or to an earlier time, take it over from another machine, what happens when the machine is lost or the rules are not followed, what the store costs, what replication changes for the program, and its limits'
description: 'Keep a live copy of your database in S3-compatible storage, restore it on a new machine or to an earlier time, and know what happens when the store is down.'
audience: app
order: 1
read_when:
  - Setting up replication of a database, or restoring one
  - Asked what the replicator guarantees, or what happens while the store is down
  - Asked what a lost machine means for the data, or what replication costs on R2 or S3
  - Start or a write failed with ErrOtherWriter, ErrNeedsRestore, ErrTakenOver, ErrHeadMissing, ErrBroken, ErrStopped, ErrOutcomeUnknown or ErrNotCommitted
  - A write must be in the store before the program answers (SyncCommit)
  - Looking at the data before a bad deploy, rolling the database back, replacing the local database, or moving a replicated database to another machine
  - Changing the user-facing behavior of replica
---

# Back up SQLite to S3 or Cloudflare R2 from a Go program, and restore it

The `replica` package keeps a copy of a database in S3-compatible storage (AWS S3, Cloudflare R2, MinIO and the like), a second or so behind the live file, so that a lost machine costs seconds of writes, not the database. It runs inside your program: there is no other process to deploy.

## What it is for, and what it is not

It is for a backup that never breaks. What it promises:

- A restore gives back a state the database really had, from one history, never a mix of two.
- With `SyncCommit()`, a write that returned without an error is in that history, in the store.
- A lost machine loses only about the last second of writes, and none that returned without an error under `SyncCommit()`.

It is not for failing over by itself or keeping a database up across machines. When a machine is lost, a person starts the program on another one and it restores the backup. The replicator never trades the backup's correctness for running without a pause or without a person. If a program must keep every write through the loss of a machine, with no manual step, it needs a distributed database, not a backup.

Use it by the rules on this page, and the driver keeps the promises above. Outside them, what happens is yours to handle, and the driver keeps two things only: the backup is not broken, and it tells you loudly what happened. What each case does, and how to handle it step by step, is in [when the rules are not followed](#when-the-rules-are-not-followed).

## Start

Open the database as usual, then call `replica.Start` before anything writes to it:

```go
db, err := sqlite.Open("app.db")
if err != nil {
	return err
}
defer db.Close()
if err := replica.Start(ctx, db, replica.Store{URL: url}); err != nil {
	return err
}
```

`sqlite.Open` is the recommended way. A database opened with `database/sql` works the same:

```go
db, err := sql.Open("sqlite", "app.db")
if err != nil {
	return err
}
defer db.Close()
if err := sqlite.OptimizePool(db); err != nil { // optional: the pool of sqlite.Open
	return err
}
if err := replica.Start(ctx, db, replica.Store{URL: url}); err != nil {
	return err
}
```

That is the whole setup: one line more than without replication. The name of the database is only in the line that opens it, and `db.Close()` ends replication. Call `Start` right after opening the database, before migrations and `queue.New`: `Start` fails if a statement of your process wrote to the database file through this driver before it, so that the mistake shows the first time the program runs. That counts every write since the process first opened the file while it was not replicated, through any `*sql.DB`, also one closed since, and also a write after `db.Close` ended replication, by a connection that was still in use: a later `Start` in the same process fails then. `PRAGMA` settings in the DSN, such as `_pragma=user_version(3)`, do not count as writes. A write through another database's connection that attached the file (`ATTACH`) and detached it again is not seen. The check is there to catch the mistake while you develop, not to guard the data: a process keeps the last 1024 files it saw written, and on a file system that does not record when a file was made (some on Linux), a file renamed, or deleted and made again at its path, can be taken for another. What `Start` finds in the database is checked all the same ([a new machine](#a-new-machine)).

Each `Start` checks that the store keeps the conditional writes the replica needs ([stores](#stores)), reads the head of the replica (`<path>/head`, the one object that names what the replica holds), and writes it, so that this process is its one writer from then on. It fails when the store cannot be reached (in the process that uploads: see [several processes](#several-processes-on-one-machine)), when another machine wrote the replica last (`replica.ErrOtherWriter`, [a new machine](#a-new-machine)), when the database is empty on the machine that writes the replica and the replica holds data (`replica.ErrNeedsRestore`, [a new machine](#a-new-machine)), for a database not in WAL mode (one opened with `_pragma=journal_mode(delete)`, say: `sqlite.Open` and `sql.Open` choose WAL), and for a database in memory or opened read-only. It fails for a `*sql.DB` whose connector another package wraps (as tracing packages do), as `sqlite.OptimizePool` does. Every error of `Start` is a `*replica.StartError`, whose `Fenced` says whether this machine changed the head of the replica: `replica.HeadNotWritten` when it sent no write of the head that may land and the head it read is not its own, `replica.HeadWritten` when one landed, in this `Start` or in an earlier one whose head it read (a machine that wrote the replica before then stops at its next write), and `replica.HeadMaybeWritten` when one may have landed, or may still, such as a write of an earlier start that got no answer. `errors.Is` and `errors.As` find the error under it, such as `replica.ErrOtherWriter`. A `Start` refused because another machine wrote the replica last, or because the database is empty and the replica holds data, sends no write of the head and moves nothing on the disk.

Write nothing to the database until `Start` returned. A write of your process before the call makes it fail. A write while it restores the replica into a new database makes it fail too, and nothing is copied over that write. As it copies the restored replica into the new database, it holds the write lock for about a second per GB: a write of another process waits for it, and fails with `database is locked` if that takes longer than its busy timeout.

`Store.URL` has the form `s3://bucket/path`, one path for each database. Its query parameters accept `endpoint` (default `https://s3.<region>.amazonaws.com`) and `region` (default `AWS_REGION`, or `us-east-1` if unset). R2 uses `region=auto`:

```
s3://my-bucket/app.db?endpoint=https://<account>.r2.cloudflarestorage.com&region=auto
```

Plain `http://` endpoints work on `localhost`, `127.0.0.1` and `::1`, such as a MinIO on your laptop. For a host other than this machine, such as `http://minio:9000` in another container, set `Store.AllowHTTP`. An empty `Store.URL` is an error, not a way to turn replication off: leave out `replica.Start` for that.

By default, credentials come from `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN`. You can set `Store.Credentials` instead, with `replica.StaticCredentials` for fixed keys or your own `CredentialsProvider` (for example, wrapping the AWS SDK's instance role provider). No replicator error, status or event shows the secret or the session token.

Options of `Start` you may want to change:

| Option | Default | What it does |
| --- | --- | --- |
| `replica.SyncInterval(d)` | 1s | How often committed changes are copied into the staging folder and uploaded. Longer means fewer uploads, and more writes lost with the machine |
| `replica.Retention(d)` | 24h | How far back a restore can go at least. A snapshot of the database is uploaded every `Retention` or once a day, whichever is more often, and what is older than the newest snapshot made `Retention` ago leaves the replica with the next version of the head after that. The newest snapshot is always kept |
| `replica.StagingLimit(n)` | 1 GiB | Staging stops once staged changes not uploaded pass this size (for example, while the store is down). The last full copy of the database among them does not count |
| `replica.OnEvent(f)` | none | Gets what replication does on its own (a restore, a full copy, a stop) and the errors of its work in the background, as they happen ([health](#health)) |
| `replica.RestoreIfEmpty()` | off | Restores the replica into the database when the database is empty and the replica holds data, and takes the replica over from the machine that wrote it last: only for a machine with no disk that lasts ([below](#a-machine-with-no-disk-that-lasts)) |

## What it costs

The store bills requests and storage. Requests are most of the bill, and they follow how often the database is written, not how large it is.

### The most it costs

A database written every second of every day, with an R2 account (or an S3 bucket) of its own, pays this each month for requests:

| | Requests a month | R2 | S3 |
| --- | --- | --- | --- |
| Default: a copy each second | about 2.7 million writes and 2.6 million reads | about $9 | about $14.50 |
| `SyncCommit()`: each commit waits for the store | about 6.5 million writes and 6.5 million reads | about $27 | about $38 |

The `SyncCommit()` row is for commits that never stop, measured from a cloud server to R2: about 2.5 uploads a second, as many with 64 goroutines committing as with one. Commits made while an upload is under way share the next upload, so more writers do not make more uploads, and a server further from the store makes fewer uploads and pays less.

Storage comes on top. R2 keeps 10 GB free, S3 bills about $0.023 per GB a month, and a database of 1 GB keeps about 2 to 3 GB in the bucket.

### What makes it cost more

The table above is the usual most for small writes, not a hard limit. These cost more:

- A WAL that grows by more than about 16 MB between two uploads: each 16 MB is an upload of its own.
- A change of more than 64 MiB: it goes up in parts, four requests or more.
- Merges that cannot use the files still on the disk, after a restart for example: they download each upload once more, a read for each upload. With the default that is up to about 5.2 million reads a month in all, still free on R2 and about $1 more on S3. With `SyncCommit()` at 0.1 seconds it is about 26 million reads, about $4.30 more on R2 and $5.20 more on S3.
- Other databases or other use of R2 in the same account: the free requests of R2 are for the account, not for one bucket.
- Each `Start`: a few requests more, to check the store and read the replica.

### What your database costs

Most databases are not written every second. The bill follows the seconds in which something was committed:

    writes a month = about seconds with a commit + 2 x minutes with a commit + 6,000
    reads a month  = about seconds with a commit

Each second with a commit is one upload and one read of the head after it. Each minute with a commit adds a merged file and a write of the head, and the merges of each hour, the snapshots of a database of 1 GB and the listings of the replica add about 6,000 a month. The merges read the files still on the disk, and download nothing on the usual path.

R2 bills $4.50 for each million writes, or part of one, after the first million each month, and $0.36 for each million reads, or part of one, after the first 10 million ([R2 pricing](https://developers.cloudflare.com/r2/pricing/)). S3 bills $5 a million writes and $0.40 a million reads, with none free.

| The database is written | Writes a month | R2 | S3 |
| --- | --- | --- | --- |
| Every second, all month | about 2.7 million | about $9 | about $14.50 |
| Every second, 8 hours a working day | about 660,000 | $0 | about $3.60 |
| In 5 seconds of each minute, all month | about 310,000 | $0 | about $1.60 |

With `SyncCommit()`, count uploads in place of seconds: each commit is an upload of its own, except that the commits made during one upload share the next. A database written a few times a minute pays about the same as with the default.

### Choosing

| | Writes a lost machine takes with it | A commit waits for | Cost if written every second |
| --- | --- | --- | --- |
| Default | about the last second | the local disk | about $9 on R2, $14.50 on S3 |
| `SyncInterval(10 * time.Second)` | about the last 10 seconds | the local disk | $0 on R2, about $1.90 on S3 |
| `SyncCommit()` | none of the commits that returned | the local disk, then usually two to four requests to the store one after another, about 0.4 seconds, under 1.2 seconds for 99 in 100 | about $27 on R2, $38 on S3 |

The wait and the cost of `SyncCommit()` are measured from a cloud server to R2 with `TestSyncCommitWait` ([bench/README.md](../../bench/README.md)), see [waiting until a write is in the store](#waiting-until-a-write-is-in-the-store).

Every row restores the same way, and `db.Close` uploads the last writes in each. The numbers are counts of the requests each upload makes, at the prices of December 2026.

## A new machine

One machine writes a replica: the one whose staging folder (`app.db-replica/`) wrote the head last. Another machine that starts with the same URL is refused with `replica.ErrOtherWriter` and writes nothing, so that a laptop with a copy of the production settings never writes over the backup. To move the replica to a new machine, or to bring it back after the machine was lost:

1. Stop the program on the old machine if it runs. Its `db.Close` uploads the last writes.
2. On the new machine, with the program stopped and no database at its path, run `replica.Restore` with `replica.TakeOver()`, from a command of its own, never from the start of the program:

   ```go
   p, err := replica.Restore(ctx, "app.db", store, replica.TakeOver())
   ```

   Give it the same `Store.URL` as the program, letter for letter: the next `Start` takes a URL written another way (another order of its query parameters, a slash at the end) for another replica, and fails with `ErrOtherWriter`.

3. Start the program. `Start` goes on from the database `Restore` put in place: it restores nothing and uploads no copy of it.

Without `TakeOver()`, `Restore` fails with `ErrOtherWriter`, whose `*replica.OtherWriterError` says which machine wrote the replica last and where it ends, and writes nothing. With it, `Restore` takes the replica over in the store first: from then on this machine writes the replica, and the old one, if it still runs, stops the next time it writes ([taken over](#taken-over)). `TakeOver()` is not bound to one version of the head: what the old machine writes until then is in the replica, and what it writes after is only on its disk. Stop it first. Then `Restore` restores the latest state, or the one `replica.At` or `replica.AtTXID` picks, with every check a restore makes ([below](#restoring-to-a-file)), and puts it in place. Every error of `Restore` with `TakeOver()` is a `*replica.StartError`, whose `Fenced` says whether it changed the head. Once it took the replica over, its errors say `replica.HeadWritten`, such as when the store goes down while it downloads: the old machine stops at its next write, and `Restore` run again, with no `TakeOver()`, goes on from there.

`Restore` refuses a database, `-wal` or `-journal` already at the path, and a process that replicates the database: stop the program, move the database with its `-wal` and `-shm` aside (do not delete them), and run it again. It never writes over a file. It fails with `replica.ErrNoReplica` when the store holds no replica, and with `replica.ErrHeadMissing` when the head is gone and objects of the replica are there. What this disk staged for the database it replaces is moved into `app.db-replica/aside/<time>-restore/`, never uploaded.

An empty database over a replica that holds data is not restored on its own, and `Start` writes nothing. On a new disk, such as the one `sqlite.Open` makes on a new machine, `Start` fails with `replica.ErrOtherWriter`, as on any machine that did not write the replica last. On the machine that writes the replica, after the database was lost and its staging folder `app.db-replica/` stayed, it fails with `replica.ErrNeedsRestore`. Run `Restore` (with `TakeOver()` when another machine wrote the replica last), or start with `replica.RestoreIfEmpty()` ([below](#a-machine-with-no-disk-that-lasts)): `Start` then restores the latest state into the database before it returns, with every check a restore makes. `replica.OnEvent` gets an `EventRestored` with the TXID, and `Status` counts it in `Restores`.

"Empty" means the database is new, with what the WAL holds: nothing in `sqlite_schema` (no table, index, view or trigger), no page but the first, and no change of the schema ever made in it (its schema cookie, which `PRAGMA schema_version` reads, is 0). A database whose tables were all dropped is not empty: it is a state of its own, and `Start` never restores the replica over it. `user_version` and `application_id` do not count, so a DSN may set them, as each connection opens: the restored database has the replica's. Replacing it loses nothing. Once `Start` began, though, a commit to the database, even one of `user_version` alone (by a connection the pool opens meanwhile, whose DSN sets it), or a checkpoint by another program that starts the WAL over, makes `Start` fail before it copies anything over the database: open the connections and call `Start` before the program writes. SQLite gives the restored database the schema version and change counter of the new one, so its first page differs from the replica's: `Start` uploads that one page as the replica's next state, not the database.

A first start, with no replica at the URL, makes one: a snapshot of the database, and the head. A URL whose path has a typo points to an empty path, and `Start` cannot tell that from a first start: it starts a new replica there. A machine that wrote another replica before says so with an `EventNewReplica`, which names the old URL, the old replica and the TXID it ends at or after. A bucket, an endpoint or credentials that are wrong are errors.

Run migrations after `Start` returned, on every machine: a migration that runs first makes tables in a new database, which is then no longer empty, and `Start` does not restore the replica into it. It fails with `ErrOtherWriter`, or, on the disk that writes the replica, uploads the migrated database as the newest state. The same goes for a migration that another process runs, such as a command that runs before the server starts: open the database the same way and call `replica.Start` first, then migrate and close it, or run it only once the server's `Start` returned.

If the replica's pages are of another size than the new database's (8192 bytes against the default 4096, say), `Start` fails and copies nothing. A database in WAL mode cannot change its page size, and rebuilding the replica with other pages (`VACUUM`) can renumber the rows of a table with no `INTEGER PRIMARY KEY`, which would not be the state the replica holds. The error says what to do: stop every process that has the database open, check that it is still empty (a process that did not wait for `Start` may have written to it), move the database with its `-wal` and `-shm` aside, keeping them, and start again with the database opened with the replica's page size, `_pragma=page_size(8192)`. A program that opens its database the same way on every machine never meets this.

### A machine with no disk that lasts

On a platform that starts each instance with an empty disk and runs one instance at a time (Fly Machines with no volume, Cloud Run and the like, with deploys that stop the old instance first), every start is a new machine. `replica.RestoreIfEmpty()` restores the replica whenever the database is empty and the replica holds data, and takes the replica over from the machine that wrote it last:

```go
err := replica.Start(ctx, db, store, replica.RestoreIfEmpty())
```

A database that holds data is not taken over this way: it gets `ErrOtherWriter` as without the option. A database that is the latest state of the replica is not restored again. What this disk staged before is moved aside, never uploaded. Use it only where the platform makes sure one instance runs at a time. When a deploy starts the new instance before it stops the old one, the new one takes the replica over at once, the old one stops writing, and the writes of its last round (about a second) are not in the replica. A laptop with these settings and an empty database takes over production ([the table below](#when-the-rules-are-not-followed)).

## When the database and the replica went apart

On the machine that writes the replica, `Start` goes on from the end of the replica only where it can prove that the database goes on from there: the staged files lead from the end, each read whole and checked, and the WAL goes on from the last of them, or the database is the state the replica ends at. Where it cannot prove it, the database is the truth: `Start` puts it after the end of the replica as a full copy, and `OnEvent` gets an `EventFullCopy` whose `Err` says why. It happens after the database was changed while the program was stopped (with the `sqlite3` shell or another tool whose checkpoint started the WAL over, as the shell does when it closes the database), replaced or copied back from an older copy, after a power loss with `synchronous=NORMAL` cut commits the replica already holds, or a failed sync of the WAL cut them and the process ended before the replicator saw it, and when the staging folder was lost or damaged. Nothing is lost: the state the replica ended at stays restorable by its TXID for as long as `Retention` keeps it, and the states before it as [what the store holds](#what-the-store-holds) says.

Staged files that `Start` does not upload and whose bytes the replica does not hold (after the end and not on the way to the database, of another branch, damaged, or of another replica) are never deleted. `Start` moves them into a folder of their own, `app.db-replica/aside/<time>-start/`, and `OnEvent` gets an `EventMovedAside` with the folder and why for each file. A `Start` that makes a new replica moves every file staged before it into `app.db-replica/aside/<time>-new/` the same way. Nothing reads them again: look at them if you want, then delete the folder. A staged file before the end that `Start` could not compare with the replica, because the store did not answer for its object, stays where it is, and the next `Start` compares it again.

To keep the state of the replica rather than the database's (after a power loss under `synchronous=NORMAL`, the replica can hold commits the database lost): take the TXID before the full copy from the event and [go back to it](#going-back-to-the-fork-point) as to a fork point.

A machine that did not write the replica last is different: `Start` fails with `ErrOtherWriter` and writes nothing, whatever its database holds, as when an old disk image is started. Then:

- **To keep the local database**, stop the program, move the database with its `-wal` and `-shm` aside, run `Restore` with `TakeOver()`, then put the three files back over the restored database, and start the program. `Start` cannot prove that the database goes on from the replica: it uploads it as a full copy (`EventFullCopy`), the newest state, and the state the replica ended at stays restorable by its TXID. Put back all three files, or move the `-wal` and `-shm` of the restored database aside first: SQLite applies a newer `-wal` to an older database, and the result is broken.
- **To keep the replica**, [start over from the replica](#starting-over-from-the-replica).

Change data through the program itself, so that this never comes up. Until a person chooses, the database is not replicated. Let the program stop with the error, so that the service manager shows its line, rather than run without a backup. The line says which machine wrote the replica last, where it ends, and what to run.

## What changes for your program

- **Writes never wait for S3**, unless you start with `SyncCommit()` ([below](#waiting-until-a-write-is-in-the-store)). Commits are copied into a staging folder beside the database (`app.db-replica/`) and uploaded in the background. A slow or down store never slows a write or makes it fail.
- **The database stays in WAL mode, and the replicator runs the checkpoints.** While replication runs, `PRAGMA wal_checkpoint`, setting `wal_autocheckpoint`, any `journal_mode` other than WAL and `locking_mode=EXCLUSIVE` return an error, also on connections that were open before `Start` and in statements prepared before it. The replicator checkpoints every time the WAL grows by 4000 frames (about 16 MB with 4 KiB pages). Once the WAL passes `_wal_limit` (64 MiB by default), the checkpoint waits up to 100 ms for readers so the WAL can start over, just as the driver does without replication ([architecture.md](../how-it-works/architecture.md#a-limit-on-the-length-of-the-wal)). Frames still held by a read transaction stay, so a read that never ends lets the WAL grow. The replicator keeps a read transaction of its own open from one read of the WAL to the next, so that no frame leaves the WAL before it is staged. When it waits for readers past `_wal_limit`, it trades that read for one that reads only the database file, once every frame is copied there, and it keeps none while staging is stopped, so it does not keep the WAL from starting over. Full copies read the whole database like any other reader, so the WAL grows by whatever is written while they run.
- **A checkpoint of another program cannot drop changes.** Writes of another process (such as the sqlite3 shell or another program) are staged and uploaded with the others. Because of the read the replicator keeps, its checkpoints copy only what the replicator has staged, and the WAL starts over only when everything in it was staged. So `PRAGMA wal_checkpoint(TRUNCATE)` or `(RESTART)` there usually reports busy. It succeeds only right after the replicator copied the whole WAL into the database file and before anything new was written, and then nothing is lost: every change in the WAL was already staged. If the replicator still finds that the WAL went on in a way it did not see, it stages a full copy of the database and reports it (`EventFullCopy`). Nothing is lost, but the whole file must be uploaded. Do not let other programs checkpoint a replicated database all the same: in one rare order of events, a checkpoint of another process could have a state staged that never existed.
- **A failed sync of the WAL or the database costs a full copy.** Either one stops the WAL on linux and darwin ([architecture.md](../how-it-works/architecture.md#when-a-sync-of-the-wal-or-the-database-fails)). When the sync of the WAL failed with `synchronous=NORMAL`, the driver cuts from the WAL the commits since its last good sync, as a power loss would: `synchronous=NORMAL` allows losing the last commits, and `FULL` does not, since each commit is synced before it returns. The database as it is stays the truth: once the WAL works again, the replicator stages a full copy of it after what it staged, and writes and replication go on. When the cut took commits, `OnEvent` gets `EventFullCopy` with a `*replica.CutError`, and `Status.Err` holds it until the next upload. Its `Staged` says whether the cut took commits already staged: the replica holds them, and they restore by their TXIDs (`From` to `To`) while `Retention` keeps them. Its `Unstaged` says whether it took commits not staged yet, which no replica holds. Each is `replica.MaybeLost` when the driver cannot tell what the cut took. `Replica` and `Generation` say which replica and which numbering the TXIDs are of: `Generation` counts within one run of the process: it is 0 when the process starts and goes up by one each time a damaged staged file makes the driver give its TXID and those after it out again (below), so two reports of two runs can have the same `Generation` for TXIDs that name different states. On windows the driver keeps SQLite's own behavior and does not stop the WAL.
- **A staged file damaged on the local disk costs a full copy.** Each staged file is checked against the checksum it was written with as it is read for its upload. One that does not match is never uploaded: the database as it is goes up as a full copy in its place, and `OnEvent` gets `EventFullCopy` with the reason (`Status.FullCopies` counts it). The damaged file and the files staged after it go into `app.db-replica/aside/` (`EventMovedAside`), never deleted, and their TXIDs are given out again to what is staged next. When a failed sync of the WAL had cut commits staged in those files, the reason of the full copy names them with their numbering: the database lost them, and only the files moved aside hold them. Nothing is lost, but a disk that changes the bytes of files is failing: replace it.
- **Writes stop for good when another machine took the replica over** ([taken over](#taken-over)), or the head of the replica is gone: each write to the database in this process fails with `replica.ErrStopped`, and reads go on. Only a new process writes again.
- **One process uploads a database file at a time** ([several processes](#several-processes-on-one-machine)), and one `Start` per file in a process: a second one in the same process fails.
- **A replicated file cannot be attached.** Running `ATTACH` on it fails, whether from another database's connection or its own, in the process that uploads and in those that follow it, because writes through `ATTACH` would go around the replicator. While its staging folder (`app.db-replica/`) is there, `ATTACH` of it fails in every process, also in one that never calls `Start`: its WAL is kept for the next `Start`, and only a connection that opens the file as its main database starts the WAL over past `_wal_limit`. Open it as the main database instead. Likewise, `Start` fails while a connection has the file attached.
- **A replicated file has one name.** `Start` fails on a database file with more than one name (hard links): SQLite keeps a WAL for each name, and processes that open two names would each replicate the file.
- **Disk:** the staging folder holds unuploaded changes and the last staged file. After they go up, the staged files of the last minute or two and the files merged in the last hour (at most 120 of them and `StagingLimit` bytes) stay on disk, so that the merges read them there instead of downloading them. Leave room for `StagingLimit`, your largest transaction, a full copy of the database, and the work on the replica: a snapshot is one more copy of the database, and a merge writes the merged file beside the files it merges, downloading those it does not have, so a database that rewrites most of its pages every minute may need room for many copies of itself during the hourly merge. Staging stops only after pending data passes `StagingLimit`, so the final staged write (such as a large transaction) can push usage above the limit, and the last full copy does not count toward it. A restore on a new machine needs room for one more copy of the database, and for the files it downloads, while it runs.
- **CPU:** copying each commit costs a little on the writer's side. [Benchmarks](../performance/benchmarks.md#replication) has the numbers.

## How far behind the copy is

When the store is up and nothing is backlogged, the copy is usually `SyncInterval` plus one round of uploads behind the last commit. A round uploads each file staged since the last one to a key of its own, and reads the head after each: a file is in the replica once that read finds the head still this machine's. The head itself is written about once a minute, with the merges, and takes in what went up since.

`replica.Status(db).Latest` is the newest state in the replica, a `Point`. A `Point` has a `TXID` and a `Time`. A TXID numbers replica files: each copy into staging gets one TXID and holds every commit since the previous copy. Restore points fall at file boundaries, not individual commits. `replica.AtTXID(p.TXID)` restores the exact state of a `Point` for 30 minutes at least. After that the replica keeps only the end of each minute, and later of each hour, and `AtTXID` of a state in between fails, naming the nearest one before it that restores ([what the store holds](#what-the-store-holds)). Every later state holds its commits all the same.

## Waiting until a write is in the store

To have each write in the store before you answer the request, start replication with `replica.SyncCommit()`:

```go
err := replica.Start(ctx, db, replica.Store{URL: url}, replica.SyncCommit())
```

Then every call that commits (`Exec`, `tx.Commit`, a `Query` that writes) waits, before it returns, until its commit is in the replica. What a call returns:

- **nil**: what the call committed, and every commit made before it began to wait, is in the replica. A restore after this machine is lost holds it.
- **The error of a write that ran outside a transaction**, such as a constraint that failed, as it is, after the same wait and with the same promise for what committed before it.
- **An error that satisfies `errors.Is(err, replica.ErrNotCommitted)`**: the call committed nothing. It was refused before it ran, or it failed before it could commit: its SQL did not compile, its context ended or the busy timeout passed while it waited for the write lock, or a statement in a transaction failed. Its own error is under it, for `errors.Is` and `errors.As`. Retry it. Writes are refused so once the oldest call waiting has waited 10 seconds, or staging stopped at `StagingLimit` (`replica.ErrBackupUnavailable`), and once replication stopped or ended (`replica.ErrStopped`).
- **Any other error of the driver satisfies `errors.Is(err, replica.ErrOutcomeUnknown)`**, a `*replica.OutcomeUnknownError`: the call may have committed, in whole or in part, and may not be in the store yet. Its context ended while it waited, another machine took the replica over, replication ended, or SQLite could not tell whether a commit went through (an I/O error as it committed). No error satisfies both.
- **The errors of `database/sql` itself**, as they are: a context that ended before the call got a connection of the pool, or `sql.ErrTxDone` once the context of a transaction ended before its `Commit`. The call did not reach the driver, and ran nothing.

Do not retry a call whose outcome is not known blindly: it may write twice. Retry a write that can run twice, such as `INSERT ... ON CONFLICT DO NOTHING`: once the retry returns nil, the first try is in the store too, if it committed. Or call `Wait` on the error, which returns true once what the call committed is in the store, and false once this machine was taken over or replication ended. Do not look with a read: a read may see a commit that is not in the store yet. The error keeps the error of SQLite, for `errors.Is` and `errors.As`. `Committed` is true when the driver can show that some of the call committed on this disk, some, not all, and false tells nothing. When a staging covered the call before its wait ended, `TXID` is the last state it may have committed into: the call is in the replica once `Status(db).Latest.TXID` reaches it. `TXID` is 0 when no staging covered the call: use `Wait`. After a takeover, `Fork` is the fork point, and `Lo` and `Hi` bound the TXIDs of the call's commits: above `Lo`, up to `Hi`. When the fork point is not a lower bound, the call is in the replica if the fork point is at `Hi` or after, and not if it is at `Lo` or before. Otherwise restore the fork point and look ([taken over](#taken-over)).

What it changes:

- A commit waits for the local disk, then usually two to four requests to the store one after another: measured from a cloud server to R2, half the commits waited under 0.42 seconds, 99 in 100 under 1.2 seconds, and the longest 1.5 seconds. It waits after the write lock is let go: other writes commit meanwhile, and the commits made during one upload share the next one. It waits longer when the WAL grows by more than about 16 MB between two uploads, when uploads are behind, and for a change of more than 64 MiB. A change of more than 64 MiB that takes over 10 seconds to upload makes other writes fail with `replica.ErrBackupUnavailable` meanwhile, as a store that is down does.
- Each call that waits holds a connection of the pool until it returns.
- A write with rows (`INSERT ... RETURNING`) reads all its rows into memory before it waits.
- Reads never wait, and may see commits whose calls still wait. The error of a read (a query that writes nothing) comes as it is.
- It needs `synchronous=FULL`, the default of the driver: `Start` fails below it, and so does a write on a connection set below it later.
- It needs the one process of the machine that replicates the database: `Start` with it fails with `replica.ErrNotReplicator` while another process replicates the database, and `Start` in another process fails the same way while this one does ([several processes](#several-processes-on-one-machine)).
- Once `db.Close` ended replication, the connections of the file still open in this process refuse writes.
- Each commit is an upload of its own, except that the commits made during one upload share the next ([what it costs](#what-it-costs)).

## Health

`replica.Status` gives a `replica.State`, where replication of a database is: what it does now (`Phase`), the process of this machine that uploads (`Replicator`), the newest state in the replica (`Latest`), the replica, epoch and version of the head this process writes, how long the oldest staged change not in the replica yet has waited (commits not staged yet, those of the last `SyncInterval`, do not count), the bytes waiting, what keeps the replica behind, where this machine's history left the replica once it was taken over (`Fork`), and the restores and full copies since `Start`. For a health check:

```go
s, err := replica.Status(db)
if err != nil || s.Err != nil || s.Lag > time.Minute {
	w.WriteHeader(http.StatusServiceUnavailable)
}
```

`s.Err` is nil when nothing keeps the replica behind. It is the error of the last upload, an error matching `replica.ErrStagingFull` while staging is stopped, a `*replica.StoppedError` once replication stopped for good (`Phase` is then `replica.PhaseStopped`, and the error also matches why: `replica.ErrTakenOver`, `replica.ErrHeadMissing`), or the error of the last copy into the staging folder that failed, such as a folder that cannot be written, until one goes through. `sqlite.Stats()` reports the same numbers in `Replica`, for a status page with everything ([stats.md](../reference/stats.md)).

The package prints nothing and logs nothing. What replication does on its own goes to `replica.OnEvent`, if you give it, as it happens: a restore (`EventRestored`), a full copy and why (`EventFullCopy`), a failed upload (`EventUploadFailed`, the first and then at most one a minute) and the uploads that go through again (`EventUploadsResumed`), staging stopped (`EventStagingFull`), another machine that took the replica over (`EventTakenOver`), replication stopped for another reason (`EventStopped`), a new replica made at an empty path by a machine that wrote another one (`EventNewReplica`), a takeover from another process of this machine (`EventTookOver`), such a takeover that failed (`EventTakeoverFailed`, the first and then at most one a minute), and staged files moved aside, with the folder and why for each (`EventMovedAside`). `OnEvent` runs in a goroutine of its own, one event at a time, with no lock of the replication held, so it may call `Status`. While it has not returned, only the latest event of each kind waits for it, but every `EventRestored`, `EventFullCopy`, `EventNewReplica` and `EventMovedAside` waits, since each tells what happened once, and `db.Close` returns once it got those that wait. An `Event` logs as a group with `log/slog`, so a program that wants a log line writes one line:

```go
replica.Start(ctx, db, store, replica.OnEvent(func(e replica.Event) {
	slog.Info("replica", "event", e)
}))
```

The function runs on a goroutine of the replicator, or in `Start` and `db.Close`: it should return soon, and must not call `db.Close` or wait for a write. The errors `Start`, writes and `db.Close` return carry their facts in fields, for `errors.As`: `*replica.OtherWriterError`, `*replica.TakenOverError`, `*replica.HeadMissingError`, `*replica.StoppedError`, `*replica.OtherReplicaError`, `*replica.OutcomeUnknownError` and `*replica.CloseError`.

## Shutting down

`db.Close()` ends replication: it stages what is left, checkpoints, and uploads, giving the uploads 10 seconds at most. Stop taking requests first, so that the last writes are in:

```go
srv.Shutdown(ctx) // stop taking requests first
db.Close()        // replication ends with it, uploading what is left
```

What could not be uploaded in time stays staged, and the error of `db.Close` says how many bytes. The next `Start` uploads them first. If staging was stopped at `StagingLimit`, `db.Close` uploads the staged files first, then stages a full copy covering later commits and uploads it within the same 10 seconds. If the store is still down, the error matches `replica.ErrStagingFull`, and the next `Start` stages and uploads that full copy. Connections still in use when `db.Close` runs keep working, but what they commit after it is outside replication. When one of them held a write transaction as `db.Close` ran, the next process that calls `Start` uploads a full copy that holds those commits. Otherwise, once SQLite moved them into the database file, as it does when the last connection closes, the next `Start` uploads a full copy too. Finish with every connection before `db.Close`. With `SyncCommit()`, those connections refuse writes once `db.Close` ran, and a call that committed as it ran gets nil only when its last upload took the commit, `ErrOutcomeUnknown` otherwise.

Closing another `*sql.DB` of the same file does not end replication: only the one `Start` was given does.

## When the machine is lost

A single failed disk is handled by the RAID or replicated volume under your VPS. This replica covers the rarer case where the whole machine and its disks are lost: a new machine takes the replica over ([a new machine](#a-new-machine)) and restores the database with every commit up to about the last second. Any commits from that final second are the ones not uploaded yet.

Measured with `TestLostOnKill` ([bench/README.md](../../bench/README.md)): a process replicates to Cloudflare R2 with default settings while goroutines insert rows, then gets SIGKILL so uploads stop immediately, just as when a machine is lost. The replica is restored on the same machine and compared against every write the process had acknowledged. Setup: a server in Google Cloud (us-west1, 4 cores) to R2, 10 s of writes and then a random time below 1 s before each kill, 10 kills for each rate. The window is about `SyncInterval` plus two requests to the store:

| Writes a second | Kills | Acknowledged writes missing | Newest write in the replica, before the kill | Restore |
| --: | --: | --: | --: | --: |
| 100 | 10 | 32 to 111 | 0.33 to 1.13 s, mean 0.80, all 10 under 1.2 | 1.2 to 1.5 s |
| 1,000 | 10 | 331 to 1,055 | 0.34 to 1.07 s, mean 0.69, all 10 under 1.1 | 1.2 to 1.6 s |

The one-second window holds only while uploads keep up with writes: at 1,000 small rows a second, the WAL grows by about 0.1 MB/s. At full speed, 64 goroutines write 30 to 40 MB/s. When the link to the store carries less than the WAL grows, what waits for upload keeps growing, and a lost machine loses all of it.

For comparison, managed Postgres in its default setup:

- **Amazon RDS in one Availability Zone** uploads its transaction log every 5 minutes, so losing the instance typically loses up to 5 minutes of writes. Recovery is started by hand and takes from about 10 minutes to hours ([AWS](https://aws.amazon.com/blogs/database/amazon-rds-under-the-hood-single-az-instance-recovery)).
- **Supabase** backs up once a day unless you pay for point-in-time recovery, whose worst case is 2 minutes ([Supabase](https://supabase.com/docs/guides/platform/backups)).
- **A synchronous standby** (RDS Multi-AZ) requires a second instance and slows commits, and still loses commits when replication falls back to asynchronous or a wait is cut short ([MySQL](https://dev.mysql.com/doc/refman/8.4/en/replication-semisync.html), [PostgreSQL](https://postgresql.org/message-id/FDE157D7-3F35-450D-B927-7EC2F82DB1D6%40amazon.com)).

When a write must not be lost even then, start replication with `replica.SyncCommit()` ([above](#waiting-until-a-write-is-in-the-store)): a write that returned without an error is in the store.

## While the store is down

Writes go on as usual and changes pile up in the staging folder. Any request that fails with a temporary error (no response, 5xx or 429) is tried again up to twice within a second or two, so an occasional dropped connection or brief 503 does not fail the job. A write of the head is not tried again this way: the replicator reads the head to learn whether it went through, and writes the next version in a later round. Only the write that makes a new replica is sent again as it was, and the store takes it once at most. After that, the job tries again with longer waits after each failure, up to a minute apart. `OnEvent` gets `EventUploadFailed` at the first failure and at most once a minute after, and `EventUploadsResumed` once uploads go through again.

With `SyncCommit()`, the calls that committed wait meanwhile, each until its context ends, and once the oldest has waited 10 seconds, new writes are refused before they run, with an error that satisfies `replica.ErrNotCommitted` and `replica.ErrBackupUnavailable`. Writes go again once the store takes the commits.

A store also refuses every request when the clock of the machine is far from its own: the uploads fail the same way, and `Status.Err` says why. Keep the clock of the machine set by NTP.

Once staged changes pass `StagingLimit` (the last full copy not counted), staging stops, `OnEvent` gets `EventStagingFull`, and `Status.Err` matches `replica.ErrStagingFull`. Checkpoints still run, so the WAL does not grow because the store is down. When the store comes back and the staged files finish uploading, the replicator uploads a full copy of the database and goes on staging from there. Changes written while staging was stopped do not have their own restore points. If the machine is lost while the store is down, any unuploaded changes are lost with it: no design can keep them while the store cannot be reached.

A `Start` needs the store, to read and write the head. So does another process of the machine that takes over from the one that uploaded ([several processes](#several-processes-on-one-machine)): until the store answers, it tries again, and the writes of that time wait in the WAL.

## Looking at an earlier state

The database only goes forward: no earlier state ever becomes the replica's state again. To see how the data was before a bad deploy, or to take some of it back, copy that state into a file of its own:

```go
p, err := replica.RestoreFile(ctx, "before.db", store, replica.At(t))
```

`replica.At(t)` picks the last state staged at or before `t`, and `replica.AtTXID(p.TXID)` the state of a `Point`, such as `Status(db).Latest`, while the replica keeps it ([what the store holds](#what-the-store-holds)). Read the copy with any SQLite tool, and write what you want back to the database as new writes, through the program. `Start` on the copy fails with `ErrOtherWriter`.

To make an earlier state the database again (a roll back), on the machine that writes the replica: stop the program, move the database with its `-wal` and `-shm` aside, run `replica.Restore(ctx, "app.db", store, replica.AtTXID(n))`, and start the program. `Start` uploads the restored state as the newest state of the replica, after every state it holds, which stay restorable by their TXIDs.

## Moving to another machine

Stop the program on the old machine first: its `db.Close` uploads the last writes. Then run `Restore` with `TakeOver()` on the new machine, with no database there, and start the program, as on [a new machine](#a-new-machine).

If the old program still runs when the new one takes over, the old one stops writing at its next upload ([taken over](#taken-over)). Its last writes stay on its disk: [bring them back](#bringing-writes-back).

## Taken over

When another machine took the replica over, this one learns it at its next upload: replication stops with `replica.ErrTakenOver`, `OnEvent` gets `EventTakenOver`, and from then on each write to the database in this process fails with `replica.ErrStopped`. Reads go on. With `SyncCommit()`, the calls that waited get `ErrOutcomeUnknown`, with the fork point in `Fork`, and the writes after satisfy `ErrNotCommitted` too. The `*replica.TakenOverError` says which machine writes the replica now, and the fork point: the replica holds this machine's states up to that TXID, and what it wrote after is only on its disk. `Status` gives the fork point too (`Fork`).

A fork point can be a lower bound (`ForkPoint.LowerBound`). A running machine gets one when it learns of the takeover before the other machine finished starting, or when the other machine took in a file this one uploaded and had not counted yet. So does a clone of a machine with its memory, which wrote under the same epoch, and a machine that stopped after it was taken over, whose disk keeps the last TXID it had uploaded when it last wrote the head (the head is written about once a minute). The replica may hold some writes after it. When such a lower bound is older than the oldest snapshot the replica keeps (`ForkPoint.BeforeOldest`), the fork may be before that snapshot or after it, which cannot be told: the error names both.

A fork point can also be unknown (`ForkPoint.Unknown`, with TXID 0). A machine gets one when its database never held a state of the replica as far as its disk shows: a machine that took the replica over, a new one or one that wrote it before, and was taken over before its restore was copied in, or before its full copy was uploaded. The replica holds nothing this machine wrote since it took over. When its database holds data, compare it with the latest state of the replica to find what it wrote.

A fork point says where the history of the replica leaves this machine, not where its database is now. The database can be before it, after a power loss under `synchronous=NORMAL`, a failed sync of the WAL, or another database put in its place, and a diff of it against the replica then holds changes backward. Each fork point says so in its text.

Only the process that uploads stops its writes. The other processes of the machine that follow it ([several processes](#several-processes-on-one-machine)) and other programs, such as the `sqlite3` shell or a cron job without `Start`, still write to the database, and what they write from then on is only on this disk too: stop them as well, and bring their writes back with the others.

Stop the program there. Then either [bring its writes back](#bringing-writes-back), [start over from the replica](#starting-over-from-the-replica), or, to keep this machine's database and drop what the other machine wrote, stop the other machine and [keep the local database](#when-the-database-and-the-replica-went-apart) with `Restore` and `TakeOver()`: what the other machine wrote is then not in the latest state, only in the history of the replica, by TXID.

### Bringing writes back

To find what a machine that was taken over wrote after the fork, and write it back:

1. Stop the program on that machine.
2. Run `RemoveLocal` there ([below](#replacing-the-local-database)). When the database holds writes the replica does not, it is moved aside, with its staging folder, into `app.db.removed-<time>`, never deleted or uploaded, and the result holds the fork point (`Removal.Fork`). When it removed the database instead, the machine held nothing the replica lacks: you are done.
3. Restore the replica at the fork point, and at its latest state:

   ```go
   if _, err := replica.RestoreFile(ctx, "base.db", store, replica.AtTXID(fork.TXID)); err != nil {
   	return err
   }
   if _, err := replica.RestoreFile(ctx, "latest.db", store); err != nil {
   	return err
   }
   ```

   The fork point is in the result of `RemoveLocal`, in the `ErrTakenOver` of that machine, in the `ErrOtherWriter` it gets when it starts again, and in its `Status`: any one will do. When it is a lower bound, part of what follows may be in the replica already: step 5 finds it.
4. `sqldiff base.db app.db.removed-…/app.db` lists what that machine changed after the fork.
5. Check each change against `latest.db`. Leave out what is there already (a clone may have uploaded it, or the program retried it), and let a person decide on rows the new writer changed since. Write the rest back through the program that runs now, as new writes.

When the fork point is older than the oldest snapshot (`ForkPoint.BeforeOldest`), it no longer restores: use that snapshot's TXID (`ForkPoint.Oldest`) for `base.db`. Step 4 then also lists the changes the new writer made after the fork, backward (a balance it set from 100 to 200 shows as set back to 100). Do not write the list back as it is: write back only what you can tell this machine did from elsewhere, such as the program's logs or a time column.

### Starting over from the replica

To drop this machine's database and take the latest state of the replica instead, with this machine as the writer:

1. Stop the program on this machine. Make sure no other machine writes the replica, and stop it if one does.
2. Run `RemoveLocal`. When the database holds writes the replica does not, it is moved aside, not deleted.
3. Run `Restore` with `TakeOver()`, then start the program: it writes the replica from then on. With `RestoreIfEmpty()`, `Start` restores and takes over itself.

### Going back to the fork point

To make the replica's latest state the one at the moment a machine was taken over, dropping what other machines wrote after (it stays in the history of the replica, by TXID):

1. Stop the program on every machine.
2. Run `RemoveLocal` on the machine that is to write.
3. `Restore(ctx, "app.db", store, replica.AtTXID(fork.TXID), replica.TakeOver())`.
4. Start the program. It uploads the restored state as the newest state of the replica, after every state it holds.

When the fork point is the new empty database of a replica that was taken over before anything was written (TXID 1), there is no data to go back to, and an empty database never goes after the replica: `Start` fails with `ErrNeedsRestore`. Use a new path for the replica, and delete the old one with the store's tools.

## Checking that the backup restores

A backup never restored is not known to be one. `replica.Verify` restores the latest state of the replica into a temporary file, with every check a restore makes, and removes it. Then it checks that each other file the replica names is in the store:

```go
p, err := replica.Verify(ctx, store)
```

It only reads the replica, so it can run anywhere, at any time, beside the program. It needs room for one copy of the database in `os.TempDir()`, and for the files it downloads. Run it now and then, from a job of its own.

## Restoring to a file

`replica.RestoreFile(ctx, "copy.db", store)` rebuilds a database from the replica as a new file: the latest state, or the one `replica.At` or `replica.AtTXID` picks. It reads the head and the list of files it names, with no listing of the bucket, downloads the newest snapshot that fits and every file after it, and checks each one: its SHA-256, the state of the database before it, and the state after applying it. It then runs `PRAGMA integrity_check` on the result, and puts the file in place only after every check passes. It never writes over a file, nor beside a WAL or journal that is there, and leaves nothing beside the file. It never takes the replica over, and `TakeOver()` is refused: to put the database back, use `Restore`.

The work on the replica deletes files 10 minutes after the head stops naming them. A restore that finds a file of its plan gone, or a head that no longer names a file it read, plans again from the new head, up to three times more, then fails. A restore of the latest state goes on to the newer state, and fails only when this comes four times in a row, which takes a long restore of a replica that is written meanwhile. A restore to a TXID or a time fails when merging took the state it asked for away while it ran: the error names the nearest TXID before it that restores.

When the log of the replica does not follow its head, and the head read again is the same, `Start`, `Restore`, `RestoreFile` and `Verify` fail with `replica.ErrBroken`: something other than the driver wrote or deleted objects of the replica. They fail before they write, but for a `Start`, or a `Restore` with `TakeOver()`, that finds the log broken just after it wrote the head: its `Fenced` then says `replica.HeadWritten`. `Start`, `Restore`, `Verify`, and `RestoreFile` of the latest state or of a time read the log after the head, and fail again. `RestoreFile` with `AtTXID` of a TXID up to where the head ends does not read it: copy that state out with it, put it in place as the database, and start a new replica from it at a new path.

If an index uses a collation or a function of your program (`x COLLATE fold`, or an index on an expression that calls one), `PRAGMA integrity_check` needs them, as SQLite does to read that index. A search table made with a tokenizer of your program (`sqlite.WithTokenizer`) needs the tokenizer in the same way, and one of `chinese1` with words of your own needs `chinese.Words` called with those words before. `Start` takes them from the database it is given. Give them to `Restore`, `RestoreFile`, `Verify` and `RemoveLocal` with `replica.DriverOptions`, the options you give `sqlite.Open` (those of `sqlite.Register` count without it). Without them, the check fails and the error names `DriverOptions`:

```go
p, err := replica.RestoreFile(ctx, "copy.db", store, replica.DriverOptions(sqlite.WithCollation("fold", fold)))
```

## Replacing the local database

`replica.RemoveLocal` takes the local database away, safely: it removes it when the replica holds all of it, and moves it aside otherwise. Stop every process that has the database open first:

```go
rm, err := replica.RemoveLocal(ctx, "app.db", store)
```

It holds the database locked from start to end, so no process reads or writes it meanwhile. It restores the latest state of the replica, with every check a restore makes, and compares it with the database page by page. It never uploads anything. It reads every staged file whole. Only when they are the same, and every staged file checks, is of this replica, is not after its end and holds the bytes the replica holds for its TXID (compared by SHA-256, as `Start` compares them), does it remove the database, its `-wal`, `-shm` and the files of `-replica` the driver writes. What else is in `-replica`, such as `aside/` or a file you put there, goes into a new folder beside the database, `app.db.removed-<time>`, and `MovedTo` and `Why` say so. Otherwise (the database went apart from the replica, it holds writes that were never uploaded, a staged file is damaged, of another replica, or not what the replica holds for its TXID, a start of a new replica left its first file in `app.db-replica/new/`, the replica does not restore, or the store cannot be reached), it moves them into a new folder beside the database, `app.db.removed-<time>`, and says so in the `replica.Removal` it returns: `MovedTo`, why (`Why`), where the replica ends (`End`), the TXIDs staged here and not in the replica (`UnsentFrom` to `UnsentTo`), and, when this machine wrote the replica and another took it over, the fork point (`Fork`). Nothing is ever lost.

Before it removes or moves anything, it writes the name of that folder in `app.db.removing` and moves every commit from the WAL into the database file. From then on until it ends, no process of the driver opens the database: `sqlite.Open` fails and says to run `RemoveLocal` again. A connection that opened the file a moment before, while `RemoveLocal` checked the replica, waits for the lock, and fails once it gets it: while `RemoveLocal` runs, its note is there, and once the files are removed or moved, the path no longer names the file the connection opened, also when a new database was made there since. Nothing it writes commits. So nothing writes to the database between the check and the removal, and when the removal or the move stops half way, as when the process is killed, no program makes a new database at the path. The next `RemoveLocal` goes on into the same folder. It fails, touching nothing, while a process has the database open or replicates it, or when a staged file, or the folder `app.db-replica/new/` where a start puts the first file of a new replica, cannot be read. It follows symbolic links as SQLite does, also a linked folder with `..` after it, so it works on the files SQLite opens at the name it is given, and the folder it returns is beside them.

Its staging folder goes with the database, so the next `Start` on this machine no longer knows the replica: it fails with `ErrOtherWriter`. To start here again, run `Restore` with `TakeOver()`, or start with `RestoreIfEmpty()`, as [starting over from the replica](#starting-over-from-the-replica) says.

## Several processes on one machine

Call `Start` in every process that opens the database, right after opening it: the server, and the commands beside it, such as a migration run before the server starts, or a cron job. One process uploads at a time, the one that holds the lock of the staging folder (`app.db-replica/lock`). The kernel lets the lock go when that process ends, also when it is killed.

- **The process that gets the lock** does what this page says: it checks the replica, restores it into a new database with `RestoreIfEmpty()`, and uploads. It writes how it stands into `app.db-replica/state` for the other processes. While it starts it also holds `app.db-replica/start`, and once it is ready it holds `app.db-replica/ready` until it lets the lock go, so that the others never take a state file left by an earlier process for its own, also when a process that starts fails or is killed.
- **A process that does not get it** makes no request to the store and reads no credentials, in `Start`, as it writes and in `db.Close`. `Start` checks that the process that holds the lock replicates to the same bucket and path (else it fails with `replica.ErrOtherReplica`, naming that process and both URLs), waits until that process is ready (with `RestoreIfEmpty()` on a new machine, until it restored the replica), and returns. Its connections then run no checkpoint and refuse the PRAGMAs that would, so its writes stay in the WAL and the other process uploads them with its own. It takes the lock in the background within a second of it being free, and from then on it uploads, going on from the staging folder: no full copy. Its takeover is a `Start` of this machine: it reads the head and writes it. When another machine wrote the replica meanwhile, it uploads nothing, and `Status.Err` and `OnEvent` (`EventTakeoverFailed`) say why. When the store cannot be reached, it tries again later. `Start` checks there what it can without a request, such as an `http://` endpoint on another host without `AllowHTTP`, so that such a setting fails at once, not at the takeover.
- **`Status` there** reads only the state file: it gives the other process's numbers, `Phase` is `replica.PhaseFollowing` and `Replicator` is its pid. `Start` with `SyncCommit()` does not follow: it fails at once with `replica.ErrNotReplicator`, and so does `Start` in any process while one replicates with `SyncCommit()`.
- **No connection of this driver checkpoints a file another process replicates**, in any process: not the driver's own checkpoints, not `PRAGMA wal_checkpoint` (which returns busy), not a checkpoint through an attached database, and not the one SQLite runs as the last connection of the database closes: while any process holds the lock, the replicator's own process too, that connection leaves the WAL as it is, and the replicator stages it later. So a process that never calls `Start` writes the same way while another process holds the lock, with no checkpoint, also on connections it opened before. While the staging folder exists, it does not checkpoint either, until the WAL passes `_wal_limit`, so a migration run between stopping and starting the server needs no `Start`: the next `Start` stages its writes from the WAL. Once the WAL passes `_wal_limit` it starts over, and the next `Start` uploads a full copy ([above](#when-the-database-and-the-replica-went-apart)): give a large migration a larger `_wal_limit` in its DSN, or call `Start` in it. With `_wal_limit=0` the limit is 64 MiB while the folder is there, since nothing else would ever start the WAL over.
- **A cron job or a migration that starts while the server runs** follows it. When the server stops first (a deploy), the job takes over and uploads until its `db.Close`, then the new server takes over. On a new machine, run `Restore` before any of them starts ([a new machine](#a-new-machine)). With `RestoreIfEmpty()` instead, and `Start` in the job too, they need no order: whichever process starts first restores the replica, and the others wait for it.

The sqlite3 shell and other programs are not covered: their frames are uploaded with the others, and their checkpoints cannot start the WAL over while the replicator runs.

## Several databases

One `Start` for each file, each with a path of its own: here `urlOf` gives one, such as `s3://my-bucket/events.db` for `events.db`.

```go
for _, name := range []string{"app.db", "events.db"} {
	db, err := sqlite.Open(name)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := replica.Start(ctx, db, replica.Store{URL: urlOf(name)}); err != nil {
		return err
	}
}
```

Each replicator has its own goroutines, staging folder and connection to the store. After a machine is lost, each file is restored on its own, so the files can be up to a second apart.

## When the rules are not followed

What each case does, and how to handle it. The backup stays whole in every row.

| What you did | What happens | What to do |
| --- | --- | --- |
| Ran `Restore` with `TakeOver()` on a new machine while the old one still ran | The takeover succeeds: the new machine goes on from the latest state of the replica, and the old one gets `ErrTakenOver` at its next write of the replica, after which its writes fail (`ErrStopped`) and its reads go on. The replica holds everything up to the takeover. What the old machine committed after is only on its disk (usually its last second, whose callers got nil) | Stop the old machine and [bring its last writes back](#bringing-writes-back). Do not `Start` the old machine again |
| Started two new machines on an empty path at the same moment | One makes the replica. The other gets `ErrOtherWriter`, or `ErrHeadMissing` when it saw the first one's snapshot before its head was there, and writes nothing more. A snapshot it uploaded may stay in a folder of a replica ID no head names | Keep the first. Start the other again: it then gets `ErrOtherWriter`, and is a second machine on one replica like any other (stop it, or give it a path of its own). Delete the folder of the other replica ID with the store's tools |
| Started a machine from a disk image (a cloud disk snapshot, a copied disk) that points at the same replica, while the original went on working after the image | The new machine gets `ErrOtherWriter` and writes nothing. The original and the replica are not touched | For a test machine: give it another replica path, or no replication. To have it replace the original: stop the original, then [start over from the replica](#starting-over-from-the-replica) (the database in the image is older than the replica: do not keep it) |
| The same, but the original never wrote to the replica after the image, or only finished the write of the head it was making at that moment (its database barely changed) | The two disks are the same, and the new machine is taken for a restart of the original: it takes the replica over. The original gets `ErrTakenOver` at its next write of the replica and refuses writes from then on, reads go on. The replica is whole. The original's last writes are only on its disk, and a few staged at the moment of the image may have been uploaded by the new machine | To keep the new machine: stop the original and [bring its writes back](#bringing-writes-back) (step 5 finds those uploaded already). To keep the original, either stop the new machine and [keep the local database](#when-the-database-and-the-replica-went-apart) of the original with `Restore` and `TakeOver()`: the original goes on with its own database, and what the new machine wrote is not in the latest state (it stays in the history, by TXID). Or stop the new machine and [start over from the replica](#starting-over-from-the-replica) on the original, keeping what the new machine wrote and dropping the original's writes after the fork. When the original's database is still empty, the first way does not work (an empty database put back gets `ErrNeedsRestore`): to drop what the new machine wrote, [go back to the fork point](#going-back-to-the-fork-point) |
| Copied the production settings (`.env`) to a laptop and ran the program | Usually the laptop gets `ErrOtherWriter` and writes nothing. Production and the replica are not touched. With `RestoreIfEmpty()` in the program and an empty database on the laptop, the laptop takes production over: production gets `ErrTakenOver` and refuses writes from then on (reads go on). The replica is whole, and what the laptop writes after goes into it too. Production's last writes before it was taken over are only on its disk | First case: give the laptop another replica path. Do not run `Restore` with `TakeOver()` there. Second case: stop the program on the laptop at once, then on production [keep the local database](#when-the-database-and-the-replica-went-apart) with `Restore` and `TakeOver()`: production goes on with its own database, nothing is lost, and what the laptop wrote is not in the latest state. Except when production's database is still empty (just deployed, no table yet): an empty database put back gets `ErrNeedsRestore`, so restore it instead, and what the laptop wrote becomes production's latest state. If you do not want it, [go back to the fork point](#going-back-to-the-fork-point), and when the fork point is the new empty database, use a new replica path |
| Changed the database with the `sqlite3` shell while the program was stopped (or wrote it with another tool) | `sqlite3` usually puts the change into the database file as it exits, and the next `Start` cannot prove the database goes on from the replica: it uploads it as a full copy, which becomes the latest state of the replica (`EventFullCopy`). The state the replica ended at before it stays restorable by its TXID. When the change is still only in the `-wal`, `Start` uploads it as an ordinary write | Not meant to keep the change: take the TXID before the full copy and [go back to it](#going-back-to-the-fork-point) as to a fork point. Change data through the program from now on |
| Replaced the database file while the program was stopped (moved another file over the name, put back an older copy, or wrote other bytes into the file that is there) | The next `Start` cannot prove the database goes on from the replica: it uploads it as a full copy, which becomes the latest state of the replica (`EventFullCopy`). The state the replica ended at before it stays restorable by its TXID. Staged files of the old database go to `app.db-replica/aside/` (`EventMovedAside`) | If that database was not meant to be the latest state: take the TXID before the full copy and [go back to it](#going-back-to-the-fork-point) as to a fork point |
| Deleted the staging folder (`app.db-replica/`) | The next `Start` no longer knows how this machine relates to the replica, gets `ErrOtherWriter`, and writes nothing. The local database is still there: nothing is lost, a person only has to confirm | Make sure no other machine writes the replica, then [keep the local database](#when-the-database-and-the-replica-went-apart) with `Restore` and `TakeOver()`: it goes after the replica as a full copy |
| Used `RestoreIfEmpty()` on a platform where old and new instances run at once during a deploy | The new instance takes the running old one over as soon as it starts. The old one gets `ErrTakenOver`, and writes sent to it before traffic moved fail. The replica is whole. The old instance's last round of writes (about a second, whose callers got nil) is not in the replica, and is gone once its disk is | Make deploys stop the old instance before they start the new one, or use a disk that lasts and drop `RestoreIfEmpty()`. While the old instance's disk is still there, [bring its last writes back](#bringing-writes-back) |
| Cloned a machine with its memory (a VM snapshot with memory: two identical processes run at once) | Both take themselves for the writer. At the first write where they differ, one of them (maybe both) gets `ErrTakenOver` and refuses writes. The replica is whole and holds one machine's writes only. What the loser wrote after is only on its disk. Both are of the same epoch, and the replica does not mark where they parted: the fork point in the error is the last TXID the loser confirmed, marked as a lower bound | Stop the one you do not want. If the one to keep stopped too, [keep its local database](#when-the-database-and-the-replica-went-apart) with `Restore` and `TakeOver()`. For the other, [bring its writes back](#bringing-writes-back), from the fork point marked as a lower bound |
| Someone deleted the head of the replica (`<path>/head`) | The writer gets `ErrHeadMissing` and refuses writes. The local database is whole. The replica can no longer be restored (this version has no tool to rebuild it from the files that are left) | While the writer machine is still there, its database is the latest state: start it with a new replica path, which makes a new replica. Keep the old path for now |
| Set a lifecycle rule on the bucket that deletes old objects after some days | Nothing shows at first. A file the rule deleted fails a restore and `Verify`, and if the rule deletes early, even the latest state may not restore | Remove the rule (one that only cleans up unfinished multipart uploads can stay). Run `Verify`, and if it fails, start the writer with a new replica path, which makes a new replica of its database |
| Changed the replica path (on purpose, or by a typo), and the new path is empty | The driver takes it for a new replica of the local database and does not stop it. `Start` sends an `EventNewReplica`, which names the old path, the old replica, the TXID it ends at or after, and the new replica. The old replica stays as it was at that moment, whole, and later writes go only into the new one | Meant to change the path: nothing to do. Keep the old path as history, or delete it with the store's tools. Meant to go on with the old replica: change the path back and start. This machine no longer knows the old replica then and gets `ErrOtherWriter`: [keep the local database](#when-the-database-and-the-replica-went-apart) with `Restore` and `TakeOver()`, which puts this machine's writes of that time after the old replica as a full copy. Delete the new replica made by mistake with the store's tools |
| Pointed the replica path at another replica, or someone emptied the old path | Another replica: `ErrOtherWriter`, nothing written, both replicas untouched. The path emptied: `ErrHeadMissing`, and writes are refused. The local database is whole | Pointed at the wrong path: change it back and start. Emptied: as for a deleted head, above |
| Wrote to the database after opening it and before `Start` | `Start` fails and does not replicate. While the staging folder is there, those writes stay in the WAL as the program exits, and the next `Start`, once the order is fixed, uploads them as ordinary writes, as it does those of a migration ([several processes](#several-processes-on-one-machine)) | Make the program call `Start` right after it opens the database, and only then serve requests, start queues and cdc |

## Limits

### One writer per replica

A replica has one machine writing it, and the store enforces it. Each file is uploaded only if its key has none yet (`If-None-Match`), and counts only once a read of the head after it finds the head still the version this machine wrote last. The head is only written with a conditional write (`If-Match` on that version). Another machine that takes the replica over writes the head and a marker at the next key: this machine's next upload meets the marker, or its next read of the head finds the head changed, and it stops. What it uploads after the other machine wrote the head never counts. What it uploaded before that stays in the replica. Another machine that starts with the same URL is refused with `ErrOtherWriter` before it writes anything.

- **On one machine, per database file**, the process that holds the lock of the staging folder uploads, and the others follow it ([several processes](#several-processes-on-one-machine)).
- **When moving a database to another machine**, stop the old program before the new one takes over ([above](#moving-to-another-machine)).

`Start` checks that the store keeps conditional writes (`If-None-Match` on PUT and on multipart uploads, and `If-Match`, which must fail on a key with no object). If it does not, `Start` fails with `replica.ErrNoConditionalWrites`, which names the step that failed. The check writes small objects under `path/probe/` and deletes them. On R2, which takes one write of a key a second, it adds a second or two to each `Start`. Objects a check left when its process was killed are deleted by a later `Start` of the same machine after an hour. Those of a machine gone for good are a few dozen bytes each: delete them with the store's tools.

### Restoring to a time

`At` picks a state by the time it was staged, by the clock of the machine that staged it: about one state a second in the last 30 minutes, fewer before ([What the store holds](#what-the-store-holds)). It gives the last state by that time that the replica can restore when the restore runs: the replica merges older states away as time passes, so the same time can give an earlier state later, even one earlier than a restore a moment before gave, when the files merged as it ran. The returned `Point` says which state it is: its TXID and its time. A staged state can miss the last second or so of commits made before that time. If that clock was wrong, restoring to a time may give a state before or after the time asked. When the clock goes back, the times of the states do not: a state takes the later of the clock and the time of the state before it (or, on a machine that takes over, the time of the replica's end). The times hold still until the clock passes them, and `At` gives the last state whose time is not after the time asked. Restoring by TXID or to the latest state ignores times.

### What is left out

- No client-side encryption. Data goes over HTTPS, and the bucket's own encryption at rest applies.
- No read replicas, no other kind of storage, no command line tool.
- No automatic failover: a person takes the replica over on another machine, with `Restore` and `TakeOver()`.
- Replication is asynchronous by default: a commit returns before it reaches the store, unless replication started with `SyncCommit()`.
- No guard against another program that opens the database with its locks turned off (such as `nolock=1` or `immutable=1` in an SQLite URI): it writes around the driver and the replicator.
- No guard against someone who can write to the bucket. A restore fails on a file it reads that was deleted or changed inside, by its SHA-256 and the states before and after it, but cannot bring it back. `Verify` reads only the files of the latest state: of the others it checks that they are there, so a file that only an earlier state needs can be changed inside and pass it. A level 0 file replaced whole by another that fits can pass both. Give the keys of the bucket to the program alone.
- The check that a database goes on from the replica catches accidents and bugs, not an attacker: someone who can write to the database file can build another database that passes it.

## What the store holds

Restoring the latest state is the basic promise. A restore by time or by TXID goes to any state staged (about one a second) in the last 30 minutes, to the end of a minute in the last 24 hours, and to the end of an hour before that, back to `Retention` at least.

In the background the replicator merges the files of each minute into one, and the files of each hour into one. The file of each copy into staging leaves the replica 30 minutes after a merged file holds it, except the file of the latest state and those of its minute, which stay until a later state is uploaded, and the files of the minutes of an hour, once the file of that hour holds them, 24 hours after the last of them was made. A snapshot of the database is taken every `Retention` or once a day, whichever is more often, when the database changed since the last one. The replica keeps the newest snapshot made `Retention` ago or before and every snapshot after it, and lets the older ones go with the files only they need. The newest snapshot is always kept. Each of these times is the earliest a file leaves: it leaves with the next version of the head, and versions come with writes and the work they leave, so on a database that stopped writing it can stay until the next write. These times are by the clock of the machine that writes the replica: a wrong clock only changes how far back a restore by time can go.

A file leaves the replica first: the next version of the head no longer names it. It is deleted 10 minutes later, so that a restore that read the version before has the time to read it. What a writer left when it stopped (files it made and did not name yet, files it took off and did not delete yet) is deleted by the next writer, 10 minutes after its `Start` and then once an hour.

The replica at `s3://bucket/path` keeps its files in a format of its own:

- `path/head`: the head. It names the replica (a random ID), the epochs of its writers, the runs of files of each, the marks where each writer started, the list of files (the manifest) a restore starts from, and the files named or dropped since that list was written. Each writer writes it with a conditional write, and its version goes up by one each time.
- `path/<replica>/log/`: the log, one object for each sequence number, shared by every epoch: the file of each copy into staging, as it was staged, and a small object where each start of a writer begins.
- `path/<replica>/e/<epoch>/`: the files made in one epoch, one writer's start. `1/` holds the merged files of a minute, `2/` the merged files of an hour, `9/` the snapshots, and `m/` the manifests.
- `path/probe/`: what the checks of the store left, for a moment.

Every file is written once, and each object has one piece of metadata: its SHA-256. A first `Start` that crashes before it wrote the head leaves a replica folder that no head names. The driver does not delete it (it cannot tell it from one being made by a machine started from an image of this disk). Once the head names another replica ID, delete it with the store's tools.

An idle database makes few requests: the work on the replica that its last writes left (the last merges, a snapshot when one is due, and the deletes after them), and two listings of the files of the replica an hour, for what a writer before left. What comes due to leave the replica after that work is done stays until the next write. An active database uploads one file and reads the head after it every `SyncInterval`, once each time the WAL grows by 4000 frames, and once for each `Sync` call. It writes the head about once a minute, with the merges and snapshots.

## Stores

The replicator needs `If-None-Match: *` on PUT and on the completion of a multipart upload, `If-Match` on PUT that fails on a key with no object, conditional writes of one key that are linearizable, and objects that can be read as soon as they are written. `Start` checks the first two each time. A store that answers a conditional read with an old version, as a cache in front of it does, fails `Start` with `replica.ErrStaleReads`, and one that takes a body whose SHA-256 is wrong with `replica.ErrNoBodyHash`: neither can keep a replica.

| Store | Works |
| --- | --- |
| AWS S3 | Yes |
| Cloudflare R2 | Yes. R2 takes one write of a key a second: the head is written about once a minute, and each file goes to a key of its own |
| MinIO, one server | Yes, from the release with fix #21526 (2025-09-06), which `Start` checks |
| MinIO, distributed | From the release with fix #21603 (2025-10-24). Before, it did not keep conditional writes when a read quorum failed, which `Start` cannot check: not supported |
| MinIO with site replication | No |
| Tigris | Single-region buckets only. Global and dual-region buckets are not supported |
| Google Cloud Storage | No: its XML API takes `x-goog-if-generation-match` for conditional writes, and the check fails |
| Other stores without `If-Match` | No |

The replicator is tested against MinIO.
