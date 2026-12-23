---
summary: 'The checks every commit passes, the check of the generated engine, the tests that play a power loss, the tests of the S3 client and the replica, the tests of the capture of changes for replication, the check of the statement cache against statements prepared fresh, the tests of the queue in its extreme cases and in processes that are killed, the tests of the generator that run LLVM, and the ones that only run on linux/amd64'
audience: dev
order: 1
read_when:
  - Getting ready to commit
  - Changing the generator, its LLVM pass, engine/ or engine/flags.sh
  - A test of internal/goasm/gen fails
  - Changing how internal/vfs writes, syncs, cuts or deletes a file, or a test of power loss fails
  - Changing replica or replica/internal/s3, or running their tests against MinIO
  - Changing replica/internal/capture or internal/replhook
  - Changing queue, or running its long tests
  - Changing cache.go or the way conn.go prepares and runs caller SQL, or a failure of TestStatementCacheDifferential
---

# Testing

## Before committing

```sh
make check
```

It runs these steps in order:

1. `engine/vendor.sh --verify` and `engine/libc/vendor.sh --verify`: check that the vendored C matches the pinned release.
2. `scripts/check-files.sh`: check that no file git tracks or would add is binary or larger than 1 MiB, except the amalgamation and the images in `assets/`. Larger test data is downloaded and pinned by its hash.
3. `go build ./...`
4. `gofmt -l -s` on the Go files git knows or would add, leaving out `.build/`: must print nothing.
5. `go vet -asmdecl=false ./...`: `-asmdecl=false` skips checking generated assembly declarations, which the generator's own checks cover.
6. `scripts/docs-list.sh --check`: check that every doc has a summary and an audience, and each doc for users has a Chinese version matching the current English.
7. `go test -count=1 ./...`
8. The tests of the driver a second time with `SQLITE_TEST_TRACKSQL=1`, which turns `sqlite.TrackSQL` on for every test, so that the merge, cache, fault and power-loss tests show that counting per SQL text changes no result ([sql-stats.md](../reference/sql-stats.md)). CI runs it on every target.
9. The tests named `TestHook` of the driver, the VFS and the C API, built with the tag `sqlite_testhooks`: they set hooks in the VFS that other builds do not have, such as one that runs before each lock of the wal-index (`vfs.SetShmLockHook`), so that a program built without the tag pays nothing for them. CI runs them on every target.
10. The tests under the race detector: those of the driver alone first, so that they have the machine to themselves, then those of the VFS, the C API and the replicator together.
11. In `bench/`: `go vet` with the tags `liustack` and `turso`, the check that the tables in the docs are what `bench/published` gives, and the tests of `bench/positions` (the layouts of [measuring.md](measuring.md) and their check after linking).

With `SQLITE3` set to a sqlite3 shell, `TestInteropShell` has it write the same database as the driver at the same time. CI sets it on every target.

On Windows, CI puts test temporary files and Go caches on D: where the runner has one, as amd64 does ([.github/actions/windows-disk](../../.github/actions/windows-disk/action.yml)), and runs packages one at a time (`-p 1`). On the system disk of those runners, a flush has waited more than five seconds, making tests with many writers run past their busy timeout.

CI runs the `make check` tests on all six targets using both the lowest supported Go and Go 1.27. It runs darwin/amd64 on an Intel Mac because Rosetta on arm64 runners now and then gets a result wrong, with no driver code in the process. `scripts/go-versions.sh` runs the tests with every Go release the module supports, and the daily `go-latest` workflow runs it on every target, and on the newest release candidate of the next Go (see [upstream.md](../reference/upstream.md#moving-to-a-new-go)).

The `weekly` workflow runs checks that take too long for every push:

- All fuzz cases on Windows.
- Every fault point (`FAULT_POINTS=0`) on linux/amd64, linux/arm64 and windows/amd64.
- `TestSoak` for 30 minutes under the race detector.
- `TestModel` over 100 seeds of 400 steps, and the decoders of the replica (`FuzzDecode` of `replica/internal/lsr`, `FuzzDecodeHead` and `FuzzDecodeManifest` of `replica/internal/history`) fuzzed for 5 minutes each.
- With LLVM 22.1.8 from the LLVM project's release (`scripts/llvm-get.sh`): `make check-gen`, `make test-gen` with `GEN_LLD` on linux/amd64, and `TestDiffC` on linux/amd64 and linux/arm64.

Run `gh workflow run weekly.yml --ref <branch>` on a branch before merging a change to the generator, `engine/` or the Windows VFS.

## Power loss

`TestCrash` kills a process, which loses nothing the process wrote. `TestPowerLoss` and `TestPowerLossGroupCommit` (`powerloss_test.go`, with the disk in `internal/powerloss`) check that each sync happens where SQLite needs it.

While a program writes, these tests log every VFS operation on the database files (`vfs.SetTrace`): each file created or deleted, and each write, cut and sync. At many moments in the log, they build the files a power loss at that moment could leave and open them. Everything that was synced is there. Of what was not synced, the disk may have none of it, all of it, everything done before some moment, or any part:

- For each write: all its sectors, none, the first ones or any of them.
- A file longer than the data that arrived, with anything in the rest.
- A name changed since its directory was synced, pointing to its old file, its new file or none.

Every database must pass `integrity_check`. In `TestPowerLoss`, the database must hold all transactions up to some number, each whole with the bytes it wrote, and that number must be at least the last commit that returned minus what the case may lose. In `TestPowerLossGroupCommit`, each row must have the bytes it wrote, no row of a goroutine may appear without the rows that goroutine inserted before it, and where commits are durable every row whose merged insert returned must be there.

The cases cover WAL with `synchronous` FULL and NORMAL, WAL started over by `_wal_limit`, and the rollback journal as DELETE (EXTRA, FULL, NORMAL), TRUNCATE and PERSIST. Three cases promise less, as SQLite documents:

- DELETE with FULL deletes the journal without syncing its directory, so a power loss can bring back the database from before the last commit, and no earlier. EXTRA syncs the directory.
- WAL with NORMAL syncs the WAL at a checkpoint, so commits since the last checkpoint can be lost.
- DELETE with NORMAL writes the record count into the journal header before syncing the records, and each record checksum checks one byte in 200. A power loss that keeps the header and part of a record can damage the database. The test hit this within 50,000 power losses, so in this case writes arrive whole and in the order they were made.

On Windows there is no directory to sync, so the tests treat a created or deleted file as on disk immediately. On Windows they check file syncs, not what the file system does with names.

`POWERLOSS_POINTS` sets how many moments to test: 300 by default, 60 with `-short`, and 30 on Windows (where writing and opening files for each power loss is slow). `POWERLOSS_KEEP` names a directory that saves the files of a failing power loss, as they were before opening.

A change to how the VFS writes or syncs must keep these tests failing when a sync is left out. Removing the sync of the WAL, the database, the journal, the directory of a new journal, or the directory after a delete each fails the tests with 60 moments. The header sync of a WAL that starts over is needed only for some arrival orders: 300 or 500 moments caught it missing in 14 of 16 runs.

### A machine that replicates

`replica`'s `TestPowerLoss` (`replica/powerloss_test.go`, which needs a store, see [below](#the-s3-client-and-the-replica)) plays a power loss on a machine that replicates its database. Beyond the database VFS log, it records what the replicator does to its staged files (`capture.SetTrace`: each file created, written, synced, renamed and removed, plus each folder sync), each write of the state file of the head (`headcas.SetTrace`: the new file written, synced and renamed over the old one, plus the folder sync), and a proxy records every upload and delete the store received and answered. A power loss leaves the database files, the staged files and the state file of the head in the states described above, and a file renamed over another has the old file or the new one, never no file. The store holds everything it answered for, and each upload or delete in flight either arrived or did not. Then:

- The replica alone must restore a sound database at a commit, including every commit after which a `Sync` returned.
- `Start` must continue from what is on disk with no error. With `synchronous=FULL`, the database must hold every commit that returned. One more commit and a `Sync` must succeed, and the replica must then restore the database as it is.
- With `synchronous=FULL`, no full copy may follow because the database is never behind the staged files. With NORMAL, commits since the last checkpoint can be lost, with what was staged and uploaded of them. `Start` cannot tell such a database from one another program wrote, and puts it after the replica with a full copy.

The cases cover `synchronous` FULL and NORMAL. `POWERLOSS_POINTS` defaults to 15 here (5 with `-short`), each played four ways, and `POWERLOSS_KEEP` works as above. A change to how the replicator stages, uploads or removes a file must keep the test failing when a step is left out: without syncing a staged file or the state file of the head before it is renamed, without syncing the folder after a file is renamed, or when the last staged file is removed once uploaded, the test fails within its first moments.

`TestPowerLossFill` runs on linux/amd64 only, since what it plays does not depend on the platform. It plays the same on a new machine whose empty database `Start` fills from a replica another machine wrote (`RestoreIfEmpty`): the takeover of the head, the copy into the database and the staged page 1. It plays every moment of that start (with `-short`, from the takeover of the head on), but of a run of database writes with no sync between them only the last, and five moments after `Start` returned. The machine comes back with `RestoreIfEmpty` too: a database still empty is filled again, a filled one that `Start` did not finish with may follow the replica as a full copy. Every other check is the one above.

## Out of memory and failed writes

The tests in `oom_test.go` fail SQLite allocations while the driver writes, using `csqlite.SetAllocFault`. No matter which allocation fails, a caller told its statement committed must find what it wrote, a caller told its statement failed must find nothing of it, no statement may run twice, and the file must pass `integrity_check`.

- `TestBatchOutOfMemory` runs one group commit batch with a single allocation failing, and again with every allocation from that one on failing. `TestExecOutOfMemory` runs a statement alone with one allocation failing. `TestQueryOutOfMemory` reads rows the same way from a UTF-8 and a UTF-16 database: any row returned without an error must match the database.
- `TestMergeOutOfMemory` has 16 goroutines insert through `database/sql` while one allocation in every few hundred fails.
- `TestFaultThenFTS5` (`spent_test.go`) has two connections take turns inserting into an FTS5 table while an allocation fails, a write fails, a write hits a full disk or an interrupt arrives, then checks that the index still matches the table. `TestSpentConnection`, `TestSpentInTransaction` and `TestSpentBetweenStatements` test the rule that keeps it so, and `TestCheckpointFailureKeepsConnection` tests what the rule leaves out (see [architecture.md](../how-it-works/architecture.md#after-out-of-memory-an-io-error-or-a-full-disk)).

SQLite serves most small allocations of a connection from its own pool, which the hook does not see. To cover those paths, these tests also run on a connection holding 60 prepared statements to fill the pool, raising the number of allocations that can fail per batch from about 160 to about 400.

A point is one allocation or one write that fails. Each test first counts the points in its work, then runs `FAULT_POINTS` of them, spread evenly from a first one picked at random. The default is 40, or 10 with `-short` or on Windows (where each point takes several times longer). Setting `FAULT_POINTS=0` tests every point and takes about four minutes. Any point that fails does so again with `FAULT_POINTS=0`.

Changes to `runBatch`, when a connection is dropped, or how a row is read must keep these tests failing with `FAULT_POINTS=0` for each fault they caught:

- Continuing a batch whose prepare ended the transaction.
- Preparing the empty text after the last statement of an `Exec`.
- Reusing a connection after `SQLITE_NOMEM`, `SQLITE_IOERR` or `SQLITE_FULL`.
- Returning `driver.ErrBadConn` for a later statement of an `Exec`.
- Returning empty text for text SQLite had no memory to convert.

## SQLite's fuzz cases

`TestFuzzData` runs the roughly 46,000 cases from SQLite's `fuzzcheck` (`test/fuzzdata*.db` in the SQLite source release) on the engine with fuzzcheck's limits and settings. These cover SQL scripts on an empty database, SQL scripts on damaged database images, and scripts that carry their own image. A case fails if the process crashes, a statement is still running a minute after an interrupt, or a host callback panics. An SQL error is not a failure. Without the cases, the test skips:

```sh
go run scripts/fuzzdata.go     # into .build/fuzzdata, the source zip checked against its SHA3-256
FUZZDATA=$PWD/.build/fuzzdata go test -run TestFuzzData ./internal/csqlite
```

The run takes about 20 seconds on an Apple M-series Mac. `make check` runs it once the cases are in `.build/fuzzdata`. CI runs it on every target with `FUZZDATA_REQUIRED` set so missing cases fail instead of skipping. On Windows, where creating and deleting files is slow, CI runs a quarter of the cases per run (rotating to another quarter each time) and all of them once a week. If the process dies, `.build/fuzzdata/running` names the case, and `FUZZDATA_CASE=fuzzdata3.db:1:17` runs that case alone.

Some differences from fuzzcheck apply (the test comment lists the rest):

- The engine cannot call a Go progress handler, so a statement is interrupted after 200 ms (`FUZZDATA_STMT_MS`) where fuzzcheck stops a case after a step count.
- Rather than keeping files in memory, the test stores them through the engine's VFS in a temporary directory, and redirects paths the SQL names elsewhere (`ATTACH '/00'`) into that directory too.
- Memory counting is off (`SQLITE_DEFAULT_MEMSTATUS` is 0), so heap limits and leak checks are left out, along with fuzzcheck's extensions and query result checks.

## The statement cache against fresh statements

`TestStatementCacheDifferential` in `cache_diff_test.go` checks the promise of [docs/how-it-works/query-cache.md](../how-it-works/query-cache.md) on a stream of SQL made from a seed. Two databases get the same calls. On the first they go through `db.Query` and `db.Exec`, so the driver keeps statements. On the second each call is prepared as a `*sql.Stmt` of its own and closed after, which the driver never keeps. Every call must give the same column names, declared types, rows, error, `RowsAffected` and `LastInsertId`. The stream mixes reads, writes, DDL, `ATTACH` and `DETACH`, temp objects, PRAGMAs that set something, `EXPLAIN`, a Go table whose plan changes, statements that fail, rows held open while the next call runs, and short scenarios that run the same SQL before and after a change that could make a kept statement wrong. It starts again on two new databases every 30 to 300 calls, so that writes meet a connection that has not changed itself yet.

It runs 20 seeds of 1500 calls by default (a second or two). `SQLITE_CACHEDIFF_SEEDS`, `SQLITE_CACHEDIFF_STEPS` and `SQLITE_CACHEDIFF_FIRST` make it longer or move it to other seeds, and a failure prints its seed and the calls before it. `FuzzStatementCache` lets `go test -fuzz` choose the seed and the length.

Two differences are known and the test allows them, as `sameOutcome` explains. Both come from a kept statement meeting a schema that changed under it. A call that fails on both sides for two reasons (too many arguments, and a table that is gone) reports the argument count from a kept statement and the missing table from a fresh one. And `PRAGMA wal_checkpoint` answers `SQLITE_LOCKED` after a kept statement failed on its first step, while another statement of the connection is still open, because the failed step began a read transaction that SQLite keeps until the other statement is done.

## SQL Logic Test

`TestSQLLogic` runs [SQL Logic Test](https://sqlite.org/sqllogictest), SQLite's suite of 622 SQL scripts with expected query results (11 million queries in total, taking about 90 seconds on an Apple M-series Mac). It matches the suite's own full run with its C runner: each script runs twice on a fresh database file, the second time with query planner optimizations turned off. It runs `PRAGMA integrity_check` after every statement that succeeded, converts query values to text as the C runner does, and sorts and hashes them with MD5 as the script says. A script fails if a statement fails when it should succeed (or succeeds when it should fail), leaves the database damaged, or returns a different query result.

Because the suite has no release files and its web download is closed to programs, `scripts/slt.sh` clones it with [fossil](https://fossil-scm.org) at a pinned check-in named by the hash of its files:

```sh
scripts/slt.sh                 # into .build/slt (FOSSIL names fossil if it is not on PATH)
SLT=$PWD/.build/slt/src/test go test -run TestSQLLogic ./internal/csqlite
```

`make check` runs `TestSQLLogic` once the suite is in `.build/slt`. CI runs the full suite on both engines (linux/amd64 and linux/arm64) in the `slt` job. Use `SLT_FILE=index/between` to run one folder or a single script, and `SLT_SLICE=i/n` to run a share of the scripts.

## The same C compiled by clang

`TestDiffC` compares the engine against the same C compiled natively by clang: the C in `engine/`, its libc and its flags as `make gen` compiles them, linked with the host callbacks in `engine/pgo/host.c`. It runs the SQL from SQLite's fuzz cases on both sides and fails on any difference: result code, column names, rows or values (including type, and floats to the bit), change count, last rowid, or error message. Because both sides run the same SQLite C, any difference is a fault in the generator, the Go host or the Go runtime under the engine, never in SQLite.

`engine/diff/diff.c` is the C side, and its comment says how cases run: each uses an in-memory database with memdb as the default VFS (so no file on the machine plays a part), at a fixed time and with a fixed seed for `random()`. It needs LLVM 22.1.8, just like `make gen`:

```sh
engine/diff/diff.sh            # builds .build/diff/diff
DIFFC=$PWD/.build/diff/diff FUZZDATA=$PWD/.build/fuzzdata go test -run TestDiffC ./internal/csqlite
```

The run compares about 480,000 statements across the 46,000 cases in about 50 seconds on an Apple M-series Mac, taking up to about 1.5 GB per side. If either side stops a statement after its time limit, comparison of that case ends. Rebuild `.build/diff/diff` after any change to `engine/`, just as `make gen` rebuilds the engine.

Two details keep the two sides comparable:

- On a damaged database, SQLite may read up to 16 bytes past the end of a page into the two pointers starting the next header, so results can depend on page addresses (`PRAGMA integrity_check` on some images of `fuzzdata3.db` and `fuzzdata7.db` gives `SQLITE_CORRUPT` at one address and rows at another). Both sides therefore place SQLite's page cache at the same address (`SQLITE_CONFIG_PAGECACHE`) and start SQLite again on it for each case. Because the test shuts SQLite down between cases, run it alone as shown above, with no connection of another test open.
- `EXPLAIN` shows a virtual table by its address, so that address is left out of the comparison.

## The S3 client and the replica

Tests in `replica` and `replica/internal/s3` that need a store run against MinIO when `MINIO` names a minio binary. Without one, the tests in `replica` run on a store in memory (`replica/internal/s3mem`), and those that need a store a second process can reach, or the requests of a real one, skip. Because MinIO no longer publishes binaries, build the release CI uses:

```sh
GOBIN=$PWD/.build go install github.com/minio/minio@RELEASE.2025-09-07T16-13-09Z
MINIO=$PWD/.build/minio go test ./replica/...
```

The tests start MinIO on a free port and stop it when done. To run against an already running store such as R2, set `S3_TEST_ENDPOINT` along with `S3_TEST_REGION`, `S3_TEST_BUCKET`, `S3_TEST_ACCESS_KEY` and `S3_TEST_SECRET_KEY` (the bucket must already exist). Tests that count or break requests go through a local proxy that does not re-sign requests, so they skip against stores that refuse requests signed for another host, as R2 and AWS do. On R2, a test that restores many times takes minutes, so pass a longer `-timeout` to `go test`. With that release's MinIO image already pulled, you can run it in Docker:

```sh
docker run -d --rm --name sqlite-minio -p 127.0.0.1:19000:9000 \
  -e MINIO_ROOT_USER=testaccess -e MINIO_ROOT_PASSWORD=testsecret-0123456789 \
  minio/minio:RELEASE.2025-09-07T16-13-09Z server /data
docker exec sqlite-minio sh -c 'mc alias set local http://127.0.0.1:9000 testaccess testsecret-0123456789 && mc mb local/test'
S3_TEST_ENDPOINT=http://127.0.0.1:19000 S3_TEST_REGION=us-east-1 S3_TEST_BUCKET=test \
  S3_TEST_ACCESS_KEY=testaccess S3_TEST_SECRET_KEY=testsecret-0123456789 go test ./replica/...
docker stop sqlite-minio
```

`TestCreateBucket` only runs against a MinIO the tests start, so it never creates buckets in another store. CI runs these tests in the `s3` job with `S3_TEST_REQUIRED` set so a missing store fails instead of skipping. `replica/internal/s3test` starts the store for tests in other packages.

The local decisions of the replicator (may this disk write the replica, where the database stands, what a start does next, what becomes of each staged file, the fork point, what a failed start wrote, what a cut lost, what maintenance keeps, what `RemoveLocal` does) are tables in `replica/internal/history` (`history.Decide`), each row a set of values per input. `TestDecideEligible`, `TestDecideWhere`, `TestDecideLocal`, `TestDecideStaged`, `TestDecideFork`, `TestDecideFenced`, `TestDecideLoss`, `TestDecideKeep` and `TestDecideRemoveLocal` run every combination of the inputs of each table against its expected verdict, and `TestDecideOverlap` checks that every combination matches exactly one row: none or two is an error, never a default.

The tests in `replica` rebuild the database from the files in the store and check every checksum:

- `TestModel`: two to four machines write one replica on the store in memory, at random from a seed: they write, sync, run the work on the replica as a clock moves, crash, close, start again, run `Restore` after the error of a start (with `TakeOver()` after `ErrOtherWriter`, half of those times putting their own database back over the restored one), remove it, clone their disk, and have a twin write the head under them, while their writes to the store are held to land later or land and lose their answer. After each step every version of the head the store took must follow the one before (`history.CheckNext` over the whole history), what the head names must be in the store, and every start mark must restore. Every ten steps, and for each `Sync` that returned nil, the restores must give a state a machine staged there, the same each time. It runs three seeds of 160 steps (one of 80 with `-short`), and `REPLICA_MODEL_SEEDS=n` runs n seeds of 400 steps, from the clock. A failure prints the steps before it, and `REPLICA_MODEL_SEED` runs again the seed it names (the name of its subtest).
- `TestTakeOver`: a new machine is refused with `ErrOtherWriter` and writes nothing to the store. `Restore` without `TakeOver()` is refused the same way, and with it takes over the head as it is when it runs and puts the latest state in place, which `Start` goes on from with no restore and no full copy. On the machine taken over, `Sync` and writes then fail with `ErrTakenOver` and `ErrStopped` while reads go on, `Close` returns `ErrTakenOver`, and a restart from its files is refused with its fork point.
- `TestRestoreIfEmptyTakesOver`: `RestoreIfEmpty` takes the replica over into an empty database, and changes nothing for one that holds data.
- `TestRestoreTakeOver`, `TestRestoreRollback`, `TestRestoreRefusesExisting`, `TestRestoreNoHead`, `TestRestoreMovesStageBeforeTakeover`, `TestNeedsRestore`, `TestRestoreFileRefusesTakeOver`: `Restore` with and without `TakeOver()`, a roll back that goes after the replica as a full copy, its refusals, what it moves aside, `ErrNeedsRestore` on an empty database over the replica of its disk, and the functions that refuse `TakeOver()`.
- `TestDiverged`: a database replaced while replication was off goes after the replica as a full copy, with an `EventFullCopy` that says why, the end before still restores, and the TXIDs go on with no gap. `TestDiskImage`, `TestRestoreFileNoStaging`: a machine with a database of its own is refused with `ErrOtherWriter`, by `Start` and by `Restore` without `TakeOver()`, with or without `RestoreIfEmpty`.
- `TestNewReplica`: a machine that starts with an empty path makes a new replica that ends at TXID 1, and `EventNewReplica` names the old one and an end at or before where it ended.
- `TestHeadDeleted`: with the head deleted, a sync fails with `ErrHeadMissing`, writes stop, and `Start` of another machine fails without writing to the store.
- `TestDecideStart`: what a start decides from the staged files and the database (`history.Decide`): which file it goes on from, a fill, or a full copy, and which files go aside or are removed.
- `TestCloseHoldsStaging`: starts a second replicator while `Close` uploads what it staged. It must fail until that upload finishes.
- `TestCloseEndsSync`: closes while a Sync upload hangs. When Close returns, the Sync must have ended, and a Sync after Close must fail.
- `Restore` tests: restore every TXID and the time after each, refuse a replica with a missing, damaged or wrong file (and one whose checksums all agree while `integrity_check` fails), and continue replicating from a restored database. How a restore reads the layout and plans its files is tested in `replica/internal/restore`.
- `TestKill` (skipped by `-short`): kills a process that writes and replicates, ten times, 2.5 to 4 seconds after its first commit. Each commit syncs the WAL, and on a disk shared with busy programs the first can take seconds: in round 1 every sync of the WAL waits until 2.5 seconds after the process is ready. After each kill, the replica must restore a whole database with every transaction entirely there or not at all, with every TXID the process saw confirmed before the kill, and with the commits made 2 seconds before the kill (not checked against a store set with `S3_TEST_ENDPOINT`, which may be far away). The process sends its record (`internal/testrecord`) as it runs: its calls on the files of the database and of the staging over 5 ms or under way, SQLite's and the capturer's, its stalls, the pauses of its collector and the requests to the store over 20 ms. The 2 seconds grow by the time those calls held the disk since the commit, and by nothing else, and a failure lists the record.
- `TestOutage`: takes the store down under writes, answering 503 and then dropping connections, for three seconds and then until staging stopped at `StagingLimit`, which takes longer on a machine that commits slowly. In the first three seconds writes take no longer and requests back off. Under the race detector, the time it holds every thread while it resets its shadow memory (a stall of the process during which its memory in RAM falls by 128 MB or more, seen on linux) is taken out of each write before the two are compared, and nothing else is, and a failure lists the record (`internal/testrecord`) of the slowest writes. Throughout, the WAL and staging folder stay bounded (staged files kept after their upload for the merges not counted) and staging stops at `StagingLimit`, and once the store is back, a Sync uploads everything staged and the replica restores to the database.
- `TestSyncStopped`: checks that Sync resumes from stopped staging at once, without waiting for background uploads.
- `TestCloseStagingStopped`: closes while staging is stopped at `StagingLimit` with the store back up. The replica must restore the database including what was committed while staging was stopped.
- `TestCloseStagingStoppedFails`: makes the first upload of that Close fail. Close must return `ErrStagingFull`, and the next replicator must upload the rest.
- `TestPowerLossStagingStopped`: plays a power loss with `synchronous=NORMAL` once staging stopped at `StagingLimit`, from what the VFS synced. When the WAL lost frames the replica holds, `Start` must put the database after the replica with a full copy. When nothing was lost, it goes on with a full copy and the replica holds every commit.
- `TestWALCutStaged`, `TestWALCutFull` (linux and darwin): fail the sync of the WAL as a commit checkpoints. Under `synchronous=NORMAL` the driver cuts two commits the replicator staged, one of them uploaded: a full copy must follow them with an `EventFullCopy` whose `*CutError` names their TXIDs, `Status.Err` must hold it until the next upload, writes and replication must go on, and both commits must still restore by TXID. Under `synchronous=FULL` the commit whose sync failed returns an error, and the full copy names no cut.
- `TestStartNoCommitMissed`: holds the write lock while `Start` and 64 writers queue for it, so that the writers' statements, which started before the attach, commit after it. The replica must hold every write that returned, with no full copy.
- `TestStartExistingConnections`, `TestStartAttachedConn`, `TestStartStmtPrepared`: connections open before `Start`, one of them with another database attached and SQLite's own automatic checkpoints, and a `PRAGMA wal_checkpoint` prepared before. None may checkpoint the file once `Start` returned: no full copy may follow.
- `TestStartLateCheckpointRefused`: checkpoints the file from outside the driver after `Start`, as another program would. The read the replicator keeps must refuse the `TRUNCATE`, no full copy may follow, and the replica must be whole.
- `TestStartOtherProcessWrote`: a write of a process without `Start` that stays in the WAL is staged as any other, and one that was checkpointed into the database makes the next `Start` upload one full copy.
- `TestStartAfterWriteFails`: a write of the program before `Start` must fail it, with nothing replicated.
- `TestStartRestoresEmpty`, `TestStartRestoreCookie`, `TestStartRestorePageSize`, `TestStartRestorePageSizeNoCopy`, `TestStartRestoreWriteDuringDownload`: on a new machine, `Start` must restore the replica into the empty database with no upload, the connections open before must read the restored schema, a replica of another page size must fail `Start` with nothing copied and restore with its own page size once the database is opened with it, and a write from another process during the download must fail `Start` and leave the database as it is.
- `TestStartOtherDataFullCopy`, `TestStartDropsRestoreLeftovers`: a database that holds other data on the disk that wrote the replica, with no staged file, follows the replica as a full copy, and the files a killed restore left are removed.
- `TestRemoveLocalConfirmed`, `TestRemoveLocalMovesAside`, `TestRemoveLocalRefusesOpen`: `RemoveLocal` must remove a database whose writes a confirmed head holds, move one aside as it is when the store cannot be reached, when the replica does not hold it or when commits were never uploaded (it uploads nothing), and refuse one a process has open or replicates.
- `TestRestoreSchemaOfProgram`, `TestRestoreNeverWritten`: a database whose indexes use a collation and a function of the program must restore with `Start`, `RestoreFile`, `Verify` and `RemoveLocal` given them, and `RestoreFile` without them must fail naming `DriverOptions` and leave nothing, and the replica of a database never written to (one page) must restore with each of them.
- The other `TestRemoveLocal` tests: `RemoveLocal` must move aside a database whose pages differ from the replica's in place only (two pages swapped), one beside a replica that does not restore, an older copy put in place beside the staging, and one beside an empty replica (leaving no staging folder), go on with a move aside that stopped (also one stopped before it made its folder, and one killed half way, after which `sqlite.Open` must fail and the database moved aside must hold the commits that were in the WAL alone), follow a symbolic link and a linked folder (also with `..` after it, which SQLite takes from the folder the link points to) to the files SQLite opens, and keep other connections out until it removed the files.
- `TestStartAfterDropAll`, `TestNewDatabaseCookie`: a database whose tables were all dropped and that was vacuumed to one page must not be taken for a new one (no restore over it, a full copy instead), and a database `sqlite.Open` makes, with the PRAGMAs a DSN may set, must have a schema cookie of 0.
- `start_local_test.go`: what a start does with the staging folder. It goes on from the end only where the staged files, each read whole and checked, and the WAL prove it, uploads only the chain from the end, removes only files whose bytes the replica holds (compared with the `sha256` of the object), and moves every other file into `<db>-replica/aside/` with `EventMovedAside`: a file after the end the database never reached, an older file of another branch, a damaged one, a kept file of another branch, staged files a fill does not upload, and those of a database put back or of a lost staging, which follow as a full copy. An empty database at the end of the replica goes on with no restore, and a restart after the replica idled past its merges and `Retention` proves the staged file of its end, whose level 0 file maintenance keeps named.
- `TestTakeoverStagesAsItChecks`, `TestReadyNotOfTheHolder`, `TestFollowerClosesLast`: a commit staged while a process that took over the lock of the staging checks the replica must not be taken for another history, a state file that says ready must not count while the process that holds the lock of the staging never took the ready lock, and a process that follows and closes last while the holder ends must leave its commit in the WAL (no full copy after).
- `TestEventWithNoLockHeld`: `OnEvent` may call the sync of the tests (`syncDB`) for an event an upload sent.
- `TestSyncCommit`: with `SyncCommit()`, an insert, a transaction, an insert with `RETURNING`, 160 inserts of 16 goroutines that group commit merges, and two statements in one `Exec` are each in the replica as the call returns, with nothing staged in the background. `TestSyncCommitErrors`, `TestSyncCommitNoStaging`, `TestSyncCommitOrFail`, `TestSyncCommitTakenOver`: a store that is down, a wait that ends before or after a staging covered the call, `INSERT OR FAIL` that keeps rows, and a takeover give what docs/backup/replication.md promises, and `Wait` returns true once the store is back. `TestSyncCommitResult` checks every case the driver can give against a table of those results, written apart from the code, with the whole `errors.Is` set of each. `TestSyncCommitSynchronous`, `TestSyncCommitOneProcess`, `TestSyncCommitDuringFillBeforeCopy`: `synchronous` below `FULL`, another process of the machine, and a commit while `RestoreIfEmpty` fills the database are refused, and none returns nil.
- `TestCloseBounded`, `TestCloseBusyConn`: `db.Close` must return within its time when the store does not answer or a connection holds a write transaction, and the next `Start` must upload what is left.
- `TestDocExamples`: each Go block of docs/backup/replication.md is in `replica/doc_example_test.go` as it is, and a test runs it.
- `TestNoSecrets`: collects every error and status a program sees from a store that puts request headers in its errors, and checks that neither the secret nor the session token appears.

Each test in `replica` ends as its process would end. A replicator that stopped (taken over, head deleted) keeps the locks of its staging folder until the process ends, so before the temporary folders of the test are removed, `capture.LetKeptGo` lets those locks go. On linux the test then fails when a file in its folders is still open, since Windows cannot remove an open file and the test would fail there.

In `replica/internal/s3`:

- `TestErrorScrubsRotatedToken`: changes credentials while a request waits for its answer and checks that its error does not contain the old token.
- `TestErrorScrubsEveryField`: has the store copy the token into the error code, message and request ID, the request ID header, a Content-Range, an upload ID (also escaped in the URL of a request whose connection is dropped) and a listed object's size. No error may contain it.
- `TestRetries`: has the store answer 5xx and 429 and drop connections a few times. The same request must be sent again, up to 3 times in all, never on 4xx, and any wait between tries must end with its context, with the error reporting both.
- `TestStalled`: has the store stop in the middle of an answer, an error, and an upload it does not read. Each request must end with an error once nothing moves for a while, and must not be retried.
- `TestListRepeatedKey`: returns the same object twice in a row (as MinIO sometimes does while objects are written) and checks it is returned once.
- `TestListChecksPages`: checks that a repeated key for another object is an error, and so are pages that return only repeats on new tokens.

`TestSoak` runs for the duration in `REPLICA_SOAK` (such as `10m`) and skips without it. It combines writers, a store that goes down at random, and a small staging limit, then checks that every point the replica still has restores. `BenchmarkGroupCommit` runs group commit inserts with replication off and on. For a fair figure, run the store on other cores than the benchmark, as a store on another machine would be.

## Capture

The tests in `replica/internal/capture` check that the staged files rebuild the database.

Crash recovery and external writers:

- `TestKill` (skipped by `-short`): kills a process that writes from six goroutines and stages, twelve times. After each kill, the staged files must rebuild a whole database with every transaction entirely there or not at all, and nothing from a transaction rolled back after spilling to the WAL. The process prints, in order, its commits, when each capture of the capturer starts and ends, when each staged file gets its name, and a tick every 10 ms it runs. A capture reads the WAL after the file before it got its name, so every commit printed before the second last staged file got its name must be in the staged files. While a commit waits, the capturer must not stay out of a capture for 30 ticks. How long a capture takes (create, write, sync and rename a file, sync its folder) is the disk's and is not bounded: on a Mac under load one took 180 ms. Nor is the time the machine does not run the process, which has no ticks: on a CI Mac a 2 ms sleep of the process once took 246 ms. The next process must continue from the staged files without a full copy.
- `TestKillSlowDisk`: `TestKill` with each sync of the staging folder made 500 ms longer. Commits wait longer than 300 ms, and must still be staged by the step after them. `TestCheckKill` checks the check on made-up output.
- `TestOtherProcess`: with `SQLITE3` set, has the sqlite3 shell write and checkpoint the database. What it appends is staged as usual, and the read the capturer keeps must refuse its `TRUNCATE`: no full copy.
- `TestHoldAgainstOtherCheckpoint`: the same from a non-driver connection of the test, so it runs without the shell, with PASSIVE, TRUNCATE and RESTART.
- `TestHoldAgainstRecoveredIndex`: another process leaves the two copies of the WAL index header apart, as a kill while it writes them does, so that the next read rebuilds the index and sets its count of commits to 0, then checkpoints with TRUNCATE, with a commit of this process not staged yet, and with or without a commit after it on other pages. The TRUNCATE must be refused, and the staged files must rebuild the database (a full copy follows, as the count no longer matches). Before the capturer kept a read, they rebuilt a database with the later commit and without the first, with every checksum right.
- `TestHoldAcrossRestart`: right after a RESTART past the limit, before the next read, another process commits, has its index rebuilt (count of commits back to 0), checkpoints with TRUNCATE and commits again, with the WAL the RESTART copied empty or holding a commit. The TRUNCATE must be refused, since the read the capturer kept through the RESTART reads the database alone, and the staged files must rebuild the database. Before that read was kept, they rebuilt it without the first commit.
- `TestCheckpointLost`, `TestOtherProcessTruncatesAsStaged`, `TestReportUnlocked`: let go of the read the capturer keeps, which it never does while it stages, and checkpoint from a non-driver connection. A full copy must follow.
- `TestWALRestartReadAlone` (`internal/csqlite`): the SQLite locks that read relies on. A RESTART runs `OnWALRestart` once it copied every frame, a read begun then reads the database alone and keeps neither that RESTART nor a writer from starting the WAL over, no checkpoint copies a frame while it lasts, and a function that fails refuses the RESTART.
- `TestWALStopped`, `TestWALStoppedNotStaged` (linux and darwin): fail a sync of the WAL. When the driver's cut takes frames already staged, the capturer must close its connections and stage a full copy that names the TXIDs cut. When it takes only frames not staged, ending right where staging ended, the full copy names none. Either way the staged files must rebuild the database. `TestWALCutMarked`: the cut comes after the mark of a full copy was written, with staging stopped at the limit. The mark must be written again where the cut left the WAL, so that a start after a crash stages the full copy.
- `TestFullMarkWALRewritten`: a crash after the mark of a full copy was written, with the WAL then cut inside the frames staged and written again in the same generation past them. The next start must not take the mark.

Staging limits and directory syncs:

- `TestStagingLimit`: uploads nothing until staging stops at `Options.Limit`. The WAL must stay bounded meanwhile, and once everything is uploaded, a full copy must follow and rebuild the database.
- `TestStagingLimitLost`: has another process checkpoint after each change, with the read the capturer keeps let go, so each step stages a full copy. Those copies count, so staging still stops.
- `TestStagingLimitReopen`: closes and opens five times with nothing uploaded and the WAL started over each time. Open must not stage a full copy past the limit, and once everything is uploaded, a full copy must follow.
- `TestStagingLimitLarge`: opens a database larger than the limit twice with nothing uploaded. Its full copy must not stop staging, even after the restart.
- `TestStagingLimitSyncDir`: stops with a staged file whose folder did not sync.
- `TestStagingLimitStep`: passes the limit at the read of a step, and that step must stage no more.
- `TestSyncDirIdle`: fails the folder sync and then commits nothing. The next step must make the staged file durable.

Checkpoints on commit:

- `TestCheckpointAtCommit`: writes with no step. Writes must keep the WAL at about `CheckpointFrames` frames by staging and checkpointing as they commit, and must checkpoint nothing while the staging folder fails to sync.
- `TestStagingLimitAtCommitSyncDir`: passes the limit on a write while the last staged file's folder has not synced. The WAL must not start over before it syncs.
- `TestCheckpointAtCommitEvery`: writes beside a reader that keeps the WAL from starting over. Writes must stage and checkpoint once each `CheckpointFrames` frames (not at every commit), and the WAL must start over once the reader ends.
- `TestCheckpointAtCommitStartOver`: lets the WAL start over and pass its old length in one transaction. Writes must still checkpoint it at `CheckpointFrames` frames. The read the capturer keeps after a checkpoint that copied the whole WAL reads the database alone, and must not keep the next writer from starting the WAL over.
- `TestWALLimitAtCommit`: pushes the WAL past `_wal_limit` beside a reader. The checkpoint that waits for the reader must come with that commit, and afterward writes must leave the WAL alone until it grows by a quarter of the limit, even when a step runs in between.
- `TestWALLimitUnderCheckpointFrames`: sets a limit smaller than `CheckpointFrames`. The WAL must start over at the limit.
- `TestDueShorterWAL`: checks the rule itself: a WAL shorter than at the last checkpoint has started over, and a writer that commits before `Open` has read the page size is not asked to checkpoint.
- `TestCheckpointAtCommitOldReader`: keeps an old snapshot open across those checkpoints.
- `TestWALLimitRestartStagesCommit`, `TestWALLimitRestartFallsBack`: commit from outside the driver between the checkpoint and the RESTART past the limit, then start the WAL over, the second while another connection keeps the write lock of the WAL longer than the RESTART waits for it, so that SQLite checkpoints PASSIVE in its place. Either must have copied only frames staged: no full copy. `TestWALLimitRestartPanics` panics as the capturer stages under the RESTART's write lock: the lock must go (another connection writes at once) and a full copy follow. `TestWALLimitRestartStageFails` makes that staging fail past a commit of another process: the WAL must be taken as lost there, and the full copy must say so, not come from the count of commits. `TestWALLimitRestartStageFailsCrash` makes the process die after that RESTART and before the next step, with the page of that commit in a staged frame or only in the database file, and with the WAL started over by another process before the next start or not: the next start must stage a full copy for the failed staging, from the mark written before the RESTART went on, and drop the mark. `TestWALLimitRestartMarkFails` makes that mark fail too: the RESTART must fail before it copies a frame, another process must not take the commit out of the WAL, and the next step must stage a full copy.
- `TestCloseLeavesCommitInWAL`: commits from outside the driver as `Close` ends, before the capturer's connections close. They must leave it in the WAL, and the next capturer must stage it with no full copy.

Closing, errors, locks and verification:

- `TestCloseDuringCommitted`: closes while a write is inside the capturer.
- `TestCloseReportsLater`: closes with an unreported write error. Close must pass it to `OnError` with no lock held, since `OnError` here calls back into the capturer.
- `TestReportUnlocked`: has `OnError` call the capturer when a step stages a full copy. The step must not wait for it.
- `TestVerifyTruncated`: cuts a staged file at every length and checks that `Verify` returns an error each time, not a panic.
- `TestOpenSyncsFolders`: checks that the first Open syncs each folder it created for staging, up to the database's folder.
- `TestOpenStagedElsewhere`: holds the staging lock as another process would. Open must fail and leave staging unchanged.
- `TestCloseStagingStopped`: closes with staging stopped at the limit, including while a write transaction keeps it from checkpointing. Close must return `ErrStagingFull`.
- `TestCloseHolds`: closes with `Hold`. The staging must stay locked until `Unlock`.
- `TestCloseDuringSync`: closes while a Sync waits for a write transaction. Close must not wait for it.
- `TestSyncWaitsBounded`: has a Sync wait behind that one and checks that it gives up at its deadline.

## The queue

The `queue` tests check each documented extreme case in its own test, scaling days down to milliseconds:

- `TestBacklog`: a large backlog.
- `TestConsumerMemory`: memory use of Consume with 1 MiB messages.
- `TestCleanupKeepsUp`: cleanup of the rows kept for keys.
- `TestFileStopsGrowing`: reuse of pages from deleted messages.
- `TestKeysSteady`: rows of keys staying at what `Dedup` keeps.
- `TestManySubscriptions`: 64 subscriptions.
- `TestStoppedSubscription`: a subscription nobody handles.
- `TestDeadCapped`: dead messages staying capped while a handler always fails.
- `TestConsumeDiskFull`: a full disk (with `vfs.SetFault`).
- `TestIdleCPU`: CPU use of a Consume with nothing to do (not on Windows).

By default these tests run small. With `QUEUE_STRESS` set, they run at the documented sizes (a million messages, 2,000 of 1 MiB, 10,000 dead messages and 20 attempts), and the tests below run longer, which takes minutes:

```sh
QUEUE_STRESS=1 go test -timeout 1h ./queue
```

Four tests run the queue in separate processes by starting the test binary with `QUEUE_TEST_HELPER` naming what to run:

- `TestCrashingHandler`: a handler that makes its process exit each time must leave its message dead after `MaxAttempts` tries.
- `TestKilledHolder`: a waiting Consume must take the message of a killed process within a second of its hold ending.
- `TestKillKeepsPublished`: a process killed while publishing and consuming must lose no message whose `Publish` or commit returned.
- `TestProcessesNoLocked`: one process publishing, consuming and writing rows of its own as fast as it can, and three processes doing so at normal load on one database, must get no error, including no `database is locked`.

Three processes all writing as fast as they can may hit `database is locked` (see [database-is-locked.md](../guides/database-is-locked.md)): `TestProcessesFullLoad` runs them when `QUEUE_PROCESSES_FULL` is set.

`queue`'s `TestPowerLoss` plays a power loss as the driver tests do (see [Power loss](#power-loss)) while goroutines publish and a Consume handles messages. Every message whose `Publish` or commit returned must either be in the database or have been received by a handler. `POWERLOSS_POINTS` sets its moments (60 by default).

`TestRandom` runs a seeded sequence of operations while Consumes run: `Publish` and `PublishTx` with keys, delays and rollbacks, Consumes started and stopped (including for dead messages), subscriptions declared and removed, `Requeue`, `Delete`, and closing and reopening the database. Handlers succeed, fail, panic, return `NoRetry` or `RetryIn`, or run past `MaxRun`.

At the end, every message must be handled by each of its subscriptions, dead, or removed by `Unsubscribe`, `Delete` or a dead-message handler, and no message left out by `Dedup` or undone by a rollback may appear. An outcome counts only for what it did: a handler that returned nil once Consume wrote its result (Consume's log records when it did not), `Delete` for the IDs it reported deleting, and `Unsubscribe` for the messages the subscription had. A Consume may end only as the test made it end.

A failure logs its seed, and `QUEUE_SEED=<seed>` replays the same operations (though not the same order of goroutines). A change to how Consume writes a result or how a queue hands messages to its first subscriptions must keep `TestRandom` failing if a dead message is deleted instead or if the handover copies nothing (which fails in about half of runs).

## Full-text search

The rules of the tokenizer `multilingual1` must never change, so its tests hold them still:

- `internal/multilingual` has a sample for each rule, and a hash of the words of a text in each language. A change that fails the hash is a new tokenizer with a new name, never a new hash. Its tables are made by `go run ./internal/multilingual/gen <folder>`, which downloads fixed versions of Unicode and OpenCC and checks their SHA-256.
- Random text checks what the index relies on: every text is cut without an error, the same text always gives the same words, start and end never go back, texts Unicode calls equal give the same words, and for text without spaces a phrase finds the rows that hold it and no others.
- `internal/chinese` does the same for `chinese1`: `TestFrozen` has the SHA-256 of the dictionary with its counts, of the words of a text for each rule and of what every character does. `check` compares any text with a second, plain writing of the rules, and `FuzzTokenizer` runs it. `TestLikeJieba` compares the cut with that of jieba on the runs of `testdata/jieba.txt`, where the two may differ only when two ways are as good as each other. `CHINESE_JIEBA` names another file. `go run ./internal/chinese/gen <folder>` makes the dictionary again.
- `internal/csqlite`'s `TestTokenizer*` check the bridge to FTS5: a panic or an unknown argument in the middle of a write leaves nothing of it, and the index still matches the table. `TestMergeNewerSearchTable` checks the same in a merged batch, where the writes of the other callers commit, `TestTokenizerFailsARead` that a search that fails leaves its transaction as it was, and `TestSearchTable` (`replica/internal/restore`) that a restored database with a search table passes its check.
- `TestGoTokenizer*` (root package) check a tokenizer of the program (`sqlite.WithTokenizer`): the example of the guide, colocated tokens, arguments, each rule a token must keep, a token added after the call, names that are refused, and an error, a panic or a tokenizer that cannot be made in each kind of write, alone, in a transaction and in a merged batch, after which no row is half written and the index matches. `TestRestoreSchemaOfProgram` (`replica`) restores a search table made with one.
- Package `chinese` is tested against FTS5 itself: what `MATCH` finds by word and by character (`TestMatch`), words of the program (`TestWords`), a table made with other words than the program has, which fails every search and write, leaves nothing of a write and is made whole by `Rebuild` (`TestOtherWords`), and `Rebuild` of each kind of table, with its settings kept and its triggers still writing it (`TestRebuild`). `internal/ftstable` is held to what FTS5 reads of a statement by a tokenizer that records its arguments (`TestLikeFTS5`). `TestChineseWithoutItsDictionary` (`internal/csqlite`) and `TestSearchTableOfChinese` (`replica/internal/restore`) check a program without the dictionary and a restore without the words.
- `search` is tested on any text a person may type, on filters that allow many rows, and on pages. On a table of `chinese1`, each level has its example (`TestChineseLevels`), any stretch of a row taken from one character to another finds the row (`TestChineseFindsWhatIsThere`), and a word of what was typed is cut into itself as a string of a query (`TestChineseWordsAreWords`). `TestDocExamples` holds the examples of the guide to code that runs.

## The generated engine

`internal/csqlite` holds the engine generated from `engine/`. After changing `engine/` (including `engine/pgo/profile.txt`), the generator or `scripts/gen-engine.sh`, run `make gen ARCH=amd64` and `make gen ARCH=arm64` and commit the files they write with the change. Then run:

```sh
make check-gen
```

This generates both targets again, fails if `internal/csqlite` differs from what is checked in, and runs the post-link check on a linux binary of the package for each target, holding every generated function and `engine_rodata` to llc's object.

Seven tests cover the room for a fault on windows/amd64 (see [architecture.md](../how-it-works/architecture.md#the-go-host)):

- `TestRoomCheck` (`internal/goasm/gen`): verifies the check each kind of function gets.
- `TestRoomCheckAssembles` (`internal/goasm/gen`): checks that the windows/amd64 assembler accepts it before a long body, which Go before 1.26.11 and 1.27.4 would loop on without the no-op after the branch (golang/go#81792).
- `TestRoomCall` and `TestRoomWrappers` (`internal/goasm/gen`): check that a call to a Go function goes through its wrapper on windows, and check the wrapper itself.
- `TestRoomAddressed` (`internal/goasm/gen`): checks that the generator stops when the C takes the address of a Go function, which it would then call without the wrapper.
- `TestCallsThroughRoom` (`internal/csqlite`): requires every call to a Go function in the generated code to go through its wrapper on windows, and every wrapper to call the function, then `goasm_room`, and return.
- `TestFaultNearStackBottom` (`internal/csqlite`): faults in C at each depth over 48 KiB of fresh goroutine stacks and runs the garbage collector afterward. On a Windows machine with AMX, it would stop the process without the room. Because it faults in a function called from Go, the wrappers are checked by `TestCallsThroughRoom`, not by a fault.

The post-link check reads only linux binaries, so no check holds a windows binary to the room.

The layouts of [measuring.md](measuring.md) put no-ops after the `RET` that ends a function and after the `PCALIGN` at the start of the body of `sqlite3VdbeExec`. `TestTheGeneratedEngineTakesTheOps` (`bench/positions`) checks that the checked-in engine still has that shape, so a change to the generator that breaks the layouts fails `make check`.

## The generator

Without LLVM, `go test ./internal/goasm/...` runs only the generator's rule tests. With LLVM 22.1.8 installed (on macOS, `brew install llvm@22`), run:

```sh
make test-gen
```

This builds the pass into `.build/shadow.so` and runs the tests again with `GEN_LLVM` (the LLVM bin folder, from `scripts/llvm-bin.sh`) and `GEN_SHADOW_PASS` (the pass) set. Setting `GEN_LLD` to an `ld.lld` adds the tests that link and run samples natively.

Those sample tests (`TestSampleRuns`, `TestVarargsNative`, `TestNarrowArgs`) need `GEN_LLD` on a linux/amd64 machine and skip everywhere else. CI runs them once a week on linux/amd64 with `GEN_LLD` set in the `weekly` workflow. After changing the generator or its pass, run `make test-gen` on the Mac and run `weekly` on the branch.
