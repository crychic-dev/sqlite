---
summary: 'Every rule of the prepared statements the driver keeps for its callers: which it keeps, when it lets them go, which writes are kept and why only those, and what a change to this code must keep'
description: 'Know which prepared statements the driver keeps for you, when it lets them go, which writes are kept and why only those.'
audience: app
order: 3
read_when:
  - Changing cache.go, prepare, QueryContext or ExecContext in conn.go, or Close of rows
  - Changing cached, execCached or execControl in writer.go, or how conn.go begins and ends a transaction
  - Changing goClassify in engine/os.c, or adding a kind of statement that changes the connection
  - Asked why Query is faster than in other drivers, or whether the cache can read something stale
---

# SQLite prepared statement cache in Go

Preparing a statement (`sqlite3_prepare`) parses the SQL, looks up the schema and builds a program. For a simple query it often costs more than running it. When a caller uses `db.Query` or `db.Exec` and not a `*sql.Stmt`, `database/sql` has the driver prepare it again each time. The driver keeps the prepared statement on the connection, and the same SQL runs it again next time.

The driver decides this for its callers too. The rules below keep one promise: **a kept statement gives exactly what a statement prepared there and then would give.** A statement the driver is unsure of is not kept: that is only slower, never wrong.

## 1. The statements the driver keeps

| Cache | Where | What it keeps | Most on a connection |
| --- | --- | --- | --- |
| Query cache | `cache.go`, `conn.queries` | reads of `Query` and `QueryRow` | 64 |
| Write cache | `cache.go`, `conn.writes` | writes of `Exec`, on a connection that never changed itself | 64 |
| Batch cache | `cached` in `writer.go`, `conn.cache` | merged writes the connection runs for others | 64 |
| Control statements | `execControl` in `writer.go`, `conn.control` | the few fixed statements of a batch (`BEGIN IMMEDIATE`, `SAVEPOINT merge`, `COMMIT` and the like), and the `BEGIN`, `COMMIT` and `ROLLBACK` of a transaction of `database/sql` | no limit (there are only those) |

A transaction of `database/sql` begins and ends with the control statements only on a connection that never changed itself (rule 6) and has no authorizer. SQLite puts the databases of the connection into a `BEGIN IMMEDIATE` as it prepares it, so after an `ATTACH` one kept from before would not lock the attached file: such a connection prepares its `BEGIN`, `COMMIT` and `ROLLBACK` each time, as does one with an authorizer, which is asked about each of them.

A caller's own `*sql.Stmt` is not managed by the driver: the caller controls its lifetime, as with any driver.

## 2. What the query cache keeps

1. **Only read-only statements that read only the main database.** `sqlite3_stmt_readonly` must be true, `goClassify` must not mark it `GO_PRIVATE` (no temp database, attached database, Go table, table whose name starts with `pragma_`, or PRAGMA), and it must not be an `EXPLAIN`. SQLite does not call the authorizer for columns compared by `USING` or `NATURAL JOIN`, so `goClassify` misses any table named only there. For a Go table, the Go module's `xBestIndex` reports it instead, so its reads are still not kept. Temp and attached databases are missed there, but keeping such a read does no harm: the ATTACH or temporary object it needs, and the DETACH or drop that ends it, both empty the cache (rule 6). A pragma table named only there is found in the program SQLite compiled for the statement, so its reads are not kept either.
2. **Lookups match the exact SQL text.** Text that differs by one space is a different statement.
3. **A statement is not shared while its rows are open.** A second query with the same SQL prepares its own statement, which is dropped after use and never kept.
4. **When the cache is full, the statement used longest ago with no open rows is dropped.** The cache is full at 64 statements or 512 KiB (including their SQL). If enough room cannot be made without dropping a statement whose rows are open, the new statement is not kept. A statement larger than 64 KiB is not kept either, such as one with a long list of values in its SQL: preparing it costs little compared to running it.
5. **A kept statement drops its text and BLOB arguments when its rows close** (by binding NULL to them), so the driver does not hold onto the caller's memory. SQLite copies arguments when they are bound, so this affects memory only. Numbers stay: they take no memory, and replacing them with NULL could make SQLite re-prepare the statement (see section 7).

## 3. When statements are let go

6. **The connection prepares a statement that changes it: all kept statements are dropped.** This covers ATTACH, DETACH, creating or dropping a temporary object, and a PRAGMA with an argument, except the few listed in rule 6 of [group-commit.md](group-commit.md) (the ones that only read a table or an index, `optimize`, and `wal_checkpoint` and `table_list` on the main database). It counts from prepare, whether the statement runs or its prepare succeeds (`JustChanged` in `conn.prepare`). SQLite applies a PRAGMA that sets something during prepare, so earlier kept statements were prepared under the old settings.
7. **SQLite re-prepared the statement (the schema changed, or a new argument needed another plan): it is dropped when its rows close.** What it reads may have changed, such as a table becoming a Go table, so the next query classifies it again.
8. **The statement failed: it is dropped when its rows close.** The next query prepares from scratch, without leftover failure state.
9. **The query fails on its first step: it is dropped right away.**
10. **The connection closes: all kept statements are dropped.** Any statement whose rows are still open is dropped when those rows close.

## 4. Which writes are kept

11. **Writes are kept only on a connection that has never changed itself.** SQLite compiles some connection settings into a write during prepare, such as `foreign_keys` and `defer_foreign_keys`, and does not always re-prepare it when they change. A PRAGMA prepared and never run has already changed them, and SQLite turns `defer_foreign_keys` off by itself at the end of each transaction, so a kept write could skip a foreign key check. On a connection that has never changed itself (rule 6), these settings come from the DSN at open and never change. Connections whose DSN turns `defer_foreign_keys` on, that SQLite opened read-only, or whose connector has an authorizer or `LimitVDBEOp`, keep no writes. The batch cache follows the same rule (rule 14). Once a connection prepares a statement that changes it, its kept writes are dropped and it keeps none again.
12. **The write cache keeps only single-statement `Exec` calls that write to the main database and touch nothing tied to the connection**, meaning the writes group commit can merge (`Mergeable`). A write whose triggers write the main database is kept too. These are prepared every time instead: a multi-statement `Exec`, a write whose trigger reads what only its connection has (`last_insert_rowid()`, a Go table), writes to the temp database, an attached database or a Go table, DDL, and PRAGMAs (SQLite re-prepares a PRAGMA on every run). A kept write drops its text and BLOB arguments after running. A write that SQLite re-prepared on its connection is not kept, which happens on its first run when the plan looks at an argument (`LIMIT ?`, a partial index). A kept write is dropped when it fails or when SQLite re-prepares it, so the next call classifies it again (matching rules 7 and 8 for queries). At 64 statements or 512 KiB (including their SQL), the one used longest ago is dropped. Any write over 64 KiB is not kept, such as one listing many rows in its SQL: preparing it costs little compared to running it.
13. **`EXPLAIN` is never kept and is re-prepared before every run** (`stmt.prepareAgain`), including on a caller's `*sql.Stmt`. SQLite runs `EXPLAIN` without checking the schema, so an old program would show the old schema's plan and names of freed tables.

## 5. Why the batch cache can keep writes

14. **Only connections that have never changed themselves run batches for others** (see rule 6 of [group-commit.md](group-commit.md)). On those connections, the settings from rule 11 come only from the DSN, which is part of the merge key. Connections with the same key therefore have the same settings, and those settings never change. A DSN that turns `defer_foreign_keys` on never merges at all. Once a connection changes itself, it never runs another batch and its batch cache is never used again.
15. **When the batch cache is full, any statement in it may be dropped.** None is running at that moment: earlier statements have been reset, and the one about to run is not in the cache yet. Control statements are kept separately and never dropped before the connection closes, so making room never drops the request's `SAVEPOINT` or `COMMIT`.
16. **After a schema change, SQLite re-prepares a batch statement and `goClassify` classifies it again.** If it can no longer merge, it goes back to its caller's connection under rule 4 of group-commit.md. SQLite re-prepares a statement only as it steps, and a batch statement the connection cannot run never steps there. So when one it classified as not mergeable comes in a batch, it is classified again from its SQL before it goes back: after a schema change that made it mergeable again (a trigger that read `changes()` dropped), it runs in the batch.

## 6. How a kept statement differs from one prepared each time

17. **Results do not differ.** SQLite automatically re-prepares a kept statement after a schema change, and the driver reads its column names and declared types again afterward (`stmt.columns`).
    A kept statement is not put to an authorizer of the program again when it runs again (`WithAuthorizer`): its rules are the connector's and do not change, so it gets the answers it got as it was prepared.
    Two exceptions, both after a table the statement reads was dropped. (a) A statement with two errors at once (the wrong number of arguments, and the table gone) may report the other one when it was kept: the kept statement checks the arguments first. Both fail. (b) A kept statement that fails on its first step because its table was dropped has already started a read transaction in SQLite. If another statement of the connection is open, SQLite keeps that transaction until they are all done, and `PRAGMA wal_checkpoint` on the connection returns `SQLITE_LOCKED` meanwhile. A statement prepared there and then fails earlier and starts none.
18. **Memory:** each connection may hold up to 64 more query statements and 64 write statements (at most 512 KiB for each cache), plus 64 batch statements. Once its rows close, a kept statement holds no read snapshot and no lock.

## 7. What a change to this code must keep

- **Always prepare caller SQL through `conn.prepare`**, so any statement that changes the connection empties the query and write caches. Any new prepare path must either go through `conn.prepare` or show the SQL it prepares never changes the connection.
- **Keep only statements whose program depends solely on the SQL text and the schema.** Never keep a statement whose program also depends on a connection setting that can change without SQLite knowing. Before keeping another kind of statement, show this, then add tests.
- **The authorizer misses some reads** (columns compared by `USING` and `NATURAL JOIN`). Go tables are caught by `xBestIndex`, temp and attached databases are covered by rule 6, and a pragma table is found in the program of the statement. Keep all four in mind when changing the authorizer, the Go module or rule 6.
- **Never reuse the old classification of a kept statement after SQLite re-prepares it.** The query and write caches drop it, and the batch cache classifies it again.
- **Do not call `sqlite3_clear_bindings` before binding a statement SQLite has never re-prepared.** Every run binds all parameters and rejects missing ones, so a statement never runs with a leftover value. If a statement's plan looked at an argument value (a column compared with `=` alongside `ORDER BY` or `min()`, a `LIKE` pattern, a partial index or a `LIMIT`), SQLite 3.54.1 re-prepares it on the next step after `sqlite3_clear_bindings`, even for the same values. Binding alone triggers a re-prepare only where SQLite marked that the new value may call for another plan. Clearing caused such queries to prepare twice on every call and never stay kept.
- **Clear bindings before each bind on a statement SQLite has re-prepared.** When SQLite 3.54.1 re-prepares a statement, it carries marks from the old program onto the new one that can be wrong for it, so a later bind can run a plan made for the old value, such as a partial index holding none of the new value's rows (fixed after 3.54.1, SQLite check-in 836eec040f). Clearing forces a re-prepare for each run whose plan looks at an argument, as before. The query and write caches never bind such a statement, because they drop it as soon as SQLite re-prepares it (rules 7 and 12).
- **Every rule has tests.** They are in `query_cache_test.go`, `query_cache_public_test.go`, `write_cache_test.go`, `merge_test.go` and `internal/csqlite`. `cache_diff_test.go` holds the whole promise to a long mixed stream of SQL: it runs the same calls on two databases, one through `db.Query` and `db.Exec` and one where every statement is prepared fresh, and the results must match.
- **When a rule changes, update everything that states it:** both languages of this page, the summary in [architecture.md](architecture.md), and the affected tests.
