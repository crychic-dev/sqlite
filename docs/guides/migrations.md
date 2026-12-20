---
summary: 'Which schema changes and backfills are instant, which hold the write lock as long as they run, and how to run each without database is locked errors'
description: 'Run ALTER TABLE, CREATE INDEX and backfills on a live SQLite database without database is locked errors or a stopped app.'
audience: app
order: 2
read_when:
  - Changing the schema of a database a server is using (ALTER TABLE, CREATE INDEX, rebuilding a table)
  - Backfilling a column or deleting many rows
  - Asked whether a migration stops the app or fails its writes
  - Running a migration tool (goose, golang-migrate) against a SQLite file
  - An INSERT fails with "table has N columns but M values were supplied" right after a migration
---

# SQLite migrations in Go without database is locked errors

SQLite lets one connection write a database file at a time, and it has no row locks. A write transaction that runs for a minute makes every other writer wait for that minute. A writer that waits longer than `busy_timeout` (5 s by default) fails with `database is locked`. SQLite has no `CREATE INDEX CONCURRENTLY`, and `BEGIN CONCURRENT` is only in a branch of SQLite, not in a release. You cannot hide a slow migration. Know which ones are slow, and run them where no writer waits. Reads keep running through all of it because the file is in WAL mode. A read loop running beside a 100 MiB table rewrite and an index build on it did not wait for either (102,880 reads, the slowest 0.55 ms).

## Which migrations are slow

| Migration | How long it holds the write lock | What to do |
| --- | --- | --- |
| `CREATE TABLE`, `CREATE VIEW`, `ALTER TABLE ... RENAME TO`, `RENAME COLUMN` | A moment, for any table size | Run it any time |
| `ADD COLUMN` | A moment, for any table size, unless the new column has a `CHECK` or is a `NOT NULL` generated column | Run it any time. With a `CHECK` or a `NOT NULL` generated column, treat it as a rebuild |
| `DROP INDEX`, `DROP TABLE` | Short, growing with size as it returns pages to the file: 12 to 60 ms for a table of 2 million rows | Run it any time, and time it first on a very large table |
| `DROP COLUMN` | As long as it takes to rewrite the table: 0.6 s for 2 million rows | [Run it before serving](#rebuilds-and-big-index-builds) |
| Table rebuild (change a type, add a constraint, reorder columns) | As long as it takes to copy the table | [Run it before serving](#rebuilds-and-big-index-builds) |
| `CREATE INDEX` on a big table | As long as it takes to read the table and sort the index: 0.5 to 1.2 s for 2 million rows | [Run it before serving](#rebuilds-and-big-index-builds) |
| `UPDATE` or `DELETE` of many rows | As long as it runs, if it is one statement | [Split it](#backfills) |

The times are from one run of the driver on a Mac, on rows of a number and a 40 character string. They show the shape, not what your disk gives. A table ten times larger takes about ten times as long.

The first two rows follow what SQLite says in [its ALTER TABLE page](https://www.sqlite.org/lang_altertable.html). `ADD COLUMN` and the renames only change the schema SQL text, so they run as fast on 10 million rows as on 1. `ADD COLUMN` still refuses a `PRIMARY KEY` or `UNIQUE` column, a `NOT NULL` column with no default, and a non-constant default.

## Backfills

A backfill written as one `UPDATE` or `DELETE` of millions of rows runs as one transaction and holds the write lock until it finishes. Split it into pieces of about 1000 rows, each as its own statement, and loop until a piece changes no rows. The write lock then changes hands between pieces, so other writers in the program can run in between:

```go
// backfill fills price_cents, a column added with ADD COLUMN, 1000 rows at a time.
func backfill(ctx context.Context, db *sql.DB) error {
	for {
		res, err := db.ExecContext(ctx, `UPDATE items SET price_cents = CAST(price * 100 AS INTEGER)
			WHERE id IN (SELECT id FROM items WHERE price_cents IS NULL LIMIT 1000)`)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
	}
}
```

Run it on the database from `sqlite.Open("app.db")`, in a goroutine of the program or at startup. Each piece is a plain `Exec` call, so it queues in order with the program's other writes, and the driver may commit it together with them ([group commit](../how-it-works/group-commit.md)).

Two things to keep in mind:

- **The `WHERE` clause must find remaining rows cheaply.** Here it matches rows that still have `NULL`. When no index finds them, each piece scans the table from the start, and the loop slows down as it goes. Then step through the table by key instead (`WHERE id > ? ORDER BY id LIMIT 1000`), using the last `id` of each piece to start the next.
- **Each piece commits on its own.** If the program stops midway, finished rows stay done, and the loop picks up the rest on the next run. Write it so running it again is harmless, as this one is.

## Rebuilds and big index builds

You cannot split `DROP COLUMN`, a table rebuild, a `CREATE INDEX` on a big table, or an `ADD COLUMN` with a `CHECK` into pieces. Each holds the write lock until it finishes, so run it where nothing waits:

- **At startup, before serving requests.** Run the migration in `main` on the same `*sql.DB`, and only then start the server. No other writer exists yet, so none waits. This is the safest place, and it is what migration at deploy time means.
- **In a maintenance window,** with the writers stopped.
- **Not from another process while the server runs.** A migration in the `sqlite3` shell, a cron job, or a second copy of your program runs in another process. It uses only SQLite's own locks, so the server's writes wait up to `busy_timeout` and then fail ([database-is-locked.md](database-is-locked.md#when-it-can-still-come)). The same holds for a rolling deploy where the new process migrates while the old one still serves. Stop the old one first. If the other process must run, start the server with a `busy_timeout` longer than the migration (`_pragma=busy_timeout(120000)`). The server's writes then wait instead of failing, though they are still slow for that long.

Time it on a copy first. `VACUUM INTO` writes a consistent copy of the database without stopping the program:

```sql
VACUUM INTO '/tmp/app-copy.db'
```

Run the migration on the copy to see how long the real one will hold the lock. Timing a copy gives the order of magnitude, not the exact time.

Tools such as goose and golang-migrate run each file in a transaction. That is right for the migration, but not for turning foreign keys off, as the next section shows.

### Rebuilding a table

SQLite's way to make a change that `ALTER TABLE` cannot ([the 12 steps](https://www.sqlite.org/lang_altertable.html#otheralter)) is to create the new table, copy the rows, drop the old table, rename the new one and rebuild its indexes, all in one transaction. It starts with `PRAGMA foreign_keys=OFF`, which does nothing inside a transaction. If foreign keys are on (`_pragma=foreign_keys(1)`), dropping the old table deletes every row in tables that refer to it with `ON DELETE CASCADE`, without an error.

Turn foreign keys off on a separate connection before `BEGIN`, check them before `COMMIT`, and close that connection at the end:

```go
// rebuildUsers changes users.age from TEXT to INTEGER, as SQLite's
// ALTER TABLE page describes.
func rebuildUsers(ctx context.Context, db *sql.DB) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	// Returning driver.ErrBadConn closes conn and takes it out of the pool.
	defer conn.Raw(func(any) error { return driver.ErrBadConn })
	if _, err := conn.ExecContext(ctx, "PRAGMA foreign_keys=OFF"); err != nil {
		return err
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, q := range []string{
		`CREATE TABLE users_new (id INTEGER PRIMARY KEY, name TEXT NOT NULL, age INTEGER)`,
		`INSERT INTO users_new SELECT id, name, CAST(age AS INTEGER) FROM users`,
		`DROP TABLE users`,
		`ALTER TABLE users_new RENAME TO users`,
		`CREATE INDEX users_name ON users (name)`,
	} {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	rows, err := tx.QueryContext(ctx, "PRAGMA foreign_key_check")
	if err != nil {
		return err
	}
	broken := rows.Next()
	if err := rows.Close(); err != nil {
		return err
	}
	if broken {
		return errors.New("the rebuild broke a foreign key")
	}
	return tx.Commit()
}
```

Close that connection for two reasons. Once a connection runs a `PRAGMA` that sets a value, the driver no longer merges writes on it ([group-commit.md](../how-it-works/group-commit.md)), and returning it to the pool would leave foreign keys off. Closing it gives the pool a fresh connection with your settings. The same code is in the driver's [package documentation](../../sqlite.go).

The same SQLite page lists the step order and what to rebuild afterwards: the old table's indexes, triggers, and views. Read them with `SELECT type, sql FROM sqlite_schema WHERE tbl_name = 'users'` before you drop the table. Leave out the triggers whose names start with `_liustack_cdc_`, which [cdc](../queue-and-changes/cdc.md) put on a watched table: do not make them again by hand. `cdc.Watch`, or the next check of a `Consume` or `Follow` of the table, makes them again, and first writes the message that says changes may be lost, since writes between the drop and then have no change.

## "table has N columns but M values were supplied" after a migration

After another connection or another process changes a table, `INSERT INTO t VALUES (...)` with no column list can fail with `table t has 5 columns but 2 values were supplied`, though the table has 2 columns now. Each SQLite connection keeps the schema it last read until it runs a statement, and as it prepares a statement SQLite reads the schema again only after errors such as `no such table`. The same goes for `SELECT *` in a `UNION` whose column counts no longer match, and for an `INSERT` into a view that is now a table. This is how SQLite works with any driver, and the error comes back on that connection each time until it runs another statement.

The driver catches it outside a transaction: when a prepare fails this way, it checks whether the connection still has an older schema than the file, and if so it reads the new one and prepares the statement once more. It does this only for the main database, and not in a transaction or for a `PRAGMA`: there the error stays. Naming the columns avoids it everywhere: `INSERT INTO t (a, b) VALUES (...)`. SQLite then reads the schema again itself if a column is missing, and prepares the statement again for the new table when it runs.

## The WAL and the replica

A migration that runs as one transaction writes every changed page to the `-wal` file before the database gets them, so the WAL grows with what the migration rewrites. An `UPDATE` on every row of a 100 MiB table left a 110 MiB WAL. The driver starts the WAL over after the commit, but the file keeps its size until `journal_size_limit` shrinks it ([wal-growth.md](wal-growth.md)). Leave disk space for the table and its copy at once, since a rebuild holds both until it commits.

A [replicated](../backup/replication.md) database sends each changed page to the store. Rebuilding a 5 GiB table uploads about 5 GiB, and the staging folder needs that space too. `StagingLimit` stops staging once waiting files pass it, but the single transaction that crosses the limit is staged whole. Backfills in small pieces send the same pages over a longer time.
