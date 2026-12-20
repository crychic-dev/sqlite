---
summary: 'How to open a database for SQL your program did not write (from an LLM, an agent or a user), what each option makes SQLite do, what they leave open, what they cost, and what to put around them'
description: 'Open a database for SQL written by an LLM, an agent or a user, and know what each option blocks, what it leaves open and what to add around it.'
audience: app
order: 5
read_when:
  - Running SQL that an LLM, an agent with a SQL tool or a user wrote
  - Opening a database file a user uploaded
  - Using WithAuthorizer, WithLimit, WithDefensive or WithInit
  - Asked whether SQL can read other files, change data or run forever through the driver
  - A write through a database with an authorizer fails on a table watched with cdc, or on the queue tables, or LimitTriggerDepth is set
---

# Run SQL from an LLM or a user safely in SQLite

Your program runs SQL it did not write: an LLM answers a question about your data, an agent has a SQL tool, a user types a query. That SQL can try to open other files with `ATTACH`, change or drop data, or run for as long as it likes. This page shows how to open a database for it with this driver, what each option makes SQLite do, what is still open, and what to put around it.

The driver promises nothing about security. The options here are SQLite's own interfaces, set on every connection of a database. The rules you give them are your program's, and so is what they let through. Read SQLite's advice for SQL you do not trust, at [sqlite.org/security.html](https://sqlite.org/security.html), before you rely on them.

## SQL that only reads

Most programs need this: questions asked of the data, and nothing written. Open the file a second time, for that SQL alone, read-only and with no `ATTACH`, and give every call a deadline:

```go
// openForQuestions opens the file at path for SQL the program did not
// write. SQLite opens it read-only, and attaches no other file.
func openForQuestions(path string) (*sql.DB, error) {
	return sqlite.Open("file:"+filepath.ToSlash(path)+"?mode=ro",
		sqlite.WithLimit(sqlite.LimitAttached, 0))
}

// ask runs query with at most 5 seconds, and reads at most 1000 rows.
func ask(ctx context.Context, db *sql.DB, query string) ([][]any, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var out [][]any
	for len(out) < 1000 && rows.Next() {
		row := make([]any, len(cols))
		dest := make([]any, len(cols))
		for i := range row {
			dest[i] = &row[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}
```

- **A `*sql.DB` of its own.** Keep the `*sql.DB` of `sqlite.Open("app.db")` for your program's own reads and writes, for `replica.Start` and for `queue.New`. The one from `openForQuestions` is for the SQL you did not write, and nothing else.
- **`mode=ro`** makes SQLite open the file read-only. An `INSERT`, `UPDATE`, `DELETE` or `CREATE TABLE` fails with `attempt to write a readonly database`, and no PRAGMA turns this back. A `BEGIN IMMEDIATE` runs as a transaction that only reads, so it takes no write lock and your program's writes do not wait for it. `mode=ro` takes a URI, so the name starts with `file:` ([sqlite.org/uri.html](https://sqlite.org/uri.html)). A path with `?`, `#` or `%` in it needs them written as `%3f`, `%23` and `%25`.
- **`WithLimit(LimitAttached, 0)`** makes SQLite refuse every `ATTACH` with `too many attached databases - max 0`. `mode=ro` does not reach a file the SQL attaches: an `ATTACH` would open another file read-write, or this same file read-write under a second name. The limit also refuses `VACUUM` and `VACUUM INTO`, which attach a database inside SQLite.
- **The deadline.** When the context ends, the driver interrupts SQLite, and the call returns `context deadline exceeded`. A recursive query that never ends stops there.
- **Calls of the `*sql.DB`, not a `sql.Conn` you hold.** A transaction the SQL opens then ends when its call returns, or when its rows close: the driver rolls back a transaction that a connection takes back to the pool.
- **At most 1000 rows.** A query can return more rows than your program wants to hold, or than an LLM can read. `ask` stops reading there, and `rows.Close` lets the rest go.

What this leaves open:

- The SQL reads every table and column of the file.
- It can create temporary tables, and change the settings of its connection with a PRAGMA (`PRAGMA cache_size=-500000` asks for about 500 MB of cache). Those settings stay on the connection, for the SQL that runs on it next.
- Until the deadline it can keep a core busy, and use memory for a large sort or a temporary table.

To narrow these, give the database an authorizer.

## Finer rules with an authorizer

An authorizer is a function SQLite calls as it prepares each statement, once for each table and column it reads, each table it writes, each function and PRAGMA, and so on. For each it answers allow, deny or ignore. With `WithInit` your program can set up each connection before the rules hold:

```go
// openForAgent opens app.db for the SQL of an agent. SQLite lets it read
// app.db and aux.db, and refuses writes, ATTACH and PRAGMA.
func openForAgent() (*sql.DB, error) {
	return sqlite.Open("app.db?_pragma=query_only(1)",
		sqlite.WithInit(attachAux),                // your setup, before the rules
		sqlite.WithAuthorizer(reads),              // sqlite3_set_authorizer
		sqlite.WithLimit(sqlite.LimitAttached, 0), // sqlite3_limit
		sqlite.WithDefensive())                    // SQLITE_DBCONFIG_DEFENSIVE
}

func attachAux(ctx context.Context, c sqlite.InitConn) error {
	_, err := c.ExecContext(ctx, "ATTACH ? AS aux", "aux.db")
	return err
}

func reads(action sqlite.AuthAction, arg3, arg4, schema, trigger string) (sqlite.AuthResult, error) {
	switch {
	case action == sqlite.ActionSelect, action == sqlite.ActionRead, action == sqlite.ActionFunction,
		sqlite.NeededByDriver(action, arg3, arg4):
		return sqlite.AuthAllow, nil
	}
	return sqlite.AuthDeny, nil
}
```

- `_pragma=query_only(1)` makes SQLite refuse writes on every database of the connection, `aux` too, and also `BEGIN IMMEDIATE`, `BEGIN EXCLUSIVE` and temporary tables. `mode=ro` would not reach `aux`. The SQL could turn `query_only` off with `PRAGMA query_only=0`, but `reads` denies every PRAGMA. Use `query_only` only with an authorizer that does. `BeginTx` still works, with `ReadOnly` or without.
- `WithInit`: `attachAux` runs once on each new connection, after the driver set it up and before the three below hold, so nothing it runs is asked about or limited. Here it attaches a second file, and the limit then keeps the SQL from attaching any more. An error, a panic or a transaction it leaves open fails the open of the connection. It is not a transaction: what it wrote and committed before an error stays. Use the `InitConn` it gets only inside it: its calls fail once it returns.
- `WithAuthorizer`: SQLite calls `reads` for each thing a statement does. `reads` allows `SELECT`, the read of any column, the call of any function and what the driver needs (`NeededByDriver`, below), and denies the rest: writes, `CREATE`, `DROP`, `ATTACH`, `DETACH`, every PRAGMA. A database takes one authorizer, and a second `WithAuthorizer` fails.
- `WithLimit`: one of SQLite's [run-time limits](https://sqlite.org/limits.html), here no `ATTACH` at all. SQLite's security page suggests values for the others, such as the length of a string or a statement.
- `WithDefensive`: SQL can no longer corrupt the database on purpose, as with `PRAGMA writable_schema=ON`, which then does nothing.

To narrow it further, look at the arguments. For `ActionRead`, `arg3` is the table and `arg4` the column, and `schema` is `main`, `temp` or the name of an attached database. Allow the read of the tables you mean, and deny the rest. Answer `AuthIgnore` to an `ActionRead` and the column reads as NULL. For `ActionFunction`, `arg4` is the name of the function. The functions you add with `sqlite.Register` are on this database too, so deny by name those with side effects. The comment of each `Action` constant says what its arguments hold.

When the authorizer returns an error or panics, the statement fails with an error of code `AUTH` that wraps it, and the connection stays good. When SQLite finds another error in the statement after that, the statement fails with that one, as in plain SQLite.

## SQL that changes data

When the SQL is allowed to write, the rules say where:

```go
// notesOnly lets the SQL read every table, and change the rows of notes.
func notesOnly(action sqlite.AuthAction, arg3, arg4, schema, trigger string) (sqlite.AuthResult, error) {
	switch action {
	case sqlite.ActionSelect, sqlite.ActionRead, sqlite.ActionFunction:
		return sqlite.AuthAllow, nil
	case sqlite.ActionInsert, sqlite.ActionUpdate, sqlite.ActionDelete:
		if schema == "main" && arg3 == "notes" {
			return sqlite.AuthAllow, nil
		}
	}
	if sqlite.NeededByDriver(action, arg3, arg4) {
		return sqlite.AuthAllow, nil
	}
	return sqlite.AuthDeny, nil
}
```

Give it to `sqlite.Open("app.db", sqlite.WithAuthorizer(notesOnly), sqlite.WithLimit(sqlite.LimitAttached, 0), sqlite.WithDefensive())`. A trigger on `notes` that writes another table is asked about that write too, with the name of the trigger in `trigger`, and fails under these rules. When the SQL may change data, a copy of it is often the better place: see [What to put around it](#what-to-put-around-it).

### Writes that fire the triggers of the queue and cdc

A table watched with [`cdc.Watch`](../queue-and-changes/cdc.md) has triggers that write a message into the table of the queue, and triggers of the queue then write the rows that give the message to each subscription. SQLite asks the authorizer about all of it, with the name of the trigger in `trigger`. So rules like `notesOnly`, which allow writes to one table, fail every write to a watched table with `not authorized`. The same goes for a trigger of your own that publishes with `INSERT INTO _liustack_queue`.

The simplest rule lets through whatever a trigger of the driver does, by its name. These all start with `_liustack_`:

```go
// ordersOnly lets the SQL read every table, and change the rows of orders, a
// table watched with cdc.Watch. The triggers of cdc and of the queue ask
// about what they write too, and the rules let them through.
func ordersOnly(action sqlite.AuthAction, arg3, arg4, schema, trigger string) (sqlite.AuthResult, error) {
	if strings.HasPrefix(trigger, "_liustack_") {
		return sqlite.AuthAllow, nil
	}
	switch action {
	case sqlite.ActionSelect, sqlite.ActionRead, sqlite.ActionFunction:
		return sqlite.AuthAllow, nil
	case sqlite.ActionInsert, sqlite.ActionUpdate, sqlite.ActionDelete:
		if schema == "main" && arg3 == "orders" {
			return sqlite.AuthAllow, nil
		}
	}
	if sqlite.NeededByDriver(action, arg3, arg4) {
		return sqlite.AuthAllow, nil
	}
	return sqlite.AuthDeny, nil
}
```

Rules that name what is allowed need this much, for a write to a watched table, with the default table names (`queue.Table` changes them):

| What | Names |
| --- | --- |
| Triggers | `_liustack_cdc_<table in hex>_ins`, `_upd` and `_del` (cdc), and `_liustack_queue_fanout` and `_liustack_queue_logged` (the queue). Three more fire when messages or their rows are deleted: `_liustack_queue_done`, `_liustack_queue_gone` and `_liustack_queue_keyfreed`. |
| Tables written | `_liustack_queue` (an insert, and an update of `logged` and `nonce`) and `_liustack_queue_deliveries` (an insert). |
| Tables read | `_liustack_queue` (`id`, `queue`, `run_at`), `_liustack_queue_subs` (`queue`, `sub`) and `_liustack_queue_queues` (`queue`, `retain`, `no_default`), and the watched table. |
| Functions | `json_object`, `hex`, `typeof`, `julianday` and `round` in the triggers of cdc, and `random` in the trigger `_liustack_queue_logged`. |

Two more things hold for such a database:

- **The triggers fire two levels deep,** so `sqlite.WithLimit(sqlite.LimitTriggerDepth, n)` needs `n` of 2 or more. With 1, a write to a watched table fails with a trigger nested too deep, and `queue.New` refuses the database ([The tables](../queue-and-changes/queue.md#the-tables)).
- **The queue itself runs on your program's own `*sql.DB`:** `Consume`, `Follow` and the rest stay off the database with the authorizer ([What each option costs](#what-each-option-costs)).

## What each option costs

- **An authorizer stops group commit for that database.** Its connections never merge their writes with others ([group commit](../how-it-works/group-commit.md)): each write waits its turn for the write lock and commits on its own, which is slower when many write at once. The driver also keeps none of their writes prepared ([statement cache](../how-it-works/query-cache.md)). Reads cost the same.
- **Limits and defensive mode keep merging,** but for `LimitVDBEOp`: past it SQLite fails a statement as out of memory, which would fail the other writes of its batch, so a database with it never merges.
- **`replica.Start` and `queue.New` refuse a database with an authorizer,** and so does `PublishTx` in a transaction of one. Give them your program's own `*sql.DB` of the file. Replication goes on for the file, writes through the database with the authorizer included.
- **`sqlite.Register` does not take these options.** They would hold for every database the program opens. A connector made after such a `Register` fails. Give them to `sqlite.Open` or `sqlite.NewConnector`.
- **`WithLimit` has floors,** for the statements the driver runs itself and the reads of the schema SQLite runs for them. It refuses lower values:

  | Limit | Lowest value |
  | :-- | --: |
  | `LimitSQLLength` | 71 |
  | `LimitVDBEOp` | 42 |
  | `LimitLength` | 30 (SQLite raises a lower value to 30), and for a database in a file the length of its full path and 21 (below) |
  | `LimitColumn` | 5 |
  | `LimitExprDepth` | 1 |
  | `LimitSchema` | 1 |

  The other limits stop none of them, even at 0.

- **`LimitAttached` 0 refuses `VACUUM` and `VACUUM INTO`.** A small `LimitLength` also fails `VACUUM INTO`, with `out of memory` or `string or blob too big`, as SQLite's own statements for it are longer than the limit, and after `out of memory` the driver retires the connection. It fails with an error, and never reports a copy that is not whole. Run `VACUUM` and `VACUUM INTO` on your program's own `*sql.DB`.
- **For a database in a file, `LimitLength` must reach the length of its full path and 21.** To commit a transaction that holds two databases or more not in WAL mode, the main one included, SQLite names a file after that path, 20 bytes longer, and past `LimitLength` the `COMMIT` fails with `out of memory`. `BEGIN IMMEDIATE`, which the driver runs, holds every attached database, so this can be any transaction, one that wrote nothing too. Whether a transaction will hold two such databases depends on the SQL, so the driver refuses the lower `LimitLength` for every database in a file: the open of the connection fails, whatever it attaches.

## What SQLite leaves open

These come from SQLite itself, and the driver does not change them. Where an option helps, it says which:

- **`mode=ro` does not stop `ATTACH`.** A connection that only reads can still open another file read-write, or its own file. Set `LimitAttached` to 0, or deny `ActionAttach`. The limit alone, with no authorizer, keeps the writes of the database merging.
- **`query_only` can be turned off by the SQL** with `PRAGMA query_only=0`, unless the authorizer denies that PRAGMA.
- **SQLite tells the authorizer `BEGIN` for every kind of `BEGIN`.** Rules that allow plain `BEGIN` allow `BEGIN IMMEDIATE` and `BEGIN EXCLUSIVE` too. On a writable connection, those take the write lock of the file at once, and keep it until the transaction ends. On a `sql.Conn` you hold, that is until it closes or goes back to the pool, and your program's own writes meanwhile wait, then fail with `database is locked`. `query_only` and `mode=ro` stop this (above).
- **`ATTACH` gives the authorizer the file name only when it is a string in the SQL.** For a parameter or an expression (`'/data/' || 'x.db'`), `arg3` is empty. So do not allow `ATTACH` by its file name.
- **The columns compared through `USING` or `NATURAL JOIN` are not reported to the authorizer.** A join can still compare a column your rules deny, or read as NULL.
- **The function calls of a generated column are asked about only when the `CREATE TABLE` that holds it runs.** They are not asked about when SQLite reads the schema of a table that exists, when a statement reads the column, or when `ALTER TABLE ... ADD COLUMN` adds one. So a table made before the rules, or by another program, calls its functions whatever your rules say, and so does a column added by rules that allow `ActionAlterTable`. `PRAGMA trusted_schema=OFF` (`_pragma=trusted_schema(0)` in the name) still refuses a function not marked `Innocuous` in the schema, but it refuses the whole database: SQLite then cannot read the schema, and every statement that uses one of its tables fails with `malformed database schema`.
- **Rules that refuse part of what FTS5 or R\*Tree run on their own tables can damage those indexes.** A refused write inside R\*Tree, such as a delete from its `%_node` table, can leave it half done, and a later `INSERT` into it returns no error and leaves the index wrong (`rtreecheck` finds it). Plain SQLite does the same. With such rules, allow the tables those modules keep beside each virtual table, or do not let the SQL use FTS5 or R\*Tree tables.
- **There is no cap on the memory SQLite uses.** SQLite's own heap limit does not work in this build, and SQLite's memory is outside the Go heap, so `GOMEMLIMIT` does not count it. `LimitLength` caps one string or BLOB, not a query.

## How SQLite and the driver ask

- **Everything SQLite prepares beneath a statement is asked about too:** the triggers a write fires, the tables a view reads, what FTS5 and R\*Tree read and write in their own tables. FTS5 runs `PRAGMA data_version` itself while it evaluates `MATCH`, so rules that deny every PRAGMA make every `MATCH` fail. `NeededByDriver` allows that read.
- **`BeginTx`, `Commit` and `Rollback` are asked about** as `ActionTransaction`, with `arg3` `BEGIN`, `COMMIT` or `ROLLBACK`. Rules that deny them make transactions fail. `sqlite.NeededByDriver` says what to allow: transactions, and the read of `data_version`. Allowing transactions lets the SQL begin and end them too. A plain `BEGIN` it runs takes no write lock until the transaction writes, and `BEGIN IMMEDIATE` takes it at once (above).
- **The driver ends a transaction left open with a `ROLLBACK` the authorizer is not asked about:** a connection that goes back to the pool in a transaction, a `Commit` that failed, a `Rollback` the rules refused (the call still gets the refusal). That is the only statement it is not asked about, so no rule can stop it. A `COMMIT` the rules ignore runs as nothing, and `Commit` fails and rolls back. A `COMMIT` or `RELEASE` the SQL runs itself, and the rules ignore, runs as nothing, as in plain SQLite.
- **The authorizer may be asked about one statement more than once.** SQLite prepares a statement again after the schema changed, and the driver prepares some twice. A statement the driver kept ([statement cache](../how-it-works/query-cache.md)) is not asked about again when it runs again. So give the same answer for the same arguments, always. It runs on any connection of the database, from several goroutines at once, and must not use the database.
- **SQLite reads each schema with SQL it builds itself, under the limits.** For an attached database that SQL is 42 bytes and the name of the database. Past `LimitSQLLength` the read fails, and past `LimitLength` SQLite reads no schema at all, with no error, so its tables are missing and a `CREATE TABLE` makes a second table of a name the file already has. With either limit set, the driver refuses a database attached under a name too long for them: in `WithInit` the connection does not open, and in your SQL the `ATTACH` fails and the database is detached again. A name of up to 27 bytes with no quote characters is always short enough. SQLite doubles each quote character in the SQL it builds.
- **Limits on what a schema holds** (`LimitSchema`, `LimitTriggerSteps`, and the limits a `CREATE` statement meets) are checked when SQLite reads the schema: a file past them fails every statement of the database.

## What to put around it

The options decide what SQLite does with a statement. They do not decide what else the process can reach. Around them, what fits your program:

- **A process or container that can see only that file.** Run the SQL in a process of its own, or a container, that holds the file and nothing else of yours, with a cap on its memory and CPU. That is where a cap on memory can come from (above).
- **A deadline on every call,** as `ask` does, and a cap on the rows you read. A long read also keeps the WAL from starting over, so it grows meanwhile ([a WAL that grows](wal-growth.md)).
- **A copy of the data rather than the live file, when it fits.** `VACUUM INTO 'copy.db'` on your program's own `*sql.DB` writes a whole copy without stopping it. Open the copy for the SQL, and whatever it does stays in the copy. For a file a user uploaded, open that file and not one your program uses, in that separate process, and read SQLite's advice for a database file you did not make ([sqlite.org/security.html](https://sqlite.org/security.html)).
- **Your program's own `*sql.DB` for the rest:** its writes, replication and the queue.
