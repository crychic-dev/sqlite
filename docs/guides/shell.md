---
summary: 'How to open a SQLite database of a running Go server from the command line with the sqlite command of this driver: install, query, show tables, dump, the commands and output modes, what differs from the sqlite3 shell and why, and how a program gives itself the same shell with shell.Run'
description: 'Look at or fix the database of a running Go server from the command line, with the sqlite3 commands you know and no database is locked.'
audience: app
order: 7
read_when:
  - Opening the database of a running server from the command line, to look at it or to fix a row
  - Asked for a sqlite3 command line on a machine with no sqlite3 and no C compiler
  - The sqlite3 shell got "database is locked" beside the server, or a view or index of the schema uses a Go function sqlite3 does not have
  - Giving a program a subcommand that opens a SQL shell on its own database (shell.Run)
  - Opening the database of a server from another machine, over a connection of your program (shell.NewTerminal, shell.WithoutFiles)
  - Changing shell/ or cmd/sqlite
---

# Open a SQLite database from the command line while your Go server runs

`sqlite` is a command line shell for SQLite databases, used as the `sqlite3` shell is: the same options, dot commands and output modes. It runs every statement through this driver, so you can open the database of a running server, query it and change a row while the server writes, with no `database is locked` on either side. A replicated database stays replicated, and the functions of the packages of `ext/` are there, also in the views and indexes that use them. It is one Go binary: no sqlite3 to install and no C compiler.

## Install

```sh
go install github.com/liustack/sqlite/cmd/sqlite@latest
```

It builds with `CGO_ENABLED=0` on linux, macOS and Windows, amd64 and arm64.

Or download the command for your system from [GitHub Releases](https://github.com/liustack/sqlite/releases): one archive for each of linux, macOS and Windows on amd64 and arm64, with `SHA256SUMS` to check it against. The macOS binaries are signed and notarized. The Windows binaries are not signed, so SmartScreen may warn the first time you run one.

## Open a database

```sh
sqlite app.db                                     # a session: type SQL and dot commands
sqlite app.db "SELECT count(*) FROM users"        # run a query and exit
sqlite -json app.db "SELECT * FROM users LIMIT 3" # the same as JSON
sqlite -readonly app.db                           # nothing can be written
sqlite app.db < fix.sql                           # run a script: exit status 1 after an error, -bail stops at it
sqlite app.db .dump > app.sql                     # the whole database as SQL
```

A file that is not there is made, in WAL mode as the driver makes its files. A database that is there keeps its journal mode: looking at a file does not turn it to WAL. With no file name it opens a database in memory.

In a session on a terminal, the arrow keys move in the line and go back through the history, which is kept where `sqlite3` keeps it (`~/.sqlite_history`, or the file `SQLITE_HISTORY` names), so both shells share it. A statement can go over several lines: it runs once a line ends it with `;`. Ctrl-C clears the line, or stops the statement that runs and the `.read` it is in, and the session goes on. A write that Ctrl-C stops wrote nothing, and one shown as done is done. Ctrl-C also stops the output of a long result, and if its write was already done, the shell says so. The one exception is a program that replicates with `replica.SyncCommit()` and gives itself the shell: a write that Ctrl-C stops while it waits for the upload may have committed, and its error says so (`replica.ErrOutcomeUnknown`). Ctrl-D, `.quit` or `.exit` ends it, and a statement you had not ended does not run.

```
sqlite> .tables
orders     users
sqlite> SELECT id, email FROM users WHERE id = 7;
╭────┬─────────────────╮
│ id │      email      │
╞════╪═════════════════╡
│  7 │ ann@example.com │
╰────┴─────────────────╯
```

## Commands

| Command | What it does |
| :-- | :-- |
| `.tables ?PATTERN?` | Show tables and views |
| `.schema ?--nosys? ?PATTERN?` | Show the `CREATE` statements |
| `.indexes ?PATTERN?` | Show indexes |
| `.databases` | Show the attached databases and their files |
| `.dump ?OPTIONS? ?TABLE...?` | Write the database, or some tables, as SQL: `--data-only`, `--nosys`, `--preserve-rowids` |
| `.mode ?MODE? ?TABLE?` | Choose the output mode, or show it |
| `.headers on\|off\|always` | Show the column names or not |
| `.nullvalue TEXT`, `.separator COL ?ROW?` | What NULL shows as, and the separators of list modes |
| `.output ?FILE?`, `.once ?FILE?` | Send output to a file, from now on or for the next statement only |
| `.read FILE` | Run the SQL and commands of a file |
| `.print TEXT...` | Write text |
| `.echo on\|off`, `.bail on\|off`, `.changes on\|off`, `.timer on\|off\|once` | Show each input, stop at the first error, show the rows changed, show how long each statement took |
| `.timeout MS` | How long a write waits for the write lock (5 s by default) |
| `.show`, `.help ?PATTERN?` | Show the settings, show the commands |
| `.quit`, `.exit ?CODE?` | End the session |

Output modes: `qbox` (the default when the output goes to a terminal), `list` (the default otherwise), `box`, `column`, `table`, `markdown`, `csv`, `tabs`, `json`, `line`, `quote`, `insert`, `count`, `off`.

Options: `-readonly`, `-cmd COMMAND`, `-bail`, `-batch`, `-interactive`, `-echo`, `-header`, `-noheader`, `-separator SEP`, `-nullvalue TEXT`, `-box`, `-column`, `-csv`, `-json`, `-line`, `-list`, `-markdown`, `-quote`, `-table`, `-tabs`, `-version`, `-help`, and `-words NAME=FILE` (the words of your program for `chinese1`).

`EXPLAIN QUERY PLAN` is shown as a tree and `EXPLAIN` as the program in columns, as `sqlite3` shows them.

## Beside a running server

The shell is one more process of this driver, so its writes take their turn as the writes of another process of the driver do:

- **No `database is locked`.** While the server writes at full speed, a write of the shell gets the write lock at the server's next pause, and the server's writes get it back right after. A write of the `sqlite3` shell sleeps as SQLite does between tries, and may wait its whole busy timeout.
- **Keep transactions short.** A `BEGIN` you type runs as `BEGIN IMMEDIATE`, as the driver begins its own transactions: it takes the write lock at once, so a transaction that reads and then writes does not fail with `database is locked` because the server wrote in between. It holds the lock to its `COMMIT`, and every write of the server waits for it. A write that waits past its busy timeout fails with `database is locked`, in the server too. `-readonly` and plain `SELECT`s take no write lock.
- **The shell says what became of a transaction.** When an error ends the transaction (Ctrl-C during a write in it, a constraint with `ON CONFLICT ROLLBACK`), the shell says it was rolled back. A `COMMIT` that fails, on a deferred foreign key for one, leaves it open, and the shell says so. A session that ends with a transaction open rolls it back and says so.
- **Replication goes on.** When the server replicates the database (package `replica`), the writes of the shell are staged and uploaded as the server's are, with no full copy of the database. A statement that would get in the way of the replicator is refused with the driver's error, such as `PRAGMA wal_checkpoint`.
- **The functions are there.** A view or an index that uses `regexp_like`, `uuid`, `unicode_lower` or another function of `ext/` reads and writes as in the program. A function your program registers itself is there only in a shell your program runs (see below). So are the tokenizers of [full-text search](full-text-search.md), `multilingual1` and `chinese1` with its dictionary, but not the tokenizers of your program. The words your program gives `chinese1` come from a file, one a line: `sqlite -words app=words.txt app.db`, with the name the program gives `chinese.Words`.

## What differs from sqlite3

The names and their use are those of `sqlite3`. The output looks the same, and some details are not, where the driver decides or where a feature is not there yet:

- **Not there:** `.import`, `.open`, `.backup`, `.restore`, `.save`, `.recover`, `.system`, `.shell`, `.edit`, `.load`, `.width`, `.eqp`, `.parameter`, `.excel` and the other rarer commands, the options `-init`, `-ascii`, `-html` and the like, and `~/.sqliterc`. Each says it is not there and to use `sqlite3`, rather than doing nothing.
- `.output` and `.once` write to a file, not to a pipe (`|command`).
- `BEGIN`, `BEGIN DEFERRED` and `BEGIN TRANSACTION` run as `BEGIN IMMEDIATE` (see above), or as `BEGIN` with `-readonly`.
- A new file is made in WAL mode. `sqlite3` makes it with a rollback journal.
- The default mode is `qbox` only when the output goes to a terminal. `sqlite3` 3.54.1 also takes it when only the input is one, and writes boxes into a file.
- `.dump` and the `json` and `insert` modes write each real so that it reads back as the same value, in as few digits as do. `sqlite3` 3.54.1 writes 16 digits, so `0.30000000000000004` comes back as `0.3`, and `-2.0` as the integer `-2` in a column with no type.
- `.dump` of the whole database keeps `PRAGMA user_version` and `application_id`, which `sqlite3` 3.54.1 leaves out, so a program that reads them to know which migrations ran sees the same values after a restore.
- At Ctrl-D in a session, a statement without its `;` does not run. `sqlite3` runs it, so a `DELETE` still waiting for its `WHERE` deletes every row.
- An error says where it was (`Parse error near line 3: ...`) without the line under it that points at the place.
- `DATE`, `DATETIME` and `TIMESTAMP` columns show what is stored, as in `sqlite3`.
- `.databases` shows no `r/w`, `.timer` shows the time on the clock only, and `.show` and `.help` list what is here.
- A statement the driver refuses fails with its error: a `PRAGMA` the replicator runs itself, or `ATTACH` of a database that is replicated.

## Give your program the same shell

Package `shell` is the whole shell, for a program that opens its own database. Its functions, collations and modules are there, and so are the views and indexes that use them:

```go
// myapp db shell [OPTIONS] [SQL...]
db, err := sqlite.Open("app.db", sqlite.WithFunction("slug", 1, slug, sqlite.Deterministic))
if err != nil {
	log.Fatal(err)
}
err = shell.Run(ctx, db, os.Args[3:], os.Stdin, os.Stdout, os.Stderr)
var exit *shell.ExitError
if errors.As(err, &exit) {
	os.Exit(exit.Code)
}
```

`args` are what follows the file name on the command line of `sqlite3`: options, then SQL or dot commands to run instead of reading `stdin`. The session holds one connection of `db` for its whole run, so a transaction, a temporary table and a `PRAGMA` hold from one line to the next. It closes that connection at the end instead of giving it back to the pool.

- `shell.WithInterrupt(ctx, c)`: each value sent on `c` stops the statement that runs, and the `.read` it is in, as Ctrl-C does. Feed it from `signal.Notify`.
- A `stdin` that is a `shell.LineReader` (`ReadLine(prompt string) (string, error)`) gets the prompts and does the line editing. `shell.NewTerminal` is one for a terminal at the other end of a connection (see below).
- `Run` returns `*shell.ExitError` for an exit status other than 0: 1 after an error when not on a terminal, or when what it wrote could not all be written, or the code of `.exit`.

The shell runs any SQL it is given, as the program's own code would. Only give it to people who may change the database.

## Open it from another machine

Your program can offer the shell over any connection that carries bytes both ways: a WebSocket as a stream, an SSH channel, a TCP or Unix socket. The protocol, who may log in and how are your program's. The driver opens no port and checks no one. Call this once your program has let the person in:

```go
// session gives the person at the other end of conn a SQL shell on db.
func session(ctx context.Context, conn io.ReadWriteCloser, db *sql.DB) error {
	defer conn.Close()
	// A person who reads nothing leaves the session in a write that only this ends.
	defer context.AfterFunc(ctx, func() { conn.Close() })()
	t := shell.NewTerminal(conn)
	return shell.Run(shell.WithoutFiles(ctx), db, nil, t, t, t)
}
```

`shell.NewTerminal(conn)` gives the person the prompt, line editing, a history and Ctrl-C. The other end is a terminal that sends each key as it is hit, as `ssh` does once your server accepts its request for a terminal, or a terminal in a web page. Tell it the size with `SetSize` when the protocol says it: the width is 80 until then.

- **`shell.WithoutFiles(ctx)` keeps the session off the files of the server.** Without it, whoever has the shell reads and writes any file the process can. With it, `.read`, `.output` and `.once` with a file, `ATTACH`, `VACUUM` and `VACUUM INTO` fail. The functions and modules your program added still do what they do: with the module of `ext/csv`, SQL can read a file it names.
- **It does not narrow the SQL.** The session reads and changes the whole database. For SQL that may only read, or only some tables, see [Run SQL from an LLM or a user safely in SQLite](untrusted-sql.md).
- **End a session whose person is gone.** A `BEGIN` left open keeps every other write waiting, your program's too, until the session ends. The session ends when a read of the connection fails or `ctx` is done, and its open transaction is rolled back. Close the connection too when `ctx` is done, as above, or a person who reads nothing keeps the session in a write. A machine that went to sleep or lost its network may close nothing, so have your program check that the other end still answers (a ping of the WebSocket, a keepalive request of SSH), close the connection when it does not, and give each session a longest time.
