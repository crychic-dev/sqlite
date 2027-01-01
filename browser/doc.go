// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package browser is a database/sql driver for SQLite in a browser, for a Go
// program built with GOOS=js GOARCH=wasm that runs in a classic dedicated Web
// Worker. The engine is the one of package sqlite, engine/sqlite3.c with
// SQLCipher, built by SQLite's own WebAssembly bindings (browser.nix,
// scripts/sync-browser.sh) and embedded here as sqlite3.js and sqlite3.wasm.
// The databases are files of the origin private file system, at their
// paths under a directory: Install(ctx, "fs") opens /data/app.db as
// fs/data/app.db, the file that nsgo's os on the web calls /data/app.db, so
// the program sees, moves and removes it as any file while no database has it
// open.
//
// A page cannot use those files itself: their sync access handles are of
// workers only. Serve answers, in the worker, the requests of the
// remote.Pool that package remote dials on the page, over a Port between the
// two such as nsgo's web.Port. Package remote links nothing of the engine.
//
// A database holds its file, journal and WAL open from its Open to its
// Close: another tab or worker cannot open them meanwhile, and Open fails
// with ErrBusy while another holds them. Open and OpenEncrypted take the data source names
// of package sqlite, _pragma, _txlock and mode=ro, and choose as it does: WAL
// mode unless the DSN names a journal mode, BEGIN IMMEDIATE, and for a time
// the format "2006-01-02 15:04:05.999999999-07:00". The key of OpenEncrypted
// reaches the codec as SQLCipher's raw key, never SQL text.
//
// What differs from package sqlite:
//
//   - A database has one connection, as WAL mode without shared memory needs
//     locking_mode=EXCLUSIVE. A database attached with ATTACH is a file
//     like the others, which the connection holds until it closes. A call made while rows of the same database are
//     open, or outside a transaction that is open, waits for them forever.
//   - No group commit, replication, queue or Go functions. The FTS5
//     tokenizers of package sqlite are there, chinese1 with its dictionary
//     in a program that imports github.com/liustack/sqlite/chinese.
//   - A context is checked only between calls into the engine: a statement
//     that runs cannot be stopped.
//   - The engine loads from Blob URLs, which a Content-Security-Policy must
//     allow (script-src blob:).
package browser
