// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package postgres times this driver against PostgreSQL through pgx, on the
// same workloads, the same rows and the same machine. See docs/performance/postgres.md
// for the results and how to run it.
//
// A target is one database with one durability setting:
//
//	sqlite-full    sqlite.Open(path): WAL, synchronous=FULL (the default)
//	sqlite-normal  sqlite.Open with _pragma=synchronous(NORMAL)
//	pg-sync        PostgreSQL over its unix socket, synchronous_commit=on
//	pg-async       PostgreSQL over its unix socket, synchronous_commit=off
//	pgtcp-sync     PostgreSQL over TCP, synchronous_commit=on
//	pgtcp-async    PostgreSQL over TCP, synchronous_commit=off
//
// The tests and benchmarks skip unless PGBENCH lists the targets, in the
// order they run. PGBENCH_SOCKET and PGBENCH_TCP are the pgx connection
// strings of the server without a database name (by default
// "host=/var/run/postgresql" and "host=127.0.0.1 port=5432 sslmode=disable"),
// and PGBENCH_POOL the most connections of a PostgreSQL pool (64). The
// password, if one is needed, comes from PGPASSWORD as for psql.
// PGBENCH_WAL=new starts each SQLite file of a workload that writes with
// a new WAL (see usedWAL).
package postgres
