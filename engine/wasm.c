/*
 * Copyright (c) 2026 The liustack/sqlite Authors.
 * SPDX-License-Identifier: MIT
 * Use of this source code is governed by the MIT license in LICENSE at the
 * root of this repository.
 */
/* The engine of package browser (browser.nix): sqlite3.c, SQLite with
   SQLCipher as engine/sqlite.c compiles it for Go assembly, built by SQLite's
   own WebAssembly bindings (ext/wasm). Their sqlite3-wasm.c sets the options
   of that build, then includes this file in place of the amalgamation.

   ext/wasm builds a sqlite3.c that names sqlite3_activate_see as an SEE
   build, which gives JavaScript sqlite3_key: SQLCipher has the SEE API, and
   this comment names it for that test. */

/* SQLCipher refuses SQLITE_THREADSAFE=0, which ext/wasm sets: the engine runs
   in one thread, so it keeps SQLite's mutexes as no-ops. */
#undef SQLITE_THREADSAFE
#define SQLITE_THREADSAFE 1
#define SQLITE_MUTEX_NOOP 1
/* As engine/sqlite.c: string literals in single quotes only. */
#define SQLITE_DQS 0
/* SQLCipher, with libtomcrypt for its AES, HMAC, PBKDF2 and randomness: the
   Go host of engine/crypto_host.c is out of reach of the engine here. */
#define SQLITE_HAS_CODEC 1
#define SQLCIPHER_CRYPTO_LIBTOMCRYPT 1
#define SQLITE_EXTRA_INIT sqlcipher_extra_init
#define SQLITE_EXTRA_SHUTDOWN sqlcipher_extra_shutdown
/* A browser has no mlock. */
#define OMIT_MEMLOCK 1
#include "sqlcipher.c"

/* engine/sqlcipher.patch seeds SQLCipher's generator from the host, the Go
   host of engine/os.c. Here it is getentropy, which reads
   crypto.getRandomValues. */
#include <unistd.h>
void host_randomness(char *out, int n) {
  while (n > 0) {
    int k = n > 256 ? 256 : n;
    getentropy(out, k);
    out += k;
    n -= k;
  }
}
