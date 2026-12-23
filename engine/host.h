/*
 * Copyright (c) 2026 The liustack/sqlite Authors.
 * SPDX-License-Identifier: MIT
 * Use of this source code is governed by the MIT license in LICENSE at the
 * root of this repository.
 */
/* The Go callbacks of the host (internal/csqlite). Every name starts with
   host_, which is how the generator knows them: a call to one becomes a call
   to the Go function of the same name, with the shadow-stack pointer first.
   Arguments and results are words: an int arrives with its upper bits unset
   and Go cuts it to 32 bits. */
#ifndef HOST_H
#define HOST_H

/* Mutexes (sqlite3_mutex_methods). A mutex is a handle of the Go table. */
long host_mutex_alloc(int type);
void host_mutex_free(long m);
void host_mutex_enter(long m);
int host_mutex_try(long m);
void host_mutex_leave(long m);

/* The VFS. A file is a handle of the Go table. Each returns a SQLite result
   code unless it says otherwise. */
/* host_open reads the options of the URI from a and writes the flags the
   file was opened with and its handle there. The Go side reads the fields
   at these offsets (os.c checks them). */
struct host_open_args {
  const char *modeof; /* 0: modeof= of the URI, or 0 */
  long handle;        /* 8: out */
  int readonly_shm;   /* 16: readonly_shm=1 of the URI */
  int out_flags;      /* 20: out */
  int iocap;          /* 24: out, the SQLITE_IOCAP_* of the file but powersafe
                         overwrite, which the psow URI parameter sets */
};
int host_open(const char *name, int flags, struct host_open_args *a);
int host_delete(const char *name, int sync_dir);
int host_access(const char *name, int flags, int *res);
int host_full_pathname(const char *name, int n, char *out);
void host_randomness(char *out, int n);
void host_sleep(int us);
/* The connection found a file locked, for the count-th time in a row (from
   0), and its busy timeout is ms: the host waits, and gives 1 to try the
   lock again or 0 to give up. */
int host_busy(int ms, int count);
long long host_now_ms(void); /* Unix time in milliseconds */
/* The local time of Unix time t, by time.Local: sec, min, hour, day of the
   month, month (0 to 11), years since 1900, day of the week, day of the year
   and summer time (0 or 1) into out[0..8]. */
void host_localtime(long long t, int *out);

/* Functions written in Go. A function is a handle of the Go table, the user
   data of its sqlite3_create_function_v2. host_func runs it: it reads the
   arguments and sets the result through the C API, from the shadow pointer
   it was called with. */
void host_func(sqlite3_context *ctx, int argc, sqlite3_value **argv);
void host_step(sqlite3_context *ctx, int argc, sqlite3_value **argv);
void host_final(sqlite3_context *ctx);
void host_value(sqlite3_context *ctx);
void host_inverse(sqlite3_context *ctx, int argc, sqlite3_value **argv);
void host_func_destroy(long h);

/* The authorizer of the program (sqlite.WithAuthorizer), asked by
   goClassify with its action code and its four strings, each NULL for
   none: SQLITE_OK, SQLITE_DENY or SQLITE_IGNORE. */
int host_authorize(int op, const char *a, const char *b, const char *db, const char *trigger);

/* The queues of the file of the connection (package queue): whether table,
   a table of the main database, keeps the messages of one, in any case of
   ASCII letters. goClassify asks only while the host says the file has
   such tables (goClassifyWord.queues). */
int host_queue_table(const char *table);

/* Collations written in Go: host_collate compares with the Go function of
   handle h. */
int host_collate(long h, int n1, const void *p1, int n2, const void *p2);
void host_collate_destroy(long h);

/* FTS5 tokenizers written in Go: multilingual1 (internal/multilingual) and
   those a package or a program adds. Each name is registered with a handle
   of the Go table, reg, which host_tok_create gets back to make the instance
   of a table: another handle, which stands for the Fts5Tokenizer.
   host_tok_tokenize cuts text and gives each token to FTS5 with
   go_fts5_token. host_tok_destroy says FTS5 dropped the registration, as the
   connection closes. The Go side reads the fields at these offsets (os.c
   checks them). */
struct host_tok_args {
  void *ctx;                                               /* 0 */
  int (*xToken)(void *, int, const char *, int, int, int); /* 8 */
  const char *text;                                        /* 16 */
  int n;                                                   /* 24 */
  int flags;                                               /* 28: FTS5_TOKENIZE_* */
  const char *locale;                                      /* 32 */
  int nlocale;                                             /* 40 */
};
int host_tok_create(long reg, const char **argv, int argc, long *tok);
void host_tok_delete(long tok);
int host_tok_tokenize(long tok, struct host_tok_args *a);
void host_tok_destroy(long reg);

/* Virtual tables written in Go. A module is a handle of the Go table, the
   user data of its sqlite3_create_module_v2. host_vtab_connect reads db,
   module, argv and argc, and writes the handle of the table, the
   GO_VTAB_* configuration of it, or an error from sqlite3_malloc. The other
   methods take the table or the cursor (os.c's GoVcursor) and report an
   error in the table's zErrMsg. host_vtab_filter and host_vtab_next write
   the cursor's eof. */
#define GO_VTAB_DIRECTONLY 1
#define GO_VTAB_INNOCUOUS 2
struct host_vtab_connect_args {
  sqlite3 *db;             /* 0 */
  long module;             /* 8 */
  const char *const *argv; /* 16 */
  int argc;                /* 24 */
  int config;              /* 28: out */
  long table;              /* 32: out */
  char *err;               /* 40: out */
};
int host_vtab_connect(struct host_vtab_connect_args *a);
int host_vtab_best_index(sqlite3_vtab *v, long table, sqlite3_index_info *info);
int host_vtab_disconnect(long table);
int host_vtab_open(sqlite3_vtab *v, long table, long *cursor);
int host_vtab_close(long cursor);
int host_vtab_filter(sqlite3_vtab_cursor *c, int idxNum, const char *idxStr, int argc, sqlite3_value **argv);
int host_vtab_next(sqlite3_vtab_cursor *c);
int host_vtab_column(sqlite3_vtab_cursor *c, sqlite3_context *ctx, int i);
int host_vtab_rowid(sqlite3_vtab_cursor *c, sqlite3_int64 *rowid);
int host_vtab_update(sqlite3_vtab *v, long table, int argc, sqlite3_value **argv, sqlite3_int64 *rowid);
#define GO_MODULE_PLAIN 0
#define GO_MODULE_EPONYMOUS 1
#define GO_MODULE_WRITABLE 2
#define GO_TX_BEGIN 0
#define GO_TX_SYNC 1
#define GO_TX_COMMIT 2
#define GO_TX_ROLLBACK 3
#define GO_TX_SAVEPOINT 4
#define GO_TX_RELEASE 5
#define GO_TX_ROLLBACK_TO 6
int host_vtab_tx(sqlite3_vtab *v, long table, int op, int n);
void host_module_destroy(long h);

int host_close(long f);
int host_read(long f, void *buf, int n, long long off);
int host_write(long f, const void *buf, int n, long long off);
int host_truncate(long f, long long size);
int host_sync(long f, int flags);
int host_file_size(long f, long long *size);
int host_lock(long f, int level);
int host_unlock(long f, int level);
int host_check_reserved_lock(long f, int *res);
int host_lock_state(long f); /* the level */
int host_size_hint(long f, long long size);
void host_chunk_size(long f, int n);
int host_has_moved(long f); /* 0 or 1 */
int host_shm_map(long f, int region, int size, int extend, void volatile **p);
int host_shm_lock(long f, int offset, int n, int flags);
void host_shm_barrier(void);
int host_shm_unmap(long f, int delete_flag);

#endif
