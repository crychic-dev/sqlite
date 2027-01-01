// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// The calls package browser makes into the engine (sqlite3.js). Each gives or
// takes a whole row, or a statement's whole set of arguments, as one buffer in
// the layout of internal/wire/codec.go, so that Go crosses into JavaScript
// once for it. They
// call the engine's C exports, not the wrappers of sqlite3.capi, which convert
// every argument.
globalThis.liustackSQLiteBridge = (sqlite3) => {
  "use strict";
  const { capi, wasm } = sqlite3;
  const x = wasm.exports;
  const ROW = capi.SQLITE_ROW, DONE = capi.SQLITE_DONE;
  const TAG_NULL = 0, TAG_INT = 1, TAG_FLOAT = 2, TAG_TEXT = 3, TAG_BLOB = 4;
  // meta holds the rowid and the change count of the last run, 8 bytes each.
  const meta = new Uint8Array(16), metaView = new DataView(meta.buffer);
  let out = new Uint8Array(1 << 16);
  let view = new DataView(out.buffer);
  const room = (n) => {
    if (n <= out.length) return;
    let size = out.length;
    while (size < n) size *= 2;
    const grown = new Uint8Array(size);
    grown.set(out);
    out = grown;
    view = new DataView(out.buffer);
  };
  // stacked runs f with a pointer-sized slot on SQLite's stack for each of n.
  const stacked = (n, f) => {
    const top = wasm.pstack.pointer;
    try {
      const slots = [];
      for (let i = 0; i < n; i++) slots.push(wasm.pstack.allocPtr());
      return f(...slots);
    } finally {
      wasm.pstack.restore(top);
    }
  };
  // The Go tokenizers (tokenizer.go). setTokenizers gives the functions that
  // make, free and run them; ftsTokenizer is the fts5_tokenizer struct whose
  // members call those, made once, as the function table keeps its entries.
  let goTok = null, ftsNames = [], ftsTokenizer = 0, zApiType = 0;
  let scratch = 0, scratchN = 0;
  // tokOut takes the packed tokens of a text from Go, grown as a text needs.
  let tokOut = new Uint8Array(1 << 16), tokView = new DataView(tokOut.buffer);
  const makeFtsTokenizer = () => {
    const P = wasm.ptr.size;
    const xCreate = wasm.installFunction("i(ppip)", (pUser, azArg, nArg, ppOut) => {
      const args = [];
      for (let i = 0; i < nArg; i++) args.push(wasm.cstrToJs(wasm.peekPtr(azArg + i * P)));
      const id = goTok.make(ftsNames[pUser - 1], args);
      if (typeof id !== "number") return capi.SQLITE_ERROR;
      wasm.pokePtr(ppOut, id);
      return 0;
    });
    const xDelete = wasm.installFunction("v(p)", (p) => {
      goTok.free(p);
    });
    const xTokenize = wasm.installFunction("i(ppipip)", (p, pCtx, flags, pText, nText, xToken) => {
      const text = wasm.heap8u().subarray(pText, pText + nText);
      let n = goTok.tokenize(p, text, flags, tokOut);
      if (typeof n === "string") return capi.SQLITE_ERROR;
      if (n < 0) {
        tokOut = new Uint8Array(-2 * n);
        n = goTok.tokenize(p, text, flags, tokOut);
      }
      const packed = tokOut.subarray(0, n);
      const give = wasm.functionEntry(xToken);
      const v = tokView.buffer === tokOut.buffer ? tokView : (tokView = new DataView(tokOut.buffer));
      for (let q = 0; q < packed.length; ) {
        const start = v.getUint32(q, true), end = v.getUint32(q + 4, true);
        const tflags = packed[q + 8], n = v.getUint32(q + 9, true);
        q += 13;
        if (n > scratchN) {
          if (scratch) wasm.dealloc(scratch);
          scratchN = Math.max(2 * n, 256);
          scratch = wasm.alloc(scratchN);
        }
        wasm.heap8u().set(packed.subarray(q, q + n), scratch);
        q += n;
        const rc = give(pCtx, tflags, scratch, n, start, end);
        if (rc) return rc;
      }
      return 0;
    });
    ftsTokenizer = wasm.alloc(3 * P);
    wasm.pokePtr(ftsTokenizer, xCreate);
    wasm.pokePtr(ftsTokenizer + P, xDelete);
    wasm.pokePtr(ftsTokenizer + 2 * P, xTokenize);
    zApiType = wasm.allocCString("fts5_api_ptr");
  };
  // createTokenizers gives FTS5 on db the Go tokenizers, through the fts5_api
  // that SELECT fts5(?1) hands out (https://sqlite.org/fts5.html#extending_fts5).
  const createTokenizers = (db) => {
    if (!goTok) return 0;
    return stacked(2, (ppStmt, ppApi) => {
      wasm.pokePtr(ppApi, 0);
      const zSql = wasm.allocCString("SELECT fts5(?1)");
      let rc = x.sqlite3_prepare_v2(db, zSql, -1, ppStmt, 0);
      wasm.dealloc(zSql);
      if (rc) return rc;
      const stmt = wasm.peekPtr(ppStmt);
      rc = x.sqlite3_bind_pointer(stmt, 1, ppApi, zApiType, 0);
      if (!rc) x.sqlite3_step(stmt);
      x.sqlite3_finalize(stmt);
      const api = wasm.peekPtr(ppApi);
      if (rc || !api) return rc || capi.SQLITE_ERROR;
      const xCreateTokenizer = wasm.functionEntry(wasm.peekPtr(api + wasm.ptr.size));
      for (let i = 0; i < ftsNames.length && !rc; i++) {
        const zName = wasm.allocCString(ftsNames[i]);
        rc = xCreateTokenizer(api, zName, i + 1, ftsTokenizer, 0);
        wasm.dealloc(zName);
      }
      return rc;
    });
  };
  // writeRow writes the row stmt stands on into out at p, in the layout of
  // internal/wire/codec.go, and gives where it ends.
  const writeRow = (stmt, p) => {
    for (let i = 0, n = x.sqlite3_data_count(stmt); i < n; i++) {
      const type = x.sqlite3_column_type(stmt, i);
      if (type === capi.SQLITE_NULL) {
        room(p + 1);
        out[p++] = TAG_NULL;
      } else if (type === capi.SQLITE_INTEGER) {
        room(p + 9);
        out[p++] = TAG_INT;
        view.setBigInt64(p, BigInt(x.sqlite3_column_int64(stmt, i)), true);
        p += 8;
      } else if (type === capi.SQLITE_FLOAT) {
        room(p + 9);
        out[p++] = TAG_FLOAT;
        view.setFloat64(p, x.sqlite3_column_double(stmt, i), true);
        p += 8;
      } else {
        // The bytes first, then their length, as SQLite asks.
        const ptr = x.sqlite3_column_blob(stmt, i), n = x.sqlite3_column_bytes(stmt, i);
        room(p + 5 + n);
        out[p++] = type === capi.SQLITE_TEXT ? TAG_TEXT : TAG_BLOB;
        view.setUint32(p, n, true);
        p += 4;
        if (n) out.set(wasm.heap8u().subarray(ptr, ptr + n), p);
        p += n;
      }
    }
    return p;
  };
  const bind = (stmt, buf, len) => {
    const v = new DataView(buf.buffer, buf.byteOffset, len);
    let rc = x.sqlite3_clear_bindings(stmt);
    let p = 0;
    const count = v.getUint16(p, true);
    p += 2;
    for (let k = 0; k < count && rc === 0; k++) {
      const i = v.getUint16(p, true);
      p += 2;
      const tag = buf[p++];
      if (tag === TAG_NULL) {
        rc = x.sqlite3_bind_null(stmt, i);
      } else if (tag === TAG_INT) {
        rc = x.sqlite3_bind_int64(stmt, i, v.getBigInt64(p, true));
        p += 8;
      } else if (tag === TAG_FLOAT) {
        rc = x.sqlite3_bind_double(stmt, i, v.getFloat64(p, true));
        p += 8;
      } else {
        const n = v.getUint32(p, true);
        p += 4;
        // SQLite frees it, also when the bind fails.
        const mem = wasm.alloc(Math.max(n, 1));
        wasm.heap8u().set(buf.subarray(p, p + n), mem);
        p += n;
        rc = (tag === TAG_TEXT ? x.sqlite3_bind_text : x.sqlite3_bind_blob)(stmt, i, mem, n, capi.SQLITE_WASM_DEALLOC);
      }
    }
    return rc;
  };
  return {
    setTokenizers(names, make, free, tokenize) {
      ftsNames = names;
      goTok = { make, free, tokenize };
      makeFtsTokenizer();
    },
    // install keeps the files of a pool that fails to start, and starts it
    // again when asked again after a failure, such as another worker's hold.
    install: (name, capacity) =>
      sqlite3.installOpfsSAHPoolVfs({
        name,
        initialCapacity: capacity,
        preserveOnInitFailure: true,
        forceReinitIfPreviouslyFailed: true,
      }),
    open: (name, flags, vfs) =>
      stacked(1, (pp) => {
        const zName = wasm.allocCString(name), zVfs = wasm.allocCString(vfs);
        try {
          let rc = x.sqlite3_open_v2(zName, pp, flags, zVfs);
          const db = wasm.peekPtr(pp);
          if (db) x.sqlite3_extended_result_codes(db, 1);
          return [rc, db];
        } finally {
          wasm.dealloc(zName);
          wasm.dealloc(zVfs);
        }
      }),
    close: (db) => x.sqlite3_close_v2(db),
    tokenizers: createTokenizers,
    // key gives the codec bytes, SQLCipher's key literal, and wipes every copy.
    key(db, bytes) {
      const n = bytes.length, mem = wasm.alloc(n);
      try {
        wasm.heap8u().set(bytes, mem);
        return x.sqlite3_key(db, mem, n);
      } finally {
        wasm.heap8u().fill(0, mem, mem + n);
        wasm.dealloc(mem);
        bytes.fill(0);
      }
    },
    exec(db, sql) {
      const z = wasm.allocCString(sql);
      try {
        return x.sqlite3_exec(db, z, 0, 0, 0);
      } finally {
        wasm.dealloc(z);
      }
    },
    // prepare gives [rc, stmt], with rc -1 when sql holds more than one
    // statement. stmt is 0 for SQL of only spaces and comments.
    prepare: (db, sql) =>
      stacked(2, (pp, pTail) => {
        const [z, n] = wasm.allocCString(sql, true);
        try {
          const rc = x.sqlite3_prepare_v3(db, z, n, capi.SQLITE_PREPARE_PERSISTENT, pp, pTail);
          if (rc !== 0) return [rc, 0];
          const stmt = wasm.peekPtr(pp);
          for (let rest = wasm.peekPtr(pTail); rest && rest < z + n; ) {
            const rc2 = x.sqlite3_prepare_v3(db, rest, z + n - rest, 0, pp, pTail);
            const more = wasm.peekPtr(pp);
            if (rc2 !== 0 || more) {
              if (more) x.sqlite3_finalize(more);
              if (stmt) x.sqlite3_finalize(stmt);
              return [-1, 0];
            }
            const next = wasm.peekPtr(pTail);
            if (next === rest) break;
            rest = next;
          }
          return [0, stmt];
        } finally {
          wasm.dealloc(z);
        }
      }),
    finalize: (stmt) => x.sqlite3_finalize(stmt),
    reset: (stmt) => x.sqlite3_reset(stmt),
    params: (stmt) => x.sqlite3_bind_parameter_count(stmt),
    param(stmt, name) {
      for (const p of /^[:@$?]/.test(name) ? [name] : [":" + name, "@" + name, "$" + name]) {
        const i = capi.sqlite3_bind_parameter_index(stmt, p);
        if (i > 0) return i;
      }
      return 0;
    },
    // columns gives each column's name, then its declared type.
    columns(stmt) {
      const cols = [];
      for (let i = 0, n = x.sqlite3_column_count(stmt); i < n; i++) {
        cols.push(capi.sqlite3_column_name(stmt, i), capi.sqlite3_column_decltype(stmt, i) || "");
      }
      return cols;
    },
    bind,
    meta,
    // run binds, steps and resets, a statement whose rows nobody reads, and
    // leaves its rowid and change count in meta.
    run(stmt, buf, len) {
      let rc = bind(stmt, buf, len);
      if (rc === 0) rc = x.sqlite3_step(stmt);
      const db = x.sqlite3_db_handle(stmt);
      metaView.setBigInt64(0, BigInt(x.sqlite3_last_insert_rowid(db)), true);
      metaView.setBigInt64(8, BigInt(x.sqlite3_changes(db)), true);
      const reset = x.sqlite3_reset(stmt);
      return rc === ROW || rc === DONE ? reset : rc;
    },
    // reprepares counts how often SQLite prepared stmt again, after a schema change.
    reprepares: (stmt) => x.sqlite3_stmt_status(stmt, capi.SQLITE_STMTSTATUS_REPREPARE, 0),
    // stepBatch steps stmt up to maxRows times, or until its rows pass
    // maxBytes, and gives what it read: the count of rows, 4 bytes, whether
    // the statement has more (0), is done (1) or failed (2), the result code
    // of the failure, 4 bytes, then each row's length, 4 bytes, and the row.
    stepBatch(stmt, maxRows, maxBytes) {
      let p = 9, count = 0, state = 0, rc = 0;
      while (count < maxRows && p < maxBytes) {
        rc = x.sqlite3_step(stmt);
        if (rc === DONE) {
          state = 1;
          break;
        }
        if (rc !== ROW) {
          state = 2;
          break;
        }
        room(p + 4);
        const at = p;
        p = writeRow(stmt, p + 4);
        view.setUint32(at, p - at - 4, true);
        count++;
      }
      view.setUint32(0, count, true);
      out[4] = state;
      view.setUint32(5, state === 2 ? rc : 0, true);
      return out.subarray(0, p);
    },
    error: (db) => [x.sqlite3_extended_errcode(db), capi.sqlite3_errmsg(db)],
    rowid: (db) => String(x.sqlite3_last_insert_rowid(db)),
    changes: (db) => x.sqlite3_changes(db),
  };
};
