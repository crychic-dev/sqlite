# crychic-dev/sqlite

Downstream fork of [liustack/sqlite](https://github.com/liustack/sqlite) adding optional, CGO-free SQLCipher encryption (`OpenEncrypted`) and a driver for the same engine in a browser's worker (package `browser`) for Crychic.

## Branches and Versioning

- `crychic`: default branch carrying Crychic's SQLCipher changes.
- `main`: unmodified upstream `liustack/sqlite` tracking branch.
- Crychic consumes `crychic` via `go.mod` `replace` pseudo-version (`github.com/crychic-dev/sqlite@crychic`).
- Tagged milestones use `v<upstream>-crychic.<N>` (for example `v0.11.0-crychic.1`) for traceability.

## Fork Scope

Hand-written additions stay isolated from upstream driver code:

- `open.go`, `sqlite.go`, `replhook.go`: `OpenEncrypted`, per-connector key lifecycle, and replication guard.
- `internal/csqlite/sqlcipher.go`: Go crypto provider (`host_sqlcipher`) and `SetKey`.
- `engine/sqlcipher_cfg.h`, `engine/crypto_host.c`, `engine/sqlcipher.patch`, `engine/libc/sys/time.h`: SQLCipher compile configuration and host shim.
- `flake.nix`, `flake.lock`, `sqlcipher.nix`, `scripts/sync-sqlcipher.sh`: reproducible amalgamation and assembly generation via `nixpkgs`.
- `sqlcipher_test.go`, `defaults_test.go`: encrypted pool, WAL, and `SQLCIPHER` CLI interop tests.
- `browser/`, `engine/wasm.c`, `browser.nix`, `scripts/sync-browser.sh`, the `browser` output of `flake.nix` and `make test-browser`: the `database/sql` driver for `GOOS=js GOARCH=wasm` in a dedicated worker, over a VFS of its own (`browser/bridge.js`) that keeps each database at its path in the origin private file system, and `browser/remote` for a page that opens the worker's databases over a port, with `engine/sqlite3.c` built by SQLite's ext/wasm and libtomcrypt. `browser/sqlite3.js` and `browser/sqlite3.wasm` are generated and checked in.

## Regenerating the Engine

SQLCipher amalgamation and both `amd64`/`arm64` Go assembly targets are generated via Nix:

```sh
out=$(nix build --no-link --print-out-paths .#)
scripts/sync-sqlcipher.sh "$out"
```

The engine of package `browser` is built from the same `engine/sqlite3.c`, and regenerated with it:

```sh
out=$(nix build --no-link --print-out-paths .#browser)
scripts/sync-browser.sh "$out"
CHROME=$(command -v chromium) make test-browser
```

Verify generated assembly against `engine/` using the pinned `nixpkgs` LLVM 22.1.8:

```sh
LLVM_BIN="$(nix build --no-link --print-out-paths .#llvm)/bin" make check-gen
```

## Upgrading

1. **Upstream `liustack/sqlite` release**:
   - Fast-forward `main` to `upstream/main`, then rebase `crychic` onto the new upstream tag (`git rebase <tag>`) to keep linear history.
   - Keep `golang.org/x/arch` version and hash in `sqlcipher.nix` aligned with `go.mod`.
   - If upstream bumped SQLite or regenerated `internal/csqlite/*.s`, bump SQLCipher in `sqlcipher.nix` if needed, run `sqlcipher.nix` + `scripts/sync-sqlcipher.sh` to overwrite generated files during rebase, then `git rebase --continue`.
   - Run `make check` and `make check-gen`, then push with `git push --force-with-lease origin crychic`.
2. **SQLCipher security/bugfix release**:
   - Update `version`, `url`, and `sha256` in `sqlcipher.nix`.
   - Check whether `engine/sqlcipher.patch` still applies cleanly (`--fuzz=0`).
   - Regenerate via `sqlcipher.nix` + `scripts/sync-sqlcipher.sh` and run `make check`.
