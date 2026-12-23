---
summary: 'Where the code comes from (SQLite, musl, the generator of beastjs), at which versions, how to move to a new SQLite release, when to train the profile again, and which Go releases build the driver'
description: 'Find where the code comes from, which SQLite it has, how to move to a new SQLite or Go release, and when to train the profile again.'
audience: app
order: 3
read_when:
  - Moving to a new SQLite release
  - Adding a function to engine/libc
  - Asked which version of SQLite the driver has
  - Moving to a new Go release, or asked which Go releases are supported
  - Asked when to train the profile again, or make gen prints a line that starts with "warning: profile:"
---

# Supported SQLite and Go versions

| Code | From | Version | Kept by |
| --- | --- | --- | --- |
| `engine/sqlite3.c`, `engine/sqlite3.h` | The SQLite amalgamation, https://sqlite.org/download.html | 3.54.1 | `engine/vendor.sh` and `engine/SQLITE.sha256` |
| `engine/libc/string/*.c` except `memcpy.c`, `engine/libc/math/*`, `engine/libc/internal/libm.h`, `engine/libc/COPYRIGHT`, with the patches of `engine/libc/patches/` (`libm.h`, and `memcmp.c` and `strcspn.c` for speed) | musl, https://git.musl-libc.org/cgit/musl | commit `7ada6dd` (2024-03-02) | `engine/libc/vendor.sh` and `engine/libc/MUSL.sha256` |
| `internal/goasm/gen/`, the headers of `engine/libc/`, `engine/libc/string/memcpy.c`, `engine/libc/math.c`, `engine/libc/patches/libm.h.patch`, `scripts/docs-list.sh` | github.com/liustack/beastjs | commit `2445c180` | Copied once, then changed here |

## A new SQLite release

1. Copy the `PRODUCT` line for the amalgamation zip from https://sqlite.org/download.html. It gives the version, path (with the year) and SHA3-256.
2. Set `version`, `year` and `zip_sha3` at the top of `engine/vendor.sh` and run it. It downloads and verifies the zip, copies `sqlite3.c` and `sqlite3.h`, and writes `engine/SQLITE.sha256`. Next, put the SHA3-256 of the same release's source zip (`sqlite-src-*.zip`) into `srcSHA3` in `scripts/fuzzdata.go` and run it to fetch that release's fuzz cases ([testing.md](../internals/testing.md#sqlites-fuzz-cases)). Finally, update `checkin` in `scripts/slt.sh` to the latest SQL Logic Test check-in (https://sqlite.org/sqllogictest/timeline), which pulls in each SQLite release.
3. Read the release notes for changed compile options and check `engine/sqlite.c`. Check these SQLite internals used by `engine/os.c`:
   - `sqlite3OomFault`: confirm it still sets `mallocFailed` and that a statement still stops on it.
   - `db->nVTrans`: confirm it still counts the virtual tables in the open transaction.
   - `db->pParse`, `pToplevel` and `pOuterParse` (goNested): confirm a trigger body still links to its statement through `pToplevel`, and a statement prepared during another prepare still links to the outer one through `pOuterParse`.
   - `sqlite3ResetAllSchemasOfConnection` (go_reset_schema): confirm the next statement still reads every schema of the connection again, under the limits it has then (`TestResetSchema`).

   `bind` in `stmt.go` clears a statement SQLite prepared again to work around a 3.54.1 bug fixed in SQLite check-in 836eec040f. Once a release includes that check-in, that clear can be removed, and `TestStmtPreparedAgainFollowsArguments` must still pass.
4. Retrain the profile (`engine/pgo/train.sh`, see [The profile](#the-profile)).
5. Run `make gen` and the tests, and commit the C files, manifest, profile and generated files together.

### The profile

`make gen` compiles the C code using `engine/pgo/profile.txt` ([architecture.md](../how-it-works/architecture.md#the-profile)). Because a profile only records branch counts, an old one never produces wrong code: at worst, code layout uses outdated counts. Each function in the profile carries a hash of its branches and loops. If those change, the function is compiled without its profile, while changes inside them (a constant or an expression) keep using it. `make gen` prints how many functions no longer match (`profile engine/pgo/profile.txt: 3393 functions, 0 it no longer fits ...`), and warns if more than 30 do not match or if `sqlite3VdbeExec` (the loop that runs every statement) is among them.

Retrain the profile (`engine/pgo/train.sh`, then `make gen` for both targets) on every new SQLite release, after changing compile options in `engine/sqlite.c` or editing `engine/os.c` (except to add functions the training never runs, such as those of the tokenizer), and whenever `make gen` prints that warning. A change to `engine/libc` only needs retraining for the function that changed. If the training check fails after a new release, see [engine/pgo/README.md](../../engine/pgo/README.md#the-check).

## A new libc function

After an upgrade, SQLite may call a new libc function. Pull it from musl at the same commit: add it to the list in `engine/libc/vendor.sh`, run the script against a musl checkout at that commit, and declare it in the standard C header where it belongs.

## Go versions

The driver builds with Go 1.26.6 and every Go 1.27 patch release, with no cgo and no C compiler. Each day, CI runs the tests on every target with Go 1.26.6 and with the newest patch release of each minor version, so a new patch release is tested the day it comes out.

A patch release is never stopped. Only a new minor release (Go 1.28 next, Go ships one in February and one in August) stops the build until it is checked. CI runs the tests on each of its release candidates, and a patch release of the driver lets it build within 1 to 2 days of Go's release.

### Why a new minor release is stopped

SQLite's C is compiled by LLVM to Go assembly, which is checked in. That assembly relies on details of Go that the Go 1 compatibility promise does not cover: how a stack is laid out, which registers the runtime uses, the names the linker gives. A new minor release can change them without a compile error, and then a program could fail as it runs. The build stops with a clear error instead, until the new Go is checked. Go's own crypto and math packages carry assembly for the same reason, and are checked with each release too.

### To build before the driver lets it

`-tags sqlite_anygo` skips the check, at your own risk:

```sh
go build -tags sqlite_anygo ./...
```

### Is the new Go supported yet

[CHANGELOG.md](../../CHANGELOG.md) names the release that lets it build. Then:

```sh
go get github.com/liustack/sqlite@latest
```

## Moving to a new Go

The Go assembly in `internal/csqlite` was generated with Go 1.27.2 and tested on Go 1.26 and 1.27. `go.mod` requires 1.26.6 or later. Newer Go versions stop the build through `internal/goversion` (`newer.go` uses the build line `go1.28 && !sqlite_anygo`) because the assembly has not been verified on them. Building with `-tags sqlite_anygo` bypasses this check. The assembly relies on Go details outside the Go 1 compatibility promise:

- The stack check at the start of every non-NOSPLIT function: comparing the stack pointer against `g.stackguard0` (offset 16 of `g`, held in R14 on amd64 and X28 on arm64) and calling `runtime.morestack_noctxt.abi0` (`internal/goasm/gen/verify_insn.go`, `arm64_verify.go`).
- Which leaf functions the Go assembler automatically marks NOSPLIT: functions that make no calls and have a frame under 128 bytes. The generator records this list, and the post-link check fails if the assembler marks any other function (`internal/goasm/gen/nosplit.go`).

Every function that makes a call has a stack check. Only leaf functions omit it: `memcpy`, `memmove` and `memset` (which take their arguments in registers) and the leaves marked by the assembler. A fault in one of these leaves uses the stack space left by its caller's stack check, just like a leaf in any Go program, so the generator does not rely on any runtime number for it.

To support a newer Go version, run these steps with that release:

1. Run the tests with the version gate off, then run `make check-gen` and `make test-gen`. The post-link check in `make check-gen` builds with `sqlite_anygo` and verifies every generated function matches the shape above in a binary linked by the new Go. `make check` cannot be used here because passing `-tags` on the command line overrides the one in `GOFLAGS`.

   ```sh
   go vet -asmdecl=false -tags sqlite_anygo ./...
   go test -count=1 -tags sqlite_anygo ./...
   go test -race -count=1 -tags sqlite_anygo . ./internal/vfs ./internal/csqlite
   make check-gen test-gen
   ```

2. If anything fails, read the stack check and the assembler's NOSPLIT rule in the new Go release's source, and change the generator only for what you find there.
3. Once all checks pass, update `internal/goversion/newer.go`: move its build line to the next version and update the name in it to the version you checked (`TestNewerGoStops` checks that they agree). Then update the supported range here, in the README (both languages), in AGENTS.md and in `go-version` in `.github/workflows/test.yml`.

The minimum Go version is 1.26.6, matching the `go` line in `go.mod`. Before 1.26.6, copying a goroutine's stack left an old-stack frame pointer in any frame where Go injected a call (such as injecting `sigpanic` into a faulting generated function), which the execution tracer and the block and mutex profiles may follow (`adjustframe` in `runtime/stack.go`). On Go 1.26, `database/sql` lacks `RowsColumnScanner`, so `Scan` reads rows through `Next` and allocates more (`scan_go127.go` is built only on Go 1.27). The results are the same.

`scripts/go-versions.sh` runs the tests on the minimum Go version and on the latest patch release of each minor version up to the one `internal/goversion` blocks. The daily `go-latest` workflow runs this script on every target, runs it on the newest release candidate of the Go that `internal/goversion` blocks (with `sqlite_anygo`, `GO_VERSIONS_NEXT=1` names it), and also runs the tests on the latest stable Go with `sqlite_anygo` to catch early any release that breaks the assembly in a way the tests see.
