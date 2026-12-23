---
summary: '代码从哪里来（SQLite、musl、beastjs 的生成器）、各是哪个版本、怎样升级到新的 SQLite 版本、什么时候重新训练 profile，以及哪些 Go 版本能构建驱动'
description: '了解代码从哪里来、用的是哪个 SQLite 版本、怎样升级到新的 SQLite 或 Go 版本，以及什么时候重新训练 profile。'
audience: app
order: 3
translatedFrom: c03765b96fd0
read_when:
  - 要升级到新的 SQLite 版本
  - 要给 engine/libc 加函数
  - 被问到驱动用的是哪个 SQLite 版本
  - 要升级到新的 Go 版本，或被问到支持哪些 Go 版本
  - '被问到什么时候重新训练 profile，或 make gen 打出以“warning: profile:”开头的一行'
---
# 支持的 SQLite 和 Go 版本 {#supported-sqlite-and-go-versions}

| 代码 | 来源 | 版本 | 由谁维护 |
| --- | --- | --- | --- |
| `engine/sqlite3.c`、`engine/sqlite3.h` | SQLite amalgamation，https://sqlite.org/download.html | 3.54.1 | `engine/vendor.sh` 和 `engine/SQLITE.sha256` |
| `engine/libc/string/*.c`（`memcpy.c` 除外）、`engine/libc/math/*`、`engine/libc/internal/libm.h`、`engine/libc/COPYRIGHT`，打上 `engine/libc/patches/` 里的补丁（`libm.h`，以及为了速度改的 `memcmp.c` 和 `strcspn.c`） | musl，https://git.musl-libc.org/cgit/musl | 提交 `7ada6dd`（2024-03-02） | `engine/libc/vendor.sh` 和 `engine/libc/MUSL.sha256` |
| `internal/goasm/gen/`、`engine/libc/` 的头文件、`engine/libc/string/memcpy.c`、`engine/libc/math.c`、`engine/libc/patches/libm.h.patch`、`scripts/docs-list.sh` | github.com/liustack/beastjs | 提交 `2445c180` | 复制过来一次，之后在本仓库里改 |

## 升级 SQLite {#a-new-sqlite-release}

1. 从 https://sqlite.org/download.html 复制 amalgamation zip 的 `PRODUCT` 那一行，里面有版本号、路径（带年份）和 SHA3-256。
2. 把它们填进 `engine/vendor.sh` 开头的 `version`、`year` 和 `zip_sha3`，然后运行它。脚本会下载并校验 zip、复制 `sqlite3.c` 和 `sqlite3.h`，并写出 `engine/SQLITE.sha256`。接着把同一版本源码 zip（`sqlite-src-*.zip`）的 SHA3-256 填进 `scripts/fuzzdata.go` 的 `srcSHA3`，运行它拉取该版本的 fuzz 用例（见 [testing.md](../internals/testing.md#sqlites-fuzz-cases)）。最后把 `scripts/slt.sh` 的 `checkin` 更新到 SQL Logic Test 最新的 check-in（https://sqlite.org/sqllogictest/timeline），它会合入 SQLite 的每个版本。
3. 看发布说明里有没有编译选项变化，并对照检查 `engine/sqlite.c`。检查 `engine/os.c` 用到的这几处 SQLite 内部实现：
   - `sqlite3OomFault`：确认它仍然设置 `mallocFailed`，且语句仍然因此中止。
   - `db->nVTrans`：确认它仍然统计当前打开事务里的虚表个数。
   - `db->pParse`、`pToplevel` 和 `pOuterParse`（goNested）：确认触发器语句体仍然通过 `pToplevel` 链到所属语句，在准备另一条语句时准备的语句仍然通过 `pOuterParse` 链到外层语句。
   - `sqlite3ResetAllSchemasOfConnection`（go_reset_schema）：确认下一条语句仍然会重新读连接的每个 schema，读的时候按连接当时的上限检查（`TestResetSchema`）。

   `stmt.go` 的 `bind` 会清空 SQLite 重新准备过的语句，用来绕开 3.54.1 的一个 bug，该 bug 已在 SQLite check-in 836eec040f 修复。新版本包含这个 check-in 后，这段清空可以删掉，且 `TestStmtPreparedAgainFollowsArguments` 必须仍然通过。
4. 重新训练 profile（`engine/pgo/train.sh`，见 [profile](#the-profile)）。
5. 运行 `make gen` 和测试，把 C 文件、清单、profile 和生成的文件放进同一个提交。

### profile {#the-profile}

`make gen` 编译 C 代码时会用 `engine/pgo/profile.txt`（[architecture.zh-CN.md](../how-it-works/architecture.zh-CN.md#the-profile)）。因为 profile 只记录每个分支的执行次数，旧的 profile 不会编出错的代码：最坏也只是按过时的次数排布代码。profile 里每个函数带有分支和循环结构的哈希。这些结构变了时，该函数编译时不用它的 profile，而只改里面的常量或表达式时照常使用。`make gen` 会打印对不上的函数数量（`profile engine/pgo/profile.txt: 3393 functions, 0 it no longer fits ...`），超过 30 个，或者执行每条语句的循环 `sqlite3VdbeExec` 在其中时，会发出警告。

以下情况需要重新训练（跑 `engine/pgo/train.sh`，再为两个目标跑 `make gen`）：每次升级 SQLite、改了 `engine/sqlite.c` 的编译选项或 `engine/os.c`（只是新加训练跑不到的函数时不用，比如分词器的那几个），以及 `make gen` 打印上面的警告时。改 `engine/libc` 只需要为改到的那个函数重新训练。升级后如果训练检查失败，见 [engine/pgo/README.md](../../engine/pgo/README.md#the-check)。

## 新增 libc 函数 {#a-new-libc-function}

升级后，SQLite 可能会调用新的 libc 函数。从同一个提交的 musl 里取它：加进 `engine/libc/vendor.sh` 的列表，对着那个提交的 musl 检出运行脚本，再在对应的标准 C 头文件里声明它（比如 `memchr` 放在 `string.h`）。

## Go 版本 {#go-versions}

驱动能用 Go 1.26.6 以及 Go 1.27 的所有补丁版本构建，不需要 cgo，也不用 C 编译器。CI 每天在每个平台上，用 Go 1.26.6 和每个小版本最新的补丁版各跑一遍测试，所以新补丁版出来当天就会测到。

补丁版本从不挡。只有 Go 的新小版本（下一个是 Go 1.28，Go 每年 2 月和 8 月各发一个）在核对完之前会挡住构建。它的每个候选版 CI 都会跑测试，Go 正式发布后 1 到 2 天内，驱动会发补丁版放开。

### 为什么挡新小版本 {#why-a-new-minor-release-is-stopped}

SQLite 的 C 由 LLVM 编成 Go 汇编，提交在仓库里。这些汇编依赖 Go 1 兼容承诺管不到的细节：栈怎么排、运行时用哪些寄存器、链接器起什么名字。新小版本可能改掉它们而不报编译错误，那样程序可能在运行时出错。所以构建会带着明确的错误停下，等新 Go 核对过再放开。Go 自己的 crypto 和 math 包也带汇编，也是每个版本都要核对。

### 等不及怎么办 {#to-build-before-the-driver-lets-it}

加 `-tags sqlite_anygo` 跳过检查，风险自担：

```sh
go build -tags sqlite_anygo ./...
```

### 怎么知道新 Go 已经支持 {#is-the-new-go-supported-yet}

[CHANGELOG.md](../../CHANGELOG.md) 会写哪个版本放开了它。然后：

```sh
go get github.com/liustack/sqlite@latest
```

## 升级 Go {#moving-to-a-new-go}

`internal/csqlite` 的 Go 汇编是用 Go 1.27.2 生成的，在 Go 1.26 和 1.27 上测试过。`go.mod` 要求 1.26.6 或更新。更新的 Go 会被 `internal/goversion` 拦下构建（`newer.go` 的构建行是 `go1.28 && !sqlite_anygo`），因为汇编还没在那个版本上验证过。加 `-tags sqlite_anygo` 可以绕过这个检查。汇编依赖 Go 里不在 Go 1 兼容承诺之内的细节：

- 每个非 NOSPLIT 函数开头的栈检查：把栈指针和 `g.stackguard0`（`g` 的偏移 16，`g` 在 amd64 的 R14、arm64 的 X28）比较，再调用 `runtime.morestack_noctxt.abi0`（`internal/goasm/gen/verify_insn.go`、`arm64_verify.go`）。
- Go 汇编器会自动把哪些叶子函数标成 NOSPLIT：不调用任何函数、栈帧小于 128 字节的函数。生成器记下这份名单，如果汇编器标了别的函数，链接后检查会失败（`internal/goasm/gen/nosplit.go`）。

每个会发起调用的函数都有栈检查。只有叶子函数没有：用寄存器接参数的 `memcpy`、`memmove`、`memset`，以及汇编器标出来的叶子函数。这些叶子函数里出错时，用的是调用方的栈检查留下的栈空间，和任何 Go 程序的叶子函数一样，所以生成器不依赖运行时的任何数字。

要支持更新的 Go 版本，用该版本按以下步骤操作：

1. 关掉版本门禁跑测试，再跑 `make check-gen` 和 `make test-gen`。`make check-gen` 里的链接后检查会用 `sqlite_anygo` 构建，并在新 Go 链接出的二进制里逐个验证生成函数符合上面的形态。这里不能用 `make check`，因为命令行传入 `-tags` 会覆盖 `GOFLAGS` 里的设置。

   ```sh
   go vet -asmdecl=false -tags sqlite_anygo ./...
   go test -count=1 -tags sqlite_anygo ./...
   go test -race -count=1 -tags sqlite_anygo . ./internal/vfs ./internal/csqlite
   make check-gen test-gen
   ```

2. 有任何失败，去读新版本 Go 源码里的栈检查和汇编器的 NOSPLIT 规则，生成器只按读到的内容修改。
3. 全部通过后，更新 `internal/goversion/newer.go`：把构建行改到下一个版本，把里面的名字改成验证过的版本（`TestNewerGoStops` 会检查两者是否一致）。然后在这里、两种语言的 README、AGENTS.md 和 `.github/workflows/test.yml` 的 `go-version` 里更新支持的版本范围。

最低支持 Go 1.26.6，对应 `go.mod` 的 `go` 行。1.26.6 之前，复制 goroutine 的栈时，被 Go 注入调用的栈帧（比如出错的生成函数被注入 `sigpanic`）会留着指向旧栈的帧指针，执行跟踪器和 block、mutex 两种 profile 可能顺着它读（`runtime/stack.go` 的 `adjustframe`）。Go 1.26 的 `database/sql` 没有 `RowsColumnScanner`，所以 `Scan` 通过 `Next` 读行，分配的内存更多（`scan_go127.go` 只在 Go 1.27 上编译）。结果是一样的。

`scripts/go-versions.sh` 会用最低 Go 版本，以及到 `internal/goversion` 拦下的版本为止每个小版本的最新补丁版，各跑一遍测试。每天的 `go-latest` 工作流会在每个平台上跑这个脚本，也会拿 `internal/goversion` 拦下的那个 Go 的最新候选版（加 `sqlite_anygo`，`GO_VERSIONS_NEXT=1` 会给出它的名字）跑一遍，还会用最新稳定版 Go 加 `sqlite_anygo` 跑测试，尽早发现会弄坏汇编、且测试能看出来的 Go 版本。
