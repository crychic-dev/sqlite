---
summary: 'Commit rules: message format, the type list, atomic commits, generated files, branches and merges, the changelog'
audience: dev
order: 3
read_when:
  - Getting ready to commit
  - Writing a commit message or a merge message
  - Splitting up a set of changes
---

# Commit rules

## Format

```
<type>[scope]: <imperative summary>

<optional body: why the change was made, and trade-offs that are not obvious>
```

- Keep the summary to at most 72 characters, with no period at the end.
- Use one of these types: `feat` `fix` `docs` `style` `refactor` `perf` `test` `build` `ci` `chore` `revert`.
- `scope` is the package or area, such as `engine`, `libc`, `gen`, `driver` or `docs`.
- Mark a breaking change with `!` after the type, or put `BREAKING CHANGE:` at the end of the body.
- Do not use semicolons or dashes as punctuation.
- Do not add signature or co-author lines.

## Atomic commits

- Each commit does one thing and can be verified and reverted on its own.
- Put a behavior change and its tests in the same commit.
- Commit pure refactors, formatting and renames on their own.
- Commit changes to `engine/`, the generator or `scripts/gen-engine.sh` together with the generated files they change, once those files are checked in. Never edit generated files by hand.
- Do not commit build output: `.build/`, `*.test`, `*.out`.

## Branches and merges

- Work on a branch (`git switch -c <branch>`), not on `main`.
- Merge a branch into `main` with a merge commit (`git merge --no-ff`), using the message `merge: <what the branch does>`. That way `git log --first-parent main` reads as the list of changes.
- Run [the checks](testing.md#before-committing) before every commit.

## The changelog

- When a merge changes what users get (a fix, a new feature, a new limit or a supported target), add a line under `Unreleased` in [CHANGELOG.md](../../CHANGELOG.md). State what changed for the user, not how. Do not add a line for tests, CI, benchmarks or docs.
- If an issue asked for the change, link the issue and thank the person who opened it.
- Before a tag, rename `Unreleased` to `vX.Y.Z (date)` in its own commit.
