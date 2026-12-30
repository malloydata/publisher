<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# ingest

## Purpose

The host's side of the dlt child, the process that pulls a `#(pipeline)`
source and stages its rows as Parquet: the wire contract, and the directories
a run uses under `dlt.workDir`. It reads what the child sends, makes the
directories, moves what the child staged to where the child cannot reach it,
and removes them.

Nothing calls it yet: Publisher starts no dlt child.

The contract with the child is
[`docs/dlt-child-protocol.yaml`](../../../../../docs/dlt-child-protocol.yaml).
The design is [`docs/ingest-design.md`](../../../../../docs/ingest-design.md).

It does not start or stop a child, decide when a run starts, or read a staged
file's rows.

## Interface

**Public files:** `work_dir.ts`.

- [`child_protocol.ts`](./child_protocol.ts): `CHILD_PROTOCOL`, `RunInput`,
  `RunRequest`, `RunEvent`, `parseRunEvent`, `RunProgress`, `secretVariables`,
  `INGEST_FAILURES` (the one table of what a pull fails with: each code's text
  and whether a retry can help), and the `ChildProtocolViolation` errors.
- [`work_dir.ts`](./work_dir.ts):
   - `prepareWorkDir`: the startup check and sweep, once this server holds its
     store. The work directory starts closed: until this has succeeded,
     `reopenWorkDir` throws.
   - `reopenWorkDir`: tries each failed cleanup again, and throws
     `WorkDirUnsafeError` while one still fails.
   - `createRunDirs`, `emptyStaging`, `removeRunDirs`: a run's `RunDirs`, made,
     emptied between two children, and removed.
   - `claimStagedObjects`: takes the files of one completed range, once the run
     is within its bound. `claimStagedObject` takes one, and `directoryBytes`
     is what a directory occupies.
   - `chmodDirectory`, and the errors `WorkDirUnsafeError`,
     `StagedObjectError` and `StagingTreeTooLargeError`.

## Domain model

**A child run** is one process, for one table a run pulls. Its request is one
`RunInput` line; it answers with `started`, then `planned`, `progress`,
`range_complete`, `node` and `stream_failed` lines, and ends with `finished`.
`parseRunEvent` refuses a line the protocol does not allow, and `RunProgress` a
range the plan does not, since a range skipped is rows no later run asks for.

**The child is not trusted with what is printed.** A message is the host's own,
by the child's code; a code not known here reads as `ingest-source-error`. A
`detail` it sends is masked and goes only to the caller's `onDetail`.

**Secrets** reach the child only as `DLT_SECRET_<n>` environment variables,
and an event field that holds one is refused. An OAuth2 `clientId`, and a
`username` beside a `password`, are names and not secrets.

**`RunDirs`**: one run's two directories, both named
`<run>-0-<pid>-<random>`. `staging` is the child's to write, with `out` inside
it for the files it stages. `host` is Publisher's alone. The name is random, so
a child cannot make a later run's directory first, and the pid says whose it is
to a later sweep.

**A claim** moves a staged file from `staging` to `host` before anything reads
it, by rename, or by copy when another user owns the file, since that user may
keep a descriptor it can write to. A copy stops at the size measured. A link,
anything else that is not a regular file, a file with other links, a path
outside `out` and a file that changed meanwhile are refused.
`StagedObjectError` carries the build-failure code, and its message never holds
the path, which is the child's text.

**A failed cleanup closes the work directory.** What an earlier child left could
be read by the next one, so no run may start while any of it remains: the
failure is kept and `reopenWorkDir` tries it again. To recover, fix what the
logged code says or remove the directory by hand: the warning's `entry` is its
name under `staging/` or `host/`. The next run opens the work directory again,
with no restart. A warning with no `entry` is about something the child named,
or about the whole subtree.

**The startup sweep** removes all of `staging`, and in `host` only names a run
makes. It leaves the directories of a process that is still running. It runs
only when this server holds its store, so a server waiting to take over leaves
the running one's files alone.

## Architecture

| File                                       | Holds                                                    |
| ------------------------------------------ | -------------------------------------------------------- |
| [`child_protocol.ts`](./child_protocol.ts) | Request and event types, parsing, `INGEST_FAILURES`      |
| [`work_dir.ts`](./work_dir.ts)             | The run directories, the claims, the sweep and the retry |

**No symbolic link is followed at any level.** A directory is opened with
`O_NOFOLLOW`, and on Linux it is read through its descriptor, so a path the
child swaps afterwards is not followed.

**Persistence and concurrency.** Nothing is stored. The `dltWorkDir` lock
(`service/locks/`) lets one removal run at a time, a retry's or a run's own, so
two never work on one tree at once.

**Dependencies in:** `error_code`, `logger`, `redaction`, `settings`,
`service/core/` (`bounded_file_copy.ts`, `pid_owner.ts`), `service/locks/` and
`service/pipelines/`.

**Dependencies out:** none yet.

## Where to start reading

1. [`child_protocol.ts`](./child_protocol.ts): `RunInput`, then `RunEvent`.
2. [`work_dir.ts`](./work_dir.ts): `createRunDirs`, then `claimStagedObject`.
3. [`work_dir.ts`](./work_dir.ts): `prepareWorkDir` and `WorkDirClosure`.
