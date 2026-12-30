<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# ingest

## Purpose

The host's side of the dlt child, the process that pulls a `#(pipeline)`
source and stages its rows as Parquet: the wire contract, the process
transport, and the directories a run uses under `dlt.workDir`. The child gets
one request, does the dlt run, and reports in NDJSON.

The contract with the child is
[`docs/dlt-child-protocol.yaml`](../../../../../docs/dlt-child-protocol.yaml).
The design is [`docs/ingest-design.md`](../../../../../docs/ingest-design.md).

It does not read a declaration or its settings, hold a credential, decide when
a run starts, or read a staged file's rows. Nothing starts a run yet:
`runChild` has no caller.

## Interface

**Public files:** `child_transport.ts` and `work_dir.ts`.

Who calls them:

- `boot/main_server.ts`: `prepareWorkDir` at startup.
- `service/server_root/health.ts`: `killChildren` at shutdown.

What the files export:

- [`child_protocol.ts`](./child_protocol.ts): `CHILD_PROTOCOL`, `RunInput`,
  `RunRequest`, `RunEvent`, `parseRunEvent`, `secretVariables`,
  `INGEST_FAILURES` (the one table of what a pull fails with: each code's text
  and whether a retry can help), and the `ChildProtocolViolation` errors.
- [`child_transport.ts`](./child_transport.ts): `runChild(input, dirs,
options)`, `ChildOutcome`, `RunChildOptions`, `ChildRuns`, `killChildren`,
  `reopenChildRunsForTests`, `CANCEL_GRACE_MS`.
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

**A child run** is one process, for one table a run pulls. The host writes a
`RunInput` line to its stdin and closes it; the child answers with `started`,
then `planned`, `progress`, `range_complete`, `node` and `stream_failed` lines, and ends with
`finished`. A line the protocol does not allow, or a `started` naming another
protocol version, fails the run.

**The child is not trusted with what is printed.** Its stderr is dropped, and
a message is the host's own, by the child's code; a code not known here reads
as `ingest-source-error`. A `detail` it sends goes to the debug log only.

**Secrets** reach the child only as `DLT_SECRET_<n>` environment variables,
and an event field that holds one is refused. The rest of the environment is an
allowlist, with the proxy variables only when `network` is `any`. An OAuth2
`clientId`, and a `username` beside a `password`, are names and not secrets.

**Cancel.** The caller's signal sends SIGTERM to the child's process group,
which is killed after a grace, and the run settles as `cancelled`, whatever the
child fails with after; only a child that had finished and reports a valid
`done` even so is `done`. Every other early end (a refused range file, a broken protocol, another
protocol version, a throw from `onEvent`) stops the child the same way, with its
own code or the error thrown. The last step of a shutdown, and the end of this
process, kill the group with no grace period.

**The kill reaches the group, and the container is the boundary.** A helper that
called `setsid` left the group and survives: it can still write to its own run's
staging and still holds that run's secrets. Once the child has exited, what the
helper goes on sending is read for one grace in all, the handling of events
not counted, then the pipes are closed. The child starts in the run's `staging/dlt`,
never in Publisher's own directory.

**One child at a time.** `ChildRuns` holds the process-wide gate (the
`dltChild` lock): a child, the handling of its events and the emptying of its
run's staging finish before the next starts. `killChildren` closes the gate at
shutdown. Every refusal is a `ChildOutcome`: `ingest-child-unavailable` only
for a setup no retry changes, `ingest-child-lost` for a child that could not
start or said nothing.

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
the path, which is the child's text. The transport claims each file of a
`range_complete` before the caller hears of it and hands on the path it moved
it to, and stops a run that holds more than `staging.maxBytes`. So the ranges a
caller was handed stay valid however the run ends.

**A failed cleanup closes the work directory.** What an earlier child left could
be read by the next one, so no run may start while any of it remains: the
failure is kept, and `runChild` tries it again through `reopenWorkDir` before
it starts a child, and refuses the run (`ingest-staging-unreadable`, retryable)
while it still fails. To recover, fix what the
logged code says or remove the directory by hand: the warning's `entry` is its
name under `staging/` or `host/`. The next run opens the work directory again,
with no restart. A warning with no `entry` is about something the child named,
or about the whole subtree.

**The startup sweep** removes all of `staging`, and in `host` only names a run
makes. It leaves the directories of a process that is still running. It runs
only when this server holds its store, so a server waiting to take over leaves
the running one's files alone.

## Architecture

| File                                         | Holds                                                    |
| -------------------------------------------- | -------------------------------------------------------- |
| [`child_protocol.ts`](./child_protocol.ts)   | Request and event types, parsing, `INGEST_FAILURES`      |
| [`child_transport.ts`](./child_transport.ts) | The child process, framing, claims, cancel, `ChildRuns`  |
| [`work_dir.ts`](./work_dir.ts)               | The run directories, the claims, the sweep and the retry |
| `testdata/`                                  | Fake children the specs run                              |

**No symbolic link is followed at any level.** A directory is opened with
`O_NOFOLLOW`, and on Linux it is read through its descriptor, so a path the
child swaps afterwards is not followed.

**Persistence and concurrency.** Nothing is stored. The `dltChild` lock
(`service/locks/`) lets one child run at a time. The `dltWorkDir` lock, taken
under it, lets one removal run at a time, a retry's or a run's own, so
two never work on one tree at once.

**Dependencies in:** `error_code`, `logger`, `redaction`, `settings`,
`test_seam`, `service/core/`, `service/locks/` and `service/pipelines/`.

**Dependencies out:** `boot/` and `service/server_root/`.

## Where to start reading

1. [`child_protocol.ts`](./child_protocol.ts): `RunInput`, then `RunEvent`.
2. [`child_transport.ts`](./child_transport.ts): `runChild`.
3. [`work_dir.ts`](./work_dir.ts): `createRunDirs`, then `claimStagedObject`.
4. [`work_dir.ts`](./work_dir.ts): `prepareWorkDir` and `WorkDirClosure`.
