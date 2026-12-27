# ingest

## Purpose

The host's side of a sync's dlt child: the wire contract, the process
transport, the directories a run uses, and the relay a host runs between the
child and Publisher. A sync's child is the process `dlt.command` names; it
gets one request, does the dlt run, and reports in NDJSON.

The wire is [`docs/dlt-child-protocol.yaml`](../../../../../docs/dlt-child-protocol.yaml)
and [`docs/external-pipelines.md`](../../../../../docs/external-pipelines.md).
The design is [`docs/ingest-design.md`](../../../../../docs/ingest-design.md).

It does not validate or store a sync (`service/syncs/`), and it does not decide
when a run starts: nothing outside this directory calls `runChild` yet.

## Interface

**Public files:** `child_transport.ts` and `work_dir.ts`.

Who calls them:

- `boot/main_server.ts`: `assertDltConfig` and `prepareWorkDir` at startup.
- `service/server_root/health.ts`: `killChildren` at shutdown.

What the files export:

- [`child_protocol.ts`](./child_protocol.ts): `CHILD_PROTOCOL`, `RunInput`,
  `RunRequest`, `RunEvent`, `parseRunEvent`, `secretVariables`, the message
  tables, and the `ChildProtocolViolation` errors.
- [`child_transport.ts`](./child_transport.ts): `runChild(input, dirs,
options)`, `ChildOutcome`, `RunChildOptions`, `ChildRuns`, `killChildren`,
  `reopenChildRunsForTests`, `assertDltConfig`, `CANCEL_GRACE_MS`.
- [`work_dir.ts`](./work_dir.ts): `prepareWorkDir`, `createRunDirs`,
  `emptyStaging`, `removeRunDirs`, `claimStagedObject`, `directoryBytes`,
  `reopenWorkDir`, `chmodDirectory`, `RunDirs`,
  `WorkDirUnsafeError`, `StagedObjectError`, `StagingTreeTooLargeError`.
- [`dlt_relay.ts`](./dlt_relay.ts): a standalone script, built to
  `dist/dlt_relay.mjs`, never imported.

## Domain model

**A child run** is one process for one group of a pull. The host writes a
`RunInput` line to its stdin and closes it; the child answers with `started`,
then `planned`, `progress`, `range_complete`, `node` and `stream_failed` lines, and ends with
`finished`. A line the protocol does not allow, or a `started` naming another
protocol version, fails the run.

**Secrets** reach the child only as `DLT_SECRET_<n>` environment variables,
and an event field that holds one is refused.

**One child at a time.** `ChildRuns` holds the process-wide gate (the
`dltChild` lock): a child, the handling of its events and the emptying of its
run's staging finish before the next starts, and `runChild` first
retries a cleanup that failed and refuses the run, with no child, while it still
fails (`ingest-staging-unreadable`, retryable). Every refusal is a
`ChildOutcome`: `unavailable` only for a setup no retry changes, `lost` for
a child that could not start or said nothing. A retry and a run's own removal of
its directories take the `dltWorkDir` lock, so they never work on one tree at once. `killChildren` closes the gate at shutdown.

**Directories.** Each run has a staging directory the child writes and a host
directory it cannot reach, both under `dlt.workDir`, named
`<run>-<group>-<pid>-<random>`. A staged object is claimed by the host before it
is read; a claim stops at the size it measured. The startup sweep runs
once the server holds its store, no child runs before it, and it leaves the
directories of a process that is still running.

## Architecture

| File                                         | Holds                                                    |
| -------------------------------------------- | -------------------------------------------------------- |
| [`child_protocol.ts`](./child_protocol.ts)   | Request and event types, parsing, mapped codes, messages |
| [`child_transport.ts`](./child_transport.ts) | Spawning the child, framing, cancel, `ChildRuns`         |
| [`work_dir.ts`](./work_dir.ts)               | Run directories and staged-object claims                 |
| [`dlt_relay.ts`](./dlt_relay.ts)             | The relay script; imports only `node:net`                |
| `testdata/`                                  | Fake children the specs run                              |

**Concurrency.** The `dltChild` (rank 48) and `dltWorkDir` (rank 49) locks
(`service/locks/`) guard the only shared state.

**Dependencies in:** `error_code`, `logger`, `redaction`, `settings`,
`test_seam`, `service/core/bounded_file_copy.ts`,
`service/core/event_loop_yield.ts`,
`service/core/pid_owner.ts`, `service/locks/`.

## Where to start reading

1. [`child_protocol.ts`](./child_protocol.ts): `RunInput`, then `RunEvent`.
2. [`child_transport.ts`](./child_transport.ts): `runChild`.
3. [`work_dir.ts`](./work_dir.ts): `createRunDirs` and `claimStagedObject`.
