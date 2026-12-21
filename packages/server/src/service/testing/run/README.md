# run

## Purpose

Runs a package's tests: a fixture run or a data run of every selected `#(test)` note, through the
same governed query path a reader's query takes.
The user contract is [`docs/testing.md`](../../../../../../docs/testing.md).

It holds only the runs. What a test is, and how one is read, checked, compared and reported are
the parent module's ([`../README.md`](../README.md)), which the load imports; this directory imports the query path and the environment store, so nothing below them
imports it.

## Interface

**Public files:** every file; no rule declares this module's surface.

- [`runner.ts`](./runner.ts): a fixture or data run of a package's tests; read by
  `boot/check_tests.ts` and `test_runs.ts`.
- [`test_runs.ts`](./test_runs.ts): `TestRunService`, data runs on a serving server; built by
  `boot/main_server.ts`, read by the REST routes and MCP `run_tests`.

## Domain model

A **test run** is one run of a package version's selected tests, fixture or data, with an id that
every query it issues carries on its access record (`testRunId`). On a server, a run is a job: its
record answers `running` until it ends, and one run of a version runs at a time.

## Architecture

| File           | What it holds                                                                       |
| -------------- | ----------------------------------------------------------------------------------- |
| `runner.ts`    | Discovery, the fixture connections, execution and results of one run                |
| `test_runs.ts` | The server's runs: start, list, read, and each test's latest result recorded        |

Runs on a server are kept in memory (the last 100). The specs beside each file guard it.

## Where to start reading

1. [`runner.ts`](./runner.ts).
2. [`test_runs.ts`](./test_runs.ts).
