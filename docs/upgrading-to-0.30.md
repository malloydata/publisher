<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.30

> **Skeleton.** 0.30.0 is not released. The kickoff PR of [the 0.30.0 plan](plans/0.30.0-plan.md)
> writes this guide's introduction; the rows below are the ones already on `main`.

This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): settings, startup, logs and metrics.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

## 1. Package authors (models)

| Situation | 0.29.x | 0.30.0 | What to do |
| --------- | ------ | ------ | ---------- |
| A `*.test.malloy` file anywhere in the package, or any file under its root `tests/` directory (#2447) | Loaded as a model (a `.malloy` file under `tests/` too), its sources and queries in discovery; a data file there was listed as a database path | Skipped by every load, never in discovery or `search_database_schema`. A test run loads test files; a server data run names each one that holds a `#(test)` note as `test-file-not-run` | Move a model you serve out of `tests/` and rename a served `*.test.malloy` file. Keep only tests, fixtures and golden files there |
| A `#(test)` note (#2447) | Reserved: read by nothing, any shape loaded | A route checked at load: one that does not parse, writes a key the route does not read, or sits where a test cannot attach (a view, a join, the model, a given) fails the load as `test-unparseable`, `test-unknown-key` or `test-invalid`; so does a near miss such as `#(tests)`, as `test-near-miss` | Fix or remove each note the load names ([testing.md](testing.md#codes)) |
| A stored table (`#(materialize)`) or an extract whose source has `error`-severity `#(test)` data tests (#2447) | Built and served whatever its rows held | Its tests run on the new table before it serves; a failure refuses that source's build, and its previous table or generation keeps serving ([the build gate](testing.md#the-build-gate)). A run that built before can now fail | Before the first build on 0.30.0, run `publisher --check --check-tests --check-tests-on data` with 0.30.0 to see which tests fail on today's data. To build past a blocking test once, create the run with `"skipTestGate": true`, which its metadata records |

## 2. API clients and hosts

| Situation | 0.29.x | 0.30.0 | What to do |
| --------- | ------ | ------ | ---------- |
| The test routes (#2447) | None | `POST`/`GET …/packages/{pkg}/test-runs`, `GET …/test-runs/{runId}` and `GET …/packages/{pkg}/test-results`; errors 404 `test_run_not_found` and 409 `TEST_RUN_ACTIVE`. A run's `detail` and `error` go only to the caller that started it, named by the caller header | A gateway blocks or admits them as it does a query, givens included, and sets the caller header from the verified identity ([security-posture.md](security-posture.md)) |
| The MCP tool list (#2447) | No `run_tests` | `run_tests` starts a package's data tests and waits up to 60 seconds; it never carries the bypass | A host that allow-lists tools decides whether to offer `run_tests` |
| A package's `warnings` (#2447) | No test codes | `test-failed` and `test-not-run`, from the latest recorded run, at the test's own severity, which can be `error`, on a package that loaded and serves | Do not read a warning with severity `error` as a load failure: the load's own failures are in `loadErrors` |
| The access record (#2447) | No test field | `testRunId` on each query a test run issues; absent on every other query | Nothing, unless a reader of the record refuses unknown fields |
| `SourceFailure.code` (#2447) | No `tests_failed` | `tests_failed`, with `failedTests` (each failing test's `name`, `failures` and `maxFailures`), when the build gate refuses a source: one of its `error`-severity data tests failed on the new table, which then does not serve. Not `retryable` | Treat `code` as an open set. On `tests_failed`, fix the data or the test, or build once past the gate with `skipTestGate` |

## 3. Operators

| Situation | 0.29.x | 0.30.0 | What to do |
| --------- | ------ | ------ | ---------- |
| The server root (#2447) | No test results | `test-results/<environment>/<package>/<version>.json` holds the latest recorded result of each test, written by a data run with the bypass | Back it up with the server root, or accept that results return only with the next recorded run |
| The first boot of 0.30.0 (#2447) | Load protocol 22 | Load protocol 23: every package's cached compile is stale, so each package recompiles once at first boot | Expect a slower first boot, as for any protocol change |
| Plain `publisher --check` (#2447) | Read no test file | Parses the `#(test)` notes in each local package's test files, with no compile and no run, and fails on `test-near-miss`, `test-unparseable` and `test-unknown-key`; `--check-tests` runs the tests | Fix the notes it names, or run `--check-tests` to see every code |


## 4. Check before you upgrade

1. **Find test files a load will skip, and `#(test)` notes it will check**:
   `find . -name '*.test.malloy' -o -path '*/tests/*.malloy'` and `grep -rn '#(test' --include='*.malloy' .`
   in each package. Then run `publisher --check --check-tests` with 0.30.0, which fails on a note
   the load refuses.
2. **Find the builds the gate would refuse**: run `publisher --check --check-tests --check-tests-on data`
   with 0.30.0 against each package's real connections.
