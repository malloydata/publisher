<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.27

0.27.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): settings, startup, logs and metrics.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## 1. Package authors (models)

| Situation | 0.26.x | 0.27.0 | What to do |
| --------- | ------ | ------ | ---------- |
| A `*.test.malloy` file anywhere in the package, or any file under its root `tests/` directory (#2447) | Loaded as a model (a `.malloy` file under `tests/` too), its sources and queries in discovery; a data file there was listed as a database path | Skipped by every load, never in discovery or `search_database_schema`. A test run loads test files; a server data run names each one that holds a `#(test)` note as `test-file-not-run` | Move a model you serve out of `tests/` and rename a served `*.test.malloy` file. Keep only tests, fixtures and golden files there |
| A `#(test)` note (#2447) | Reserved: read by nothing, any shape loaded | A route checked at load: one that does not parse, writes a key the route does not read, or sits where a test cannot attach (a view, a join, the model, a given) fails the load as `test-unparseable`, `test-unknown-key` or `test-invalid`; so does a near miss such as `#(tests)` | Fix or remove each note the load names ([testing.md](testing.md#codes)) |

## 2. API clients and hosts

| Field | 0.26.x | 0.27.0 | What to do |
| ----- | ------ | ------ | ---------- |
| `SourceFailure.code` (#2447) | No `tests_failed` | `tests_failed`, with `failedTests` (each failing test's `name`, `failures` and `maxFailures`), when the build gate refuses a source: one of its `error`-severity data tests failed on the new table, which then does not serve. Not `retryable` | Treat `code` as an open set. On `tests_failed`, fix the data or the test, or build once past the gate with `skipTestGate` |

## 3. Operators

### Behavior

| Configured | 0.26.x | 0.27.0 | What to do |
| ---------- | ------ | ------ | ---------- |
| A stored table (`#(materialize)`, `#@ persist`) or an extract whose source has `error`-severity `#(test)` data tests (#2447) | Built and served whatever its rows held | Its tests run on the new table before it serves; a failure refuses that source's build, and its previous table or generation keeps serving ([the build gate](testing.md#the-build-gate)). A run that built before can now fail | Before the first build on 0.27.0, run `publisher --check --check-tests --check-tests-on data` with 0.27.0 to see which tests fail on today's data. To build past a blocking test once, create the run with `"skipTestGate": true`, which its metadata records |

### Metrics

| Metric | 0.27.0 | What to do |
| ------ | ------ | ---------- |

## 4. Check before you upgrade

1. **Find test files a load will skip, and `#(test)` notes it will check**:
   `find . -name '*.test.malloy' -o -path '*/tests/*.malloy'` and `grep -rn '#(test' --include='*.malloy' .`
   in each package. Then run `publisher --check --check-tests` with 0.27.0, which fails on a note
   the load refuses.
2. **Find the builds the gate would refuse**: run `publisher --check --check-tests --check-tests-on data`
   with 0.27.0 against each package's real connections.
