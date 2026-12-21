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
| A `#(test)` note (#2447) | Reserved: read by nothing, any shape loaded | A route checked at load: one that does not parse, writes a key the route does not read, or sits where a test cannot attach (a view, a join, the model, a given) fails the load as `test-unparseable`, `test-unknown-key` or `test-invalid`; so does a near miss such as `#(tests)` | Fix or remove each note the load names ([testing.md](testing.md#codes)) |

## 2. API clients and hosts

| Situation | 0.29.x | 0.30.0 | What to do |
| --------- | ------ | ------ | ---------- |

## 3. Operators

| Situation | 0.29.x | 0.30.0 | What to do |
| --------- | ------ | ------ | ---------- |

## 4. Check before you upgrade

1. **Find test files a load will skip, and `#(test)` notes it will check**:
   `find . -name '*.test.malloy' -o -path '*/tests/*.malloy'` and `grep -rn '#(test' --include='*.malloy' .`
   in each package. Then run `publisher --check --check-tests` with 0.30.0, which fails on a note
   the load refuses.
