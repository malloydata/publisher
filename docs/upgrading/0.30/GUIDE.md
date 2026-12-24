<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.30

0.30.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): settings, startup, logs and metrics.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change. A row marked "(additive)" is not a breaking change.

## Breaking changes at a glance

Each has a row below that says what to do.

Package authors:

- DuckDB 2.0.1 runs hand-written DuckDB SQL differently: `~`, `x -> x + 1`, `//` and `%` by zero,
  untyped `NULL`, unnamed row values, and a Catalog Error inside a transaction.
- A `#(materialize)` source whose target schema does not exist, or whose BigQuery datasets are in two
  locations, is no longer refused at each load: the publish warns, and the build fails.

API clients and hosts:

- Environment and package lists, and MCP `list_packages`, return one short entry for each package, and
  list a package that does not compile.
- MCP `get_context`'s package listing no longer says which package is stale or loading.
- `GET …/connections/{connectionName}/queryData` under `/api/v0/projects/…` is removed.
- `Given.description` is the given's `#(doc)` text.
- A connection's `resource` is read-only, and one you send is not stored.
- A missing target schema or a second BigQuery location is reported by the publish's warnings and the
  run, not under `buildPlan.refusedSources`, and an extract that reads the source answers 409 with a
  different finding.
- A published version answers before its tables are checked for drift.
- In a run's `targets`, `updatedAt` also moves every 30 seconds while a table is being built.
- The package warning for a build plan that could not be derived has the severity `error`, not `warn`.

Operators:

- A CI step that runs `--check` now fails on a package whose build plan cannot be made.
- A model file that a published version refused stays refused until the version loads again, even when
  it compiles.
- `publisher_heap_used_bytes` and `publisher_memory_native_bytes` count the package-load workers' heaps
  as JS heap.
- Under Bun, four `v8js_memory_heap_*` series are gone from `/metrics`.
- With `refuseOnDrift` off, a published version no longer adopts a changed upstream table.
- Connections and storage destinations are read from `settings` and `secrets`, and a row whose secret is
  missing is refused.

New warnings are not breaking changes, but a CI step that runs `--check` with `--check-fail-on-warnings`
now fails on the ones this release adds: `description-deprecated`, `markdown-misplaced`,
`annotation-rule-in-text`, `upstream-types-unread`, `duckdb-regex-partial-match`, and
`annotation-near-miss` for more words and places.

## 1. Package authors (models)

| Situation | 0.29.x | 0.30.0 | What to do |
| --------- | ------ | ------ | ---------- |
<!-- entries: authors -->

## 2. API clients and hosts

| Situation | 0.29.x | 0.30.0 | What to do |
| --------- | ------ | ------ | ---------- |
<!-- entries: clients -->

## 3. Operators

| Situation | 0.29.x | 0.30.0 | What to do |
| --------- | ------ | ------ | ---------- |
<!-- entries: operators -->

### Rolling back

Roll back to the newest 0.29.x, with the exceptions below.
[The 0.30.0 plan](../../plans/0.30.0-plan.md#9-risks-and-rollback) says why for each change.

<!-- rollback -->

## 4. Check before you upgrade

Read the rows above that apply to you, then check:

<!-- checks -->
