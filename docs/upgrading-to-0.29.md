<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.29

> **Skeleton.** 0.29.0 is not released, and this guide is a placeholder. Each row below is marked
> **TODO** and is filled in, with its exact wording, when the PR that makes the change boards the
> train. The scope is in [the 0.29.0 plan](plans/0.29.0-plan.md).

0.29.0 is a cleanup release and a breaking minor. It stays on DuckDB 1.5.5: DuckDB 2.0.1 and the
sealing of connection secrets are 0.30.0. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): settings, startup, logs and metrics.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change. Many rows below are deprecations that reached their `removeIn` in
the [deprecation register](deprecations.md), each counted by `publisher_deprecated_usage_total` on
0.28.x where the register says it is counted; the others are new contracts.

The distillation pass of the server package changes no behaviour, wire field, message text or
default, so it has no row.

## 1. Package authors (models)

| Situation                                                                                                                                                                  | 0.28.x                                    | 0.29.0                              | What to do                          |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------- | ----------------------------------- | ----------------------------------- |
| `manifestLocation` in the `publisher.json` of a package with no versions (`content-manifest-location`). **TODO**: the plan slipped it to the next minor (D4); remove if so | read from the content and bound each load | **TODO** fill in when the PR boards | **TODO** fill in when the PR boards |

## 2. API clients and hosts

| Situation                                                                                                                              | 0.28.x                                               | 0.29.0                                                                                                                                                           | What to do                                                                                           |
| -------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| A stored table's manifest entry with no top-level `generation` (`stored-entry-without-generation`). **TODO**                           | bound, counted in `publisher_deprecated_usage_total` | refused. **TODO** exact status                                                                                                                                   | **TODO** fill in when the PR boards                                                                  |
| The legacy `queryData` route. **TODO**                                                                                                 | answers                                              | removed. **TODO** exact status                                                                                                                                   | **TODO** fill in when the PR boards                                                                  |
| The message text of a load refusal ([#2815](https://github.com/malloydata/publisher/issues/2815)). **TODO**                            | names its subject twice                              | names it once                                                                                                                                                    | **TODO** fill in when the PR boards                                                                  |
| The stored-generation fence ([#2783](https://github.com/malloydata/publisher/issues/2783)), moved here from 0.28.2. Additive. **TODO** | not shipped                                          | opt-in. **TODO** how a host opts in                                                                                                                              | **TODO** fill in when the PR boards                                                                  |
| Listener authentication ([#2814](https://github.com/malloydata/publisher/issues/2814)), moved here from 0.28.2. Additive. **TODO**     | not shipped                                          | opt-in. **TODO** the setting                                                                                                                                     | **TODO** fill in when the PR boards                                                                  |
| The fence made unconditional (if the plan's D2 stands). **TODO**                                                                       | **TODO**                                             | **TODO**                                                                                                                                                         | **TODO** fill in when the PR boards                                                                  |
| `GET …/models/{path}`, field `imports` ([#2594](https://github.com/malloydata/publisher/pull/2594)). Additive                          | declared in the spec, never sent                     | the package-relative paths of the files the model imports directly, in import order; a file the package hides is listed by path, and reading it is still refused | Nothing. A client that reads `modelDef` only to see whether a model imports files can read `imports` |

## 3. Operators

| Situation                                                                              | 0.28.x                                                   | 0.29.0                                                                                                                   | What to do                                                                                              |
| -------------------------------------------------------------------------------------- | -------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------- |
| `reseededTables` on a run record (`reseeded-tables-write`). **TODO**                   | written beside each `rebuilt` record in `writes`         | no longer written; 0.27.x is not a rollback target                                                                       | **TODO** fill in when the PR boards                                                                     |
| Connection secrets, read half. Additive. **TODO**                                      | read as plaintext                                        | sealed values are read; plaintext is still written                                                                       | **TODO** fill in when the PR boards                                                                     |
| The host fence and listener authentication settings (opt-in, additive). **TODO**       | not shipped                                              | **TODO** the settings and their defaults                                                                                 | **TODO** fill in when the PR boards                                                                     |
| A store on Postgres (`store.postgresUrl`) whose connection is aborted (`ECONNABORTED`) | readiness stayed ready; the failure answered as an error | readiness answers 503 until the store answers again, as it already did for `ENOTFOUND` and the other connection failures | alert on `/health/readiness` and `publisher_store_reachable` as for any store outage; nothing to change |
| Four unused `publisher.db` columns (#2851), listed under Rolling back                  | written, never read                                      | neither read nor written; kept; 0.30.0 drops them                                                                        | Nothing                                                                                                 |

### Rolling back

**TODO** fill in before release. The plan's rollback floor is 0.28.x for Publisher's own files;
0.29.0 stays on DuckDB 1.5.5. 0.27.x is not a rollback target once `reseededTables` stops.

0.29.0 retires `packages.metadata`, `packages.manifest_path`, `version_contracts.contracts_malloy`
and `version_contracts.captured_at` ([#2851](https://github.com/malloydata/publisher/issues/2851)):
it neither reads nor writes them, except that it writes `packages.manifest_path`, which is NOT NULL,
as `''` while the column exists. They stay in the store, so 0.28.x opens it and reads what it read
before; and 0.29.0's shape check accepts a store without them, so 0.29.x is a rollback target once
0.30.0 drops them.

## 4. Check before you upgrade

**TODO** fill in as each row above is filled in. Known so far:

- On 0.28.x, read `publisher_deprecated_usage_total{feature="stored_entry_without_generation"}`:
  a label that is not zero names a host still binding a stored entry with no generation, which
  0.29.0 refuses.
- Hosts: confirm no deployment still runs 0.27.x before relying on `reseededTables` being gone.
- Hosts that call the legacy `queryData` route: move to the current query routes.
- Clients that match a load refusal's message text: match the new wording.
