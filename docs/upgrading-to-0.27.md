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

| Situation                                                                                             | 0.26.x                                                                 | 0.27.0                                                                                                                                                                           | What to do                                                                                                                      |
| ----------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| The `preaggregate-retired` rewrite (on `#@ preaggregate` and `#(preaggregate)`, retired since 0.15.0) | The exact `#(rollup)` line to write, its keys translated from the note | Still fails the load as `preaggregate-retired`, permanently; the rewrite is generic: write `#(rollup)` with the same keys, its grain a list, or remove a `#@ -preaggregate` line | Nothing, unless a tool parses the rewrite; [preaggregation.md](preaggregation.md#the-retired-spellings) says how each key moves |

## 2. API clients and hosts

| Field                                                                                                                                                                      | 0.26.x                                                                                                                                                 | 0.27.0                                                                                                                                                                                 | What to do                                                                                                                                                                        |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GET /api/v0/environments/{environmentName}?reload=true` (deprecated since 0.12.6)                                                                                         | Re-read the environment's block of `publisher.config.json`, with `Deprecation: true`, counted as `environment_reload`                                  | 400, before the environment is looked up, for any `reload` value but `false`; `reload=false` is accepted and does nothing. Its `/api/v0/projects/{name}` alias is refused the same way | Reload the package instead: `GET …/environments/{env}/packages/{pkg}?reload=true`, or `reload_package` over MCP. A changed `publisher.config.json` is read when the server starts |
| `GET …/environments/{env}/storageDestinations/{destination}/schemas/{schema}/tables` and `POST …/storageDestinations/{destination}/fileCleanups` (deprecated since 0.10.1) | Listed a destination's tables, and reclaimed a DuckLake destination's dropped files, with `Deprecation: true`, counted as `storage_destination_routes` | 404, and gone from the API spec with their schemas                                                                                                                                     | The admin API's `GET /catalogs/{catalog}/schemas/{schema}/tables` and `DELETE /catalogs/{catalog}/snapshots?olderThan=…` (`admin-api-doc.yaml`)                                   |
| Console `/<env>/<pkg>/dashboards/<name>` and `/<env>/<pkg>/notebooks/<name>` (deprecated since 0.9.8)                                                                      | Redirected by basename to the report of that name wherever it lived, counted as `console_alias`                                                        | A path like any other: a report at `dashboards/<name>.malloy` opens, and otherwise the page says nothing is there                                                                      | Link to the report's own path, `/<env>/<pkg>/<path without .malloy>`; `GET …/packages/{pkg}/reports` lists each report's `path`                                                   |
| `modelPath` on the model response, `GET …/packages/{pkg}/models/{path}` (deprecated since 0.9.15, never in the API spec)                                                   | The model's path, beside `path`                                                                                                                        | Absent                                                                                                                                                                                 | Read `path`, which every release since 0.9.15 returns                                                                                                                             |
| `buildInstructions.strictUpstreams` on `POST …/packages/{pkg}/materializations` (deprecated since 0.18.0)                                                                  | Accepted and ignored (a non-boolean was a 400), with a warning, counted as `strict_upstreams`                                                          | 400 that names it, for any value but `null`; `null` reads as absent                                                                                                                    | Omit it: every build is strict, as it has been since 0.18.0                                                                                                                       |
| `dropTables=false` on `DELETE …/packages/{pkg}/materializations/{id}` (deprecated since 0.15.0)                                                                            | Accepted and ignored, counted as `drop_tables_false`                                                                                                   | 400, and nothing is deleted, as `dropTables=true` and a malformed value already were; the message names the fix                                                                        | Omit `dropTables`: a delete is record-only, as it has been since 0.15.0                                                                                                           |
| `agentHidden` on each source of `GET …/packages/{pkg}/entities` (deprecated since 0.23.0)                                                                                  | Always `false`                                                                                                                                         | Absent, and gone from the API spec                                                                                                                                                     | Stop reading it; curate discovery with `index.malloy` ([discovery-and-access.md](discovery-and-access.md))                                                                        |

## 3. Operators

### Behavior

| Configured | 0.26.x | 0.27.0 | What to do |
| ---------- | ------ | ------ | ---------- |

### Metrics

| Metric                                                                   | 0.27.0                                                   | What to do                                                              |
| ------------------------------------------------------------------------ | -------------------------------------------------------- | ----------------------------------------------------------------------- |
| `publisher_deprecated_usage_total{feature="environment_reload"}`         | Gone: the environment reload is removed, and answers 400 | Drop it from dashboards and alerts; read it on 0.26.x first (section 4) |
| `publisher_deprecated_usage_total{feature="storage_destination_routes"}` | Gone: the routes are removed, and answer 404             | Drop it from dashboards and alerts; read it on 0.26.x first (section 4) |
| `publisher_deprecated_usage_total{feature="console_alias"}`              | Gone: the Console aliases are removed                    | Drop it from dashboards and alerts; read it on 0.26.x first (section 4) |
| `publisher_deprecated_usage_total{feature="strict_upstreams"}`           | Gone: `strictUpstreams` is removed, and answers 400      | Drop it from dashboards and alerts; read it on 0.26.x first (section 4) |
| `publisher_deprecated_usage_total{feature="drop_tables_false"}`          | Gone: `dropTables=false` is refused with 400             | Drop it from dashboards and alerts; read it on 0.26.x first (section 4) |

## 4. Check before you upgrade

- On 0.26.x, read `publisher_deprecated_usage_total` for each label 0.27.0 removes: `environment_reload`, `storage_destination_routes`, `console_alias`, `strict_upstreams` and `drop_tables_false`. A label that is not zero names a caller that 0.27.0 breaks.
