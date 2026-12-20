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

| Situation                                                                                                                                                                                           | 0.28.x                                                                                                                           | 0.29.0                              | What to do                                                                                                                                 |
| --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| An annotation finding's code. Every code that says an annotation as written is wrong is now `<route>-<problem>` ([the mapping](#annotation-codes-renamed)); its outcome, fail or warn, is unchanged | `materialize-invalid`, `materialization-near-miss`, `annotation-near-miss`, `storage-retired`, `deprecated-<route>` and the rest | the `<route>-<problem>` code        | Nothing in the model. A script or CI check that greps a load error or a package warning for an old code matches the new one; see the table |
| `manifestLocation` in the `publisher.json` of a package with no versions (`content-manifest-location`). **TODO**: the plan slipped it to the next minor (D4); remove if so                          | read from the content and bound each load                                                                                        | **TODO** fill in when the PR boards | **TODO** fill in when the PR boards                                                                                                        |

## 2. API clients and hosts

| Situation                                                                                                                              | 0.28.x                                               | 0.29.0                                                                                                                                                                                                                      | What to do                                                                                                                                                                                           |
| -------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A load failure's `loadErrors[].codes` and a package warning's `code` for an annotation finding ([mapping](#annotation-codes-renamed))  | the 0.28 code                                        | `codes` carries the new code, followed by each 0.28 code it replaces, until 0.30.0 (`annotation-codes-renamed`); a package warning's `code`, a compile problem's `code` and the message's `[code]` carry the new code alone | Match the new code. A client matching an old code in `loadErrors[].codes` keeps matching until 0.30.0; one matching a warning's `code`, a compile problem's `code` or a message's `[code]` moves now |
| A stored table's manifest entry with no top-level `generation` (`stored-entry-without-generation`). **TODO**                           | bound, counted in `publisher_deprecated_usage_total` | refused. **TODO** exact status                                                                                                                                                                                              | **TODO** fill in when the PR boards                                                                                                                                                                  |
| The legacy `queryData` route. **TODO**                                                                                                 | answers                                              | removed. **TODO** exact status                                                                                                                                                                                              | **TODO** fill in when the PR boards                                                                                                                                                                  |
| The message text of a load refusal ([#2815](https://github.com/malloydata/publisher/issues/2815)). **TODO**                            | names its subject twice                              | names it once                                                                                                                                                                                                               | **TODO** fill in when the PR boards                                                                                                                                                                  |
| The stored-generation fence ([#2783](https://github.com/malloydata/publisher/issues/2783)), moved here from 0.28.2. Additive. **TODO** | not shipped                                          | opt-in. **TODO** how a host opts in                                                                                                                                                                                         | **TODO** fill in when the PR boards                                                                                                                                                                  |
| Listener authentication ([#2814](https://github.com/malloydata/publisher/issues/2814)), moved here from 0.28.2. Additive. **TODO**     | not shipped                                          | opt-in. **TODO** the setting                                                                                                                                                                                                | **TODO** fill in when the PR boards                                                                                                                                                                  |
| The fence made unconditional (if the plan's D2 stands). **TODO**                                                                       | **TODO**                                             | **TODO**                                                                                                                                                                                                                    | **TODO** fill in when the PR boards                                                                                                                                                                  |

## 3. Operators

| Situation                                                                        | 0.28.x                                           | 0.29.0                                                                                                                                                                    | What to do                                                                   |
| -------------------------------------------------------------------------------- | ------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------- |
| `publisher_annotation_findings_total{code}`                                      | labelled with the 0.28 codes                     | labelled with the new codes; one 0.28 label splits into several (`materialize-invalid` into `materialize-bad-value`, `-misplaced`, `-multi-declaration` and `-near-miss`) | Rewrite a dashboard or alert that selects a `code` label, by the table below |
| `reseededTables` on a run record (`reseeded-tables-write`). **TODO**             | written beside each `rebuilt` record in `writes` | no longer written; 0.27.x is not a rollback target                                                                                                                        | **TODO** fill in when the PR boards                                          |
| Connection secrets, read half. Additive. **TODO**                                | read as plaintext                                | sealed values are read; plaintext is still written                                                                                                                        | **TODO** fill in when the PR boards                                          |
| The host fence and listener authentication settings (opt-in, additive). **TODO** | not shipped                                      | **TODO** the settings and their defaults                                                                                                                                  | **TODO** fill in when the PR boards                                          |

## Annotation codes renamed

Every code that says an annotation as written is wrong is `<route>-<problem>`: the route's code
word (`persist` for `#@`, `annotation` for a check across routes, an owned tag's name for a tag
Publisher owns) and one of `misplaced`, `multi-declaration`, `unparseable`, `unknown-key`,
`bad-value`, `retired`, `retired-key`, `deprecated` and `near-miss`. The view or query a note is on
is in the message and `subject`, never the code. What a finding does is unchanged: each fails the
load or warns as it did on 0.28.x ([annotation-rules.md](annotation-rules.md#4-suffix-to-outcome)).
Codes that are not about an annotation as written keep their names: `-not-built`, the extract
origin-state and build codes, the build advisories, report structure lint,
`annotation-walk-incomplete`, `annotation-old-key-form`, `annotation-deleted-key-reset`,
`materialization-table-collision`, `rollup-not-mergeable`, `extract-and-stored`, and the extract
declaration codes with a key of their own (`extract-into-invalid`, `extract-merge-key-invalid`,
`extract-not-query` and the rest of [that table](extracts.md#findings)).

| 0.28 code                                                                                                  | 0.29 code                                                                                                                                                   |
| ---------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `<route>-invalid`, a note where its route does not attach                                                  | `<route>-misplaced`                                                                                                                                         |
| `<route>-invalid`, a note before a statement that declares two or more fields                              | `<route>-multi-declaration`                                                                                                                                 |
| `<route>-invalid`, a bare `#` or `##` tag named for an owned or reserved route (`# doc Revenue`, `# test`) | `<route>-near-miss`                                                                                                                                         |
| `materialize-invalid`, `materialize-view-invalid`, `materialize-query-invalid`, a value wrong as written   | `materialize-bad-value`                                                                                                                                     |
| `persist-invalid`, `persist-view-invalid`, `persist-query-invalid`                                         | `persist-bad-value`                                                                                                                                         |
| `materialize-view-unparseable`, `materialize-query-unparseable`                                            | `materialize-unparseable`                                                                                                                                   |
| `persist-view-unparseable`, `persist-query-unparseable`                                                    | `persist-unparseable`                                                                                                                                       |
| `rollup-invalid`, `rollup-unknown-grain`                                                                   | `rollup-bad-value`                                                                                                                                          |
| `rollup-not-a-measure`                                                                                     | `rollup-misplaced`                                                                                                                                          |
| `storage-retired`                                                                                          | `materialize-retired-key`, `persist-retired-key` or `rollup-retired-key`, by the route that wrote `storage=`                                                |
| `freshness-key-unknown`                                                                                    | `annotation-retired-key`                                                                                                                                    |
| `query-metadata-invalid`                                                                                   | `annotation-bad-value`                                                                                                                                      |
| `annotation-malformed-route`                                                                               | `annotation-unparseable`                                                                                                                                    |
| `materialization-near-miss`                                                                                | the meant route's: `materialize-near-miss`, `persist-near-miss`, `rollup-near-miss`, `extract-near-miss` or `column-near-miss`                              |
| `annotation-near-miss`                                                                                     | the meant route's: `classification-near-miss`, `doc-near-miss`, `secure-near-miss`, `pipeline-near-miss` (for `#(dbtt)`) and the rest                       |
| `annotation-gate-near-miss`                                                                                | `authorize-near-miss` or `access-filter-near-miss`                                                                                                          |
| `deprecated-filter`, `deprecated-filters`, `deprecated-agent-hidden`                                       | `filter-deprecated`, `filters-deprecated`, `agent-hidden-deprecated`                                                                                        |
| `index-invalid`                                                                                            | `index-misplaced` (not on a dimension), `index-near-miss` (another spelling), `index-bad-value` (a bare word, trailing text, a value its key does not take) |
| `filter-invalid`                                                                                           | `filter-misplaced` (not on a source, or on the source's name), `filter-near-miss` (another spelling), `filter-bad-value`                                    |
| `column-invalid`                                                                                           | `column-bad-value`                                                                                                                                          |
| `extract-invalid`                                                                                          | `extract-misplaced` (a note nothing can bind) or `extract-bad-value`                                                                                        |
| `report-artifact-unparsed`, `report-layout-unknown`, `report-artifact-property-unknown`                    | `artifact-unparseable`, `artifact-bad-value`, `artifact-unknown-key`                                                                                        |
| `report-dashboard-columns-invalid`, `report-givens-tag-unparsed`                                           | `dashboard-bad-value`, `givens-unparseable`                                                                                                                 |

The retired routes keep their codes (`text-retired`, `preaggregate-retired`, `dbt-retired`,
`ingest-retired`, `index-values-retired`), which already follow the grammar.

### Rolling back

**TODO** fill in before release. The plan's rollback floor is 0.28.x for Publisher's own files;
0.29.0 stays on DuckDB 1.5.5. 0.27.x is not a rollback target once `reseededTables` stops.

## 4. Check before you upgrade

**TODO** fill in as each row above is filled in. Known so far:

- On 0.28.x, read `publisher_deprecated_usage_total{feature="stored_entry_without_generation"}`:
  a label that is not zero names a host still binding a stored entry with no generation, which
  0.29.0 refuses.
- Hosts: confirm no deployment still runs 0.27.x before relying on `reseededTables` being gone.
- Hosts that call the legacy `queryData` route: move to the current query routes.
- Clients that match a load refusal's message text: match the new wording.
- Scripts, CI checks and dashboards that match an annotation finding's code: find each 0.28 code
  in [the table](#annotation-codes-renamed). `loadErrors[].codes` still carries the old code
  beside the new one until 0.30.0; nothing else does.
