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

| Situation                                                                                                                                                                  | 0.28.x                                                                                             | 0.29.0                                                                                                                                             | What to do                                                                                                                                                           |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `manifestLocation` in the `publisher.json` of a package with no versions (`content-manifest-location`). **TODO**: the plan slipped it to the next minor (D4); remove if so | read from the content and bound each load                                                          | **TODO** fill in when the PR boards                                                                                                                | **TODO** fill in when the PR boards                                                                                                                                  |
| A `.malloynb` anywhere in a package                                                                                                                                        | compiled cell by cell, listed and served as a linear report, warned `deprecated-malloynb-notebook` | **Breaking:** ignored. Not compiled, not a model, not a report, not served. The package warns `malloynb-ignored` once per file, `subject` its path | Rewrite it as a linear `.malloy` report ([reports.md](reports.md#old-malloynb-files)), then delete it. An agent with the `malloy-reports` skill does this on request |
| A root `README.malloynb`                                                                                                                                                   | the package page's front page                                                                      | **Breaking:** not shown                                                                                                                            | Rewrite it as a root `README.malloy` linear report                                                                                                                   |
| A `.malloynb` that a `.malloy` file imports, with no cell markers                                                                                                          | read as that import, and compiled as a notebook of its own                                         | read as that import only, and not warned                                                                                                           | Nothing                                                                                                                                                              |
| An `#(extract)` in a `.malloynb`                                                                                                                                           | refused, `extract-in-notebook`                                                                     | not read, so it declares nothing                                                                                                                   | Declare the extract in a `.malloy` file                                                                                                                              |

## 2. API clients and hosts

| Situation                                                                                                                                                    | 0.28.x                                               | 0.29.0                                                                                                                      | What to do                                                  |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------- |
| A stored table's manifest entry with no top-level `generation` (`stored-entry-without-generation`). **TODO**                                                 | bound, counted in `publisher_deprecated_usage_total` | refused. **TODO** exact status                                                                                              | **TODO** fill in when the PR boards                         |
| The legacy `queryData` route. **TODO**                                                                                                                       | answers                                              | removed. **TODO** exact status                                                                                              | **TODO** fill in when the PR boards                         |
| The message text of a load refusal ([#2815](https://github.com/malloydata/publisher/issues/2815)). **TODO**                                                  | names its subject twice                              | names it once                                                                                                               | **TODO** fill in when the PR boards                         |
| The stored-generation fence ([#2783](https://github.com/malloydata/publisher/issues/2783)), moved here from 0.28.2. Additive. **TODO**                       | not shipped                                          | opt-in. **TODO** how a host opts in                                                                                         | **TODO** fill in when the PR boards                         |
| Listener authentication ([#2814](https://github.com/malloydata/publisher/issues/2814)), moved here from 0.28.2. Additive. **TODO**                           | not shipped                                          | opt-in. **TODO** the setting                                                                                                | **TODO** fill in when the PR boards                         |
| The fence made unconditional (if the plan's D2 stands). **TODO**                                                                                             | **TODO**                                             | **TODO**                                                                                                                    | **TODO** fill in when the PR boards                         |
| `GET …/reports` in a package that holds a `.malloynb`                                                                                                        | listed each one as a linear report, `editable` false | **Breaking:** not listed; `editable` is always true                                                                         | Read the package's `malloynb-ignored` warnings to find them |
| `GET …/reports/{path}` on a `.malloynb`                                                                                                                      | the notebook's cells under `notebook`                | **Breaking:** `404`                                                                                                         | Open the rewritten `.malloy` report                         |
| `GET …/models/{path}` and `POST …/models/{path}/query` on a `.malloynb`                                                                                      | the notebook's model; a cell's `run:` ran            | **Breaking:** `404`, as for any file that is not a model                                                                    | Query the rewritten report's path                           |
| `/compile` and MCP `compile_model` at `append` on a `.malloynb`                                                                                              | compiled the text against the notebook's cells       | **Breaking:** `404` "not a valid model name"                                                                                | Compile against a `.malloy` model                           |
| `/compile` at `file`, and at `package` with a `source`, on a `.malloynb`                                                                                     | `400`                                                | **Breaking:** `404` "not a valid model name"                                                                                | As above                                                    |
| A `/compile` `files` overlay naming a `.malloynb`                                                                                                            | read as an overlay file                              | **Breaking:** `400`                                                                                                         | Overlay `.malloy` files only                                |
| MCP `list_reports` and `show_report` on a `.malloynb`                                                                                                        | listed and drew a notebook                           | **Breaking:** not listed; `error://showReport/notFound`                                                                     | As above                                                    |
| `ReportManifest.notebook`, the `ReportCells` schema, and `NotebookCell.runQuery`, `newSources` and `queryInfo`                                               | in the spec                                          | **Breaking:** removed; a generated client loses the `ReportCells` interface and those fields                                | Stop reading them                                           |
| The warning codes `deprecated-malloynb-notebook`, `malloynb-cell-refused`, `malloynb-cells-unlisted`, `malloynb-cell-check-failed` and `extract-in-notebook` | produced                                             | no longer produced; `malloynb-ignored` is new                                                                               | Match `malloynb-ignored` instead                            |
| The SDK's `Report` on a `.malloynb`, and the `useModelGivens` hook                                                                                           | drew the notebook; the hook was exported             | **Breaking:** `Report` no longer renders one, the hook is removed, and `report.opened` counts tiles only                    | Render the rewritten `.malloy` report                       |
| `sourceContentSha` of a package that holds a `.malloynb`                                                                                                     | hashed the `.malloynb` files                         | no longer hashes them: it changes once on the upgrade, and an edit to one no longer moves it. Other packages keep their sha | Nothing                                                     |

## 3. Operators

| Situation                                                                        | 0.28.x                                           | 0.29.0                                                                     | What to do                                                              |
| -------------------------------------------------------------------------------- | ------------------------------------------------ | -------------------------------------------------------------------------- | ----------------------------------------------------------------------- |
| `reseededTables` on a run record (`reseeded-tables-write`). **TODO**             | written beside each `rebuilt` record in `writes` | no longer written; 0.27.x is not a rollback target                         | **TODO** fill in when the PR boards                                     |
| Connection secrets, read half. Additive. **TODO**                                | read as plaintext                                | sealed values are read; plaintext is still written                         | **TODO** fill in when the PR boards                                     |
| The host fence and listener authentication settings (opt-in, additive). **TODO** | not shipped                                      | **TODO** the settings and their defaults                                   | **TODO** fill in when the PR boards                                     |
| `publisher_deprecated_usage_total{feature="malloynb"}`                           | each `.malloynb` a load or reload read           | each `.malloynb` a load or reload ignores. Same label, same per-file count | A dashboard keeps working; its series now counts files still to rewrite |
| `publisher_report_lint_findings_total{code="malloynb-cell-refused"}`             | each refused notebook cell                       | no longer produced                                                         | Remove alerts on it                                                     |
| `@malloydata/malloy-sql`                                                         | a dependency of `@malloy-publisher/server`       | removed                                                                    | Nothing                                                                 |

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
- List the `.malloynb` files in your packages: read `publisher_deprecated_usage_total{feature="malloynb"}`
  on 0.28.x, run the [consistency scan](../scripts/consistency-scan/README.md), which reports each
  one as `malloynb-ignored`, or search the package directories for `*.malloynb`. Rewrite each as a
  linear `.malloy` report and delete it.
- Clients: search for `notebook` on the report read, `ReportCells`, `runQuery`, `useModelGivens`
  and the removed warning codes.
