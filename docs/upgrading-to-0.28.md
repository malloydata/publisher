<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.28.0

0.28.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a package now loads, ignores or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses and response fields.
3. [Operators](#3-operators): metrics and checks.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## 1. Package authors (models)

### `.malloynb` notebooks are no longer read

The `.malloynb` format warned `deprecated-malloynb-notebook` for several releases. 0.28.0 no
longer reads it. Nothing that loads on 0.27.x fails the load on 0.28.0: a package that holds a
`.malloynb` keeps loading, without it.

| Written                                                           | 0.27.x                                                                                             | 0.28.0                                                                                                                                             | What to do                                                                                                                                                           |
| ----------------------------------------------------------------- | -------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A `.malloynb` anywhere in a package                               | Compiled cell by cell, listed and served as a linear report, warned `deprecated-malloynb-notebook` | **Breaking:** ignored. Not compiled, not a model, not a report, not served. The package warns `malloynb-ignored` once per file, `subject` its path | Rewrite it as a linear `.malloy` report ([reports.md](reports.md#old-malloynb-files)), then delete it. An agent with the `malloy-reports` skill does this on request |
| A root `README.malloynb`                                          | The package page's front page                                                                      | **Breaking:** not shown                                                                                                                            | Rewrite it as a root `README.malloy` linear report                                                                                                                   |
| A `.malloynb` that a `.malloy` file imports, with no cell markers | Read as that import, and compiled as a notebook of its own                                         | Read as that import only, and not warned                                                                                                           | Nothing                                                                                                                                                              |
| An `#(extract)` in a `.malloynb`                                  | Refused, `extract-in-notebook`                                                                     | Not read, so it declares nothing                                                                                                                   | Declare the extract in a `.malloy` file                                                                                                                              |
| A package whose `.malloynb` imports a model                       | Every generated extract's bound generation was refused (409)                                       | **Looser:** a generated extract keeps its hold, as in any package                                                                                  | Nothing                                                                                                                                                              |

## 2. API clients and hosts

### Statuses on a `.malloynb` path

| Request                                                | 0.27.x                                                       | 0.28.0                                                   | What to do                                                  |
| ------------------------------------------------------ | ------------------------------------------------------------ | -------------------------------------------------------- | ----------------------------------------------------------- |
| `GET …/reports`                                        | Listed each `.malloynb` as a linear report, `editable` false | **Breaking:** not listed; `editable` is always true      | Read the package's `malloynb-ignored` warnings to find them |
| `GET …/reports/{path}`                                 | The notebook's cells under `notebook`                        | **Breaking:** `404`                                      | Open the rewritten `.malloy` report                         |
| `GET …/models/{path}`, `POST …/models/{path}/query`    | The notebook's model; a cell's `run:` ran                    | **Breaking:** `404`, as for any file that is not a model | Query the rewritten report's path                           |
| `/compile` and MCP `compile_model` at `append`         | Compiled the text against the notebook's cells               | **Breaking:** `404` "not a valid model name"             | Compile against a `.malloy` model                           |
| `/compile` at `file`, and at `package` with a `source` | `400`                                                        | **Breaking:** `404` "not a valid model name"             | As above                                                    |
| `/compile` `files` overlay naming a `.malloynb`        | Read as an overlay file                                      | **Breaking:** `400`                                      | Overlay `.malloy` files only                                |
| MCP `list_reports`, `show_report`                      | Listed and drew a notebook                                   | **Breaking:** not listed; `error://showReport/notFound`  | As above                                                    |

### Response fields and codes removed

- `ReportManifest.notebook`, the `ReportCells` schema, and `NotebookCell.runQuery`, `newSources`
  and `queryInfo`. A generated client loses the `ReportCells` interface and those fields.
- The warning codes `deprecated-malloynb-notebook`, `malloynb-cell-refused`,
  `malloynb-cells-unlisted`, `malloynb-cell-check-failed` and `extract-in-notebook`.
- In the SDK, `Report` no longer renders a `.malloynb`, the `useModelGivens` hook is removed, and
  `report.opened` counts tiles only.

### Serving identity

`sourceContentSha` no longer hashes `.malloynb` files. It changes once on the upgrade for a package
that holds one, and an edit to one no longer moves it. Packages without one keep their sha.

## 3. Operators

| Signal                                                               | 0.27.x                                     | 0.28.0                                                                     | What to do                                                              |
| -------------------------------------------------------------------- | ------------------------------------------ | -------------------------------------------------------------------------- | ----------------------------------------------------------------------- |
| `publisher_deprecated_usage_total{feature="malloynb"}`               | Each `.malloynb` a load or reload read     | Each `.malloynb` a load or reload ignores. Same label, same per-file count | A dashboard keeps working; its series now counts files still to rewrite |
| `publisher_report_lint_findings_total{code="malloynb-cell-refused"}` | Each refused notebook cell                 | No longer produced                                                         | Remove alerts on it                                                     |
| `@malloydata/malloy-sql`                                             | A dependency of `@malloy-publisher/server` | Removed                                                                    | Nothing                                                                 |

## 4. Check before you upgrade

1. List the `.malloynb` files in your packages: read `publisher_deprecated_usage_total{feature="malloynb"}`
   on the release you run now, run the [consistency scan](../scripts/consistency-scan/README.md),
   which reports each one as `malloynb-ignored`, or search the package directories for `*.malloynb`.
2. Rewrite each as a linear `.malloy` report and delete it.
3. Search clients for `notebook` on the report read, `ReportCells`, `runQuery`, `useModelGivens`,
   and the removed codes above.
