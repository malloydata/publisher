<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.28

0.28.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): settings, startup, logs and metrics.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change. Most rows below are deprecations that reached their `removeIn` in
the [deprecation register](deprecations.md).

## 1. Package authors (models)

| Situation                                                                                                                                                                                                                                                                                                                                                         | 0.27.x                                                                      | 0.28.0                                                                                                                                                                                                                                                                                                                                                                                                                     | What to do                                                                                                    |
| ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| A freshness check finding (`freshness-schedule-with-window`, `freshness-reader-fresher-than-input` on a direct link, `freshness-key-on-follower`, `freshness-shared-table-mismatch`, `freshness-max-below-window`, `freshness-fallback-not-allowed`, `freshness-key-unknown` on `#(index)` `refresh=`, `freshness-max-below-schedule-gap`), an extract's included | A package warning, with the same code                                       | **Breaking:** fails the publish (400) and the load, one line per finding, prefixed with its model and ending with its code (an extract's `freshness-max-below-window` comes in the refusal's `extractFindings`). A `freshness-reader-fresher-than-input` link through a persisted view, a named query or a rollup's join still only warns. An extension's own `#@ freshness` keys no longer fold into the table it follows | Fix each line as its message says; [freshness.md](freshness.md#22-where-a-window-comes-from) lists the checks |
| A key under `materialization` in `publisher.json` other than `scope`, `schedule`, `freshness` and the deprecated `queryMetadata`, or one in `materialization.freshness` other than `window` and `fallback` (`max` and `check` included)                                                                                                                           | A package warning, `materialization-key-unknown` or `freshness-key-unknown` | **Breaking:** fails the publish and the load (400), one line per key with its code                                                                                                                                                                                                                                                                                                                                         | Remove the key; declare `freshness.max` on the table's own annotation                                         |

## 2. API clients and hosts

| Situation                                                                                    | 0.27.x                                              | 0.28.0                                                                                                                                                                                                                                                                              | What to do                                                                                                                                                |
| -------------------------------------------------------------------------------------------- | --------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A published version whose package carried a freshness check warning (section 1)              | Loads, with the warning on the package's `warnings` | **Breaking:** fails its load on placement, reload or restart, with a `loadErrors` entry; versions are immutable                                                                                                                                                                     | Publish a fixed version before upgrading the cell, and move every placement and client pinned to the old `versionId` onto it: the old version still fails |
| A freshness check code (section 1) on a package                                              | In the package's `warnings`                         | In the publish 400 and in `/status` `loadErrors`, each line ending with its code (an extract's `freshness-max-below-window` in `extractFindings`); not in `warnings`, but a structural link, which still warns, and one found after the load (an extract planned late), which warns | Read the refusal instead of `warnings`                                                                                                                    |
| `POST …/compile` / `compile_model` at `file` or `package` scope                              | These codes as `severity: "warn"`                   | `severity: "error"`, with the `model` they are in                                                                                                                                                                                                                                   | Treat them as load failures                                                                                                                               |
| A package `PATCH` that edits `materialization` or `scope` and introduces a freshness finding | Accepted, with a warning                            | **Breaking:** refused (400) with the lines it introduces, and nothing of it applied. An extract's own `freshness.max` is not judged against a new package window until the next load, which refuses it                                                                              | Fix the finding in the same change                                                                                                                        |

## 3. Operators

| Situation                                                       | 0.27.x                   | 0.28.0                                                                               | What to do                       |
| --------------------------------------------------------------- | ------------------------ | ------------------------------------------------------------------------------------ | -------------------------------- |
| A configured package with a freshness check warning (section 1) | Served, with the warning | Skipped at boot, named in `/status` `loadErrors`; the server still reaches `serving` | Fix the package before upgrading |

## 4. Check before you upgrade

- On 0.27.x, run a package-scope compile (`POST …/models/{path}/compile` with `"scope": "package"`,
  or `compile_model`), or read `GET /api/v0/status` and each package's `warnings`, for the codes in
  section 1: every one fails that
  package's load on 0.28.0 but a `freshness-reader-fresher-than-input` link through a view, a named
  query or a rollup's join, and a `freshness-key-unknown` on a model file's `## freshness`, which
  still warn.
