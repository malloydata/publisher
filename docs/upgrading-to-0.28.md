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

| Situation                                                                                                                                                                                                                                                                                                                                                         | 0.27.x                                                                      | 0.28.0                                                                                                                                                                                                                                                                                                   | What to do                                                                                                    |
| ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| A freshness check finding (`freshness-schedule-with-window`, `freshness-reader-fresher-than-input` on a direct link, `freshness-key-on-follower`, `freshness-shared-table-mismatch`, `freshness-max-below-window`, `freshness-fallback-not-allowed`, `freshness-key-unknown` on `#(index)` `refresh=`, `freshness-max-below-schedule-gap`), an extract's included | A package warning, with the same message                                    | **Breaking:** fails the publish (400) and the load, one line per finding ending with its code. A `freshness-reader-fresher-than-input` link through a persisted view, a named query or a rollup's join still only warns. An extension's own `#@ freshness` keys no longer fold into the table it follows | Fix each line as its message says; [freshness.md](freshness.md#22-where-a-window-comes-from) lists the checks |
| A key under `materialization` in `publisher.json` other than `scope`, `schedule`, `freshness` and the deprecated `queryMetadata`, or one in `materialization.freshness` other than `window` and `fallback` (`max` and `check` included)                                                                                                                           | A package warning, `materialization-key-unknown` or `freshness-key-unknown` | **Breaking:** fails the publish and the load (400), one line per key with its code                                                                                                                                                                                                                       | Remove the key; declare `freshness.max` on the table's own annotation                                         |

## 2. API clients and hosts

Nothing in this guide yet.

## 3. Operators

Nothing in this guide yet.

## 4. Check before you upgrade

- On 0.27.x, read each package's `warnings` for the codes in section 1: every one fails that
  package's load on 0.28.0 but a `freshness-reader-fresher-than-input` link through a view, a named
  query or a rollup's join, and a `freshness-key-unknown` on a model file's `## freshness`, which
  still warn.
