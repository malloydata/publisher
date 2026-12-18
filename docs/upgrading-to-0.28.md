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
the [deprecation register](deprecations.md); each was counted by
`publisher_deprecated_usage_total` on 0.27.x.

## 1. Package authors (models)

## 2. API clients and hosts

| Field                                                                                            | 0.27.x | 0.28.0                                                                                                                                                                                                                                                                      | What to do                                                                                                                     |
| ------------------------------------------------------------------------------------------------ | ------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| A bound stored table's manifest entry with no top-level `generation` (one written before 0.28.0) | Valid  | Still read, as a build of its own (never the same build as an entry that names one); counted (`stored_entry_without_generation`) and logged once per package and address (`deprecated-stored-entry-without-generation`). Refused in 0.29.0, with the stale-generation fence | Bind the entries 0.28.0 builds write, each with its generation, and keep `generation` on every stored entry you store and echo |

## 3. Operators

### Metrics

| Metric                                                                        | 0.28.0                                                       |
| ----------------------------------------------------------------------------- | ------------------------------------------------------------ |
| `publisher_deprecated_usage_total{feature="stored_entry_without_generation"}` | New: a bound stored entry that names no generation, per bind |

## 4. Check before you upgrade

- On 0.28.x, read `publisher_deprecated_usage_total{feature="stored_entry_without_generation"}`
  before 0.29.0: a label that is not zero names a host still binding a stored entry with no
  generation, which 0.29.0 refuses.
