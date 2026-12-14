<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.26.0

0.26.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses and response fields.
3. [Operators](#3-operators): configuration and startup.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## 1. Package authors (models)

No change yet.

## 2. API clients and hosts

### Deprecated in 0.26.0, refused in 0.27.0

Each still works in 0.26.0. Each is logged once per source or extract with its code, counted on every
use in `publisher_deprecated_usage_total`, and recorded where a host can read it.

| Input | 0.26.0 | 0.27.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `BuildInstruction.destination` on an instruction for a managed DuckLake connection's stored (non-extract) table | Ignored; the table is built in the connection. Code `deprecated-build-instruction-destination` in the run's `metadata.deprecations`; feature `build_instruction_destination` | `400` `BUILD_INSTRUCTIONS_INVALID`, as for any other stored table | Omit `destination` for a stored table: only an extract's instruction names one | (this PR) |
| `extract.generation` alone on an extract's `BuildInstruction` (v0 `ExtractInstruction`) | Read as `generation`. Code `deprecated-extract-generation-alias` in the run's `metadata.deprecations`; feature `extract_generation` | `400` `BUILD_INSTRUCTIONS_INVALID`, and the field leaves the v0 schema | Send `BuildInstruction.generation` | (this PR) |

## 3. Operators

No change yet.

## 4. Check before you upgrade

1. Before 0.27.0, look for `metadata.deprecations` on a host's runs, or
   `publisher_deprecated_usage_total` with `feature` `build_instruction_destination` or
   `extract_generation` above zero, and make the change each names
   ([section 2](#deprecated-in-0260-refused-in-0270)).
