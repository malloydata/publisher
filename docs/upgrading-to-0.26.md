<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.26

0.26.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): configuration and startup.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## What 0.26.0 includes

Each row cites the pull request that made it. Until the release, the
[Next release](https://github.com/malloydata/publisher/issues/2227) issue lists every merged
change, including those that need no action.

## 1. Package authors (models)

Nothing yet.

## 2. API clients and hosts

### Deprecated in 0.26.0, refusal planned for 0.27.0

Each still works in 0.26.0. Each is logged once per source or extract with its code and counted on every
use in `publisher_deprecated_usage_total`. The refusals are planned for 0.27.0, once hosts have switched.

| Input | 0.26.0 | Planned for 0.27.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `BuildInstruction.destination` on an instruction for a managed DuckLake connection's stored (non-extract) table | Ignored; the table is built in the connection. Code `deprecated-build-instruction-destination` in the run's `metadata.deprecations`; feature `build_instruction_destination` | `400` `BUILD_INSTRUCTIONS_INVALID`, as for any other stored table | Omit `destination` for a stored table: only an extract's instruction names one | (this PR) |
| An extract's `BuildInstruction` from a host that sends only `extract.generation` (v0 `ExtractInstruction`) | Read as `generation`. Code `deprecated-extract-generation-alias` in the run's `metadata.deprecations`; feature `extract_generation` | `400` `BUILD_INSTRUCTIONS_INVALID`, and the field leaves the v0 schema | Send `BuildInstruction.generation` | (this PR) |
| A manifest entry from a host that sends only `extract.generation`, with no top-level `generation` | Read as before. Counted per bind as feature `extract_generation_entry`, and logged once per extract (code `deprecated-extract-generation-entry`) | Refused: the extract waits for a build and its readers answer `409` | Send the entry's generation as top-level `generation` (`ManifestEntry.generation`) | (this PR) |

## 3. Operators

Nothing yet.

## 4. Check before you upgrade

1. Look for `metadata.deprecations` on a host's runs, or `publisher_deprecated_usage_total` with
   `feature` `build_instruction_destination`, `extract_generation` or `extract_generation_entry`
   above zero, and make the change each names
   ([section 2](#deprecated-in-0260-refusal-planned-for-0270)).
