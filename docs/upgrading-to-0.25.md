<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.25.0

This guide lists every change in 0.25.0 that someone upgrading may have to act on, by who has to act:

1. [Package authors](#1-package-authors-models): what a model now reports differently.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request parameters and response fields.
3. [Operators](#3-operators): configuration that fails at startup.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

Each row cites the pull request that made the change. The release notes on the
[GitHub Release](https://github.com/malloydata/publisher/releases) carry the full note for each.

## What 0.25.0 includes

Every change below has merged to `main` and ships in 0.25.0. Each row cites the pull request that
made it: #2485.

## 1. Package authors (models)

Nothing yet.

## 2. API clients and hosts

### Response fields

| Field | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `cause` on a 503 `QUERY_RESOURCES_EXHAUSTED` body (REST), and in an MCP tool error's `details` | Absent: the one reason covered both a query that ran out of memory and one whose spill to disk a package sandbox refused | `memory` (the query needed more memory than its limit allows) or `spill_refused` (it would have fit by spilling to disk, but a package's sandboxed DuckDB may not spill), a stable set | Nothing required. A client that advises its user can branch on it: `spill_refused` means the operator's memory limit for package sandboxes is the lever, since the query would have run with spilling | #2485 |

## 3. Operators

Nothing yet.

## 4. Check before you upgrade

1. **Update clients** for the values in [section 2](#2-api-clients-and-hosts).
