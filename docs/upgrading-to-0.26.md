<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.26.0

0.26.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): configuration and startup.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## What 0.26.0 includes

Every change below has merged to `main` and ships in 0.26.0. Each row cites the pull request that
made it. Until the release, the [Next release](https://github.com/malloydata/publisher/issues/2227)
issue lists every merged change, including those that need no action.

## 1. Package authors (models)

Nothing that loads on 0.25.x fails the load on 0.26.0.

## 2. API clients and hosts

### Response fields

| Field | 0.25.x | 0.26.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| **[breaking]** `detail.legacyReason` on a `409 SOURCE_REFUSED` body for an extract's reader (v1 `details.legacyReason`; over MCP, `details.detail.legacyReason`) | The reason 0.24.x answered (`EXTRACT_AWAITING_BUILD`, `EXTRACT_REFUSED`, `EXTRACT_EXPIRED`), kept for one minor | Removed: the body has no `detail` | Branch on `finding.code` and the `extract` object: `load-table-unbuilt` with an `extract` is one not built here (worth one retry on another replica), the extract's own `extract-*` code is one refused when the package loaded, and `load-table-expired` is one past its freshness bound; every one of these carries the `extract` object, which an expired stored table's does not. While 0.25.x workers still answer during a rollout, a `load-table-expired` with no `extract` may be an extract's: those carry `detail.legacyReason` `EXTRACT_EXPIRED` ([extracts.md](extracts.md#the-extract_-errors)) | #2597 |

### Kept for hosts that still send them

A host's control plane may run an older release than its workers while a deploy rolls, so 0.26.0
keeps accepting these on an inbound build manifest (a manifest bind, a publish that names a
`manifestLocation`, and the load that reads it back):

| Field | 0.26.0 | What to do |
| --- | --- | --- |
| `freshnessWindowSeconds`, `freshnessFallback` and `freshnessMaxSeconds` on a manifest entry, with any value (`stale_ok`, an unknown string, a wrong type or `null` included) | Accepted and ignored, as since 0.25.0: a stored table's freshness is its declaration's alone. Not validated, never refused, and no run writes them | Stop sending them when convenient |
| `origin: "preaggregate"` on a manifest entry | Accepted and read as `rollup`, now marked deprecated. Publisher has not written it since 0.23.0 and writes `rollup` | Write `rollup` when a host next rewrites its stored entries; the alias will be removed in a later minor |

## 3. Operators

Nothing to do.
