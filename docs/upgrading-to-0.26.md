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

### HTTP statuses and request shapes

| Request | 0.25.x | 0.26.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| Any request answered `503` because a part of the server is unavailable for now (the package-load worker pool failed, the theme store is still initializing) | `503` `reason: ADMISSION_REFUSED`, `Retry-After: 5`, and over MCP the advice to raise the server's memory or concurrency limit | **Breaking:** `503` `reason: UNAVAILABLE`, no `Retry-After`; the message names what is unavailable. `ADMISSION_REFUSED` now means only that the server has no room for the request (its memory limit, query concurrency cap, dry-run slots, live-reload streams or the package-load memory governor) | A client that retries `ADMISSION_REFUSED` also retries `UNAVAILABLE`, after a short wait of its own | (this PR) |
| A query that reads an extract past its freshness bound | `409` `SOURCE_REFUSED`, `finding.code` `load-table-expired`, a generic `Source … is refused` message, no `extract` object, not counted | The same status, `reason`, `finding` and `detail.legacyReason`, now with the `extract` object (v1 `details`, `ExtractUnavailableDetails`) and the contract's `EXTRACT_EXPIRED: …` message; counted in `publisher_extract_refusals_total{reason="expired"}` | Nothing | (this PR) |

## 3. Operators

### Logs

| Log line | 0.25.x | 0.26.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| "Query parsing error" (warn), "Query execution error" (error) | The caller's whole query as `query` | `queryLength`; no query text | A log query that read `query` reads `queryLength` | (this PR) |
| "Rejected client-supplied given" | The package under `environmentName` | `packageName` | A log query that read `environmentName` reads `packageName` | (this PR) |
| "Row-level authorize attach failed; denying" | `debug` | `warn` | Alert on it: every query of that gate is denied until it attaches | (this PR) |

## 4. Check before you upgrade

1. **Find clients that branch on `ADMISSION_REFUSED`** and make them treat `UNAVAILABLE` the same
   way ([section 2](#http-statuses-and-request-shapes)).
