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

### Manifest binds

| Situation | 0.25.x | 0.26.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| A bound stored table under `freshness.window=` or `freshness.max=` whose manifest entry has no `dataAsOf`, or one that does not parse | Under `fallback="live"`, served as fresh forever (never stale, never expired); under `fallback="refuse"`, expired | **Breaking:** aged from the epoch, so past its bound at once under either fallback: `live` answers live, `refuse` refuses with `409` `SOURCE_REFUSED` (`load-table-expired`). A table with no window and no max never expires, as before | Send `dataAsOf` on every entry you bind (a standalone run already writes it) | (this PR) |

## 3. Operators

Nothing yet.

## 4. Check before you upgrade

1. **Check that every manifest a host binds carries `dataAsOf`** on each stored entry whose source
   declares a freshness window or max ([section 2](#manifest-binds)).
