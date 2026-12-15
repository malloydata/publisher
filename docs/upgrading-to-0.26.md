<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.26

0.26.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, materialization values and response fields.
3. [Operators](#3-operators): configuration and startup, metrics, and rebuilds.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## What 0.26.0 includes

Each row cites the pull request that made it. Until the release, the
[Next release](https://github.com/malloydata/publisher/issues/2227) issue lists every merged
change, including those that need no action.

## 1. Package authors (models)

## 2. API clients and hosts

### Response fields

| Field | 0.25.x | 0.26.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `builtAddress` on a stored `ManifestEntry` (a stored source's, a persisted view's or query's, a rollup's) | Absent | Every build writes it: the content address the table was built at. A bind declines an entry whose `builtAddress` is not its `sourceEntityId` (`address_moved`), so the source is unbound and follows its declared fallback (live, or `409 SOURCE_REFUSED` under `freshness.fallback=refuse`); an entry without it binds as before. An extract's entry has none | A host that stores manifests keeps `builtAddress` as written and echoes it unchanged, and never files an entry under another `sourceEntityId` | #2605 |
| `builtAddress` on a `ManifestReference` (`buildInstructions.referenceManifest`) | Not read | Optional: the upstream entry's `builtAddress`, echoed. A reference whose `builtAddress` is not its `sourceEntityId` seeds no build and is not carried (logged `address_moved`); a build that reads it fails as one whose upstream is missing. A non-string other than `null` is a 400. A reference without it behaves as before | Echo each upstream entry's `builtAddress` on its reference | #2605 |

## 3. Operators

### Materialization metrics

- `publisher_served_copy_bind_total` takes a new `reason`, `address_moved`: a manifest entry
  filed under another address than the one its table was built at (its `builtAddress`), declined so
  the source follows its declared fallback (live, unless `freshness.fallback=refuse`). An alert on it finds a host that files a source's pre-edit table under the
  source's new address.

## 4. Check before you upgrade

1. **Find hosts that store and echo manifest entries**, and make sure they keep unknown entry
   fields, `builtAddress` among them, as written, and never re-key an entry to another
   `sourceEntityId`.
