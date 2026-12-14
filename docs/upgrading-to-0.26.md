<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.26.0

0.26.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models).
2. [API clients and hosts](#2-api-clients-and-hosts).
3. [Operators](#3-operators): configuration that now fails the load.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## What 0.26.0 includes

Every change below has merged to `main` and ships in 0.26.0. Each row cites the pull request that
made it. Until the release, the [Next release](https://github.com/malloydata/publisher/issues/2227)
issue lists every merged change, including those that need no action.

## 1. Package authors (models)

No change yet.

## 2. API clients and hosts

No change yet.

## 3. Operators

### Configuration that fails the load

| Configured | 0.25.x | 0.26.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| A storage destination with no `destinationSchema`, an empty one, or `destinationSchema: "main"`, on the catalog of a managed connection | Loads, and warns `destination-builds-into-main` at load and on each connection or destination update: its tables in `main` (extracts and stored tables) are not protected from other packages' model text | **Stricter:** the environment fails to load, and a destination or connection update that would make that pair answers 400, naming both | Create a schema (`PUT /catalogs/{catalog}/schemas/{schema}`) and set it as the destination's `destinationSchema`; its next builds write there | (this PR) |

## 4. Check before you upgrade

1. **Find storage destinations that share a catalog with a managed connection and set no
   `destinationSchema`, or set it to `main`** ([section 3](#configuration-that-fails-the-load)):
   every one logs `destination-builds-into-main` on 0.25.1. On 0.26.0 the environment fails to
   load. Create a schema of the destination's own and set it first.
