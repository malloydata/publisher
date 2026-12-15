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
| `POST …/materializations` (a standalone build) or a run of an unversioned package whose last reload ran out of time (`/status` `loadErrors` stale entry with `codes: ["package-load-timeout"]`) | `409`, its message saying the files needed fixing | Runs. The stale entry stays. A reload whose files failed to compile still refuses builds, and so does a timeout after one | A host or script that waited for that `409` to clear after a timed-out reload need not wait | #2602 |
| A reload of an unversioned package from the location it was installed from (`GET …/packages/{pkg}?reload=true`) whose host-manifest bind is cancelled, or runs past `packageLoad.timeoutMs` | Installed the new copy and answered `200`: the install committed before its bind | `504 PACKAGE_LOAD_TIMEOUT` (or nothing, for a client that left). The previous tree is put back and the previous copy serves on. If putting it back fails (the error is logged), the package stops serving until the next start puts it back. A bind that simply fails (a manifest that cannot be fetched or read) still installs and serves live. Unchanged: a published version's same-version publish with a new manifest location records that location before it binds, and a timeout after that write says the location stays | Treat that `504` as any load timeout: the package serves what it served before | #2602 |

## 3. Operators

Nothing yet.

## 4. Check before you upgrade

Nothing yet.
