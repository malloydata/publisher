<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.25.0

0.25.0 changes how a package load that runs out of time is answered, and adds the deadline that bounds
it. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now reports differently.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request parameters and response fields.
3. [Operators](#3-operators): new settings.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

Each row cites the pull request that made the change. The release notes on the
[GitHub Release](https://github.com/malloydata/publisher/releases) carry the full note for each.

## What 0.25.0 includes

Every change below has merged to `main` and ships in 0.25.0. Each row cites the pull request that
made it: #2473.

## 1. Package authors (models)

No model is validated or reported differently on 0.25.0. A load that took longer than four minutes on
0.24.x, counting its fetch and its waits for the package's lock and for a worker, now fails with 504
`PACKAGE_LOAD_TIMEOUT` at the default `packageLoad.timeoutMs`: raise the setting for such a package
([section 3](#3-operators)).

## 2. API clients and hosts

### HTTP statuses and request shapes

| Request | 0.24.x | 0.25.0 | PR |
| --- | --- | --- | --- |
| A package load that runs out of time: a publish, a dry run or a reload (REST, the legacy `/projects` routes, MCP `reload_package`) whose compile ran past twice `packageLoad.jobTimeoutMs`, or now one that runs past the new `packageLoad.timeoutMs` | 503 `ADMISSION_REFUSED`, `Retry-After: 5` | 504 `PACKAGE_LOAD_TIMEOUT`, no `Retry-After`; the message names the phase the load was in and the setting. A boot or watch load's `/status` `loadErrors` entry carries the code `package-load-timeout`. Nothing is committed, so the package serves what it served before, with one exception: publishing a version the server already holds with a new `manifestLocation` records the location before the version loads, and a load that then runs out of time leaves it recorded (the message says so). Treat it as a failure of that request, and do not retry it automatically or at once: the same load usually meets the same bound. A retry later can succeed when the time went to waiting (another operation held the package, a database was slow). If loads legitimately take longer, raise `packageLoad.timeoutMs` (or `packageLoad.jobTimeoutMs` when the message names the compile) | #2473 |

## 3. Operators

### New settings

| Setting | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `packageLoad.timeoutMs` (`PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS`, `--package-load-timeout-ms`) | None: only a load's compile was bounded, at twice `packageLoad.jobTimeoutMs`; its fetch, its waits and the work after the compile were not | One deadline per package load, until it commits: from a request's arrival for a publish, a dry run or a reload, and from when a worker takes its job for a boot, watch or background load. At the deadline the load is cancelled (its fetch, its worker job, its Postgres statements) and answers 504 `PACKAGE_LOAD_TIMEOUT`. Defaults to twice `packageLoad.jobTimeoutMs` (4 minutes) | Nothing at the default. Raise it if packages legitimately take longer to load, a fetch from a slow location or a database slow to answer schema reads, say ([deployment.md](deployment.md#a-load-that-runs-out-of-time)) | #2473 |

## 4. Check before you upgrade

1. **Update clients** for the values in [section 2](#2-api-clients-and-hosts), including a publish or
   reload that retries a 503: a load timeout is now a 504, a failure of that request not to retry
   automatically or at once (a retry later can succeed when the time went to waiting).
