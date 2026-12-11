<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.25.0

0.25.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now reports differently.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request parameters and response fields.
3. [Operators](#3-operators): configuration, probes and process behavior.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

Each row cites the pull request that made the change. The release notes on the
[GitHub Release](https://github.com/malloydata/publisher/releases) carry the full note for each.

## What 0.25.0 includes

Every change below has merged to `main` and ships in 0.25.0. Each row cites the pull request that
made it: #2482.

## 1. Package authors (models)

Nothing in this section yet.

## 2. API clients and hosts

Nothing in this section yet.

## 3. Operators

### The memory governor

Only when `memory.maxBytes` (`PUBLISHER_MEMORY_MAX_BYTES`) is set; with it unset nothing here changes.

| Configured | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `memory.maxBytes` set, and RSS above the high-water mark is native memory (DuckDB) with nothing in flight | Back-pressure held for good: every query and load answered 503, `/status` said `throttled`, and `/health/readiness` stayed `200` | After `memory.stuckReadinessAfterMs` (10 minutes) the governor counts itself stuck: `/health/readiness` answers `503 {"status":"DOWN","reason":"MEMORY_STUCK"}`, liveness stays `200`, and `publisher_memory_stuck` reads `1` ([details](deployment.md#a-memory-governor-stuck-on-native-memory)) | Nothing for Kubernetes: the pod leaves rotation. Alert on `publisher_memory_stuck` | #2482 |
| The same, still stuck `memory.stuckExitAfterMs` (20 minutes) after readiness failed, 30 minutes in all | The process kept running | The process shuts down as on SIGTERM, without the drain, and exits with code `1`, so that it is restarted | Run it where something restarts it: Kubernetes, or Docker with a restart policy (`--restart unless-stopped`). Otherwise set `memory.stuckExitAfterMs=0` (`PUBLISHER_MEMORY_STUCK_EXIT_AFTER_MS=0`): the process then stays up and unready until the condition clears | #2482 |

## 4. Check before you upgrade

1. **Find whether the memory governor is on**: `PUBLISHER_MEMORY_MAX_BYTES` (or the older
   `PUBLISHER_MAX_MEMORY_BYTES`) in the server's environment, or `memory.maxBytes` in
   `publisher.config.json`. If it is, confirm the process runs under a restart policy, or set
   `PUBLISHER_MEMORY_STUCK_EXIT_AFTER_MS=0`.
