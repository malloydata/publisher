<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.27

0.27.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): settings, startup, logs and metrics.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## 1. Package authors (models)

| Situation | 0.26.x | 0.27.0 | What to do |
| --------- | ------ | ------ | ---------- |

## 2. API clients and hosts

| Field | 0.26.x | 0.27.0 | What to do |
| ----- | ------ | ------ | ---------- |
| `POST …/models/{path}/query` (and the legacy `/projects/…/query`) at the query concurrency cap | 503 `ADMISSION_REFUSED` before anything else was checked, whatever the request named | the slot is taken once the model resolves, as MCP `execute_query` takes it: a malformed request answers its 400, an unknown environment, package or model its 404, and only a request whose model resolves is refused 503 `ADMISSION_REFUSED`. Memory back-pressure still refuses first, before anything is looked up | A router that retries every 503 elsewhere needs no change. Do not retry a 404 or 400 from this route as a capacity refusal: at the cap it is the request's own answer |
| The access record of a query refused at the concurrency cap | no `version` | `version`, the package version that would have answered, as every other record of a versioned package carries | none |
| A REST query whose client disconnects | its slot was given back at the disconnect, while the cancelled query was still settling | its slot is held until the cancelled query settles, as on MCP | none: a slot no longer frees before its database work stops |

## 3. Operators

### Behavior

| Configured | 0.26.x | 0.27.0 | What to do |
| ---------- | ------ | ------ | ---------- |
| `query.maxConcurrent` (`PUBLISHER_QUERY_MAX_CONCURRENT`), on REST model queries | a REST query held a slot from arrival, through its package lookup and a cold package load | a REST query holds a slot only while it runs, from the moment its model resolves, as MCP queries already did; a request whose model does not resolve holds none | Size the cap for running queries alone. Package loads are bounded by the load worker and memory back-pressure, not by this cap |
| `query.maxConcurrent` (`PUBLISHER_QUERY_MAX_CONCURRENT`), a query whose driver call never settles (MySQL and Trino ignore the cancel; a dead connection answers nothing) | a REST query's slot was given back when its client disconnected; an MCP query's slot was held until the call settled, with no bound | a model query, REST or MCP, holds its slot until the call settles, at most twice its own timeout (the request's `timeoutMs`, else `query.timeoutMs`: 600000 ms, 10 minutes, at the default 300000), then lets it go with the warning `Releasing a query slot whose database call has not settled`. With `query.timeoutMs: 0` and no request timeout there is no bound, and such a query holds its slot until the call settles | On MySQL or Trino, or with connections that can die silently, expect slots held up to that bound; keep a query timeout set there, lower it to shorten the bound, and watch for the warning |

### Metrics

| Metric | 0.27.0 | What to do |
| ------ | ------ | ---------- |
| `publisher_query_concurrency_rejections_total` | not counted for a REST query whose environment, package or model does not resolve: it answers 404 (or 400) at the cap. A refused query keeps its `http.route` label, the route pattern | Expect fewer rejections where traffic names missing models; alerts on the rate need no change |
| `publisher_query_active_slots` | excludes REST queries still resolving their model (a cold package load) | none |

## 4. Check before you upgrade

- **REST query clients and routers:** search your 503 handling for `…/models/{path}/query`. A client
  that took a 503 at the cap as the answer for any request now gets the request's own 400 or 404
  first; a router that retried only on 503 is unaffected.
