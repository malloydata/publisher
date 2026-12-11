<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.24.0

0.24.0 is a breaking minor. Some requests that 0.23.x answered now answer 400, some response fields
list less or report a different value, and some configurations that loaded now fail at startup. This
guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now reports differently.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request parameters and response fields.
3. [Operators](#3-operators): configuration that fails at startup, and how written table names are read.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

Each row cites the pull request that made the change. The release notes on the
[GitHub Release](https://github.com/malloydata/publisher/releases) carry the full note for each.

## What 0.24.0 includes

Every change below has merged to `main` and ships in 0.24.0. Each row cites the pull request that
made it: #2423, #2473.

## 1. Package authors (models)

Nothing that loads on 0.23.x fails the load on 0.24.0.

### Reported differently

| Written | 0.23.x | 0.24.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `rename: y is x` | `y` reported with `kind: dimension` | `kind: column`, as Malloy reads it: the table's column under another name | To have it reported as a defined field, write `dimension: y is x` instead | #2423 |
| A source built from a query: `source: q is s -> { group_by: g is z + 1 }` | `g` reported with `kind: dimension` | `kind: column`, a column of the query's output | Nothing; declare a `dimension:` on `q` if you want a defined field | #2423 |
| A dimension declared on a line after an emoji or another character outside the Basic Multilingual Plane | Could be reported with `kind: column` | `kind: dimension` | Nothing | #2423 |

## 2. API clients and hosts

### HTTP statuses and request shapes

| Request | 0.23.x | 0.24.0 | PR |
| --- | --- | --- | --- |
| MCP `execute_query` with `query` and `sourceName` | Ran the text; `sourceName` silently dropped | `InvalidParams`: `` `sourceName` cannot be sent with `query` ``, as REST | #2423 |
| A query with `query` and `sourceName` or `queryName`, or with neither `query` nor `queryName` (REST and MCP) | REST 400 `Invalid query request. (Query AND !sourceName) OR …`; MCP `Either 'query' or both …` or `Cannot provide both …` | 400 (MCP `InvalidParams`) with one message on both, naming the stray or missing field | #2423 |
| The access record of a query refused for its shape | `adHoc: true` whenever `query` was sent | `adHoc: true` only for a well-formed ad-hoc request | #2423 |
| `GET /status?includeLoading=1` (any value but `true` or `false`) | Read as `false` | 400 quoting the value | #2423 |
| `?offset=abc` or `-1` on a materialization list (and the legacy `/projects/…` route) | Read as no offset: the first page | 400 quoting the value; base-10 digits only | #2423 |
| `?offset=1.5` or `5x` (a number with something after it) on the same routes | Read as its leading whole number: `1`, `5` | 400 quoting the value | #2423 |
| Admin `?limit=0x10` or `1e2` (a table's loads, a catalog's snapshots) | Read as 16 or 100 | 400 `INVALID_REQUEST` quoting the value; base-10 digits from 1 to 1000 | #2423 |
| `?limit=` (empty) on a materialization list (and the legacy `/projects/…` route) | Read as no limit | 400 quoting the value: an empty value is a 400 for every boolean and integer query parameter (an empty `versionId` still means `latest`) | #2423 |
| `?offset=` (empty) on a materialization list (and the legacy `/projects/…` route) | Read as no offset | 400 quoting the value | #2423 |
| A package-scoped route on a managed connection, when the package's `#(extract)` declarations cannot be read | 503 `ADMISSION_REFUSED`, `Retry-After: 5` | 503 `EXTRACT_DECLARATIONS_UNREADABLE`, no `Retry-After`: a retry fails the same way until the package reloads | #2423 |
| A package load that runs out of time: a publish, a dry run or a reload (REST, the legacy `/projects` routes, MCP `reload_package`) whose compile ran past twice `packageLoad.jobTimeoutMs`, or now one that runs past the new `packageLoad.timeoutMs` | 503 `ADMISSION_REFUSED`, `Retry-After: 5` | 504 `PACKAGE_LOAD_TIMEOUT`, no `Retry-After`; the message names the phase the load was in and the setting. A boot or watch load's `/status` `loadErrors` entry carries the code `package-load-timeout`. Nothing is committed, so the package serves what it served before, with one exception: publishing a version the server already holds with a new `manifestLocation` records the location before the version loads, and a load that then runs out of time leaves it recorded (the message says so). Treat it as a failure of that request, and do not retry it automatically or at once: the same load usually meets the same bound. A retry later can succeed when the time went to waiting (another operation held the package, a database was slow). If loads legitimately take longer, raise `packageLoad.timeoutMs` (or `packageLoad.jobTimeoutMs` when the message names the compile) | #2473 |

### Response fields

| Field | 0.23.x | 0.24.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| A model's `sourceInfos` (`GET …/models/{path}`, a notebook's cells) | One entry per source, plus one per named query, with the query's output columns as its fields | One entry per source the model can resolve, the same set as `sources`; named queries are listed in `queries` only | Read a named query from `queries`, or run it and read the result's schema | #2423 |
| A field's `kind` (`GET …/packages/{packageName}/entities`, `sourceSchemas`; `get_context` cards are unchanged) | `column` or `dimension` decided by reading the model's text for `<name> is` | Decided by the compiled model: a `rename:` and a query's output field are `column`s ([section 1](#reported-differently)) | Treat `column` and `dimension` alike when choosing fields to group or filter by | #2423 |

## 3. Operators

### Configuration that fails at load

| Configured | 0.23.x | 0.24.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `managed: true` on a connection whose `type` is not `ducklake` | Loaded; raw SQL on it ran only as a single `SELECT`, while builds treated it as unmanaged | The connection is refused when its configuration loads, naming it and its type: the environment's load fails (`/status` `loadErrors`), and an API create or update is refused | Remove `managed`, or set it to `false`. If you relied on the single-`SELECT` rule for raw SQL there, restrict the connection's database role first: nothing in Publisher replaces it | #2423 |

### Table names Publisher writes

| Table | 0.23.x | 0.24.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| An incremental (`refresh="incremental"`) table whose plain name has lower-case letters on Snowflake (`analytics.orders`), or upper-case letters on Postgres (`Analytics.Orders`) | Built case-exact (`"analytics"."orders"`), but probed folded (`ANALYTICS.ORDERS`), so not found: every run reseeded the whole table (`table_unreadable`) | Probed by the name the build wrote: the run applies its delta | Nothing. Expect the next run to apply a delta rather than rebuild | #2423 |
| Any other read of a table Publisher built | Already case-exact | Unchanged, now by the same rule: a plain dotted name is case-exact, a name written as SQL folds its unquoted parts, a table an author or caller names folds as the warehouse does | Quote such a table's name (`"analytics"."orders"`) in your own SQL on Snowflake | #2423 |

### New settings

| Setting | 0.23.x | 0.24.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `packageLoad.timeoutMs` (`PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS`, `--package-load-timeout-ms`) | None: only a load's compile was bounded, at twice `packageLoad.jobTimeoutMs`; its fetch, its waits and the work after the compile were not | One deadline per package load, until it commits: from a request's arrival for a publish, a dry run or a reload, and from when a worker takes its job for a boot, watch or background load. At the deadline the load is cancelled (its fetch, its worker job, its Postgres statements) and answers 504 `PACKAGE_LOAD_TIMEOUT`. Defaults to twice `packageLoad.jobTimeoutMs` (4 minutes) | Nothing at the default. Raise it if packages legitimately take longer to load, a fetch from a slow location or a database slow to answer schema reads, say ([deployment.md](deployment.md#a-load-that-runs-out-of-time)) | #2473 |

## 4. Check before you upgrade

1. **Find `managed: true` on a connection that is not DuckLake** in `publisher.config.json` and in
   what your control plane sends: `jq '.environments[].connections[]? | select(.managed == true and .type != "ducklake") | .name' publisher.config.json`.
2. **Update clients** for the values in [section 2](#2-api-clients-and-hosts), including a publish or
   reload that retries a 503: a load timeout is now a 504, a failure of that request not to retry
   automatically or at once (a retry later can succeed when the time went to waiting).
