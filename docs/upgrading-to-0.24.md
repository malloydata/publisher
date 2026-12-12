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
made it: #2423 and #2447.

## 1. Package authors (models)

A package that writes `#(test)` notes, `*.test.malloy` files or a root `tests/` directory may load
differently on 0.24.0 (#2447). Nothing else that loads on 0.23.x fails the load on 0.24.0.

### Malloy tests

| Written | 0.23.x | 0.24.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| A `*.test.malloy` file anywhere in the package, or any file under its root `tests/` directory | Loaded as a model (a `.malloy` file under `tests/` too), its sources and queries in discovery; a data file there was listed as a database path | Skipped by every load, never in discovery or `search_database_schema`. A test run loads test files; a server data run names each one that holds a `#(test)` note as `test-file-not-run` | Move a model you serve out of `tests/` and rename a served `*.test.malloy` file. Keep only tests, fixtures and golden files there | #2447 |
| A `#(test)` note | Reserved: read by nothing, any shape loaded | A route checked at load: one that does not parse, writes a key the route does not read, or sits where a test cannot attach (a view, a join, the model, a given) fails the load as `test-unparseable`, `test-unknown-key` or `test-invalid`; so does a near miss such as `#(tests)` | Fix or remove each note the load names ([testing.md](testing.md#codes)) | #2447 |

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

### Response fields

| Field | 0.23.x | 0.24.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| A model's `sourceInfos` (`GET …/models/{path}`, a notebook's cells) | One entry per source, plus one per named query, with the query's output columns as its fields | One entry per source the model can resolve, the same set as `sources`; named queries are listed in `queries` only | Read a named query from `queries`, or run it and read the result's schema | #2423 |
| A field's `kind` (`GET …/packages/{packageName}/entities`, `sourceSchemas`; `get_context` cards are unchanged) | `column` or `dimension` decided by reading the model's text for `<name> is` | Decided by the compiled model: a `rename:` and a query's output field are `column`s ([section 1](#reported-differently)) | Treat `column` and `dimension` alike when choosing fields to group or filter by | #2423 |

### Materialization runs

| Value | 0.23.x | 0.24.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `SourceFailure.code` | No `tests_failed` | `tests_failed`, with `failedTests` (each failing test's `name`, `failures` and `maxFailures`), when the build gate refuses a source: one of its `error`-severity data tests failed on the new table, which then does not serve. Not `retryable` | Treat `code` as an open set; on `tests_failed`, fix the data or the test, or build once past the gate with `skipTestGate` | #2447 |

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

### Builds the gate can refuse

| Build | 0.23.x | 0.24.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| A stored table (`#(materialize)`, `#@ persist`) or an extract whose source has `error`-severity `#(test)` data tests | Built and served whatever its rows held | Its tests run on the new table before it serves; a failure refuses that source's build, and its previous table or generation keeps serving ([the build gate](testing.md#the-build-gate)). A run that built before can now fail | Before the first build on 0.24.0, run `publisher --check --check-tests --check-tests-on data` with 0.24.0 to see which tests fail on today's data. To build past a blocking test once, create the run with `"skipTestGate": true`, which its metadata records | #2447 |

## 4. Check before you upgrade

1. **Find `managed: true` on a connection that is not DuckLake** in `publisher.config.json` and in
   what your control plane sends: `jq '.environments[].connections[]? | select(.managed == true and .type != "ducklake") | .name' publisher.config.json`.
2. **Update clients** for the values in [section 2](#2-api-clients-and-hosts).
3. **Find test files a load will skip, and `#(test)` notes it will check**:
   `find . -name '*.test.malloy' -o -path '*/tests/*.malloy'` and `grep -rn '#(test' --include='*.malloy' .`
   in each package. Then run `publisher --check --check-tests` with 0.24.0, which fails on a note
   the load refuses.
