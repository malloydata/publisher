<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.24.0

0.24.0 is a breaking minor. Some requests that 0.23.x answered now answer 400, some response fields
list less or report a different value, some configurations that loaded now fail at startup, and
`#@ persist` on a source is read as `#(materialize)`. This guide lists every change by who has to
act:

1. [Package authors](#1-package-authors-models): what a model now reports, builds or refuses differently.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request parameters and response fields.
3. [Operators](#3-operators): configuration that fails at startup, how written table names are read,
   materialization metrics and rebuilds.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

Each row cites the pull request that made the change. The release notes on the
[GitHub Release](https://github.com/malloydata/publisher/releases) carry the full note for each.

## What 0.24.0 includes

Every change below has merged to `main` and ships in 0.24.0. Each row cites the pull request that
made it: #2395 and #2423.

## 1. Package authors (models)

Nothing that loads on 0.23.x fails the load on 0.24.0, except two cases (see the `#@ persist` table
below): two `#@ persist` sources that write one `name=` on a connection, which 0.23.x already refused
at publish; and a source under a dot-directory (`.shared/…`) that a model reaches, written with both
`#@ persist` and `#(materialize)`, which now fails the load (`materialize-invalid`) as the same
declaration in a model's own file always did. Remove one of the two annotations before upgrading.

### Reported differently

| Written | 0.23.x | 0.24.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `rename: y is x` | `y` reported with `kind: dimension` | `kind: column`, as Malloy reads it: the table's column under another name | To have it reported as a defined field, write `dimension: y is x` instead | #2423 |
| A source built from a query: `source: q is s -> { group_by: g is z + 1 }` | `g` reported with `kind: dimension` | `kind: column`, a column of the query's output | Nothing; declare a `dimension:` on `q` if you want a defined field | #2423 |
| A dimension declared on a line after an emoji or another character outside the Basic Multilingual Plane | Could be reported with `kind: column` | `kind: dimension` | Nothing | #2423 |

### `#@ persist` on a source is `#(materialize)` (#2395)

A `#@ persist` on a source, bare or keyed, is read as the `#(materialize)` line it means, and every
`#(materialize)` rule applies to it. A keyed line still warns `deprecated-persist-keys` and does not
fail the load. `#@ persist` on a view or a named query is unchanged.
[materialization-migration.md](materialization-migration.md#upgrading-to-0240-persist-on-a-source-is-materialize)
has the detail.

| Written | 0.23.x | 0.24.0 | What to do |
| --- | --- | --- | --- |
| A query-shaped `#@ persist` source | Built by the persist leg | Built by the `#(materialize)` leg, at the same content address: nothing rebuilds. One exception: when a model's `#@ persist` sources cannot be planned for the name fold, a source sharing a build with a refused one may move address and rebuild once, logged and counted as `fold_siblings_unplanned` | Nothing. Moving the line to `#(materialize)` rebuilds it once |
| A table-shaped `#@ persist` source (a filtered pass-through, a table with added fields, a source with a reference join) | Failed the load, `persist-not-materializable` | Builds | Nothing; remove the annotation if you did not want a table. To store a join's columns, write `#(materialize) inline=[…]`: `#@ persist inline=` still fails the load (`persist-unknown-key`) |
| A `#@ persist` source whose `#@ persist` extension inherits its given-reading `where:`, when the two do not write two different `name=`s: both bare, a keyed source with a bare extension, or one `name=` on both | Both refused, `inherited_where_with_given` | The source builds, its `where:` applied at read; the extension is still refused | Nothing |
| One bare `#@ persist` statement declaring a source and an extension that inherits its given-reading `where:` | The extension planned at the source's address, served from its table | The extension is refused (`inherited_where_with_given`, `materialize-not-built`) and answered live, with the same answers; the source keeps its address | Nothing; or give the extension its own declaration without the inherited `where:` |
| A source under a dot-directory (`.shared/…`) that a model reaches, written with both `#@ persist` and `#(materialize)` | Loaded with no finding | **Stricter:** fails the load (`materialize-invalid`), as the same declaration in a model's own file always did | Declare one or the other |
| Two `#@ persist` sources writing one `name=` on a connection | Refused at publish | Refused at load, `materialization-table-collision` | Give each source its own `name=` |
| A refusal of a `#@ persist` source (a given or gate in the build, `.sql()`, `@env.`, an empty `storage=`, a reserved `name=`) | `persist-not-built`, `persist-invalid` | `materialize-not-built`, `materialize-invalid`, same outcome | Nothing |
| A `#(rollup)` on a gated extension of a stored source that only inherits | Refused, `upstream_table_unusable` | Planned over the base's table, gate applied at read | Nothing |
| A query-shaped source whose own statement refines `#@ persist` sources inline (`pc is pb extend { join_one: pa … } -> { … }`) | Built over the `#@ persist` sources' tables | Recomputed from the warehouse, not read from the `#@ persist` sources' tables: more compute, and when the warehouse has changed since those tables were built, different rows from the snapshot 0.23.x read. A query reads a `#@ persist` source's table only through a named source | Name the extension (`source: pbx is pb extend { join_one: pa … }`), then `pc is pbx -> { … }`: the query then reads `pb`'s table |
| A persisted view, named query or rollup over a query-shaped stored source, a join of two or more stored sources, or a stored base in another file | Refused under `#(materialize)` | Built over those tables, under either spelling, when the downstream's model imports each stored base's declaring file itself. A base reached only through another file's import (`m.malloy` imports `b.malloy`, which extends `orders` from `a.malloy`) is not substituted: the downstream is refused (`upstream_table_unusable`) and answered live, never recomputed from the warehouse | Have the downstream read the stored base through its own model's import of the base's file: declare the refinement the downstream reads in that model (`import { orders } from "a.malloy"`, then `source: s is orders extend { … }`). Adding a direct import beside a refinement that another file defines does not rebind it: that downstream is still refused |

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

### Materialization values (#2395)

| Where | 0.23.x | 0.24.0 | PR |
| --- | --- | --- | --- |
| v0 `BuildPlanEntry.origin`, v1 `kind`, for a `#@ persist` source | `persist` | `materialize`. `persist` stays in the enums: an extract of a query-shaped source still names it | #2395 |
| `SourceMaterialization.origin` (v0), `kind` (v1), for a `#@ persist` source | `persist` | `materialize`; `persist` is removed from the enum | #2395 |
| The `*-not-built` and `*-invalid` warnings of a `#@ persist` source | `persist-not-built`, `persist-invalid` | `materialize-not-built`, `materialize-invalid` (a raw-text `name=` check still also reports `persist-invalid`) | #2395 |
| `persist-not-materializable` (package warning and load-failure code) | Produced | Removed: no server sends it, so it is gone from the spec and docs | #2395 |
| `OmittedSource.reason` for a `#@ persist` source's failed planning | `persist_companion_failed` | `materialize_companion_failed`; `persist_companion_failed` is removed from the spec, the docs and the `publisher_materialization_plan_omitted_total` metric's `reason` values | #2395 |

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

### Materialization metrics and rebuilds

- **Metrics.** The `kind` and `origin` labels of a `#@ persist` source's build, refusal and plan
  metrics read `materialize`. Update dashboards and alerts that filter on `persist` (#2395).
- **Rebuilds.** None on upgrade: a query-shaped `#@ persist` source keeps its content address, and
  a bound table keeps serving, also when a source sharing its build is refused (#2395). The one
  exception: when a model's `#@ persist` sources cannot be planned for the name fold, a source
  sharing a build with a refused one may move address and rebuild once, logged and counted as the
  plan finding `fold_siblings_unplanned`. A source
  that had no table before (a table-shaped one, or one whose extension was refused with it, in the
  shapes listed in section 1) is built for the first time on the next run. Moving a line to
  `#(materialize)` rebuilds that source once.

## 4. Check before you upgrade

1. **Find `managed: true` on a connection that is not DuckLake** in `publisher.config.json` and in
   what your control plane sends: `jq '.environments[].connections[]? | select(.managed == true and .type != "ducklake") | .name' publisher.config.json`.
2. **Update clients** for the values in [section 2](#2-api-clients-and-hosts).
