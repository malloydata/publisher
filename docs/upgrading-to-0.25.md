<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.25.0

0.25.0 is a breaking minor: `#@ persist` on a source is read as `#(materialize)`, some
materialization values change, a few package shapes build, refuse or fail the load differently, and
a published version's inputs are held to its contract, so a drifted input refuses its sources.
This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, materialization values and response fields.
3. [Operators](#3-operators): configuration that fails at load, the admin listener, materialization
   metrics and rebuilds, the memory governor, and input contracts.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

Each row cites the pull request that made the change. The release notes on the
[GitHub Release](https://github.com/malloydata/publisher/releases) carry the full note for each.

## What 0.25.0 includes

Every change below has merged to `main` and ships in 0.25.0. This guide is filled in as changes
merge, so a section with no rows is not yet a statement that nothing changed there: until the
release, the [Next release](https://github.com/malloydata/publisher/issues/2227) issue's notes are
the full list. Each row cites the pull request that made it: #2363, #2395, #2452, #2459, #2482, #2485, #2486, #2493, #2501; and, since 0.24.0, #2472
(released in 0.24.1).

## 1. Package authors (models)

Nothing that loads on 0.24.x fails the load on 0.25.0, except two cases (see the `#@ persist` table
below): two `#@ persist` sources that write one `name=` on a connection, which 0.24.x already refused
at publish; and a source under a dot-directory (`.shared/…`) that a model reaches, written with both
`#@ persist` and `#(materialize)`, which now fails the load (`materialize-invalid`) as the same
declaration in a model's own file always did. Remove one of the two annotations before upgrading.

### `#@ persist` on a source is `#(materialize)` (#2395)

A `#@ persist` on a source, bare or keyed, is read as the `#(materialize)` line it means, and every
`#(materialize)` rule applies to it. A `storage=` declaration is the exception: it is rewritten at
load into an extract, answered only from its copy, as on 0.24.x. A keyed line still warns `deprecated-persist-keys` and does not
fail the load. `#@ persist` on a view or a named query is unchanged.
[materialization-migration.md](materialization-migration.md#upgrading-to-0250-persist-on-a-source-is-materialize)
has the detail.

| Written | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| A query-shaped `#@ persist` source | Built by the persist leg | Built by the `#(materialize)` leg, at the same content address: nothing rebuilds. One exception: when a model's `#@ persist` sources cannot be planned for the name fold, a source sharing a build with a refused one may move address and rebuild once, logged and counted as `fold_siblings_unplanned` | Nothing. Moving the line to `#(materialize)` rebuilds it once |
| A table-shaped `#@ persist` source (a filtered pass-through, a table with added fields, a source with a reference join) | Failed the load, `persist-not-materializable` | Builds | Nothing; remove the annotation if you did not want a table. To store a join's columns, write `#(materialize) inline=[…]`: `#@ persist inline=` still fails the load (`persist-unknown-key`) |
| A `#@ persist` source whose `#@ persist` extension inherits its given-reading `where:`, when the two do not write two different `name=`s: both bare, a keyed source with a bare extension, or one `name=` on both | Both refused, `inherited_where_with_given` | The source builds, its `where:` applied at read; the extension is still refused | Nothing |
| One bare `#@ persist` statement declaring a source and an extension that inherits its given-reading `where:` | The extension planned at the source's address, served from its table | The extension is refused (`inherited_where_with_given`, `materialize-not-built`) and answered live, with the same answers; the source keeps its address | Nothing; or give the extension its own declaration without the inherited `where:` |
| A source under a dot-directory (`.shared/…`) that a model reaches, written with both `#@ persist` and `#(materialize)` | Loaded with no finding | **Stricter:** fails the load (`materialize-invalid`), as the same declaration in a model's own file always did | Declare one or the other |
| Two `#@ persist` sources writing one `name=` on a connection | Refused at publish | Refused at load, `materialization-table-collision` | Give each source its own `name=` |
| A refusal of a `#@ persist` source (a given or gate in the build, `.sql()`, `@env.`, an empty `storage=`, a reserved `name=`) | `persist-not-built`, `persist-invalid` | `materialize-not-built`, `materialize-invalid`, same outcome | Nothing |
| A `#(rollup)` on a gated extension of a stored source that only inherits | Refused, `upstream_table_unusable` | Planned over the base's table, gate applied at read | Nothing |
| A query-shaped source whose own statement refines `#@ persist` sources inline (`pc is pb extend { join_one: pa … } -> { … }`) | Built over the `#@ persist` sources' tables | Recomputed from the warehouse, one rule with `#(materialize)`: it does not read the `#@ persist` sources' tables. That costs more compute, and its stored rows can differ from those tables' snapshot when the warehouse has changed since they were built. A query reads a `#@ persist` source's table only through a named source | Name the extension (`source: pbx is pb extend { join_one: pa … }`), then `pc is pbx -> { … }`: the query then reads `pb`'s table |
| A persisted view, named query or rollup over a query-shaped stored source, a join of two or more stored sources, or a stored base in another file | Refused under `#(materialize)` | Built over those tables, under either spelling, when the downstream's model imports each stored base's declaring file itself. A base reached only through another file's import (`m.malloy` imports `b.malloy`, which extends `orders` from `a.malloy`) is planned as on 0.24.x: over a `#@ persist` base the downstream reads its table through the files between, when there are at most seven of them (with more, it is refused, `upstream_table_unusable`, and answered live); over a `#(materialize)` base it is refused (`upstream_table_unusable`) and answered live however many files are between, never recomputed from the warehouse (a rollup there is built from its base's definition, as on 0.24.x) | For a `#(materialize)` base, have the downstream read the stored base through its own model's import of the base's file: declare the refinement the downstream reads in that model (`import { orders } from "a.malloy"`, then `source: s is orders extend { … }`). Adding a direct import beside a refinement that another file defines does not rebind it: that downstream is still refused |

### An incremental extension on a computed watermark of its parent's name (#2486)

An incremental `#(materialize)` extension whose watermark has the name of its incremental parent's
was refreshed by a delta coordinated with the parent's. For a computed watermark that was decided by
name only, so an extension that computes the field another way could miss a late row. It now follows
the parent by delta only when it defines the watermark as the parent does.

| Written | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| An incremental extension whose computed watermark has its incremental parent's name, but which the extension defines differently: it declares the field again with another expression (`loaded_at is event_time` over the parent's `loaded_at is ingest_time`), or redefines a field, join or join key the watermark reads | Refreshed by delta from the parent's start, a value of the parent's column: the rows the parent restated were not re-read, and a late row below the extension's own start was missed | **Builds differently:** rebuilt in full over the parent's table whenever that table changed, with the package warning `materialize-extension-full-refresh` ("has the name of the parent's watermark but not its definition"). Its address is unchanged | Rows a delta already missed stay missing from its table until its next full rebuild, which runs the next time the parent's table changes. To recover them at once, rebuild it once with `reseed`. On a server that builds its own tables, run `malloy-pub materialize --environment <env> --package <pkg> --source <name> --reseed`: it also rebuilds in full the incremental sources the extension is built over, its parent among them (without `--source`, every incremental source in the package). A host that builds the package's tables sets `BuildInstruction.reseed` on that source alone; the CLI's local run is refused for a package bound to a host manifest. To refresh it by delta again, make its watermark read as the parent's does: inherit the watermark, and the fields and joins it reads, as the parent defines them, keeping any other computation under another name |
| An extension that inherits the parent's computed watermark unchanged, or declares it again with the same definition, or a watermark that is a plain column of the same name | Delta | Delta, unchanged | Nothing |

### A drifted input refuses its sources (#2452, #2501)

A published version compiles against its stored contract, and every load and re-check holds each
table it reads to it ([inputs](inputs.md#5-serving-and-refusal)).

| Change after publish | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| A column a model reads is dropped or retyped | The file that reads it failed to compile on the next load (424), or compiled the new type | The version compiles from its contract; the sources that read the input, and everything that extends, joins or queries them, answer `409 SOURCE_REFUSED` with the finding, and the rest of the version serves | Restore the column (the source answers again on the next check, with no reload), or republish to adopt the change |
| A table a model reads is dropped | As above | `409 SOURCE_REFUSED` with `load-table-missing`, for every source on it | As above |
| A column widens (`INT` to `BIGINT`) | Compiled the new type | Served, with the warning `load-type-field-widened` | Nothing; republish to adopt it |
| The origin of an `#(extract)` cannot be described (its table is dropped) | Its file failed to compile on a restart, taking its other sources with it | Only the extract's readers are refused; the file compiles from the version's contract, even a definition that names one of the extract's columns, and its other sources serve | Restore the origin, or republish |
| A query reads none of the changed columns of a refused source (`count()`) | Answered | Refused: refusal is whole-source, never per field | Nothing |

A version published before 0.25.0 has its contract captured on its first load, from the tables as
they are then.

### A published model file that no longer compiles (inputs PR 2b)

| Change after publish | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| A model file of a published version does not compile when the version is loaded with no copy of it serving (a placement, a restart, a manifest bind's load), say after a Malloy upgrade | The version failed to load; none of it served | That file is refused (`load-model-refused`), and every file that imports it (`load-import-refused`): queries against them answer `409 MODEL_REFUSED` with the compile error in `finding`. The rest of the version serves. A reload with a copy serving keeps serving that copy, as before | Publish a version whose files compile |
| The version's `index.malloy` does not compile on such a load | As above | **Stricter in what it says, same outcome:** the version is refused whole, `422 VERSION_LOAD_REFUSED`, with `load-curation-refused` in `inputFindings` | As above |
| A publish whose file does not compile | Failed | Fails, unchanged | Fix the file |

### Stored tables under the binding contract (inputs PR 2b)

A stored table (`#(materialize)`, `#@ persist`, a rollup, a persisted view or query, an extract)
now has three states: fresh within its `freshness.window`, stale from the window to its bound, and
expired past the bound. The bound is the declaration's `freshness.max=`, or twice the window when
it declares none. Within the bound the table serves, marked stale past the window; past it, the
source answers per its `freshness.fallback`. See [inputs.md §5](inputs.md#5-serving-and-refusal)
and [freshness.md](freshness.md).

| Written or found | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| A stored table past its `freshness.window`, `fallback="live"` or none | Answered live at once | **Still served** from its table until twice the window (or its `freshness.max=`), marked `stale: true` on the path report's `servedBy` and in the access record; answered live past that | Nothing; declare `freshness.max=` to bound it tighter |
| `freshness.fallback="stale_ok"` | Served the stale table however old | **Retired:** still loads, read as `refuse` past the bound, with the load warning `freshness-stale-ok-retired`; within the bound it serves stale as before | Write `freshness.fallback="refuse"`, or remove it to answer live past the bound |
| `freshness.fallback="refuse"` | Failed the load | New: whenever no stored table of it serves, the source, every source that extends or joins it, and every query a `refuse` rollup, persisted view or named query covers, answers `409 SOURCE_REFUSED`, never live: `load-table-unbuilt` before its first build, `load-table-withdrawn` after its table is taken out for drift or an incompatibility, `load-table-expired` past the bound; a store failure under it is never retried on the warehouse, a rollup over such a base included | Use it for a source whose live query costs too much |
| A table two or more sources share (the same SQL, or an extension served through its base's table) where one declares `freshness.fallback="refuse"` (or `stale_ok`) and another `live` or none | `stale_ok` held only when every source said so, so the table answered live | **Stricter:** the strictest fallback wins: the table is stamped `refuse`, and every source on it is refused (`SOURCE_REFUSED`) when no stored table of it serves | Declare the same fallback on every source of a shared table, or give the `live` one its own table |
| `freshness.max=` on `#(materialize)`, `#@ persist`, `#(rollup)` or a persisted view or query | Failed the load (`*-unknown-key`) | New: the table's bound, from its own declaration only (never inherited from the model file or the package); one shorter than the window fails the load. A table shared by several sources takes the narrowest | Nothing |
| `#(extract)` with a window and no `freshness.max=` | Never expired | **[breaking] Expires** at twice its window, by the same rule as every stored table: past it, its readers answer `409 SOURCE_REFUSED` with `load-table-expired` | Declare `freshness.max=` to choose its bound, or build it within twice its window |
| A stored table whose upstream changed since its build, or could not be read, after a reload or publish that kept the package serving | Answered live (`upstream_altered` / `upstream_unread` serve verdicts and path-report skips) | **Keeps serving** within its bound; a rebuild over the changed upstream fails, and the `model-recompile-failed` warning names the upstream | Rebuild once the model compiles again |
| A stored table within its bound whose upstream input is refused (`SOURCE_REFUSED`) | Refused with the upstream | **Serves** from its table; past the bound, `live` answers live only over a bound upstream, and is refused otherwise | Nothing |
| A `#(rollup)` past its window | Skipped (`rollup_stale`): the query fell to the base | Answers within its bound; past it the query falls to the base, which follows the same rule | Nothing |
| The `*_stale` decline codes (`rollup_stale`, `view_stale`, `query_stale`, `served_copy_stale`), the serve verdict's `stale` reason and the path report's `STALE` skip reason | Meant past the table's `freshness.window` | **[breaking] Mean past its bound** (its `freshness.max=`, or twice its window): a table between its window and its bound serves, marked `stale: true` on the path report, and is never declined. The metric `publisher_materialization_pin_excluded_total{reason}` reads `expired` where it read `stale` | Read a `*_stale` code as "past the bound"; read `servedBy.stale` for a table served past its window. Move dashboards and alerts on `pin_excluded{reason="stale"}` to `reason="expired"` |

### A BigQuery build that reads two dataset locations (#2452)

| Written | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| A database `#(materialize)`, `#@ persist`, persisted view or query, or `#(rollup)` on BigQuery whose build reads datasets in two locations (a `US` table joined to an `EU` one) | Planned, then every build failed at the warehouse | Refused at plan under its `*-not-built` warning, `RefusedSource.reason` `cross_connection_location`, naming each location and its datasets; the source answers live. A location that cannot be read refuses nothing | To read the two sides in one database, declare an `#(extract)` of each side and query the extracts. No stored table is built over an extract (`extract_reader_stored`), so the refused build stays answered live |

### A build over a joined stored source (inputs PR 2b)

| Written | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| A `#(materialize)` source whose build reads a join (`inline=`, or a `where:` through it) to a source in the same file that is itself `#(materialize)` or `#@ persist` | The build recomputed the joined source from its origin | **Builds differently:** the build reads the joined source's table, runs after it, and its address moves once (one rebuild). A later change to the joined source's build moves it again. A join the build does not read is unchanged. A joined source declared in another file, or one that is a pair table, is still read from its origin | Nothing |
| `#(materialize)` sources whose builds read each other's tables in a cycle, through the parents they extend and the stored sources they join | Planned; the build order was the warehouse planner's | **Stricter:** each source on the cycle is refused at plan (`materialize-not-built`, `RefusedSource.reason` `stored_join_cycle`, the message listing the cycle) and answered live | Drop `#(materialize)` from one source on the cycle, or stop reading it through a join |

## 2. API clients and hosts

### HTTP statuses and request shapes

| Request | 0.24.x | 0.25.0 | PR |
| --- | --- | --- | --- |
| A query that reads an `#(extract)` past its freshness bound | `409`, `reason: EXTRACT_EXPIRED`, with `extract` (`generation`, `dataAsOf`, `freshnessMaxSeconds`), retried once on another replica | `409`, `reason: SOURCE_REFUSED`, with `finding.code` `load-table-expired`; not retried on another replica. `EXTRACT_EXPIRED` is retired, and `ExtractUnavailableDetails` loses `generation`, `dataAsOf` and `freshnessMaxSeconds` | inputs PR 2b |
| A query on a source whose stored table is past its bound, `freshness.fallback="refuse"` (or `stale_ok`), or `live` over a refused upstream | Answered live (`refuse` did not exist) | `409`, `reason: SOURCE_REFUSED`, `finding.code` `load-table-expired` (or the upstream's finding) | inputs PR 2b |
| A query on a `freshness.fallback="refuse"` source, or one a `refuse` rollup, persisted view or named query covers, before its first build | Failed the load (`refuse` did not exist) | `409`, `reason: SOURCE_REFUSED`, `finding.code` `load-table-unbuilt` | inputs PR 2b |
| A query on a `freshness.fallback="refuse"` source, or one a `refuse` rollup, persisted view or named query covers, after its table is taken out of serving for drift or an incompatibility | Answered live | `409`, `reason: SOURCE_REFUSED`, `finding.code` `load-table-withdrawn` | inputs PR 2b |
| A query that reaches a refused source (section 1) | Answered, or a compile error (424) | `409`, `reason: SOURCE_REFUSED`, with `finding` (the caller's form, no operator `detail`). Checked after the access boundary and the gates: a caller a gate denies still gets the gate's 403 | #2501 |
| A query against a model file a published version's load refused (section 1) | The version had failed to load | `409`, `reason: MODEL_REFUSED`, with `finding` (the compile error in `why`) | inputs PR 2b |
| A load of a published version whose `index.malloy` does not compile (section 1) | The load failed with the compile error | `422`, `reason: VERSION_LOAD_REFUSED`, with the `load-curation-refused` finding in `inputFindings` | inputs PR 2b |
| `POST …/packages` with `strict` (default: the `strictPublish` setting, on) | No `strict` | A strict publish whose inputs fail their binding check answers `424`, `reason: INPUTS_REFUSED`, with every finding in `inputFindings`; a warning never refuses. `strict=false` publishes anyway, with those sources refused | #2501 |
| `GET …/versions/{v}/inputs` | Not served | One row per input, with `verdict` (`bound` or `refused`) and the check's findings | #2501 |
| `POST …/versions/{v}/checks` with `{"mode": "refused"}` | Not served | Checks the version's inputs again, reading each fresh; a refused input that passes heals with no reload. `mode: gates` answers 400 in this release | #2501 |
| `PUT …/versions/{v}/inputs` with `{generation, handles}` | Not served | A host's push of the version's binding record: each handle refused or healed as a flag, with no reload. A `generation` not newer than the applied one answers `409 INPUTS_GENERATION_STALE` with `appliedGeneration` and applies nothing; a handle the version does not read, or a binding-target change (a `target` other than the handle's current one), answers 400. Admit it at the gateway on the host's path only | inputs PR 2b |
| `bindingRecord` (`{generation, handles}`) on a publish body and a manifest bind (`PUT …/versions/{v}/manifest`) | Not accepted; the bind refused any field but `manifestLocation` and `contractLocation` with 400 | Accepted: the version's binding record, applied to the copy the placement serves as a push applies it, so a new replica starts converged. A record no newer than the applied generation is passed over; an unknown handle or a target change is a 400 that publishes or binds nothing. A bind body without it leaves the record as it is. Admit it at the gateway on the host's path only | inputs PR 2b |
| `GET …/versions/{v}/inputs` and `POST …/versions/{v}/checks` answers | `{inputs}` (0.25.0's first build) | Also `appliedGeneration`: the generation of the binding record applied, or null when none was | inputs PR 2b |
| An admin API request (`PUBLISHER_ADMIN_PORT`) whose `Host` is not `localhost`, an address in `127.0.0.0/8`, `[::1]` or a name in `admin.allowedHosts` (an empty `Host` and `0.0.0.0` included; the name is matched without its port, in any case, and with or without one trailing dot) | Answered | `403 HOST_NOT_ALLOWED`. One exception: a request to `/health*` (or `/metrics` on an admin-only process) with neither `Origin` nor `Sec-Fetch-Site` is answered when its `Host` is an IP literal, `0.0.0.0` included, as a probe or scrape by pod IP sends | #2459 |
| An admin API request whose `Host` passes the check above, carrying an `Origin` other than the listener's own, or a `Sec-Fetch-Site` other than `same-origin` or `none` (a browser page from another origin, such as a dev server on `localhost:3000`, or a browser request that carries an `Origin` from behind a TLS-terminating proxy) | Answered | `403 CROSS_ORIGIN_REFUSED`. A request with neither header, as `curl`, a script or a control plane sends, passes this check, but the `Host` check in the row above still applies to it | #2459 |
| An admin table `PUT` that replaces a table, or a load into one, when a materialization build marked the table as its own | Wrote the table, and the package then served what was written | `409 TABLE_OWNED_ELSEWHERE`, nothing written; the message names the package that built it. Write another table. To remove the build's table, follow [Dropping a run's tables](materialization.md#dropping-a-runs-tables) on the serving API, not the admin API's table `DELETE`: its drop route refuses while a run still uses the table, but it sees only this server, so rule out other servers and readers first | #2459 |
| A query whose timeout (`PUBLISHER_QUERY_TIMEOUT_MS`) fires and whose driver finishes the statement anyway (DuckDB, Postgres, MySQL, Trino) | `200` with the rows, after the deadline | `504`, at the deadline on DuckDB (its statement is now interrupted) and when the statement ends elsewhere. Applies to the model query route, MCP `execute_query`, the report panel, and raw `sqlQuery` on a connection that does not stream (MySQL, Trino); a streaming one (DuckDB, Postgres) already answered `504` there, after the statement ended. On Postgres, MySQL and Trino the statement may have completed: a raw write that answers `504` may have been applied, so check before resending it | #2493 |
| A query whose client went away (a disconnect, a cancelled MCP call) before it answered | Ran to its end; its access record said `ok` when it finished | Cancelled where the driver allows ([which dialects](configuration.md#cancelling-a-running-query)); the access record says `cancelled`, `499`, even when the statement finished anyway. The raw SQL routes `sqlQuery`, `sqlSource` and `sqlTemporaryTable` now cancel on a disconnect too | #2493 |
| `sqlSource` whose describe outlasts `PUBLISHER_QUERY_TIMEOUT_MS` | Waited for it | `504`, like the other query routes | #2493 |

### Materialization values (#2395)

| Where | 0.24.x | 0.25.0 | PR |
| --- | --- | --- | --- |
| v0 `BuildPlanEntry.origin`, v1 `kind`, for a `#@ persist` source | `persist` | `materialize`. `persist` stays in the enums: an extract of a query-shaped source still names it | #2395 |
| `SourceMaterialization.origin` (v0), `kind` (v1), for a `#@ persist` source | `persist` | `materialize`; `persist` is removed from the enum | #2395 |
| The `*-not-built` and `*-invalid` warnings of a `#@ persist` source | `persist-not-built`, `persist-invalid` | `materialize-not-built`, `materialize-invalid` (a raw-text `name=` check still also reports `persist-invalid`) | #2395 |
| `persist-not-materializable` (package warning and load-failure code) | Produced | Removed: no server sends it, so it is gone from the spec and docs | #2395 |
| `storedColumns` of a `#@ persist` source's build plan entry | Listed every field of the source, the dimensions its `extend` computes at read included | Lists only the columns its build writes (the same set as its planned columns); a dimension the `extend` computes is no longer listed, since the table never held it | #2395 |
| `OmittedSource.reason` for a `#@ persist` source's failed planning | `persist_companion_failed` | `materialize_companion_failed`; `persist_companion_failed` is removed from the spec, the docs and the `publisher_materialization_plan_omitted_total` metric's `reason` values | #2395 |

### Response fields

| Field | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `schema` and `dataAsOf` on a stored (non-extract) `ManifestEntry` a run writes | Absent on an incremental delta's or skip's entry, on a full build whose columns could not be read back, and on a carried entry its reference or store did not fill; `dataAsOf` set on an error entry | Always set on every stored entry that is not an error entry: read back (retried once), else spelled from `nativeSchema`, else derived from the build source, and a build that yields none fails. A carried entry with no `dataAsOf` is anchored at the epoch (`1970-01-01T00:00:00Z`), never newer than its data, so a `refuse` table over it refuses; a standalone run rebuilds such a table instead. An error entry (`error` set) carries neither | A binder may require both on every entry that is not an error entry, and skip error entries | inputs PR 2b |
| `cause` on a 503 `QUERY_RESOURCES_EXHAUSTED` body (REST), and in an MCP tool error's `details` | Absent: the one reason covered both a query that ran out of memory and one whose spill to disk a package sandbox refused | `memory` (DuckDB ran out of the memory available to the query, which the queries on one instance share, so a query that fits alone can get it; also when a spill outgrew the space it may use) or `spill_refused` (the query needed to spill to disk, and a package's sandboxed DuckDB may not), a stable set | Nothing required. A client that advises its user can branch on it. For either cause, retrying unchanged succeeds only if other queries were holding the memory (for a `memory` from a spill that outgrew its temp space, the spill space); otherwise narrow the query or ask the operator to raise the limit the message names | #2485 |
| `RefusedSource.reason` | No `cross_connection_location` | `cross_connection_location`: a BigQuery build whose reads span two dataset locations (section 1) | A client that switches over the reason handles the new value | #2452 |
| `RefusedSource.reason` | No `stored_join_cycle` | `stored_join_cycle`: `#(materialize)` sources whose builds read each other's tables in a cycle (section 1) | A client that switches over the reason handles the new value | inputs PR 2b |
| A publish's answer and its dry run (`POST …/packages`) | No input contract | Additive: `inferredContracts`, `inputs` (each with `findings`) and, from a load that captured one, `contract` (`contractsMalloy` and `schema`, the machine form). See [inputs.md](inputs.md) | Nothing | #2452 |
| `QueryPathServer.stale` (the path report's `servedBy`), and the access record's `path.servedBy.stale` | Absent | `true` when a table that answered is past its window and within its bound (section 1) | Nothing; show it if you show freshness | inputs PR 2b |
| `PersistSourcePlan.freshnessMaxSeconds` | Only on an extract's entry | On every entry whose declaration writes `freshness.max=`: the table's bound. The declaration owns it; a host may only tighten it with `ManifestEntry.freshnessMaxSeconds` (new, optional), and a larger value is clamped to the declaration's | A host that stamps freshness may send a smaller max; it can never loosen the declaration's | inputs PR 2b |
| `PersistSourcePlan.neverLive` | Only on an extract's entry | Also on every entry whose `freshness.fallback` is `refuse` (or the retired `stale_ok`): derived from the fallback, not the kind | A host must not plan or serve such an entry with a live fallback | inputs PR 2b |
| `freshness.fallback` (plan, manifest entry, `publisher.json`, `#(index)` policy) | `live`, `stale_ok` | `live`, `refuse`; `stale_ok` still accepted and read as `refuse` | Send `refuse` | inputs PR 2b |
| Serve verdicts and path-report skips `upstream_unread`, and the `incompatible` verdict's `upstream_altered` code | Produced for a table built over a changed or unread upstream | No longer produced: such a table keeps serving within its bound. The `*_upstream_unread` leg declines are removed | Stop matching on them | inputs PR 2b |
| `/status` | No `inputFindings` | `inputFindings`: each loaded version's binding-check findings (`load-type-field-*`, `load-table-*`, `load-connection-unavailable`, `load-contract-large`, `load-contract-unreadable`, `load-check-incomplete`, `load-nothing-servable`); an error refuses its input's sources. `degraded`: each version serving with refused sources, those a caller may query named, hidden ones counted | Watch both; alert on `degraded` | #2452, #2501 |
| `/status` `appliedGeneration` | Absent | On each version's entry under `environments`, and on each `degraded` entry: the generation of the binding record this server applied to the version; absent when none was. A host routes to a replica once it reports the generation the host sent | A host gates routing on it | inputs PR 2b |
| `PackageInput` | Absent | `reason` (`runtime-default`, `refused`, `healed`) and `verdict` (`bound`, `refused`) | Nothing | #2501 |
| `LoadFinding.cause` | Absent | `model_text`, `origin`, `connection`, `contract` | Nothing | #2501 |
| `LoadFinding.severity`, and the finding `load-input-columns-added` (on `/status` `inputFindings`, and on each input's `findings` in a publish answer that loads against a kept contract) | `error` or `warn`; a column added to a table or query after publish is reported nowhere | A third value, `info`, carried by `load-input-columns-added`: a table or `.sql()` query an inferred contract reads gained columns since the contract was captured; never for a declared contract (`virtual('h')::T` or `table('t')::T`). It refuses nothing. On the publish answer `detail.columnsAdded` names the columns; `/status` carries the code without `detail`, as for every finding. A reload of a published version answers it unchanged, with no findings | A client that switches over `severity` handles `info`. A host that sees the finding publishes a new version that captures its own contract, which takes the columns in: a publish naming the old version's `contractLocation` reuses that contract and keeps reporting them. In this release a load compiles live, so a source that exposes every column may already answer for one | #2499 |
| An empty `contractLocation` (`""` or `null`) on a publish body, or an empty `?contractLocation=` on a reload | Read as absent | **Stricter:** `400`, "`contractLocation` must be a non-empty string; omit it to name none", as the manifest bind already answered | Omit the field to name no location | #2501 |
| `contractLocation` on a publish body, a manifest bind (`PUT …/versions/{v}/manifest`) and a reload (`GET …/packages/{pkg}?reload=true`); `strict=true` on a reload | Not accepted | Accepted: where a host keeps a version's contract, read in place of a capture; `?reload=true&strict=true` is the one-time capture load of a version with no contract. A location must be under the environment's package storage or a `contractLocationRoots` root, or the request is a 400 | A host that keeps contracts stores the `contract` a capturing load returns and names it as `contractLocation`; nothing otherwise | #2452 |

## 3. Operators

### Configuration that fails at load

| Configured | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| An `admin.allowedHosts` entry that is not a hostname, an IPv4 address or a bracketed IPv6 address (a scheme, port or path, a leading `.` or `*`, or a trailing dot) | — (new setting) | Startup fails | Write each entry as a bare name or address | #2459 |
| A DuckDB connection whose `setupSQL` leaves a transaction open (a `BEGIN` without a matching `COMMIT` or `ROLLBACK`); only where `PUBLISHER_ALLOW_DUCKDB_SETUP_SQL` is set | 0.24.0: opened, and held the transaction for the connection's whole life. 0.24.1 already refuses it, as 0.25.0 does | The connection fails to open: `The setupSQL of DuckDB connection "<name>" leaves a transaction open` | End every transaction the `setupSQL` begins | #2472 (already in 0.24.1) |
| A `publisher.db` DuckDB cannot read (not a database file, cut short, or a block or log entry that fails its check) | Startup failed: up and not ready, `PUBLISHER_INIT_FAILED` with DuckDB's text | Startup fails the same way, with the new code `PUBLISHER_STORE_UNREADABLE`; `PUBLISHER_INIT_FAILED` and `initError` say why and list the ways to recover | Match on the code, not DuckDB's text. Restore the whole backup set, or set the new `store.onUnusable: recreate` where the store is a projection an orchestrator rebuilds ([migrations.md](migrations.md)) | #2363 |

### Query cancellation metric

- **New counter.** `publisher_query_cancelled_total{reason,surface,dialect,cancelled_at_driver}`
  counts every query cancelled by a timeout or a client that went away, and whether the database
  was told to stop the statement ([cancelling a running query](configuration.md#cancelling-a-running-query)).
  `publisher_query_timeout_total` still counts every 504, now including a timed-out query whose
  driver finished late, which 0.24.x answered `200` (#2493).

### The admin listener

| Configured | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| Callers reach the admin port by a name other than loopback (a Kubernetes service name, `host.docker.internal`) | Answered | Refused, `403 HOST_NOT_ALLOWED`; startup warns when `PUBLISHER_ADMIN_HOST` is off loopback and `admin.allowedHosts` is empty | Set `admin.allowedHosts` (`PUBLISHER_ADMIN_ALLOWED_HOSTS`, `--admin-allowed-hosts`, comma-separated) to the name in every `Host` the listener receives, without its port or a trailing dot. Behind a proxy that rewrites `Host`, list the rewritten name; the proxy owns the check on the name clients send. Behind a TLS-terminating proxy, a browser request that carries an `Origin` is refused, since its `https` origin never matches the listener's `http` one, and no setting allows it ([ducklake.md](ducklake.md#managing-ducklake-catalogs-the-admin-api)) | #2459 |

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
- **Freshness metrics (inputs PR 2b).** `publisher_materialization_pin_excluded_total{reason}` reads
  `expired` (past the bound) where it read `stale`, and counts later: a table past its window and
  within its bound is read, not excluded. `publisher_extract_refusals_total` no longer emits
  `reason="expired"`: an extract past its bound answers `SOURCE_REFUSED`.
- **Lapses.** A package recompiles its served copy at each table's bound, not its window.
- **Full refreshes of a redefined watermark.** An incremental extension whose computed watermark has
  its parent's name but another definition is rebuilt in full over the parent's table whenever that
  table changed, in place of a delta, and warns `materialize-extension-full-refresh` (#2486). Expect
  more compute for such a source, until its watermark is the parent's. Rows its deltas missed before
  the upgrade stay missing until that first full rebuild; `reseed` it once to recover them at once
  (section 1 says how). With the CLI's `--source <name> --reseed`, the incremental sources it is built
  over, its parent among them, rebuild in full too; a host's `BuildInstruction.reseed` on the one
  source rebuilds it alone.

### The memory governor

Only when `memory.maxBytes` is set (`PUBLISHER_MEMORY_MAX_BYTES`, `--memory-max-bytes` or the config
file); with it unset or `0` nothing here changes.

| Configured | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `memory.maxBytes` set, and back-pressure held (it starts when RSS reaches the high-water mark and lasts until RSS falls to the low-water mark, so RSS between the two keeps it) with the memory native (DuckDB), nothing in flight, and RSS not 5% or more below what it was when the wait began (such a fall restarts the wait) | Back-pressure held for good: every query and load answered 503, `/status` said `throttled`, and `/health/readiness` stayed `200` | After `memory.stuckReadinessAfterMs` (10 minutes) the governor counts itself stuck: `/health/readiness` answers `503 {"status":"DOWN","reason":"MEMORY_STUCK"}`, liveness stays `200`, and `publisher_memory_stuck` reads `1` ([details](deployment.md#a-memory-governor-stuck-on-native-memory)) | Give the container a `readinessProbe` on `/health/readiness`: only then does the orchestrator stop routing to the stuck pod. Alert on `publisher_memory_stuck` | #2482 |
| The same, still stuck `memory.stuckExitAfterMs` (20 minutes) after readiness failed, so with the default waits at least 30 minutes after the conditions first held | The process kept running | The process shuts down as on SIGTERM, without the drain, and exits with code `1`, so that it is restarted | Run it where something restarts it: Kubernetes, or Docker with a restart policy (`--restart unless-stopped`). Otherwise set `memory.stuckExitAfterMs` to `0` wherever the server reads it (`PUBLISHER_MEMORY_STUCK_EXIT_AFTER_MS=0`, `--memory-stuck-exit-after-ms 0` or the config file; a flag wins over the variable): the process then stays up and unready until the condition clears | #2482 |

### Input contracts (#2452)

- **Storage.** Migration `0022_version_contracts` adds the `version_contracts` table to
  `publisher.db`; a standalone server keeps each published version's captured contract there. The
  migration is compatible with 0.24.x, which ignores the table.
- **More catalog reads per load.** A version's first load reads each table's native types from
  its catalog to capture its contract; each later load reads its inputs again, fresh, for the
  binding check. Those reads are the check's own: they never change what a load plans.
- **A package over 5000 columns warns.** A version whose inferred contract holds more columns than
  `contractLargeColumns` (5000 by default) now carries the `load-contract-large` warning, which
  fails `check` under `--check-fail-on-warnings`. Raise the setting, or narrow what the package
  reads.
- **A host-owned version with no contract compiles live** and is not checked until the host runs
  its one-time capture load (`GET …/packages/{pkg}?reload=true&strict=true`) and names the
  contract it returns as `contractLocation`.
- **Refusal is on by default: `refuseOnDrift`** (`PUBLISHER_REFUSE_ON_DRIFT`,
  `--refuse-on-drift`, default on). Off is observe mode: every load compiles against the live
  tables, as on 0.24.x, and the check only reports. It is the switch to turn refusal off if it
  misbehaves. **`strictPublish`** (`PUBLISHER_STRICT_PUBLISH`, `--strict-publish`, default on): a
  publish refuses on an error finding; a request's `strict` overrides it.
- **A contract that cannot be read is never captured again on its own.** It reports
  `load-contract-unreadable` and the version compiles live, unchecked; a reload with `strict=true`
  captures it again.
- **A check that cannot finish by the load's deadline** reports `load-check-incomplete` and keeps
  the input's verdict: a refused source stays refused until a check completes.
- **A query the warehouse rejects** because a column or table it read is gone starts a re-check of
  the version in the background, at most once a minute per version.
- **New metrics:** `publisher_source_refused_total` (label `queryClass`),
  `publisher_input_refused_handles`, `publisher_input_check_duration_seconds` (label `trigger`) and
  `publisher_input_check_incomplete_total`. Alert on `publisher_input_refused_handles` above 0.
- **A capture load** (`GET …?reload=true&strict=true`) is admitted like any load: under memory
  pressure it answers 503.
- **DuckDB 2.0.** An untyped `NULL` column, which DuckDB 2.0 reports as `"NULL"` and 1.x as
  `INTEGER`, compares as `INTEGER`, so a contract captured on 1.x holds on 2.0.
- **New settings.** `contractLargeColumns` (`PUBLISHER_CONTRACT_LARGE_COLUMNS`,
  `--contract-large-columns`, default 5000): the column count above which a contract warns
  `load-contract-large`. `contractLocationRoots` (`PUBLISHER_CONTRACT_LOCATION_ROOTS`,
  `--contract-location-roots`, default empty): the `gs://`, `s3://` or absolute-path roots a
  `contractLocation` may be under, besides the environment's package storage. Unset, nothing
  changes; a relative path, another scheme or a bucket with no `/` after it fails startup. See
  [configuration.md](configuration.md).

## 4. Check before you upgrade

1. **Find `#@ persist` lines on sources** (`grep -rn '#@ persist' --include='*.malloy'`), and run a
   dry-run publish (`POST …/packages?dryRun=true`) of each package that has one against a 0.25.0
   server (a preview started from the new release, not the running 0.24.x one, whose planner still
   reports the 0.24.x verdicts, `persist-not-materializable` among them): read its
   `materialize-*` warnings and serve verdicts before the upgrade, as
   [materialization-migration.md](materialization-migration.md#upgrading-to-0250-persist-on-a-source-is-materialize)
   describes.
2. **Find dashboards and alerts that filter materialization metrics on `kind` or `origin` `persist`**;
   a `#@ persist` source's metrics read `materialize`.
3. **Find clients that read `persist` from `BuildPlanEntry.origin` / `kind` or
   `SourceMaterialization.origin` / `kind`**, or match `persist-not-built`, `persist-invalid`,
   `persist-not-materializable` or `persist_companion_failed`, and move them to the values in
   section 2.
4. **Find BigQuery builds that read two dataset locations**: a dry-run publish against 0.25.0
   reports each under `*-not-built` with `cross_connection_location`, and it is answered live. To
   read the two sides in one database, declare an extract of each side and query the extracts (no
   stored table is built over an extract), and handle the new `RefusedSource.reason` value in
   clients that switch over it.
5. **Clients that advise users on a 503 `QUERY_RESOURCES_EXHAUSTED`** can branch on its new `cause`
   field (section 2); no client change is required.
6. **Find every `Host` the admin port** (`PUBLISHER_ADMIN_PORT`) **receives** other than `localhost`
   or a loopback address (behind a proxy that rewrites it, the rewritten name), and list their names,
   without a port or a trailing dot, in `admin.allowedHosts`
   ([section 3](#the-admin-listener)).
7. **Find DuckDB connections whose `setupSQL` begins a transaction** it does not end, where
   `PUBLISHER_ALLOW_DUCKDB_SETUP_SQL` is set, and end it ([section 3](#configuration-that-fails-at-load)).
8. **Find whether the memory governor is on**: `--memory-max-bytes` on the command line,
   `PUBLISHER_MEMORY_MAX_BYTES` (or the older `PUBLISHER_MAX_MEMORY_BYTES`) in the server's
   environment, or `memory.maxBytes` in `publisher.config.json`, nonzero. If it is, confirm the
   process runs under a restart policy, or set `memory.stuckExitAfterMs` to `0` there too, and give
   the container a `readinessProbe` on `/health/readiness`.
9. **Look for `materialize-extension-full-refresh` warnings that say "has the name of the parent's
   watermark but not its definition"** in a dry-run publish against a 0.25.0 server
   ([section 1](#an-incremental-extension-on-a-computed-watermark-of-its-parents-name-2486)); each names an
   extension that now rebuilds in full when its parent changes. Reseed each once after the upgrade:
   rows its deltas missed are not restored until a full rebuild. On a server that builds its own
   tables, `malloy-pub materialize --environment <env> --package <pkg> --source <name> --reseed`
   (which also rebuilds in full the incremental sources it is built over); a host sets
   `BuildInstruction.reseed` on that source alone.
10. **Read `/status` `inputFindings` before the upgrade, on a 0.25.0 preview** of each published
    package: every error finding there refuses its sources once 0.25.0 serves it. Restore the
    tables, or republish the versions, first; or start 0.25.0 with `refuseOnDrift=false` and turn
    it on once the list is empty. Make clients treat `409 SOURCE_REFUSED` as not retryable on
    another replica, as `EXTRACT_REFUSED` is not.
