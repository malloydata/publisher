<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.25.0

0.25.0 is a breaking minor: `#@ persist` on a source is read as `#(materialize)`, some
materialization values change, a few package shapes build, refuse or fail the load differently, and
Publisher runs on DuckDB 2.0.1 with DuckDB 2.0's own defaults, so some hand-written DuckDB SQL
answers differently ([DuckDB 2.0.1](#duckdb-201-2500)).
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
the full list. Each row cites the pull request that made it: #2363, #2395, #2452, #2459, #2482, #2485, #2486, #2492, #2493, #2494, #2495, #2498, #2500; and, since 0.24.0, #2472
(released in 0.24.1, and undone by #2500).

## 1. Package authors (models)

Nothing that loads on 0.24.x fails the load on 0.25.0, except these cases (see the `#@ persist` and
extracts tables below): two `#@ persist` sources that write one `name=` on a connection, which 0.24.x already refused
at publish; a source under a dot-directory (`.shared/…`) that a model reaches, written with both
`#@ persist` and `#(materialize)`, which now fails the load (`materialize-invalid`) as the same
declaration in a model's own file always did (remove one of the two annotations before upgrading;
see the `#@ persist` table below); a malformed `#(column)` note on an extract query's output field,
which now fails the load as the same note on a dimension always did (write `compare="exact"`, the
one value `compare=` accepts, or remove the note); and a note on the retired `#(dbt)` or `#(ingest)`
route, or a bare tag opening with the newly reserved word `pipeline` (`# pipeline …`), each of which
now fails the load (see [below](#dbt-and-ingest-are-retired-for-pipeline-2498)). Hand-written DuckDB
SQL can also answer differently, or be refused: see [DuckDB 2.0.1](#duckdb-201-2500) below.

### `#(dbt)` and `#(ingest)` are retired for `#(pipeline)` (#2498)

dbt and dlt share one reserved route, `#(pipeline)`, each tool by its own key. Nothing read either
retired route, so removing a note on one changes nothing a package does.

| Written | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| A note on `#(dbt)` or `#(ingest)`, anywhere, in any bracket and any case (`#(dbt) unique_id="…"`, `##(ingest) …`, `#[dbt]`, `#|(dbt)`, `#(DBT)`) | Loaded: a reserved route, read by nothing and not checked | **Stricter:** fails the load, `dbt-retired` or `ingest-retired`, with the rewrite `#(pipeline) dbt=…` or `#(pipeline) dlt=…` | Remove the note, or write it on `#(pipeline)`, which is reserved and read by nothing yet |
| A bare tag opening with `dbt` or `ingest` (`# dbt …`, `## ingest …`) | Failed the load, `dbt-invalid` or `ingest-invalid` | Fails the load, `dbt-retired` or `ingest-retired`, with the same rewrite | Rename the tag |
| A bracketed note on `#(pipeline)` | Read by nothing | Reserved: read by nothing and not checked | Nothing |
| A bare tag opening with `pipeline` (`# pipeline …`, `## pipeline …`) | Loaded: a render tag nothing reads | **Stricter:** fails the load, `pipeline-invalid`, as a bare tag named for any owned route does | Rename the tag |

### `#@ persist` on a source is `#(materialize)` (#2395)

A `#@ persist` on a source, bare or keyed, is read as the `#(materialize)` line it means, and every
`#(materialize)` rule applies to it. A `storage=` declaration is the exception: it is rewritten at
load into an extract, answered only from its copy, as on 0.24.x. A keyed line still warns `deprecated-persist-keys` and does not
fail the load. `#@ persist` on a view or a named query is unchanged.
[materialization-migration.md](materialization-migration.md#upgrading-to-0250-persist-on-a-source-is-materialize)
has the detail.

| Written | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| A query-shaped `#@ persist` source | Built by the persist leg | Built by the `#(materialize)` leg, at the same content address: nothing rebuilds, except in one shape [below](#one-rule-for-stored-bases-across-files-2495) | Nothing. Moving the line to `#(materialize)` rebuilds it once |
| A table-shaped `#@ persist` source (a filtered pass-through, a table with added fields, a source with a reference join) | Failed the load, `persist-not-materializable` | Builds | Nothing; remove the annotation if you did not want a table. To store a join's columns, write `#(materialize) inline=[…]`: `#@ persist inline=` still fails the load (`persist-unknown-key`) |
| A `#@ persist` source whose `#@ persist` extension inherits its given-reading `where:`, when the two do not write two different `name=`s: both bare, a keyed source with a bare extension, or one `name=` on both | Both refused, `inherited_where_with_given` | The source builds, its `where:` applied at read; the extension is still refused | Nothing |
| One bare `#@ persist` statement declaring a source and an extension that inherits its given-reading `where:` | The extension planned at the source's address, served from its table | The extension is refused (`inherited_where_with_given`, `materialize-not-built`) and answered live, with the same answers; the source keeps its address | Nothing; or give the extension its own declaration without the inherited `where:` |
| A source under a dot-directory (`.shared/…`) that a model reaches, written with both `#@ persist` and `#(materialize)` | Loaded with no finding | **Stricter:** fails the load (`materialize-invalid`), as the same declaration in a model's own file always did | Declare one or the other |
| Two `#@ persist` sources writing one `name=` on a connection | Refused at publish | Refused at load, `materialization-table-collision` | Give each source its own `name=` |
| A refusal of a `#@ persist` source (a given or gate in the build, `.sql()`, `@env.`, an empty `storage=`, a reserved `name=`) | `persist-not-built`, `persist-invalid` | `materialize-not-built`, `materialize-invalid`, same outcome | Nothing |
| A `#(rollup)` on a gated extension of a stored source that only inherits | Refused, `upstream_table_unusable` | Planned over the base's table, gate applied at read | Nothing |
| A query-shaped source whose own statement refines `#@ persist` sources inline (`pc is pb extend { join_one: pa … } -> { … }`) | Built over the `#@ persist` sources' tables | Recomputed from the warehouse, one rule with `#(materialize)`: it does not read the `#@ persist` sources' tables. That costs more compute, and its stored rows can differ from those tables' snapshot when the warehouse has changed since they were built. A query reads a `#@ persist` source's table only through a named source | Name the extension (`source: pbx is pb extend { join_one: pa … }`), then `pc is pbx -> { … }`: the query then reads `pb`'s table |
| A persisted view, named query or rollup over a query-shaped stored source, a join of two or more stored sources, or a stored base in another file | Refused under `#(materialize)` | Built over those tables, under either spelling, when the downstream's model imports each stored base's declaring file itself. A base reached only through another file's import is refused: see [the table below](#one-rule-for-stored-bases-across-files-2495) | Have the downstream read the stored base through its own model's import of the base's file: declare the refinement the downstream reads in that model (`import { orders } from "a.malloy"`, then `source: s is orders extend { … }`). Adding a direct import beside a refinement that another file defines does not rebind it: that downstream is still refused |

### One rule for stored bases across files (#2495)

A downstream (a persisted view, a named query, a rollup) over a stored base declared in another
file reads the base's table only when its own model imports that file; a base in the downstream's
own file needs no import. A stored source is planned only when its file exports it and is not under
a dot-directory. Each case below but one was planned on 0.24.x and is now refused or left
unplanned, and answered live: a query reads the current warehouse data, as for any source with no
table, so its answer can differ from a stored snapshot taken earlier. No table is built by
recomputing a stored base, and none reads a wrong table. The one other case rebuilds a table once,
with the same answers.

| Written | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| A persisted view, named query or rollup whose `#@ persist` base it reaches only through another file's refinement (`m.malloy` imports `b.malloy`, which extends `orders` from `a.malloy`) | Built over the base's table, through the files between | **Stricter:** refused, `upstream_table_unusable` ("only through another file's import"), and answered live, however many files are between, as a `#(materialize)` base always was | Declare the refinement the downstream reads in its own model, over its own import of the base's file (`import { orders } from "a.malloy"`) |
| A `#(rollup)` whose `#(materialize)` base it reaches only through another file's refinement | Built from its base's definition, recomputing the base from the warehouse | **Stricter:** refused, `upstream_table_unusable`, and answered live, as a persisted view there is | As above |
| A downstream that reads a stored base both through its own model's import of the base's file and through another file's refinement of it | Built over the base's table (under `#(materialize)`, the other file's refinement recomputed the base beside it) | **Stricter:** refused, `upstream_table_unusable`, and answered live | Read the base through one path: refine it in the downstream's own model |
| A stored source (`#@ persist` or `#(materialize)`) that its file's `export { … }` list leaves out | `#@ persist`: planned; `#(materialize)`: not built | **Stricter:** not planned under either spelling: refused, `generated_build_failed` ("its file's `export { … }` list leaves it out"), with a `materialize-not-built` warning, and answered live, as is an extension built over it | Add the source to the file's `export { … }` list |
| A stored source that shares its build (the same build SQL, another `name=`) with a source now refused or left unplanned: a keyed `#@ persist` extension that inherits a given-reading `where:`, a stored source its file's export list leaves out, one under a dot-directory | The source built at an address folded with that one's | **Rebuilds once:** the source moves to its own address (a source with no table is no member of its build's name fold). Its answers do not change | Nothing |
| A stored source (`#@ persist` or `#(materialize)`) under a dot-directory (`.shared/…`, `..shared/…`) that a model reaches | `#@ persist`: planned; `#(materialize)`: not planned on a server | **Stricter:** not planned under either spelling: a `materialize-not-built` warning ("its file is under a dot-directory"), and the source is answered live. An extension or a persisted view, named query or rollup over it is refused (`upstream_table_unusable`) and answered live, however many files are between; a query-shaped source over it is built from the warehouse. Its lines are still validated as a model's own are: deprecated keys and unparseable lines are reported, and a malformed line (both annotations on one source, an invalid key) fails the load | Move the file out of the dot-directory to store the source |

### An incremental extension on a computed watermark of its parent's name (#2486)

An incremental `#(materialize)` extension whose watermark has the name of its incremental parent's
was refreshed by a delta coordinated with the parent's. For a computed watermark that was decided by
name only, so an extension that computes the field another way could miss a late row. It now follows
the parent by delta only when it defines the watermark as the parent does.

| Written | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| An incremental extension whose computed watermark has its incremental parent's name, but which the extension defines differently: it declares the field again with another expression (`loaded_at is event_time` over the parent's `loaded_at is ingest_time`), or redefines a field, join or join key the watermark reads | Refreshed by delta from the parent's start, a value of the parent's column: the rows the parent restated were not re-read, and a late row below the extension's own start was missed | **Builds differently:** rebuilt in full over the parent's table whenever that table changed, with the package warning `materialize-extension-full-refresh` ("has the name of the parent's watermark but not its definition"). Its address is unchanged | Rows a delta already missed stay missing from its table until its next full rebuild, which runs the next time the parent's table changes. To recover them at once, rebuild it once with `reseed`. On a server that builds its own tables, run `malloy-pub materialize --environment <env> --package <pkg> --source <name> --reseed`: it also rebuilds in full the incremental sources the extension is built over, its parent among them (without `--source`, every incremental source in the package). A host that builds the package's tables sets `BuildInstruction.reseed` on that source alone; the CLI's local run is refused for a package bound to a host manifest. To refresh it by delta again, make its watermark read as the parent's does: inherit the watermark, and the fields and joins it reads, as the parent defines them, keeping any other computation under another name |
| An extension that inherits the parent's computed watermark unchanged, or declares it again with the same definition, or a watermark that is a plain column of the same name | Delta | Delta, unchanged | Nothing |

### A BigQuery build that reads two dataset locations (#2452)

| Written | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| A database `#(materialize)`, `#@ persist`, persisted view or query, or `#(rollup)` on BigQuery whose build reads datasets in two locations (a `US` table joined to an `EU` one) | Planned, then every build failed at the warehouse | Refused at plan under its `*-not-built` warning, `RefusedSource.reason` `cross_connection_location`, naming each location and its datasets; the source answers live. A location that cannot be read refuses nothing | To read the two sides in one database, declare an `#(extract)` of each side and query the extracts. No stored table is built over an extract (`extract_reader_stored`), so the refused build stays answered live |

### Extracts (#2494)

| Written | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| An extract whose origin cannot describe what its query reads (a missing table or column), with no generation bound at its address | Its declaring file failed to compile at the extract's own line: the load or publish failed (424), and every other extract in the package went unpublished with it | Refused alone: its readers compile against one stand-in column, `extract_refused`, and a reader that compiles against it answers 409 `EXTRACT_REFUSED` with `<origin> could not describe <q>: <the warehouse's error>` (one that names a column of the extract fails its own compile first); the file's other extracts publish and serve. A definition that names one of that extract's columns still fails its file's compile, and the load, as on 0.24.x ([extracts.md](extracts.md)) | Nothing. Create the table, or fix the query, then reload the package; a published version, which a reload answers unchanged, ships the fix as a new version: bump `version` in its `publisher.json` and publish it |
| A malformed `#(column)` note on an extract query's output field (`compare="bogus"`, a reserved value such as `compare="nocase"`, another key, or a note that does not parse) | Loaded: the note was not read, and nothing said so | **Stricter:** fails the load, as the same note on a dimension always did, with the `#(column)` check's code (`column-invalid`, `column-unknown-key`, `column-unparseable`) and wording, reported as the extract's declaration finding: `<file>:<line>: [column-invalid] #(extract) on <q>: …` | Write `compare="exact"`, the one value `compare=` accepts (`origin`, `nocase`, `noaccent`, `pad` and `icu.<locale>` are reserved and fail the load), or remove the note |

### DuckDB 2.0.1 (#2500)

The DuckDB engine moves from 1.5.5 to 2.0.1. Malloy's own queries are unchanged. What changes is
DuckDB SQL an author writes by hand: a `.sql()` source, a `connection.sql(...)` string, a raw SQL
query on a DuckDB or DuckLake connection, and a DuckDB connection's `setupSQL`. Publisher adopts
DuckDB 2.0's defaults rather than setting the 1.x behaviour back.

| Written | 0.24.x (DuckDB 1.5) | 0.25.0 (DuckDB 2.0) | What to do |
| --- | --- | --- | --- |
| `a ~ 'pattern'` (regular-expression match) | A full match: `'abc' ~ 'b'` is false | A partial match, as in Postgres: `'abc' ~ 'b'` is true | Anchor the pattern (`'^b$'`) where a full match is meant, or use `regexp_full_match(a, 'pattern')` |
| A single-arrow lambda, `list_transform(xs, x -> x + 1)` | Ran | Refused: `Binder Error: Deprecated lambda arrow (->) detected` | Write `lambda x: x + 1` |
| Integer division `//` or modulo `%` by zero, `1 // 0`, `1 % 0` | `NULL` | Refused: `Invalid Input Error: Division by zero in expression`. `/` by zero still answers `Infinity`, as before | Guard the divisor (`NULLIF(d, 0)`), or wrap the expression in `TRY(...)` |
| An untyped `NULL` (`SELECT NULL AS a`, `error(...)`) | Typed `INTEGER` | Its own type, `"NULL"`, which `DESCRIBE` and a schema read show as such. An extract stores such a column as `INTEGER`, as before | Cast it where a type matters (`NULL::VARCHAR`) |
| A row value with unnamed fields, `(1, 'a')` or `row(1, 'a')` | An unnamed `STRUCT`, read back as an object whose fields all have the empty name (`{"": "a"}`, losing all but the last) | A `TUPLE`, read back as an array (`[1, "a"]`) | Name the fields (`{'n': 1, 's': 'a'}`) where a struct is meant |
| A transaction in a materialization build's own SQL that hits a `Catalog Error` (a missing table) and goes on | The transaction stayed open, and its `COMMIT` committed | DuckDB 2.0 aborts the transaction; the build session refuses its `COMMIT` (`The build session's transaction was aborted by an earlier error and can only be rolled back`) and nothing is written | Do not rely on a statement failing inside a transaction |

## 2. API clients and hosts

### HTTP statuses and request shapes

| Request | 0.24.x | 0.25.0 | PR |
| --- | --- | --- | --- |
| An admin API request (`PUBLISHER_ADMIN_PORT`) whose `Host` is not `localhost`, an address in `127.0.0.0/8`, `[::1]` or a name in `admin.allowedHosts` (an empty `Host` and `0.0.0.0` included; the name is matched without its port, in any case, and with or without one trailing dot) | Answered | `403 HOST_NOT_ALLOWED`. One exception: a request to `/health*` (or `/metrics` on an admin-only process) with neither `Origin` nor `Sec-Fetch-Site` is answered when its `Host` is an IP literal, `0.0.0.0` included, as a probe or scrape by pod IP sends | #2459 |
| An admin API request whose `Host` passes the check above, carrying an `Origin` other than the listener's own, or a `Sec-Fetch-Site` other than `same-origin` or `none` (a browser page from another origin, such as a dev server on `localhost:3000`, or a browser request that carries an `Origin` from behind a TLS-terminating proxy) | Answered | `403 CROSS_ORIGIN_REFUSED`. A request with neither header, as `curl`, a script or a control plane sends, passes this check, but the `Host` check in the row above still applies to it | #2459 |
| An admin table `PUT` that replaces a table, or a load into one, when a materialization build marked the table as its own | Wrote the table, and the package then served what was written | `409 TABLE_OWNED_ELSEWHERE`, nothing written; the message names the package that built it. Write another table. To remove the build's table, follow [Dropping a run's tables](materialization.md#dropping-a-runs-tables) on the serving API, not the admin API's table `DELETE`: its drop route refuses while a run still uses the table, but it sees only this server, so rule out other servers and readers first | #2459 |
| An admin `POST /catalogs` that loses a race to create the same DuckLake catalog (two creates of one name at once, on one server or several) | `409 CATALOG_EXISTS`, when DuckLake's own create failed | `409 CATALOG_EXISTS`, always: creates of one name are serialized by a Postgres advisory lock on the catalog database, and the one that finds it held or the catalog there is refused. DuckDB 2.0's DuckLake no longer fails the slower create (duckdb/ducklake#1595); it would have opened the other's catalog | #2500 |
| A query on a DuckDB connection whose instance died of a fatal error while it held an attached catalog (a DuckLake, a Postgres or other `ATTACH`, a MotherDuck open) | `503 CONNECTION_UNRECOVERABLE` until a restart for a file-backed connection, or past four such deaths | `503 CONNECTION_REPLACING` (retry), then answered: the instance is closed and the connection reopens, as a plain DuckDB file's always did | #2500 |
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
| The `incremental-merge-key-not-unique` package warning | Held in the memory of the server that ran the build: another replica, or the same server after a restart, did not show it | Read from the bound manifest's `mergeKeyNotUnique`, so every replica that binds the version's manifest shows it, and a restart keeps it; a run that does not build the source carries the field (unless the host's reference carries another `builtAt`, another table or connection, or a `ledger` whose `advancedBy` is missing or differs), and one whose check finds the key held clears it; under a host, a replica's warning changes when the host binds the run's manifest. Its code, wording and shape are unchanged. `incremental-check-failed` is still held in the building server's memory | Nothing. A host that stores and serves manifests passes `mergeKeyNotUnique` (and `lateRows`) through exactly as Publisher wrote them, or the warning is absent wherever it binds them. In the v1 spec neither is read-only, so a v1 external manifest carries both | #2492 |
| `cause` on a 503 `QUERY_RESOURCES_EXHAUSTED` body (REST), and in an MCP tool error's `details` | Absent: the one reason covered both a query that ran out of memory and one whose spill to disk a package sandbox refused | `memory` (DuckDB ran out of the memory available to the query, which the queries on one instance share, so a query that fits alone can get it; also when a spill outgrew the space it may use) or `spill_refused` (the query needed to spill to disk, and a package's sandboxed DuckDB may not), a stable set | Nothing required. A client that advises its user can branch on it. For either cause, retrying unchanged succeeds only if other queries were holding the memory (for a `memory` from a spill that outgrew its temp space, the spill space); otherwise narrow the query or ask the operator to raise the limit the message names | #2485 |
| `RefusedSource.reason` | No `cross_connection_location` | `cross_connection_location`: a BigQuery build whose reads span two dataset locations (section 1) | A client that switches over the reason handles the new value | #2452 |
| A publish's answer and its dry run (`POST …/packages`) | No input contract | Additive: `inferredContracts`, `inputs` (each with `findings`) and, from a load that captured one, `contract` (`contractsMalloy` and `schema`, the machine form). See [inputs.md](inputs.md) | Nothing | #2452 |
| `/status` | No `inputFindings` | `inputFindings`: each loaded version's binding-check findings (`load-type-field-*`, `load-table-*`, `load-connection-unavailable`, `load-contract-large`), reported only: in this release nothing is refused | Nothing; watch it for a version whose inputs drifted | #2452 |
| `LoadFinding.severity`, and the finding `load-input-columns-added` (on `/status` `inputFindings`, and on each input's `findings` in a publish answer that loads against a kept contract) | `error` or `warn`; a column added to a table or query after publish is reported nowhere | A third value, `info`, carried by `load-input-columns-added`: a table or `.sql()` query an inferred contract reads gained columns since the contract was captured; never for a declared contract (`virtual('h')::T` or `table('t')::T`). It refuses nothing. On the publish answer `detail.columnsAdded` names the columns; `/status` carries the code without `detail`, as for every finding. A reload of a published version answers it unchanged, with no findings | A client that switches over `severity` handles `info`. A host that sees the finding publishes a new version that captures its own contract, which takes the columns in: a publish naming the old version's `contractLocation` reuses that contract and keeps reporting them. In this release a load compiles live, so a source that exposes every column may already answer for one | #2499 |
| `contractLocation` on a publish body, a manifest bind (`PUT …/versions/{v}/manifest`) and a reload (`GET …/packages/{pkg}?reload=true`); `strict=true` on a reload | Not accepted | Accepted: where a host keeps a version's contract, read in place of a capture; `?reload=true&strict=true` is the one-time capture load of a version with no contract. A location must be under the environment's package storage or a `contractLocationRoots` root, or the request is a 400 | A host that keeps contracts stores the `contract` a capturing load returns and names it as `contractLocation`; nothing otherwise | #2452 |
| `materializationSummary` (a dry run, a reload, `GET …/packages/{packageName}/status` and its `/status` digest), a dry run's `buildPlan` and `serveVerdicts`, for a package's `#(extract)`s | No extract item; a package whose only stored sources are extracts had a null summary and no `buildPlan` on its dry run | Each extract is an item, `kind` `extract` and `tier` `extract` (new enum values on `MaterializationItem` and the digest's `notServed`); the dry run answers the served build plan, its extracts' entries included (but no `buildPlan` at all when the persist plan could not be derived, even with extracts planned), and a serve verdict, `tier` and `origin` `extract`, per extract its load did not refuse | A client with a closed enum for `MaterializationItem.kind` or `tier` accepts `extract`. **A package with stored sources and extracts:** `materializationSummary.counts`, and the `/status` digest's `counts`, `notServed` and `hiddenNotServed`, now count its extracts too (an extract awaiting its build, or refused, is in `notServed`), so a host that gates on those counts or on `notServed` being empty sees them change on upgrade: filter `notServed` on `kind` `extract` to keep its old view. `counts` (one number per state) and `hiddenNotServed` (a number) carry no breakdown by kind, so they cannot be filtered: a gate on them must allow for the package's extracts (a hidden extract awaiting its build raises `hiddenNotServed`). No existing field changes shape | #2494 |
| The `extract-refused` package warning, in a publish's answer, its dry run, a reload and the package's `warnings` | Absent: an extract refused at load (a column whose type no DuckDB type holds, such as `GEOGRAPHY`, `extract-type-unmapped`) showed only on `/status` and its build plan entry's `refusal` | One per refused extract, `warn`, `model` its file, `subject` its query, `reason` the refusal's code in snake_case (`extract_type_unmapped`), the message naming the code and the refusal's message, with the column and its type | Nothing required. A client that lists a publish's problems can show it | #2494 |

## 3. Operators

### Configuration that fails at load

| Configured | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| An `admin.allowedHosts` entry that is not a hostname, an IPv4 address or a bracketed IPv6 address (a scheme, port or path, a leading `.` or `*`, or a trailing dot) | — (new setting) | Startup fails | Write each entry as a bare name or address | #2459 |
| A DuckDB connection whose `setupSQL` leaves a transaction open (a `BEGIN` without a matching `COMMIT` or `ROLLBACK`); only where `PUBLISHER_ALLOW_DUCKDB_SETUP_SQL` is set | 0.24.0: opened, and held the transaction for the connection's whole life. 0.24.1: refused, `The setupSQL of DuckDB connection "<name>" leaves a transaction open` | Opens again, and holds the transaction for the connection's life, as on 0.24.0. The refusal guarded a DuckDB 1.5 abort that 2.0 fixed (duckdb/duckdb#26869) | Nothing; end every transaction the `setupSQL` begins if you did not mean to hold one | #2472, #2500 |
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
  metrics read `materialize`. Update dashboards and alerts that filter on `persist` (#2395). The
  `code` label of `publisher_materialization_plan_findings_total` no longer takes the value
  `fold_siblings_unplanned`: the name fold it reported on is gone, so nothing produces it (#2495).
  Remove it from any alert that matches it.
- **Rebuilds.** None on upgrade: a query-shaped `#@ persist` source keeps its content address, and
  a bound table keeps serving (#2395). The one exception: a source that shares its build with a source now refused or left unplanned (a keyed extension under another `name=` that inherits a given-reading `where:`, a source its file's export list leaves out, one under a dot-directory) may move to its own address and rebuild once, with the same answers (#2495). Two `#@ persist` sources with the same build and two `name=`s shared a name fold; when one of them is now refused or not planned, the other is no longer folded with it. A source
  that had no table before (a table-shaped one, or one whose extension was refused with it, in the
  shapes listed in section 1) is built for the first time on the next run. Moving a line to
  `#(materialize)` rebuilds that source once.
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

### DuckDB 2.0.1 (#2500)

| What | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| DuckDB engine | 1.5.5 | 2.0.1, in the server and the Docker image's CLI | Nothing |
| Extension directory | `~/.duckdb/extensions/v1.5.5/` | `~/.duckdb/extensions/v2.0.1/`. The image bakes its extensions there | A deployment that pre-installs extensions or mirrors them (`extensionFetchPolicy`, an offline host) installs the v2.0.1 builds before upgrading; the v1.5.5 directory is no longer read |
| Async I/O threads | DuckDB 1.5 had none | DuckDB 2.0 starts an async I/O pool per instance, four per CPU by default (72 on an 18-core host). Publisher caps it at each instance's `threads` (`duckdb.threads`, `4` or fewer by default), so that setting bounds both; measured on 2.0.1, an instance that reads a Parquet file grows the process by about 3 threads capped, against about 73 at DuckDB's default. Under `duckdb.threads=off` both stay at DuckDB's defaults | Count both into the thread budget (`pids.max`) when you raise `duckdb.threads`, or set it `off` |
| Abandoned DuckDB instances | Every fatal error on an instance that had attached a catalog abandoned it (`publisher_duckdb_instance_abandons_total{cause="catalog"}`) | Such an instance is closed and its connection reopens. An instance is still abandoned when a disconnect or close of it fails (`failed_disconnect`, `failed_close`), with the same cap of four and hold-down; the `catalog` cause is gone | Drop alerts or dashboards that filter on `cause="catalog"` |
| Log codes | `duckdb_stream_drain_incomplete` | Removed: a stream cut short now closes its DuckDB result outright | Drop alerts on it |

### Rollback to 0.24.x

0.25.0 writes its own DuckDB files in a format DuckDB 1.5 still reads, for this release only:
`storage_compatibility_version` is pinned to `v1.5.0` on `publisher.db` and on every DuckDB instance
Publisher opens for a connection, so a 0.24.x server (DuckDB 1.5) opens them after a rollback
(storage version 68; DuckDB 2.0's own default writes 999, which 1.5.5 refuses). A file an instance
`ATTACH`es takes the pin too. Not covered:

- **A DuckLake catalog kept in a DuckDB file** (a `ducklake:` path to a local `.ducklake` file) that
  0.25.0 has written to: the DuckLake extension opens the file itself, outside the pin, and once
  0.25.0 writes to it 0.24.x refuses it (`cannot initialize database with storage version 7 - which
  is lower than what the database itself uses (69)`). One 0.25.0 has only read stays openable.
- **A DuckLake catalog 0.25.0 creates** (an admin `POST /catalogs`, or a first build into a
  destination with no catalog yet) is created at DuckLake catalog format 1.1, which 0.24.x's DuckLake
  (format 1.0) does not attach.

**An existing catalog is not upgraded.** A catalog 0.24.x created stays at DuckLake format 1.0 when
0.25.0 attaches it, reads it and writes to it: 0.25.0 never migrates it, on attach or on write (and
Publisher never passes `AUTOMATIC_MIGRATION`). Measured with DuckDB 1.5.5 and 2.0.1 on both kinds:
a Postgres-backed catalog that 0.25.0 wrote to (rows and a new table) still attaches under 0.24.x,
which reads everything 0.25.0 wrote; a DuckDB-file catalog stays at format 1.0 too, but its file
falls under the first item above.
- **A file a `setupSQL` or a `.sql()` creates with its own `STORAGE_VERSION`**, or after
  `SET storage_compatibility_version`.

So before relying on a rollback, keep 0.25.0 from creating DuckLake catalogs and from writing to a
DuckDB-file catalog, or be ready to recreate them. A later release drops the pin and adopts DuckDB's `latest`.

### Input contracts (#2452)

- **Storage.** Migration `0022_version_contracts` adds the `version_contracts` table to
  `publisher.db`; a standalone server keeps each published version's captured contract there. The
  migration is compatible with 0.24.x, which ignores the table.
- **More catalog reads per load.** A version's first load reads each table's native types from
  its catalog to capture its contract; each later load reads its inputs again, fresh, for the
  binding check. Those reads are the check's own: they never change what a load compiles or plans.
- **A package over 5000 columns warns.** A version whose inferred contract holds more columns than
  `contractLargeColumns` (5000 by default) now carries the `load-contract-large` warning, which
  fails `check` under `--check-fail-on-warnings`. Raise the setting, or narrow what the package
  reads.
- **A host-owned version with no contract compiles live** and is not checked until the host runs
  its one-time capture load (`GET …/packages/{pkg}?reload=true&strict=true`) and names the
  contract it returns as `contractLocation`.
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
   `PUBLISHER_ALLOW_DUCKDB_SETUP_SQL` is set: 0.24.1 refused them and 0.25.0 opens them again,
   holding the transaction ([section 3](#configuration-that-fails-at-load)).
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
10. **Find notes on `#(dbt)` or `#(ingest)`, and bare tags opening with `dbt`, `ingest` or
    `pipeline`**, in every bracket and block form
    (`grep -rniE '##?\|?[[({<](dbt|ingest)[])}>]|##?\|? *(dbt|ingest|pipeline)\b' --include='*.malloy' --include='*.malloynb'`; `-i`, since `#(DBT)` fails too).
    Remove a `#(dbt)` or `#(ingest)` note or move it to `#(pipeline)`, rename a bare tag, and run a
    dry-run publish (`POST …/packages?dryRun=true`) against a 0.25.0 server before the cutover
    ([section 1](#dbt-and-ingest-are-retired-for-pipeline-2498)).
11. **Find `~`, single-arrow lambdas (`x -> …`) and integer `//` or `%` by a divisor that can be
   zero** in hand-written DuckDB SQL (`.sql()`, raw queries, `setupSQL`), and rewrite them as
   [DuckDB 2.0.1](#duckdb-201-2500) says.
12. **Re-bake or re-mirror DuckDB extensions for v2.0.1** where the server cannot fetch them.
13. **Check the thread budget** where `duckdb.threads` is raised: each instance now runs up to twice
    that many threads.
14. **Decide the rollback plan for DuckLake catalogs** ([Rollback to 0.24.x](#rollback-to-024x))
    before 0.25.0 creates any.
