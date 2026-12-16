<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.25

0.25.0 is a breaking minor: `#@ persist` on a source is read as `#(materialize)`, some
materialization values change, a few package shapes build, refuse or fail the load differently,
`#(dbt)` and `#(ingest)` are retired for `#(pipeline)`, a timed-out query answers `504` where it
answered a late `200`, the admin listener refuses `Host`s it does not list and cross-origin
browsers, a memory governor stuck on native memory now restarts the process, a published version's inputs
are held to its contract (a drifted input refuses its sources), Postgres and SQL Server sessions
are budgeted per database, with new statuses and settings, and every DuckDB instance has a memory limit by default.
0.25.1 is a patch, and it carries breaking changes too. They ship in a patch on purpose: each is a
fix a host needs to run 0.25 safely (one closes a read that applied none of a package's gates), so
none waits for the next minor. Every 0.25.1 change is marked (0.25.1) where it appears, and
[the list below](#what-0250-and-0251-include) names the pull requests. Upgrading from 0.24.x
straight to 0.25.1, read every row, 0.25.0's and 0.25.1's.
This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, materialization values and response fields.
3. [Operators](#3-operators): configuration and startup, new metrics, the query cancellation
   metric, the admin listener, Postgres and SQL Server sessions, materialization metrics and rebuilds, the memory
   governor, input contracts, and the DuckDB memory defaults.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## What 0.25.0 and 0.25.1 include

Every change below shipped in 0.25.0 unless marked (0.25.1), (0.25.2), (0.25.4) or (0.25.5). Each row cites the pull request that
made it. In 0.25.0: #2285, #2288, #2290, #2363, #2395, #2452, #2453, #2459, #2461, #2468, #2479,
#2480, #2482, #2483, #2485, #2486, #2492, #2493, #2494, #2495, #2498, #2499, #2501, #2503, #2504,
#2505, #2506, #2507, #2528 and #2534. In the 0.25.1 patch: #2473, #2517, #2518, #2535, #2537, #2541, #2559, #2561, #2563, #2565 and
#2566. In the 0.25.2 patch: #2569. In the 0.25.4 patch: #2589. In the 0.25.5 patch: #2591. Two rows
were released before 0.25.0 and matter only when upgrading from an older release: #2428 (0.24.0,
for an upgrade from 0.23.x) and #2472 (0.24.1, for an upgrade from 0.24.0). Until the release, the
[Next release](https://github.com/malloydata/publisher/issues/2227) issue lists every merged
change, including those that need no action.

## 1. Package authors (models)

Nothing that loads on 0.24.x fails the load on 0.25.0, except these cases: two `#@ persist` sources
that write one `name=` on a connection, which 0.24.x already refused at publish; a source under a
dot-directory (`.shared/…`) that a model reaches, written with both `#@ persist` and
`#(materialize)` (`materialize-invalid`, as the same declaration in a model's own file always did;
remove one of the two annotations before upgrading); a malformed `#(column)` note on an extract
query's output field ([Extracts](#extracts-2494)); and a note on the retired `#(dbt)` or `#(ingest)`
route, or a bare tag opening with the newly reserved word `pipeline` (`# pipeline …`), or a bare tag
named for any owned route in a view's or query's stage (a renderer tag there, such as
`# column { width=3 }`, still loads)
([below](#dbt-and-ingest-are-retired-for-pipeline-2498)). On the operator side, a DuckDB
connection whose attached Postgres database does not fit its database's session cap is refused at
load ([Postgres sessions](#postgres-sessions-2461)). 0.25.1 refuses model text that reads another
package's extracts or a storage destination's tables by name: a `.table()` fails the load, a
`.sql()` its compile, and a `sql_*` expression each query. An environment whose storage
destination builds into a managed connection's `main` warns in 0.25.1
(`destination-builds-into-main`): that destination's tables in `main`, its extracts and stored
tables, are not protected from other packages' model text. It fails to load from 0.26.0
([below](#model-text-reads-only-its-own-packages-extracts-0251)).

On a server with `duckdb.memoryLimit` unset, every DuckDB instance now has a derived memory limit (at
least `128MiB`), and that includes a connection's `setupSQL` and the schema reads a package load
makes. A setup that builds a large table, or a load that reads a large file, can fail with a DuckDB
out-of-memory error where it ran before. Set `duckdb.memoryLimit` higher, or `off`, for such a
server ([Defaults that changed](#defaults-that-changed), #2483).

### `#(dbt)` and `#(ingest)` are retired for `#(pipeline)` (#2498)

dbt and dlt share one reserved route, `#(pipeline)`, each tool by its own key. Nothing read either
retired route, so removing a note on one changes nothing a package does.

| Written | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| A note on `#(dbt)` or `#(ingest)`, anywhere, in any bracket and any case (`#(dbt) unique_id="…"`, `##(ingest) …`, `#[dbt]`, `#\|(dbt)`, `#(DBT)`) | Loaded: a reserved route, read by nothing and not checked | **Stricter:** fails the load, `dbt-retired` or `ingest-retired`, with the rewrite `#(pipeline) dbt=…` or `#(pipeline) dlt=…` | Remove the note, or write it on `#(pipeline)`, which is reserved and read by nothing yet |
| A bare tag opening with `dbt` or `ingest` (`# dbt …`, `## ingest …`) | Failed the load, `dbt-invalid` or `ingest-invalid` | Fails the load, `dbt-retired` or `ingest-retired`, with the same rewrite | Rename the tag |
| A bracketed note on `#(pipeline)` | Read by nothing | Reserved: read by nothing and not checked | Nothing |
| A near miss of a route: `#(pipline)`, or of a retired one (`#(dbtt)`, `#(ingests)`) | `#(pipline)` loaded with no finding; `#(dbtt)` and `#(ingests)` warned as near misses of `#(dbt)` and `#(ingest)` | Warns `annotation-near-miss`, pointing at `#(pipeline)` | Fix the spelling |
| A `-key` then `key=` pair on a reserved or retired route (`#(pipeline)`, `#(test)`, `#(contract)`) | Warned `annotation-deleted-key-reset` | No warning: a reserved route's notes are never checked | Nothing |
| A bare tag opening with `pipeline` (`# pipeline …`, `## pipeline …`) | Loaded: a render tag nothing reads | **Stricter:** fails the load, `pipeline-invalid`, as a bare tag named for any owned route does | Rename the tag |
| A bare tag named for any owned route (`# doc …`, `# test …`, `# dbt …`, `# preaggregate …`) above a field in a view's or a query's stage (`view: v is { # doc x … group_by: a }`) | Loaded: not checked there | **Stricter:** fails the load with the code it already had on a source or a field (`doc-invalid`, `test-invalid`, `dbt-retired`, `rollup-invalid`, …) (#2504) | Rename the tag, or write the bracketed route it was reaching for; for `# dbt`, whose route is retired, that is `#(pipeline) dbt=…` |

(0.25.1) No model is validated differently because of the new load deadline (#2473), but a load
that took longer than four minutes on 0.25.0 and earlier, counting its fetch and its waits for the
package's lock and for a worker, now fails with 504 `PACKAGE_LOAD_TIMEOUT` at the default
`packageLoad.timeoutMs`: raise the setting for such a package ([section 3](#package-loads-0251)).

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
| A persisted view, named query or rollup over a query-shaped stored source, a join of two or more stored sources, or a stored base in another file | Refused under `#(materialize)` | Built over those tables, under either spelling, when the downstream's model imports each stored base's declaring file itself. A base reached only through another file's import is refused: see [the table below](#one-rule-for-stored-bases-across-files-2495). So is a join of two stored sources that [share one build but are placed apart by `name=`](#two-stored-sources-of-one-build-placed-apart-by-name-2479) | Have the downstream read the stored base through its own model's import of the base's file: declare the refinement the downstream reads in that model (`import { orders } from "a.malloy"`, then `source: s is orders extend { … }`). Adding a direct import beside a refinement that another file defines does not rebind it: that downstream is still refused |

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
| A stored source (`#@ persist` or `#(materialize)`) under a dot-directory (`.shared/…`, `..shared/…`) that a model reaches | `#@ persist`: planned; `#(materialize)`: not planned on a server | **Stricter:** not planned under either spelling: a `materialize-not-built` warning ("its file is under a dot-directory"), and the source is answered live. An extension or a persisted view, named query or rollup over it is refused (`upstream_table_unusable`) and answered live, however many files are between; a query-shaped source over it is built from the warehouse. Its lines are still validated as a model's own are: deprecated keys and unparseable lines are reported, and a malformed line fails the load: an invalid key, or both annotations on one source (the `#@ persist` table above) | Move the file out of the dot-directory to store the source |

### Two stored sources of one build, placed apart by `name=` (#2479)

Two stored sources whose builds are the same SQL, stored as two tables because each writes its own
`name=`, share the one key a build reads a table by, so a build over a join of them could read one
of the two tables in both places.

| Written | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| A persisted view, named query or rollup over a source that joins two stored sources built by the same SQL and placed apart by `name=` (`a` and `b`, both `raw -> { select: k, v }`, with `name="t_a"` and `name="t_b"`) | `#(materialize)`: refused, as every downstream over a join of stored sources was. `#@ persist`: built, and its build could read one of the two tables, possibly the older, in both places | **Stricter:** refused, `upstream_table_unusable`, naming both sources, and answered live, under either spelling. No content address changes | Give the two sources one `name=`, or none: they are then one table, and the downstream builds over it |

### A rollup reads only the stored sources its SQL reads (#2480)

A `#(rollup)` built over stored tables records as its upstreams, and needs, only the stored sources
its build SQL reads. A stored source its base declares (a join, say) that no field of the rollup's
build reads is no longer one of them. A source the build reads only through its base's `where:` is
still one. The rollup's own content address does not move: it is computed from its rows' SQL, which
a join no field reads leaves unchanged, so a rollup table built on 0.24.x keeps serving.

| Written | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| A rollup over a source that joins a stored source none of its grain, measures or `where:` reads (`source: both is orders extend { join_one: r is regions on … }` with `#(rollup) grain=["cat"]`) | `regions` an upstream of the rollup: the rollup waited on `regions`' table, was rebuilt when `regions` was, and was refused when `regions`' table was missing (or a host's manifest did not carry it) | `orders` its only upstream: the rollup is built from `orders`' table whether or not `regions` has one, and a plan edge, `builtFrom` and the tables a host must carry name `orders` alone | Nothing |
| A host that reads a rollup's plan edges or `builtFrom` to decide what to build or carry | Named every stored source the rollup's base declares | Names only the stored sources its build SQL reads | Nothing, unless the host relied on an unread source being listed |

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
| The origin of an `#(extract)` cannot be described (its table is dropped) | Its file failed to compile on a restart, taking its other sources with it | With a generation bound, the extract keeps serving it, with a package warning naming the finding. With none bound, only the extract's readers are refused (`409 SOURCE_REFUSED`, `detail.legacyReason` `EXTRACT_REFUSED`). Either way the file compiles from the version's contract, even a definition that names one of the extract's columns, and its other sources serve | Restore the origin, or republish |
| A query reads none of the changed columns of a refused source (`count()`) | Answered | Refused: refusal is whole-source, never per field | Nothing |

A standalone version published before 0.25.0 has its contract captured on its first load, from the
tables as they are then. A host-owned version compiles live, unchecked, until its host runs the
one-time capture load and names the contract it returns as `contractLocation` (below).

### A published model file that no longer compiles (#2503)

| Change after publish | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| A model file of a published version does not compile when the version is loaded with no copy of it serving (a placement, a restart, a manifest bind's load), say after a Malloy upgrade | The version failed to load; none of it served | That file is refused (`load-model-refused`), and every file that imports it (`load-import-refused`): queries against them answer `409 MODEL_REFUSED` with the compile error in `finding`. The rest of the version serves. A reload with a copy serving keeps serving that copy, as before | Publish a version whose files compile |
| The version's `index.malloy` does not compile on such a load | As above | **Stricter in what it says, same outcome:** the version is refused whole, `422 VERSION_LOAD_REFUSED`, with `load-curation-refused` in `inputFindings` | As above |
| A publish whose file does not compile | Failed | Fails, unchanged | Fix the file |

### Stored tables under the binding contract (#2503)

A stored table (`#(materialize)`, `#@ persist`, a rollup, a persisted view or query, an extract)
now has three states: fresh within its `freshness.window`, stale from the window to its bound, and
expired past the bound. The bound is the declaration's `freshness.max=`, or twice its declared window when
it declares none; on 0.25.0 a host may tighten it, but neither a host's wider window nor a manifest
entry with no window loosens it (#2503). From 0.25.1 the declaration alone decides the window, the
fallback and the bound: a build manifest gives a table only its `dataAsOf`
([section 2](#the-declaration-alone-decides-freshness-0251)). Within the bound the table serves, marked stale past the window; past it, the
source answers per its `freshness.fallback`. See [inputs.md §5](inputs.md#5-serving-and-refusal)
and [freshness.md](freshness.md).

| Written or found | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| A stored table past its `freshness.window`, `fallback="live"` or none | Answered live at once | **Still served** from its table until twice the window (or its `freshness.max=`), marked `stale: true` on the path report's `servedBy` and in the access record; answered live past that | Nothing; declare `freshness.max=` to bound it tighter |
| `freshness.fallback="stale_ok"` | Served the stale table however old | **Retired:** still loads, read as `refuse` past the bound, with the load warning `freshness-stale-ok-retired`; within the bound it serves stale as before | Write `freshness.fallback="refuse"`, or remove it to answer live past the bound |
| `freshness.fallback="refuse"` | Failed the load | New: whenever no stored table of it serves, the source, every source that extends or joins it, and every query a `refuse` rollup, persisted view or named query covers, answers `409 SOURCE_REFUSED`, never live: `load-table-unbuilt` before its first build, `load-table-withdrawn` after its table is taken out for drift or an incompatibility, `load-table-expired` past the bound; a store failure under it is never retried on the warehouse, a rollup over such a base included | Use it for a source whose live query costs too much |
| A table two or more sources share (the same SQL, or an extension served through its base's table) where one declares `freshness.fallback="refuse"` (or `stale_ok`) and another `live` or none | `stale_ok` held only when every source said so, so the table answered live | **Stricter:** the strictest fallback wins: the table is stamped `refuse`, and every source on it is refused (`SOURCE_REFUSED`) when no stored table of it serves | Declare the same fallback on every source of a shared table, or give the `live` one its own table |
| `freshness.max=` on `#(materialize)`, `#@ persist`, `#(rollup)` or a persisted view or query | Failed the load (`*-unknown-key`) | New: the table's bound, from its own declaration only (never inherited from the model file or the package); one shorter than the window fails the load. A table shared by several sources takes the narrowest bound, counting twice the window of a source that declares no max (#2503) | Nothing |
| `#(extract)` with a window and no `freshness.max=` | Never expired | **[breaking] Expires** at twice its window, by the same rule as every stored table: past it, its readers answer `409 SOURCE_REFUSED` with `load-table-expired` | Declare `freshness.max=` to choose its bound, or build it within twice its window |
| A stored table whose upstream changed since its build, or could not be read, after a reload or publish that kept the package serving | Answered live (`upstream_altered` / `upstream_unread` serve verdicts and path-report skips) | **Keeps serving** within its bound; a rebuild over the changed upstream fails. The `model-recompile-failed` warning names the file, its sources and the compile error | Rebuild once the model compiles again |
| A stored table within its bound whose upstream input is refused (`SOURCE_REFUSED`) | Refused with the upstream | **Serves** from its table; past the bound, `live` answers live only over a bound upstream, and is refused otherwise | Nothing |
| A `#(rollup)` past its window | Skipped (`rollup_stale`): the query fell to the base | Answers within its bound. Past it, a query the rollup covers falls to the base under `live`, and under `refuse` is refused (`409 SOURCE_REFUSED`, `load-table-expired`); a query it does not cover goes to the base, which follows its own fallback | Nothing |
| The `*_stale` decline codes (`rollup_stale`, `view_stale`, `query_stale`, `served_copy_stale`), the serve verdict's `stale` reason and the path report's `STALE` skip reason | Meant past the table's `freshness.window` | **[breaking] Mean past its bound** (its `freshness.max=`, or twice its window): a table between its window and its bound serves, marked `stale: true` on the path report, and is never declined. The metric `publisher_materialization_pin_excluded_total{reason}` reads `expired` where it read `stale` | Read a `*_stale` code as "past the bound"; read `servedBy.stale` for a table served past its window. Move dashboards and alerts on `pin_excluded{reason="stale"}` to `reason="expired"` |

**Rolling back.** A 0.24.x server rejects a build manifest that a 0.25.0 run wrote when any entry
carries `freshnessFallback: "refuse"`. A 0.25.1 run writes no `freshnessWindowSeconds` or
`freshnessFallback` on its entries (#2537, 0.25.1), so a 0.24.x server that binds its manifest
reads every table as never stale. Don't point a 0.24.x reader at a manifest written by a 0.25
run. To roll back, serve from a manifest a 0.24.x run wrote, or rebuild under 0.24.x. Also, on
0.24.x:

- **A manifest bind on the load path that fails serves the whole version live.** This covers a
  restart, a lazy load or a reload whose manifest cannot be read or is refused by 0.24.x's
  validator. The version reports `bind_failed`, and the bind is retried only after a transient
  database error. So check `/status` for `bind_failed` after the rollback and re-send each
  manifest.
- **A model that declares `freshness.fallback="refuse"`, or `freshness.max=` on a stored table
  (`#(materialize)`, `#@ persist`, `#(rollup)`, a persisted view or query), fails to load.** On
  those routes 0.24.x knows only `freshness.window=` and the fallbacks `live` and `stale_ok`.
  `freshness.max=` on `#(extract)` already loaded on 0.24.1. Every package that
  adopted the new keys is down on 0.24.x until they are removed.
- **A manifest bind that carries `contractLocation` or `bindingRecord` answers 400**, and nothing is
  bound. A publish silently drops both fields. 0.24.x reports no `appliedGeneration`, so a host that
  gates routing on it never routes to a rolled-back worker.

### A BigQuery build that reads two dataset locations (#2452)

| Written | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| A database `#(materialize)`, `#@ persist`, persisted view or query, or `#(rollup)` on BigQuery whose build reads datasets in two locations (a `US` table joined to an `EU` one) | Planned, then every build failed at the warehouse | Refused at plan under its `*-not-built` warning, `RefusedSource.reason` `cross_connection_location`, naming each location and its datasets; the source answers live. A location that cannot be read refuses nothing | To read the two sides in one database, declare an `#(extract)` of each side and query the extracts. No stored table is built over an extract (`extract_reader_stored`), so the refused build stays answered live |

### A build over a joined stored source (#2503)

| Written | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| A `#(materialize)` source whose build reads a join (`inline=`, or a `where:` through it) to a source in the same file that is itself `#(materialize)` or `#@ persist` | The build recomputed the joined source from its origin | **Builds differently:** the build reads the joined source's table, runs after it, and its address moves once (one rebuild). A later change to the joined source's build moves it again. A join the build does not read is unchanged. Its inlined `join_one` uniqueness check reads that same table, on a host-driven run as on an auto-run, so a key the table holds twice fails the build and one only the origin holds twice does not. A joined source declared in another file, or one that is a pair table, is still read from its origin | Nothing |
| `#(materialize)` sources whose builds read each other's tables in a cycle, through the parents they extend and the stored sources they join | Planned; the build order was the warehouse planner's | **Stricter:** each source on the cycle is refused at plan (`materialize-not-built`, `RefusedSource.reason` `stored_join_cycle`, the message listing the cycle) and answered live | Drop `#(materialize)` from one source on the cycle, or stop reading it through a join |

### Extracts (#2494)

| Written | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| An extract whose origin cannot describe what its query reads (a missing table or column), with no generation bound at its address | Its declaring file failed to compile at the extract's own line: the load or publish failed (424), and every other extract in the package went unpublished with it | Refused alone: its readers compile against one stand-in column, `extract_refused` (listed among a reading source's fields in model info and `get_context` while the extract is refused; ignore it), and a reader that compiles against it answers 409 `SOURCE_REFUSED` (`detail.legacyReason` `EXTRACT_REFUSED`) with `<origin> could not describe <q>: <the warehouse's error>` (one that names a column of the extract fails its own compile first); the file's other extracts publish and serve. A definition that names one of that extract's columns still fails its file's compile, and the load, as on 0.24.x ([extracts.md](extracts.md)) | Nothing. Create the table, or fix the query, then reload the package; a published version, which a reload answers unchanged, ships the fix as a new version: bump `version` in its `publisher.json` and publish it |
| A malformed `#(column)` note on an extract query's output field (`compare="bogus"`, a reserved value such as `compare="nocase"`, another key, or a note that does not parse) | Loaded: the note was not read, and nothing said so | **Stricter:** fails the load, as the same note on a dimension always did, with the `#(column)` check's code (`column-invalid`, `column-unknown-key`, `column-unparseable`) and wording, reported as the extract's declaration finding: `<file>:<line>: [column-invalid] #(extract) on <q>: …` | Write `compare="exact"`, the one value `compare=` accepts (`origin`, `nocase`, `noaccent`, `pad` and `icu.<locale>` are reserved and fail the load), or remove the note |
| **(0.25.1)** A chained extract (one reading another extract of its package) or an extract over a stored source, declared `refresh="incremental"` | Each build after the first committed a delta from the extract's own mark: a row its upstream restated, deleted or received late below that mark, or an upstream reseed, never reached it, so it served wrong answers until rebuilt | **Builds differently:** every build writes a new full generation, in `auto` mode and when a host's instruction asks for `incremental` (built as a full generation of the same number, `<address>__g<generation>`, rather than refused). The run logs `Extract reads an upstream, so it builds a full generation`, reason `chained`. Each build reads its upstream's whole copy, which costs more, for correct answers (#2566) | A host always binds the returned entry, not the instruction's `physicalTableName`: this is the first case where a host gets back a table other than the one it instructed. In `auto` mode each build writes a new full table, and every generation of a loaded version is kept until the version is archived, as for any full extract, so a scheduled chained extract keeps one full copy per run: archive old versions to reclaim them. The next build replaces any rows an earlier delta got wrong |

### MySQL as an extract origin (#2290)

| Written | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| An `#(extract)` whose query reads a MySQL connection | Refused at load, `extract-origin-unsupported`: never built | Described from a prepared statement on MySQL and built through DuckDB's `mysql` extension, a `string_agg` held whole as Malloy reads it live (`group_concat_max_len` as on Malloy's sessions). It is refused (an `extract-refused` warning) only for a table path without its database (`extract-table-unqualified`) or for what MySQL's describe finds: a type no extract column holds (`TIME`, `JSON`, a `DECIMAL` past 38 digits, `BIT(n)`, `GEOMETRY`, binary strings: `extract-type-unmapped`, with a `CHAR` or `DECIMAL(38,s)` cast where one holds it), or text under a Unicode collation that is not `_bin` or one that ignores trailing spaces (the `utf8mb4_0900_ai_ci` default and `utf8mb4_0900_as_cs` included: `extract-collation-unacknowledged`, until the column declares `compare="exact"`). A build fails, writing nothing, on a zero date (`0000-00-00`) or when the server's global `sql_mode` holds `NO_BACKSLASH_ESCAPES` ([extracts.md](extracts.md#origins)) | Name each table as `<database>.<table>`, apply the fixes the warnings offer, and reload |

### Databricks is an extract origin (#2285)

| Written | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| An `#(extract)` whose query reads a Databricks connection | Refused, `extract-origin-unsupported` | Described with `DESCRIBE QUERY` and built: a table read must name its catalog and schema (`extract-table-unqualified` otherwise), a type no extract column holds is refused with the expression that maps it (`extract-type-unmapped`), and a collation that changes equality needs `compare="exact"`. A connection with `setupSQL` has no extract identity, so its extracts are refused: a statement there (a `USE`, `SET TIME ZONE`, an ANSI-mode setting) can change what a query reads without changing the extract's table name. A date or timestamp outside years 1 to 9999 fails the build (`extract-precision-lost`). The build reads on a session of its own, refused unless its time zone reads back as UTC ([extracts.md](extracts.md#origins)) | Nothing, unless a finding names a fix. On a connection with `setupSQL`, set `defaultCatalog` and `defaultSchema` instead, or extract from a connection without it |

### An extract on a Trino connection (#2288)

| Written | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| An extract (`#(extract)`, or a `storage=` declaration rewritten to one) whose query reads a `trino` connection | Refused, `extract-origin-unsupported` (a rewritten `storage=` declaration failed its load) | Described on the coordinator and built. A column no copy holds exactly is refused at load (`map`, `varbinary`, `json`, an unnamed row field: `extract-type-unmapped`; `char(n)`: `extract-collation-unacknowledged`), and a timestamp or time finer than the microsecond fails its build (`extract-precision-lost`) | Nothing, unless a column is refused: cast it as the finding's fix says. Naive `timestamp` and string watermarks are still refused |

### Model text reads only its own package's extracts (0.25.1)

This change ships in 0.25.1, a patch, deliberately (#2517): it closes a read that applied none of the
owning package's gates. Model text (a `.table()` path, a `.sql()` source, a `sql_*` expression) no
longer reads tables Publisher wrote for other packages, nor any table at a version its package does
not bind. Model text cannot read another package's extracts: to share them, read through the owning
package's sources, over its API. Raw SQL routes are unchanged: who may call them is the gateway's
to decide. See [extracts.md](extracts.md#what-model-text-reads-in-a-destinations-schema).

The boundary holds on a managed connection and on the connection a package extracts into, the only
ways Publisher itself gives model text to a destination's catalog. A connection that reaches a
destination's catalog any other way (a DuckLake or DuckDB connection an operator configures over
it, or a `setupSQL` that attaches it) reads its tables as any reader of the database may: keep such
a connection away from packages.

| Written | 0.25.0 and earlier | 0.25.1 | What to do |
| --- | --- | --- | --- |
| Another package's extract generation read by its physical name (`credible.table('extracts.orders__x…__g3')`, or in a `.sql()` or `sql_*`), on a connection the package extracts into | Read, at any version, with a `physical-table-read-by-name` warning | **Stricter:** refused, `extract-read-out-of-scope`: a `.table()` fails the load, a `.sql()` its compile, a `sql_*` each query (the caller gets the 400, never the rows) | Read the data through the owning package's sources, over its API |
| A table of a storage destination's schema read on a managed connection the package declares no extract into | Read | **Stricter:** fails the load, `extract-read-out-of-scope` | As above |
| A stored table (`#(materialize)`, `#@ persist`, `#(rollup)`) in a storage destination's schema, read by its physical name | Read, with a `physical-table-read-by-name` warning | **Stricter:** refused, `extract-read-out-of-scope` | Read it through the model that declares it |
| Any table read at a version (`AT (VERSION => n)`) in model text, other than the snapshot a binding names, this package's own extract generations included | Read | **Stricter:** refused, `extract-read-out-of-scope` | Read the extract through its target, which reads its bound generation |
| A storage destination with no `destinationSchema`, or `destinationSchema: "main"`, on the catalog of a managed connection (operators) | Loaded; its tables were built into `main`, beside the database's own, which docs/ducklake.md already said it must not do | **Warns in 0.25.1, fails from 0.26.0** (#2563). The environment loads, and the load and each connection or destination update that makes that pair log `destination-builds-into-main`, naming both: the destination's tables in `main` (extracts and stored tables) are not protected from other packages' model text until it sets `destinationSchema`. Qualified `main.<table>` reads keep loading. From 0.26.0 the load fails and the update answers 400 | Create a schema (`PUT /catalogs/{catalog}/schemas/{schema}`) and set it as the destination's `destinationSchema`; its next builds write there |

### The join-bypass warning covers hidden sources (0.25.2)

| Written | 0.25.0 and 0.25.1 | 0.25.2 | What to do |
| --- | --- | --- | --- |
| A source a package's surface hides (not exported, or in a file off the surface) whose join reaches a gated source its own gates do not cover | No warning: only the surface was judged | The load warns `join-bypass` for it too, named by the file that declares it: a request with `includeHiddenFilesAndSources` can enter through it. The server refuses nothing, but the compliance review's load check (`compliance.py`) fails on any `join-bypass` warning, so a package that passed it can now fail it | Gate the source, drop the join, or strip `includeHiddenFilesAndSources` at the gateway ([security posture](security-posture.md)) |

## 2. API clients and hosts

### HTTP statuses and request shapes

| Request | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| An admin API request (`PUBLISHER_ADMIN_PORT`) whose `Host` is not `localhost`, an address in `127.0.0.0/8`, `[::1]` or a name in `admin.allowedHosts` (an empty `Host` and `0.0.0.0` included; the name is matched without its port, in any case, and with or without one trailing dot) | Answered | `403 HOST_NOT_ALLOWED`. One exception: a request to `/health*` (or `/metrics` on an admin-only process) with neither `Origin` nor `Sec-Fetch-Site` is answered when its `Host` is an IP literal, `0.0.0.0` included, as a probe or scrape by pod IP sends | List every name callers use in `admin.allowedHosts` ([section 3](#the-admin-listener)) | #2459 |
| An admin API request whose `Host` passes the check above, carrying an `Origin` other than the listener's own, or a `Sec-Fetch-Site` other than `same-origin` or `none` (a browser page from another origin, such as a dev server on `localhost:3000`, or a browser request that carries an `Origin` from behind a TLS-terminating proxy) | Answered | `403 CROSS_ORIGIN_REFUSED`. A request with neither header, as `curl`, a script or a control plane sends, passes this check, but the `Host` check in the row above still applies to it | Call the admin API from a script or a control plane, or from a page on the listener's own origin | #2459 |
| An admin table `PUT` that replaces a table, or a load into one, when a materialization build marked the table as its own | Wrote the table, and the package then served what was written | `409 TABLE_OWNED_ELSEWHERE`, nothing written; the message names the package that built it. | Write another table. To remove the build's table, follow [Dropping a run's tables](materialization.md#dropping-a-runs-tables) on the serving API, not the admin API's table `DELETE`: its drop route refuses while a run still uses the table, but it sees only this server, so rule out other servers and readers first | #2459 |
| A query whose timeout (`PUBLISHER_QUERY_TIMEOUT_MS`) fires and whose driver finishes the statement anyway (DuckDB, Postgres, MySQL, Trino) | `200` with the rows, after the deadline | `504`. At the deadline DuckDB's statement is now interrupted and Postgres's is cancelled on the database (#2461); the answer comes once the driver settles, so it can arrive somewhat after the deadline. On MySQL and Trino it comes when the statement ends. Applies to the model query route, MCP `execute_query`, the report panel, and raw `sqlQuery` on a connection that does not stream (MySQL, Trino); DuckDB already answered `504` there, after the statement ended. | On any dialect the statement may have completed (an interrupt or a cancel can arrive after it committed; MySQL and Trino run it to its end): a raw write that answers `504` may have been applied, so check before resending it | #2493, #2461 |
| A query whose client went away (a disconnect, a cancelled MCP call) before it answered | Ran to its end; its access record said `ok` when it finished | Cancelled where the driver allows ([which dialects](configuration.md#cancelling-a-running-query)); the access record says `cancelled`, `499`, even when the statement finished anyway. The raw SQL routes `sqlQuery`, `sqlSource` and `sqlTemporaryTable` now cancel on a disconnect too | Nothing | #2493 |
| `sqlSource` whose describe outlasts `PUBLISHER_QUERY_TIMEOUT_MS` | Waited for it | `504`, like the other query routes | Nothing | #2493 |
| A Postgres statement that finds no free session | Waited up to 30 s, then `503 CONNECTION_POOL_EXHAUSTED` | Waits up to 10 s (`sessions.waitMs`), then `503 CONNECTION_POOL_EXHAUSTED` with a `Retry-After` and a `pool` body field saying why | Retry after the `Retry-After`; raise `sessions.waitMs` or the cap if callers relied on the longer wait ([section 3](#postgres-sessions-2461)) | #2461 |
| A package load whose schema read waits out every session this server may open on its database | `503 DATABASE_BUSY` | `503 CONNECTION_POOL_EXHAUSTED`; `DATABASE_BUSY` stays for the database's own refusals | A client that matched `DATABASE_BUSY` for a load also matches `CONNECTION_POOL_EXHAUSTED` | #2461 |
| A Postgres statement whose own login is still running when `sessions.waitMs` runs out | — | `502 CONNECTION_FAILED`, "Connection '…' did not finish logging in to its database within 10 s (sessions.waitMs)" | Nothing | #2461 |
| A query Postgres cancelled for its statement timeout (57014) | `400` | `504`, as every other timeout. A query's statement timeout is now 30 s under its timeout, so the database cancels first. A statement timeout that reaches Publisher through a DuckDB attach (`postgres_scanner`) carries no SQLSTATE and still answers `400` | A client that read a statement timeout as `400` handles `504` | #2461 |
| A query request (REST body, legacy `/projects/…/query`, or MCP `execute_query`) with `timeoutMs` | — | New, optional: the query's own timeout, a whole number of milliseconds from 1 up to `query.maxTimeoutMs` (and never over 2147483647). Below 1, over the cap, `null`, or not a whole number: `400` (MCP `InvalidParams`) | Nothing; send it to ask for a longer timeout | #2461 |
| A query that reaches a refused source (section 1) | Answered, or a compile error (424) | `409`, `reason: SOURCE_REFUSED`, with `finding` (the caller's form, no operator `detail`). Checked after the access boundary and the gates: a caller a gate denies still gets the gate's 403 | Do not rewrite the query or retry it on another replica, except an extract's `load-table-unbuilt`, retried once (checklist item 18); restore the table, or republish the version | #2501 |
| **[breaking]** A query that reads an `#(extract)` that cannot answer: past its freshness bound, not built here, or refused when the package loaded | `409` with `reason` `EXTRACT_EXPIRED` (with `extract` `generation`, `dataAsOf`, `freshnessMaxSeconds`, retried once on another replica), `EXTRACT_AWAITING_BUILD` or `EXTRACT_REFUSED` | `409`, `reason: SOURCE_REFUSED` for all three, with `finding.code` `load-table-expired`, `load-table-unbuilt` or the extract's own `extract-*` code, and `extract` naming the extract. The old reason stays on `detail.legacyReason` (v1 `details.legacyReason`) for one minor; none is sent as `reason`, and an expiry is not retried on another replica. `ExtractUnavailableDetails` loses `generation`, `dataAsOf` and `freshnessMaxSeconds`. | Branch on `SOURCE_REFUSED` and `finding.code`; read `detail.legacyReason` only while migrating | #2503 |
| A query on a source whose stored table is past its bound, `freshness.fallback="refuse"` (or `stale_ok`), or `live` over a refused upstream | Answered live (`refuse` did not exist) | `409`, `reason: SOURCE_REFUSED`, `finding.code` `load-table-expired` (or the upstream's finding) | Do not rewrite the query: rebuild the table, or fix the upstream | #2503 |
| A query on a `freshness.fallback="refuse"` source, or one a `refuse` rollup, persisted view or named query covers, before its first build | Failed the load (`refuse` did not exist) | `409`, `reason: SOURCE_REFUSED`, `finding.code` `load-table-unbuilt` | Build the table | #2503 |
| A query on a `freshness.fallback="refuse"` source, or one a `refuse` rollup, persisted view or named query covers, after its table is taken out of serving for drift or an incompatibility | Answered live | `409`, `reason: SOURCE_REFUSED`, `finding.code` `load-table-withdrawn` | Rebuild the table | #2503 |
| A query against a model file a published version's load refused (section 1) | The version had failed to load | `409`, `reason: MODEL_REFUSED`, with `finding` (the compile error in `why`) | Query another model of the version, or publish one that compiles | #2503 |
| A load of a published version whose `index.malloy` does not compile (section 1) | The load failed with the compile error | `422`, `reason: VERSION_LOAD_REFUSED`, with the `load-curation-refused` finding in `inputFindings`; over MCP, the same refusal and findings, not an internal error | Publish a version whose `index.malloy` compiles | #2503 |
| `POST …/packages` with `strict` (default: the `strictPublish` setting, on) | No `strict` | A strict publish whose inputs fail their binding check answers `424`, `reason: INPUTS_REFUSED`, with every finding in `inputFindings`; a warning never refuses. `strict=false` publishes anyway, with those sources refused. **(0.25.1)** A publish that carries a `contractLocation` is a placement, strict only with `strict=true` ([below](#a-placement-is-not-strict-under-strictpublish-0251)) | Send `strict=false` to publish anyway, with those sources refused | #2501, #2559 (0.25.1) |
| `GET …/versions/{v}/inputs` | Not served | One row per input, with `verdict` (`bound` or `refused`) and the check's findings | Nothing | #2501 |
| `POST …/versions/{v}/checks` with `{"mode": "refused"}` | Not served | Checks the version's inputs again, reading each fresh; a refused input that passes heals with no reload. `mode: gates` answers 400 in this release | Call it from a host's sweep or a cron job | #2501 |
| `PUT …/versions/{v}/inputs` with `{generation, handles}` | Not served | A host's push of the version's binding record: each handle refused or healed as a flag, with no reload. A `generation` not newer than the applied one answers `409 INPUTS_GENERATION_STALE` with `appliedGeneration` and applies nothing; a handle the version does not read, or a binding-target change (a `target` other than the handle's current one), answers 400. A push to a version archived while it waited answers `410 VERSION_ARCHIVED`, and to one deleted and published again under the same id `409 VERSION_CONFLICT`; neither applies anything. A finding's `detectedAt` must be an RFC 3339 date-time. Admit it at the gateway on the host's path only | A host may push records; branch on `409 INPUTS_GENERATION_STALE` and send the record as it stands | #2503 |
| `bindingRecord` (`{generation, handles}`) on a publish body and a manifest bind (`PUT …/versions/{v}/manifest`) | Not accepted. The bind accepted only `manifestLocation` and refused any other field, `contractLocation` included, with 400 | Accepted: the version's binding record, applied to the copy the placement serves as a push applies it, so a new replica starts converged. A record no newer than the applied generation is passed over; an unknown handle or a target change is a 400 that publishes or binds nothing, checked before the manifest is written, so no read reaches the proposed manifest; a dry run (`?dryRun=true`) refuses it too. Deleting a package forgets its versions' records. A bind body without it leaves the record as it is. Admit it at the gateway on the host's path only | A host may send the record with a placement or a bind | #2503 |
| `GET …/versions/{v}/inputs` and `POST …/versions/{v}/checks` answers | `{inputs}` (0.25.0's first build) | Also `appliedGeneration`: the generation of the binding record applied, or null when none was | Nothing | #2503 |
| **(0.25.2)** A handle a host's binding record refused, when the version loads again (an eviction's reload, a restart's load excepted since the record is in memory) or is re-checked | 0.25.0 and 0.25.1: a load or re-check whose own check passed healed it, while the version still reported the generation that refused it | Refused until a newer record heals it. A heal is not applied again: a handle the load's own check refuses stays refused | Heal with a newer `generation`, as before | #2569 (0.25.2) |
| **(0.25.2)** A query a `#(rollup)` whose own `freshness.fallback="refuse"` serves, when its stored read fails | 0.25.0 and 0.25.1: answered from the warehouse (`servedFrom: live_fallback`) | Refused, as a refusing base already was. Under `live` it still answers live. A stored read that finds the rollup's table missing now fails that table closed at once, so the next query does not read it again (it answered `live_fallback` until the background rebind withdrew it) | Nothing; rebuild the rollup's table | #2569 (0.25.2) |
| **(0.25.2)** A host's instructed run (`buildInstructions`) of a version whose registry row cannot be marked host-owned | 0.25.0 and 0.25.1: committed anyway, with the mark only in memory, so a restart bound this server's own run-store tables for the version | Fails before it commits (`FAILED`), its tables unrecorded. A manifest bind whose mark cannot be written still binds, and the next bind writes the mark again | Run it again once the store is writable | #2569 (0.25.2) |
| **(0.25.2)** `GET …/models/{path}` with no `givens` | Listed a source locked with `#(authorize) false` | Omits it, as discovery and the 404 list already did | Nothing | #2569 (0.25.2) |
| **(0.25.4)** `POST /connections/test` for a Postgres or SQL Server connection when this server has no free session on that database (its cap is full, or the breaker holds logins) | 0.25.3 and earlier: `200` with `status: "failed"` and "…has no free database session…" in `errorMessage`, after waiting up to `sessions.waitMs`; while two catalog reads ran, a test waited behind them though the cap had room | `503`, `reason: CONNECTION_POOL_EXHAUSTED`, with the `pool` body field and a `Retry-After`, as every other route answers it; the message still says "has no free database session". A test made while the breaker holds logins answers this at once, with `pool.cause: "breaker"` and a `Retry-After` of the cool-down left. A test no longer waits behind catalog reads: it has an allowance of its own, one test at a time per database, under the cap. A wrong password or an unreachable host still answers `200` with `status: "failed"` | Treat the 503 as "retry after `Retry-After`", not as bad credentials | #2589 (0.25.4) |
| A `PATCH` of a versioned package that echoes a non-empty `storageServeBindings` (a client generated before 0.19) | Ignored | `400`, as for any other field the `PATCH` would change; an empty list is still ignored | Regenerate the client, or leave the field out | #2528 |
| A `BuildInstructions.ledger` entry whose `storageDestinationName` is empty or not a string | Dropped as malformed; its source seeded | `400 BUILD_INSTRUCTIONS_INVALID`, as for any value of the retired field | Leave the field out | #2528 |
| A query or `/compile` (append scope) from a caller an `#(authorize)` lock refuses, whose text names the locked source only in a string literal or a comment (`where: name = 'species'`, `// species`), or only as the head of a path through a join its run target declares (`species.species_name`) | 0.23.x: `403` (`404` when the package does not export the source), from the name scan run before the compile. 0.24.0 and later: as in the next column | `200`: the scan reads the text with literals and comments blanked, and skips a declared join's name at the head of a path. The compiled gate still decides the rows; a bare mention of the name in code, a join the caller writes, or the source as the run target is still refused | Nothing | #2428 (already in 0.24.0) |
| `/compile` with `includeSql` in a package that serves no model yet | 0.25.0 and earlier: returned the `sql`, with no model's gates decided for it | **(0.25.1)** No `sql`, and a `warn` problem with code `compile-sql-withheld`: the SQL is made only from what governance admitted, and there is no model to govern with. A package that serves a model is unchanged | Publish or reload a model in the package, then compile again | #2518 (0.25.1) |
| **(0.25.1)** A package load that runs out of time: a publish, a dry run or a reload (REST, the legacy `/projects` routes, MCP `reload_package`) whose compile ran past twice `packageLoad.jobTimeoutMs`, or now one that runs past the new `packageLoad.timeoutMs` | 0.25.0 and earlier: 503 `ADMISSION_REFUSED`, `Retry-After: 5` | **(0.25.1)** 504 `PACKAGE_LOAD_TIMEOUT`, no `Retry-After`; the message names the phase the load was in and the setting. A boot or watch load's `/status` `loadErrors` entry carries the code `package-load-timeout`. Nothing is committed, so the package serves what it served before, with one exception: publishing a version the server already holds with a new `manifestLocation` records the location before the version loads, and a load that then runs out of time leaves it recorded (the message says so). If that version is already loaded, a bind that runs out of time is not a 504: as any bind failure, the publish answers 200 with `manifestBindingStatus: bind_failed`. A report write (`PUT …/models/{path}`) whose reload runs out of time answers the 504 too, where it answered `500`, and its previous text is restored. A manifest bind (`PUT …/versions/{v}/manifest`) whose load runs out of time answers the 504: the copy loaded before keeps serving, and the version's manifest and contract location are put back. Treat a 504 as a failure of that request, and do not retry it automatically or at once: the same load usually meets the same bound. A retry later can succeed when the time went to waiting (another operation held the package, a database was slow). If loads legitimately take longer, raise `packageLoad.timeoutMs` (or `packageLoad.jobTimeoutMs` when the message names the compile) | #2473 (0.25.1) |

### A placement is not strict under `strictPublish` (0.25.1)

This change ships in 0.25.1, a patch (#2559). A versioned publish that carries a `contractLocation` places
a version its host already accepted (its contract was captured), on a worker that may simply hold
no row for it yet. 0.25.0 ran it there as a first publish, strict under `strictPublish`, so a
replacement or scale-out worker refused the whole version over an input that had drifted since,
while the workers already holding it served it degraded.

Here a **placement** means a publish that carries a `contractLocation`, and only that. A host's
publish or re-publish of a version **without** a contract is an ordinary publish: it follows
`strictPublish` (strict by default) and answers `424 INPUTS_REFUSED` on drift, so it must send
`strict=false`. The recommended host pattern: the user's first publish strict (the default), and
every placement, host publish or re-publish and reload with `strict=false`, except the one-time
capture load (`strict=true`)
([inputs.md](inputs.md#4-the-binding-check), "Strict loads").

| Request | 0.25.0 | 0.25.1 | What to do |
| --- | --- | --- | --- |
| `POST …/packages` with a `contractLocation` and no `strict`, on a worker with no row for the version, when an input has drifted from that contract | `424 INPUTS_REFUSED` under `strictPublish` (on by default) | Placed and served degraded, the drifted input's sources refused (`409 SOURCE_REFUSED`), as on a worker that holds the version | Send `strict=true` on a publish that must be refused over drift |
| `POST …/packages` with no `contractLocation`, a host's publish or re-publish of a version without a contract included | Strict under `strictPublish` | Unchanged: strict under `strictPublish`, `424 INPUTS_REFUSED` on drift | A host publishing or re-publishing a version without a contract sends `strict=false` |

### A host's capture load and `contractLocation` (0.25.1)

These changes ship in 0.25.1, a patch: a host can backfill the contract of a version a server
published standalone (#2535), and a manifest bind that names a contract keeps the version serving
(#2541). See [inputs.md](inputs.md#2-contracts).

| Request | 0.25.0 | 0.25.1 | What to do |
| --- | --- | --- | --- |
| The capture load (`GET …/packages/{pkg}?reload=true&strict=true`) of a version that already holds a stored contract (one this server published standalone) | `400`, "already has a contract": a host could never obtain it | Answers the stored contract, in both forms, capturing and writing nothing. Each copy answers its own capture, so a host keeps one and sends it to every copy as `contractLocation` | A host backfilling contracts runs the capture load on such versions too |
| The capture load of a version whose recorded `contractLocation` can no longer be read | Refused, `400` "already has a contract", on a copy that had captured its own | Runs, as [inputs.md](inputs.md#2-contracts) says, answering the copy's stored capture unchanged when it has one | Nothing |
| A capture its own findings refuse (`load-input-type-unchecked`) | A generic `500` | `424 INPUTS_REFUSED`, the findings in `inputFindings` | Fix the declared type the finding names |
| A `contractLocation` on a placement, a manifest bind or a reload where nothing is, or what is there is over the size limit or not a contract | `400` with no `reason` | `400`, `reason: CONTRACT_UNREADABLE`; status and message unchanged. Another read failure (a permission denial, a timeout) is still a `500`, and a malformed location, or one outside the allowed roots, still a `400` with no reason | Branch on the reason, not the message: fix the location and send again, or, when the version's recorded location cannot be read either, run the capture load and name the contract it returns |
| A manifest bind (`PUT …/versions/{v}/manifest`) naming a `contractLocation` other than the one the served copy loaded with | Unloaded the copy, which loaded again only on the next request; `/status` listed the version `loaded: false` until then. A copy that captured its own contract has no location, so every first bind after a publish did this | A copy whose contract has the same inputs adopts the location in place and serves on, with no load. Any other copy loads against the new contract within the bind, beside the old one, which serves until the new one takes its place; a failed load keeps the old copy serving and answers the load's error, with nothing bound. Under memory back-pressure the bind answers `503 ADMISSION_REFUSED`, the old copy still serving. A placement naming a location adopts an equal contract the same way | Retry a bind that answers `503` |

### The declaration alone decides freshness (0.25.1)

This change ships in 0.25.1, a patch (#2537). On 0.25.0 a host's build manifest could tighten a
stored table's freshness bound and fallback, never loosen them. From 0.25.1 the model's declaration
alone decides the window, the fallback and the bound, and a manifest entry gives a table only its
`dataAsOf`.

| Field | 0.25.0 | 0.25.1 | What to do |
| --- | --- | --- | --- |
| **[breaking]** `ManifestEntry.freshnessMaxSeconds` (new in 0.25.0) on a manifest a host binds | Tightened the declaration's bound; a larger value was clamped to the declaration's | Removed from the API and not read: the bound is the declaration's `freshness.max=`, or twice its window | Declare `freshness.max=` in the model where the bound should be tighter |
| **[breaking]** `ManifestEntry.freshnessWindowSeconds` and `freshnessFallback` on a manifest a host binds (`manifestLocation`, a version's manifest bind) | Read: on 0.24.x they decided the table's window and fallback, whatever the model declared; on 0.25.0 a host's `refuse` could tighten a declared `live`, never loosen a declared `refuse`. A `freshnessFallback` of `fail` or any other value outside the enum, or a `freshnessWindowSeconds` that is not a whole number greater than zero, answered `422 MANIFEST_UNAVAILABLE` | Ignored: neither read nor refused, so such a manifest now binds. The table is held to its declaration's `freshness.window`, `freshness.fallback` and `freshness.max=` (the plan's `freshness` and `freshnessMaxSeconds`), aged from the entry's `dataAsOf`. Both fields stay in the v0 schema, marked deprecated | Declare in the model the window and fallback each table should have (on its annotation, the model file's `##` layer or `publisher.json`); a host stops sending the two fields |
| **[breaking]** `freshnessWindowSeconds` and `freshnessFallback` on the entries a run writes | A standalone run stamped the declared window and fallback; a host's run stamped neither | Neither writes them: an entry carries `dataAsOf` and nothing else about freshness | A client that read a table's window or fallback from a run's manifest reads the plan's `freshness` instead |

### Materialization values (#2395)

| Where | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| For a `#@ persist` source: v0 `PersistSourcePlan.origin`, `RefusedSource.origin` and `MaterializationItem.kind` (the materialization summary and the `/status` digest); v1 `BuildPlanEntry.kind` | `persist` | `materialize`. `persist` stays in the enums: an extract of a query-shaped source still names it | Read `materialize` | #2395 |
| `SourceMaterialization.origin` (v0), `kind` (v1), for a `#@ persist` source | `persist` | `materialize`; `persist` is removed from the enum | Read `materialize`: no server sends `persist` here | #2395 |
| The `*-not-built` and `*-invalid` warnings of a `#@ persist` source | `persist-not-built`, `persist-invalid` | `materialize-not-built`, `materialize-invalid` (a raw-text `name=` check still also reports `persist-invalid`) | Match the `materialize-*` codes | #2395 |
| `persist-not-materializable` (package warning and load-failure code) | Produced | Removed: no server sends it, so it is gone from the spec and docs | Stop matching it | #2395 |
| `storedColumns` of a `#@ persist` source's build plan entry | Listed every field of the source, the dimensions its `extend` computes at read included | Lists only the columns its build writes (the same set as its planned columns); a dimension the `extend` computes is no longer listed, since the table never held it | Nothing; a client that read an `extend` dimension from it reads the source's fields instead | #2395 |
| `OmittedSource.reason` for a `#@ persist` source's failed planning | `persist_companion_failed` | `materialize_companion_failed`; `persist_companion_failed` is removed from the spec, the docs and the `publisher_materialization_plan_omitted_total` metric's `reason` values | Match `materialize_companion_failed` | #2395 |

### Response fields

| Field | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| **[breaking]** `loadErrors[].sources` on `/status` (and `get_status`) | On a `stale: true, transient: true` entry, the tables whose upstream could not be read | **Removed with no deprecation period**, along with the entries that carried it (the #2534 row further down this table has the detail). The field is simply absent, so a client that read it gets nothing and no error | Read a version's upstream drift from `/status` `inputFindings` (the binding check's findings per input), and its refused sources from `degraded`. Those findings change only when a check runs (a load, `POST …/versions/{v}/checks`, new data arriving). Publisher's own timer (0.25.1) re-checks only a version its own check refused for a missing table; for other drift, a host's periodic sweep runs the check, and a standalone operator calls `POST …/versions/{v}/checks` on a schedule ([inputs.md](inputs.md#4-the-binding-check)). The route, like `inputFindings`, is per published version: an unversioned package has neither. A failed reload is still a `loadErrors` entry with `stale: true` | #2534 |
| `duckdbMemoryOvercommit` on `/status` (and `get_status`) | Absent | Present only when the DuckDB instances' memory limits add up to more than the process's memory ceiling: the limit in force and where it came from, the instance count, the sum and the ceiling | Nothing; a client that ignores unknown fields needs no change. With `duckdb.memoryLimit` unset, a query that needs more than the derived limit now fails with a DuckDB out-of-memory error ([Defaults that changed](#defaults-that-changed)) | #2483 |
| The `incremental-merge-key-not-unique` package warning | Held in the memory of the server that ran the build: another replica, or the same server after a restart, did not show it | Read from the bound manifest's `mergeKeyNotUnique`, so every replica that binds the version's manifest shows it, and a restart keeps it; a run that does not build the source carries the field (unless the host's reference carries another `builtAt`, another table or connection, or a `ledger` whose `advancedBy` is missing or differs), and one whose check finds the key held clears it; under a host, a replica's warning changes when the host binds the run's manifest. Its code, wording and shape are unchanged. `incremental-check-failed` is still held in the building server's memory | Nothing. A host that stores and serves manifests passes `mergeKeyNotUnique` (and `lateRows`) through exactly as Publisher wrote them, or the warning is absent wherever it binds them. In the v1 spec neither is read-only, so a v1 external manifest carries both | #2492 |
| `cause` on a 503 `QUERY_RESOURCES_EXHAUSTED` body (REST), and in an MCP tool error's `details` | Absent: the one reason covered both a query that ran out of memory and one whose spill to disk a package sandbox refused | `memory` (DuckDB ran out of the memory available to the query, which the queries on one instance share, so a query that fits alone can get it; also when a spill outgrew the space it may use) or `spill_refused` (the query needed to spill to disk, and a package's sandboxed DuckDB may not), a stable set | Nothing required. A client that advises its user can branch on it. For either cause, retrying unchanged succeeds only if other queries were holding the memory (for a `memory` from a spill that outgrew its temp space, the spill space); otherwise narrow the query or ask the operator to raise the limit the message names | #2485 |
| `schema` and `dataAsOf` on a stored (non-extract) `ManifestEntry` a run writes | Absent on an incremental delta's or skip's entry, on a full build whose columns could not be read back, and on a carried entry its reference or store did not fill | Always set on every stored entry: read back (retried once), else spelled from `nativeSchema`, else derived from the build source, and a build that yields none fails. A carried entry with no `dataAsOf` is anchored at the epoch (`1970-01-01T00:00:00Z`), never newer than its data, so a `refuse` table over it refuses; a standalone run rebuilds such a table instead. A carried entry with no `schema` whose table cannot be read or spelled keeps none, and the run logs `carried_schema_unknown` | A binder may require both on every entry a run built, and `dataAsOf` on every entry; read a carried entry with no `schema` as columns unknown, not as an invalid entry | #2503 |
| `RefusedSource.reason` | No `cross_connection_location` | `cross_connection_location`: a BigQuery build whose reads span two dataset locations (section 1) | A client that switches over the reason handles the new value | #2452 |
| `RefusedSource.reason` | No `stored_join_cycle` | `stored_join_cycle`: `#(materialize)` sources whose builds read each other's tables in a cycle (section 1) | A client that switches over the reason handles the new value | #2503 |
| A publish's answer and its dry run (`POST …/packages`) | No input contract | Additive: `inferredContracts`, `inputs` (each with `findings`) and, from a load that captured one, `contract` (`contractsMalloy` and `schema`, the machine form). See [inputs.md](inputs.md) | Nothing | #2452 |
| `QueryPathServer.stale` (the path report's `servedBy`), and the access record's `path.servedBy.stale` | Absent | `true` when a table the answer read (the one that answered, a joined side, or another `%{}` embed) is past its window and within its bound (section 1) | Nothing; show it if you show freshness | #2503 |
| `PersistSourcePlan.freshnessMaxSeconds` | Only on an extract's entry | On every entry whose declaration writes `freshness.max=`: the table's bound. The declaration owns it; a host may only tighten it with `ManifestEntry.freshnessMaxSeconds` (new, optional), and a larger value is clamped to the declaration's. **(0.25.1)** The declaration alone decides it: `ManifestEntry.freshnessMaxSeconds` is removed ([below](#the-declaration-alone-decides-freshness-0251)) | A host that stamps freshness may send a smaller max on 0.25.0; from 0.25.1 it declares `freshness.max=` in the model, and may schedule builds by this field | #2503, #2537 (0.25.1) |
| `PersistSourcePlan.neverLive` | Only on an extract's entry | Also on every entry whose `freshness.fallback` is `refuse` (or the retired `stale_ok`): derived from the fallback, not the kind | A host must not plan or serve such an entry with a live fallback | #2503 |
| `freshness.fallback` (plan, manifest entry, `publisher.json`, `#(index)` policy) | `live`, `stale_ok` | `live`, `refuse`; `stale_ok` still accepted and read as `refuse`. **(0.25.1)** A manifest entry's is no longer read ([below](#the-declaration-alone-decides-freshness-0251)) | Send `refuse` | #2503, #2537 (0.25.1) |
| Serve verdicts and path-report skips `upstream_unread`, and the `incompatible` verdict's `upstream_altered` code | Produced for a table built over a changed or unread upstream | No longer produced: such a table keeps serving within its bound. The `*_upstream_unread` leg declines are removed | Stop matching on them | #2503 |
| **[breaking]** A `/status` `loadErrors` entry with `stale: true, transient: true` and `sources`, for a serving package whose stored tables' upstream could not be read; the upstream sentences in the failed-reload stale message and the `model-recompile-failed` warning | Reported, and the upstream re-read in the background until a read succeeded | Not reported: such a table keeps serving within its bound, and nothing re-reads its upstream. `loadErrors[].sources` is removed. The `/status` stale message for a failed reload of an unversioned package no longer names changed or unread upstream tables; the compile error stands alone. The `model-recompile-failed` warning names the file, its sources and the compile error. The log lines a failed publish and the background re-read wrote about changed or unread upstreams are gone. After a failed reload, a re-derivation that does not refresh (a connection edit, a bind's incompatibility, a container replan) plans from the columns recorded before that reload, so a stored source whose upstream column changed keeps its address and serves its stored table within its bound, where it used to move and answer live (or be refused `load-table-unbuilt` under `refuse`) | Read a version's upstream drift from `/status` `inputFindings`; reload once the model compiles to pick up an upstream change | #2534 |
| `/status` `appliedGeneration` | Absent | On each version's entry under `environments`, and on each `degraded` entry: the generation of the binding record this server applied to the version; absent when none was. A host routes to a replica once it reports the generation the host sent | A host gates routing on it | #2503 |
| `/status` | No `inputFindings` | `inputFindings`: each loaded version's binding-check findings (`load-type-field-*`, `load-table-*`, `load-contract-large`, `load-contract-unreadable`, `load-check-incomplete`, `load-nothing-servable`); an error refuses its input's sources. `degraded`: each version serving with refused sources, those a caller may query named, hidden ones counted | Watch both; alert on `degraded` | #2452, #2501 |
| `PackageInput` | Absent | `reason` (`runtime-default`, `refused`, `healed`) and `verdict` (`bound`, `refused`) | Nothing | #2501 |
| `LoadFinding.cause` | Absent | `model_text`, `origin`, `connection`, `contract` | Nothing | #2501 |
| A declared input type (`virtual('h')::T`) holding a column the binding check cannot declare, such as `json` | The contract was captured and that column went unchecked | The contract is refused whole: the version compiles live with no input checks and reports the warning `load-input-type-unchecked`, naming the input and the columns, on the load and on `/status`. A host's placement naming such a contract answers 400 | Remove the column from the declared type, or cast it to a type a `type:` can declare, and publish again | #2501 |
| An empty `contractLocation` (`""` or `null`) on a publish body, or an empty `?contractLocation=` on a reload | Read as absent | **Stricter:** `400`, "`contractLocation` must be a non-empty string; omit it to name none", as the manifest bind already answered | Omit the field to name no location | #2501 |
| `LoadFinding.severity`, and the finding `load-input-columns-added` (on `/status` `inputFindings`, and on each input's `findings` in a publish answer that loads against a kept contract) | `error` or `warn`; a column added to a table or query after publish is reported nowhere | A new third value, `info`, carried by `load-input-columns-added`: a table or `.sql()` query an inferred contract reads gained columns since the contract was captured; never for a declared contract (`virtual('h')::T` or `table('t')::T`). It refuses nothing. On the publish answer `detail.columnsAdded` names the columns; `/status` carries the code without `detail`, as for every finding. A reload of a published version answers it unchanged, with no findings | A client that switches over `severity` handles `info`. A host that sees the finding publishes a new version that captures its own contract, which takes the columns in: a publish naming the old version's `contractLocation` reuses that contract and keeps reporting them. In this release a load compiles live, so a source that exposes every column may already answer for one | #2499 |
| `contractLocation` on a publish body, a manifest bind (`PUT …/versions/{v}/manifest`) and a reload (`GET …/packages/{pkg}?reload=true`); `strict=true` on a reload | Not accepted | Accepted: where a host keeps a version's contract, read in place of a capture; `?reload=true&strict=true` is the one-time capture load of a version with no contract. A location must be under the environment's package storage or a `contractLocationRoots` root, or the request is a 400. A local location is a path as the server's platform reads it (on Windows, `C:\contracts\v1.json`), refused through a `.` or `..` segment or a symlink that leads out of its root. On Windows a segment that ends in a dot or a space is refused too, and a location is inside its root only with the root's case; on Linux and macOS a local path may hold a literal `%` or `\`, which name a file of that name. A `gs://` or `s3://` location still refuses percent-encoding, a backslash and an empty segment | A host that keeps contracts stores the `contract` a capturing load returns and names it as `contractLocation`; nothing otherwise | #2452, #2507 |
| `materializationSummary` (a dry run, a reload, `GET …/packages/{packageName}/status` and its `/status` digest), a dry run's `buildPlan` and `serveVerdicts`, for a package's `#(extract)`s | No extract item; a package whose only stored sources are extracts had a null summary and no `buildPlan` on its dry run | Each extract is an item, `kind` `extract` and `tier` `extract` (new enum values on `MaterializationItem` and the digest's `notServed`); the dry run answers the served build plan, its extracts' entries included (but no `buildPlan` at all when the persist plan could not be derived, even with extracts planned), and a serve verdict, `tier` and `origin` `extract`, per extract its load did not refuse | A client with a closed enum for `MaterializationItem.kind` or `tier` accepts `extract`. **A package with stored sources and extracts:** `materializationSummary.counts`, and the `/status` digest's `counts`, `notServed` and `hiddenNotServed`, now count its extracts too (an extract awaiting its build, or refused, is in `notServed`), so a host that gates on those counts or on `notServed` being empty sees them change on upgrade: filter `notServed` on `kind` `extract` to keep its old view. `counts` (one number per state) and `hiddenNotServed` (a number) carry no breakdown by kind, so they cannot be filtered: a gate on them must allow for the package's extracts (a hidden extract awaiting its build raises `hiddenNotServed`). No existing field changes shape | #2494 |
| `serveVerdicts` on `GET …/packages/{packageName}/status` (v0 `PackageServingState`), for a package's `#(extract)`s | No extract row: only a dry run's preview judged extracts | One row per extract its load did not refuse, `origin` and `tier` `extract`, `verdict` `serves` or `awaiting_build` (never `live`), the same rows the dry run previews; the `/status` entry's `extracts` is unchanged, as each extract's generation detail | A client that counts `serveVerdicts`, or reads every row as a stored table's, filters on `tier` `extract` to keep its old view. No existing row changes | #2505 |
| v1 `VersionStatus` (draft spec, `api-doc.v1.yaml`) | `extracts`, one `ExtractStatus` per extract target | `serveVerdicts`, one `ServeVerdict` per planned table of every kind (`address`, `kind`, `mechanism`, `target`, `state`, `reason`, `problem`, `physicalTableName`, `generation`, `manifestGeneration`), each extract's row carrying its `ExtractStatus` as `extract`; `extracts` is gone | A v1 client reads an extract's state from its `serveVerdicts` row (`mechanism` `extract`), and its full status from that row's `extract`. v0 is unchanged | #2505 |
| A standalone run's `sourceNames` (`POST …/materializations`) on a package whose only tables are extracts | Any name was accepted, and a name it does not declare built nothing | A name the package does not declare is refused 400, as on a package with stored tables: the run checks names against the one build plan, extracts included | Name an extract by its query, as `GET …/build-plan` lists it | #2505 |
| The `extract-refused` package warning, in a publish's answer, its dry run, a reload and the package's `warnings` | Absent: an extract refused at load (a column whose type no DuckDB type holds, such as `GEOGRAPHY`, `extract-type-unmapped`) showed only on `/status` and its build plan entry's `refusal` | One per refused extract, `warn`, `model` its file, `subject` its query, `reason` the refusal's code in snake_case (`extract_type_unmapped`), the message naming the code and the refusal's message, with the column and its type | Nothing required. A client that lists a publish's problems can show it | #2494 |
| `generation` on `BuildInstruction` and `ManifestEntry` (v0 and v1) | Absent: an extract's generation was `extract.generation` (`ExtractInstruction`, `ExtractManifestFields`), required on both | Additive, for every kind built in generations (today an extract): an instruction names its generation as `generation`. In v0, `extract.generation` is read as its deprecated alias for one release (counted as `publisher_deprecated_usage_total{feature="extract_generation"}`, with a warning); an instruction whose two differ answers 400, as does `generation` on an instruction that is not an extract's. A v0 manifest entry carries `generation` and, for one release, the same value in `extract.generation`; Publisher reads `generation` first, and an entry whose two differ is not bound (its extract reports `awaiting_build` with the reason as `problem`). Neither v0 `extract.generation` is required by the schema any more. **v1 has no alias:** its `ExtractInstruction` and `ExtractManifestFields` carry no `generation`, and `BuildInstruction.generation` and `ManifestEntry.generation` are the only place it names one | A host sends `generation` on an extract's instruction, and reads `ManifestEntry.generation` first. A v1 client never sends or reads `extract.generation`. It keeps echoing entries unchanged: an entry stored from 0.24.x, with `extract.generation` alone, still binds | #2506 |
| `GET /api/v0/status` `databases` | — | New: one entry per configured Postgres database, from load, with its sessions, `cap`, the cap in force (`capEffective`, which folds in `sessions.total`), `connections: [{ environment, connection }]`, and `findings` for a refused attach | Read it to size each database ([connections.md](connections.md#sizing-the-session-budget)) | #2461 |
| A build's `SourceFailure` (and an extract's) that the session broker refused | `code` absent | `code: "connection_pool_exhausted"`, `retryAfterSeconds` and `pool`, `retryable: true` (v1 `reason` `CONNECTION_POOL_EXHAUSTED`) | Retry the build after `retryAfterSeconds` | #2461 |
| A connection's `sessionLimit`, `pooler` and `buildStatementTimeoutMs` | — | New, optional connection fields | Nothing, unless you need them | #2461 |
| **[breaking]** `ManifestEntry.error` | A failed or refused source was also written into `entries`, carrying `error` and naming a table its build never created | Removed from the API: a source that failed or was refused has no entry, and is reported only in `BuildManifest.failures`. An entry with `error` that a run before 0.25.0 stored in `publisher.db` is dropped when the run is read back, so it is never served. A standalone `manifestLocation` file hand-exported from a run before 0.25.0 that still carries `error` entries is no longer filtered when it is bound: export it again from a 0.25.0 run | Read a source's failure from `failures` | #2528 |
| **[breaking]** `storageDestinationName` on an extract's `ManifestEntry` | Read as `destination` (renamed in 0.19.0) | Not read: an extract's entry that names its place only there is not bound, and its readers answer `409 SOURCE_REFUSED` with `load-table-unbuilt` | Send `destination` | #2528 |
| `serveVerdicts` and `materializationSummary` for an extract past its bound when it declares a window and no `freshness.max=`, or when its host tightened the max (0.25.0 only) | `serves` and `bound`, while its readers answered `409 SOURCE_REFUSED` (`load-table-expired`) | `awaiting_build`, as its readers are answered | Nothing | #2528 |
| **[breaking]** `rowCount` on a package's data file (`GET …/packages/{packageName}/databases`, and a package's `databases`) | 0.25.0 and earlier: always present for a file that could be read | **(0.25.1)** Omitted, for every file of the package, when any model of the package carries an `#(access_filter)` or `#(authorize)` gate, or did not compile: the count is read from the raw file with no model, so no gate. The columns are still listed. The field was always optional | Read `rowCount` as optional; show nothing when it is absent | #2518 (0.25.1) |

### Run outcomes (#2506)

A run builds every table in one walk of its build graph, each after the tables it reads, whatever
their kind. The tables it builds and their answers are unchanged; these outcomes are not:

| A run | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| Every stored source failed or was refused, and an `#(extract)` reads none of them | `FAILED` before any extract was attempted: no extract was built | The extract is built, and the run commits (`MANIFEST_FILE_READY`) with each stored source's failure in its `failures`, as a run where one stored source of several fails always did | A host that read a `FAILED` run as "nothing was written" reads `failures` on a committed run, as it already does for a partial failure. Nothing otherwise | #2506 |
| Cancelled while its extracts build | Each extract not yet built failed on the stopped run, and the run committed the tables built before the stop, with those failures | `CANCELLED`, as a run cancelled while its stored tables build always was: the walk stops before its next table of any kind, and nothing is committed. A generation written before the stop is in no manifest: in `auto` mode it is kept with the version's other generations ([retention](extracts.md#building-a-generation)), and the next run builds the generation after it. Under a host, generations are write-once, so that generation's number is used up: a host that instructs it again is refused (`extract-build-conflict` or the generation-recorded check) | A host that resumes after a cancel starts a new run, as it does after a cancel during the stored tables, and instructs every extract of the cancelled run at its NEXT generation, never the one it instructed before the stop | #2506 |
| Every stored source failed or was refused, and every extract failed too | `FAILED`; its failed-run `failures` named the stored sources only (the extracts were never attempted) | `FAILED`; its `failures` name every stored source and every extract | Nothing | #2506 |

## 3. Operators

### Configuration and startup

| Configured | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| An `admin.allowedHosts` entry that is not a hostname, an IPv4 address or a bracketed IPv6 address (a scheme, port or path, a leading `.` or `*`, or a trailing dot) | — (new setting) | Startup fails | Write each entry as a bare name or address | #2459 |
| A `contractLocationRoots` entry that is a relative path, another scheme than `gs://` or `s3://`, or a bucket with no `/` after it; a `contractLargeColumns` that is not a positive integer; a `store.onUnusable` other than `refuse` or `recreate` | — (new settings) | Startup fails. A `contractLocationRoots` entry may be a Windows drive path (`C:\contracts`), which is ignored outside Windows | Write a valid value | #2452, #2507, #2363 |
| A DuckDB connection whose `setupSQL` leaves a transaction open (a `BEGIN` without a matching `COMMIT` or `ROLLBACK`); only where `PUBLISHER_ALLOW_DUCKDB_SETUP_SQL` is set | 0.24.0: opened, and held the transaction for the connection's whole life. 0.24.1 already refuses it, as 0.25.0 does | The connection fails to open: `The setupSQL of DuckDB connection "<name>" leaves a transaction open` | End every transaction the `setupSQL` begins | #2472 (already in 0.24.1) |
| A `publisher.db` DuckDB cannot read (not a database file, cut short, or a block or log entry that fails its check) | Startup failed: up and not ready, `PUBLISHER_INIT_FAILED` with DuckDB's text | Startup fails the same way, with the new code `PUBLISHER_STORE_UNREADABLE`; `PUBLISHER_INIT_FAILED` and `initError` say why and list the ways to recover | Match on the code, not DuckDB's text. Restore the whole backup set, or set the new `store.onUnusable: recreate` where the store is a projection an orchestrator rebuilds ([migrations.md](migrations.md)). `recreate` logs `store_recreated` and counts `publisher_store_recreations_total{reason}`; it never sets aside a store another process holds (on Windows too, #2507), and logs `store_recreate_refused` instead | #2363, #2507 |

### New metrics

- **DuckDB memory and package sandboxes** (#2453). `publisher_duckdb_memory_bytes{owner}` (the
  memory DuckDB's buffer manager holds in the open instances, by owner, read at most every 10 s),
  `publisher_duckdb_memory_unread_instances{owner}` (instances a read skipped),
  `publisher_duckdb_package_sandboxes{last_query}` and
  `publisher_duckdb_package_sandbox_memory_bytes{last_query}` (`never`, `under_1h`, `over_1h`), and
  `publisher_duckdb_sandbox_opens_total{trigger}`. Package sandboxes do not multiply by
  `PUBLISHER_PACKAGE_LOAD_WORKERS`: load workers open no DuckDB instance. Nothing to do.
- **The memory governor** (#2482): `publisher_memory_native_bytes` (RSS less the JS heap in use),
  `publisher_memory_pressure_source{source}` (the larger of native and heap at the latest sample,
  while back-pressure holds) and `publisher_memory_stuck` (see [below](#the-memory-governor)).
- **(0.25.1) A cancelled reload** (#2473): `publisher_package_reloads_total{outcome}` gains the
  value `cancelled`, for a reload its client went away from (the previous model keeps serving). In
  0.25.0 and earlier such a reload counted as `failed`; one that runs out of time still does. A dashboard or alert that reads `failed` as every reload that did
  not succeed adds `cancelled`.

### Query cancellation metric

- **New counter.** `publisher_query_cancelled_total{reason,surface,dialect,cancelled_at_driver}`
  counts every query cancelled by a timeout or a client that went away, and whether its driver
  supports cancel and was asked to stop the statement, not whether it stopped ([cancelling a running query](configuration.md#cancelling-a-running-query)).
  `publisher_query_timeout_total` still counts every 504, now including a timed-out query whose
  driver finished late, which 0.24.x answered `200` (#2493).
- **A statement the driver cannot stop keeps its slot.** A `sqlSource` or `sqlTemporaryTable`
  answered at the timeout or a disconnect while its statement runs on (any driver but DuckDB's)
  now holds its `PUBLISHER_QUERY_MAX_CONCURRENT` slot until the statement settles, or for at most
  twice `PUBLISHER_QUERY_TIMEOUT_MS`, where 0.24.x released it at the answer. At the cap, a request
  may be refused `503` until that statement ends (#2504).

### The admin listener

| Configured | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| Callers reach the admin port by a name other than loopback (a Kubernetes service name, `host.docker.internal`) | Answered | Refused, `403 HOST_NOT_ALLOWED`; startup warns when `PUBLISHER_ADMIN_HOST` is off loopback and `admin.allowedHosts` is empty | Set `admin.allowedHosts` (`PUBLISHER_ADMIN_ALLOWED_HOSTS`, `--admin-allowed-hosts`, comma-separated) to the name in every `Host` the listener receives, without its port or a trailing dot. Behind a proxy that rewrites `Host`, list the rewritten name; the proxy owns the check on the name clients send. Behind a TLS-terminating proxy, a browser request that carries an `Origin` is refused, since its `https` origin never matches the listener's `http` one, and no setting allows it ([ducklake.md](ducklake.md#managing-ducklake-catalogs-the-admin-api)) | #2459 |

### Postgres sessions (#2461)

Every Postgres session now comes from one broker per process, with one budget per database
(host, port and database name; behind an SSH tunnel, the far end), shared by every connection and
environment that reaches it ([connections.md](connections.md#sizing-the-session-budget)).

| Configured | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `postgres.poolMax` (`PUBLISHER_POSTGRES_POOL_MAX`, `--postgres-pool-max`) | The most sessions each Postgres connection opened | A deprecated alias of `sessions.perDatabase` (default 5): the most sessions this server opens on one database, shared by every connection and environment that reaches it. Three connections to one database at 5 each used to open up to 15; now they share 5 | Size each database: the cap times the servers that reach it, plus build runners and headroom, under `max_connections` and the role's `CONNECTION LIMIT`. Raise `sessions.perDatabase` to raise it; a connection's `sessionLimit` only lowers it (the lowest of the two, and of `sessions.total`, is the cap) | #2461 |
| The wait for a free session | 30 s | 10 s (`sessions.waitMs`) | Raise `sessions.waitMs` if callers relied on the longer wait | #2461 |
| A statement's timeout on the database | The connection's own `statementTimeoutMilliseconds`, if any | A query's is 30 s under its timeout (270 s at the default), a catalog read's 30 s, a build statement's 60 min (`sessions.buildStatementTimeoutMs`, or a connection's `buildStatementTimeoutMs`); a connection's own still wins when lower | Raise `query.timeoutMs`, `query.maxTimeoutMs` or `sessions.queryStatementTimeoutMs` if long queries now time out | #2461 |
| A DuckDB connection's attached Postgres database | Opened sessions outside any cap | Holds one query session of its database, above the query floor and leaving room for one federated build (one fits from a cap of 5); one past that room is refused at load (`sessions-cap-too-small`, naming the cap that would hold it). The room does not grow with every cap: one attach fits at a cap of 2, none at 3 or 4, so raising a cap from 2 to 3 or 4 refuses an attach that loaded before | Raise `sessions.perDatabase` to the cap the warning names | #2461 |
| A federated build (an extract or materialization over a Postgres source, read through DuckDB) on a database whose cap is below 4 | Ran | Refused at once, `sessions-cap-too-small` naming the connection and the cap of 4 it needs: the build holds its attach and its own statement beside the floors | Raise whichever limit binds to at least 4: `sessions.perDatabase`, `sessions.total`, and any lower `sessionLimit` on a connection to that database (the cap is the lowest of them; `/status` `databases` shows it as `capEffective`) | #2461 |
| A connection with `pooler: "transaction"` | — (new field) | Session reuse and every per-session setting off, the connection's own `setupSQL` and statement timeout included; the log says so once | Put what the setup did into the pooler's or the role's settings | #2461 |
| A statement that sets a custom (dotted) setting (`set_config`, `SET app.x`) | — | Its session is closed instead of reused, so the next caller never reads `''` for an unset setting | Nothing | #2461 |
| New settings | — | `sessions.perDatabase`, `sessions.total`, `sessions.waitMs`, `sessions.queueMax`, `sessions.idleMs`, `sessions.maxLifetimeMs`, `sessions.loginsPerSecond`, `sessions.loginBurst`, `sessions.statementsPerDatabase`, `sessions.breaker`, `sessions.queryStatementTimeoutMs`, `sessions.metadataStatementTimeoutMs`, `sessions.buildStatementTimeoutMs`, `query.maxTimeoutMs` ([configuration.md](configuration.md)) | Nothing; the defaults hold | #2461 |

### SQL Server sessions (#2468)

Every SQL Server session now comes from the same broker and per-database budget as Postgres (the
server, the instance name or else the port, and the database name, folded to lower case), in place
of the driver's own pool per connection ([connections.md](connections.md#sql-server-type-sqlserver)).

| Configured | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| Several SQL Server connections or environments that reach one database | Each connection had the driver's own pool, up to 4 sessions (`poolMax`) | They share `sessions.perDatabase` (default 5), lowered by any of their `sessionLimit`s; the connector's `poolMin` and `poolMax` no longer apply. Three connections that could hold 12 sessions now share 5 | Size the instance: the caps of every database on it, summed over every Publisher process, plus headroom, under its `user connections` (Azure SQL: under the database's or elastic pool's session limit). Raise `sessions.perDatabase` if a database needs more; a connection's `sessionLimit` only lowers it. Name the database in every connection: one that omits it is counted apart | #2468 |
| A SQL Server statement's timeout | The connector's `requestTimeoutMs` (10 min unset), which bounds only the wait for the first row | A wall-clock deadline on the whole statement: a query's is 30 s under its timeout (270 s at the default), a catalog read's 30 s, an extract read's 60 min; a connection's own `requestTimeoutMs` still wins when it is lower. A query past it answers `504` as a timeout | Raise `query.timeoutMs`, `query.maxTimeoutMs` or `sessions.queryStatementTimeoutMs` if long queries now time out | #2468 |
| A login refused for lack of room (17809, or Azure SQL's 10928, 10929 or 10936) | 424 `CONNECTION_AUTH_FAILED`, or 502 where the server hung up | Opens the database's breaker; a statement that cannot get a session answers `503 CONNECTION_POOL_EXHAUSTED` with a `Retry-After` | Back off on the 503 | #2468 |
| A login Azure SQL could not serve (40197, 40501, 40613: a database being moved, throttled, or a serverless one paused) | 424 `CONNECTION_AUTH_FAILED` | 502 `CONNECTION_FAILED`, as unreachable | Retry; do not rotate credentials for it | #2468 |
| The program name a SQL Server session logs in with (`APP_NAME()`, `program_name`) | `node-mssql` | `malloy-publisher`, unless the connection sets an `applicationName` | Update a Resource Governor classifier, logon trigger or monitoring that matches on the old name | #2468 |
| `pooler` on a SQL Server connection | — (new field) | Ignored, with a warning: there is no transaction-mode pooler for SQL Server | Nothing | #2468 |

### Package loads (0.25.1)

This change ships in 0.25.1, a patch (#2473).

| Configured | 0.25.0 and earlier | 0.25.1 | What to do | PR |
| --- | --- | --- | --- | --- |
| `packageLoad.timeoutMs` (`PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS`, `--package-load-timeout-ms`), new | None: only a load's compile was bounded, at twice `packageLoad.jobTimeoutMs`; its fetch, its waits and the work after the compile were not | One deadline per package load, until it commits: from a request's arrival for a publish, a dry run or a reload; from its own start for a shared load of a published version; and from when a worker takes its job for a boot, watch or background load. At the deadline the load is cancelled (its fetch, its worker job, its Postgres statements) and answers 504 `PACKAGE_LOAD_TIMEOUT`. Defaults to twice `packageLoad.jobTimeoutMs` (4 minutes) | Nothing at the default. Raise it if packages legitimately take longer to load, a fetch from a slow location or a database slow to answer schema reads, say ([deployment.md](deployment.md#a-load-that-runs-out-of-time)) | #2473 (0.25.1) |

### Materialization metrics and rebuilds

- **Metrics.** The `kind` and `origin` labels of a `#@ persist` source's build, refusal and plan
  metrics read `materialize`. Update dashboards and alerts that filter on `persist` (#2395). The
  `code` label of `publisher_materialization_plan_findings_total` no longer takes the value
  `fold_siblings_unplanned`: the name fold it reported on is gone, so nothing produces it (#2495).
  Remove it from any alert that matches it.
- **Rebuilds.** None on upgrade: a query-shaped `#@ persist` source keeps its content address, and
  a bound table keeps serving (#2395). The one exception: a source that shares its build with a
  source now refused or left unplanned (a keyed extension under another `name=` that inherits a
  given-reading `where:`, a source its file's export list leaves out, one under a dot-directory) may
  move to its own address and rebuild once, with the same answers (#2495). Two `#@ persist` sources
  with the same build and two `name=`s shared a name fold; when one of them is now refused or not
  planned, the other is no longer folded with it. A source that had no table before (a
  table-shaped one, or one whose extension was refused with it, in the shapes listed in section 1)
  is built for the first time on the next run. Moving a line to `#(materialize)` rebuilds that
  source once.
- **Freshness metrics (#2503).** `publisher_materialization_pin_excluded_total{reason}` reads
  `expired` (past the bound) where it read `stale`, and counts later: a table past its window and
  within its bound is read, not excluded. `publisher_extract_refusals_total` no longer emits
  `reason="expired"`: an extract past its bound answers `SOURCE_REFUSED`.
- **Lapses.** A package recompiles its served copy at each table's bound, not its window.
- **Rollups over a joined stored source they do not read** (#2480) keep their content address, so
  nothing rebuilds on upgrade. A rollup table built on 0.24.x still records the unread source in
  its `builtFrom`, so if that source is rebuilt before the rollup is, the rollup rebuilds once more
  with it. Its next build records only what it reads, and it stops following that source.
- **Full refreshes of a redefined watermark.** An incremental extension whose computed watermark has
  its parent's name but another definition is rebuilt in full over the parent's table whenever that
  table changed, in place of a delta, and warns `materialize-extension-full-refresh` (#2486). Expect
  more compute for such a source, until its watermark is the parent's. Rows its deltas missed before
  the upgrade stay missing until that first full rebuild; `reseed` it once to recover them at once
  (section 1 says how). With the CLI's `--source <name> --reseed`, the incremental sources it is built
  over, its parent among them, rebuild in full too; a host's `BuildInstruction.reseed` on the one
  source rebuilds it alone.
- **Tables named before readable names (#2528).** A standalone table a release before 0.14 built
  under the name Publisher gave it then (`<source>__p<8 hex>`), or a persisted query's table named
  `<package>__<file>__<query>_query__p<8 hex>`, is no longer moved to its readable name and
  reclaimed: it keeps the name it has, and is rebuilt in place. There is no supported move to the
  readable name. Do not drop such a table by hand: the source then answers live until a forced
  build, and that build recreates the table under its old name.

### The memory governor

Only when `memory.maxBytes` is set (`PUBLISHER_MEMORY_MAX_BYTES`, `--memory-max-bytes` or the config
file); with it unset or `0` nothing here changes.

| Configured | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `memory.maxBytes` set, and back-pressure held (it starts when RSS reaches the high-water mark and lasts until RSS falls to the low-water mark, so RSS between the two keeps it) with the memory native (DuckDB and the runtime, more than the JS heap), nothing in flight, and RSS not 5% or more below what it was when the wait began (such a fall restarts the wait) | Back-pressure held for good: every query and load answered 503, `/status` said `throttled`, and `/health/readiness` stayed `200` | After the new `memory.stuckReadinessAfterMs` (`PUBLISHER_MEMORY_STUCK_READINESS_AFTER_MS`, default 10 minutes) the governor counts itself stuck: `/health/readiness` answers `503 {"status":"DOWN","reason":"MEMORY_STUCK"}`, liveness stays `200`, `publisher_memory_stuck` reads `1`, `publisher_memory_native_bytes` reports RSS less the JS heap in use (native allocators: DuckDB and the runtime), and `publisher_memory_pressure_source{source}` says which of native and heap is the larger at the latest sample while back-pressure holds ([details](deployment.md#a-memory-governor-stuck-on-native-memory)) | Give the container a `readinessProbe` on `/health/readiness`: only then does the orchestrator stop routing to the stuck pod. Alert on `publisher_memory_stuck` | #2482 |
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
  publish, and its dry run, refuse on an error finding; a request's `strict` overrides it. One
  exception from 0.25.1: a publish (or its dry run) that carries a `contractLocation` is a placement
  of a version its host accepted, and is not strict unless it sends `strict=true`. A host's
  publish or re-publish of a version without a `contractLocation` still gets `strictPublish`, so
  it sends `strict=false` ([section 2](#a-placement-is-not-strict-under-strictpublish-0251)).
- **A contract that cannot be read is never captured again on its own.** It reports
  `load-contract-unreadable` and the version compiles live, unchecked; a reload with `strict=true`
  captures it again, a recorded `contractLocation` that cannot be read included.
- **A check that cannot finish by the load's deadline, or whose read fails without saying the table
  is gone or not permitted** (an unreachable connection, a busy or rate-limited database, a timeout,
  an error Publisher does not know), reports `load-check-incomplete` and keeps the input's verdict: a
  refused source stays refused until a check completes. A failed read refuses only when the table is
  missing (`load-table-missing`) or the read is denied (`load-table-unreadable`). (Changed in
  0.25.1: see [Input refusals that heal on their own](#input-refusals-that-heal-on-their-own-0251).)
- **A query the warehouse rejects** because a column or table it read is gone starts a re-check of
  the version in the background, at most once a minute per version. (Changed in 0.25.1: see
  [Input refusals that heal on their own](#input-refusals-that-heal-on-their-own-0251).)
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

### Input refusals that heal on their own (0.25.1)

This change ships in 0.25.1, a patch (#2561, #2565), because on 0.25.0 a passing warehouse incident could refuse
every table on a connection and keep refusing it after the warehouse recovered, until a host
re-check, a reload or a restart. Three changes, and a fourth that keeps the version served while
they run. No setting, route or field is added. See [inputs.md](inputs.md#4-the-binding-check).

| Event | 0.25.0 | 0.25.1 | What to do |
| --- | --- | --- | --- |
| A read the database refuses: a revoked grant, a shared role's revoke (Snowflake's `does not exist or not authorized`, at the table, schema or database level), `permission denied` | Refused, `load-table-unreadable` or `load-table-missing`, until a host re-check | **Looser:** `load-check-incomplete`, the handle keeps its verdict; a query fails at the warehouse until the grant is back. Postgres, which answers a missing grant as a missing table, still refuses `load-table-missing` | Alert on `load-check-incomplete` in `/status` `inputFindings` if you relied on `load-table-unreadable` |
| A schema, BigQuery dataset, database or catalog missing; a DuckDB extension that did not download; credentials not found; an httpfs 404; a remote file pattern that matched nothing; a column or a function a `.sql()` reads that does not exist | Refused, `load-table-missing`, every table on the connection | **Looser:** `load-check-incomplete` | Nothing |
| A table that does not exist, in the database's own words for that one table | Refused at once, `load-table-missing` | Refused only if a second read, about three seconds later, still finds it missing; a table back by then (a dbt create-or-replace) is checked as read. A load that reads a missing table takes those seconds longer | Nothing |
| A version refused for a missing table, once the table is back | Refused until a host re-check, a reload or a restart | **Heals on its own:** Publisher re-checks it on its own timer, after about two minutes, then backing off to every 30 minutes (jittered, at most two at once per environment), until it heals or unloads. The timer re-checks only a refusal this server's own check found: a refusal a host pushes (a binding record) starts no timer, and the host heals it. A handle refused by both keeps the server's timer until its own check passes | A host cron of `POST …/checks {"mode":"refused"}` still works; it is no longer needed for this |
| A re-check (route, query-time or timed) whose load fails or times out | The version was unloaded until its next request | The new copy loads beside the one served and takes its place only once loaded: a failed load leaves the version served as it was. Under a memory governor that needs RSS below the low-water mark; above it the re-check reloads in place, as in 0.25.0 | Nothing |
| A query failing for the whole of an incident (`not authorized`, `Not found: Dataset`) | Re-checked the version once a minute | Once a minute at first, doubling while re-checks come back `load-check-incomplete`, up to every 30 minutes; reset when one completes | Nothing |

### Catalog reads this server had no session for (0.25.5)

This change ships in 0.25.5, a patch (#2591), because 0.25.0 to 0.25.4 read a catalog read the
session broker turned away (no free session in the database's metadata lane within
`sessions.waitMs`, `CONNECTION_POOL_EXHAUSTED`) as a failure of the table, which 0.23.1 never
did. Such a read says nothing of the table: it is now a check that did not finish, retried within
the request's deadline, and it keeps the previous verdict. No setting or route is added; one
`omittedSources` reason and one metric label value are. See
[materialization.md](materialization.md).

| Event | 0.25.0 to 0.25.4 | 0.25.5 | What to do |
| --- | --- | --- | --- |
| **(0.25.5)** A load, publish or reload whose catalog read of a stored source's upstream table the session broker turns away | Retried twice within 15 s, then the source was **refused** `upstream_unread` ("A source is refused: a table it reads could not be read from its warehouse's catalog") though the table exists; a host recorded it in its refusals and never built it | Retried until the load's deadline (less one read's bound), the load worker's reads included. A table read before keeps its last reading, as it did for any failed read. One with no earlier reading leaves the source, and any source built over it, out of the plan unrefused: `omittedSources` with the new reason `upstream_check_incomplete`, no `*-not-built` refusal. Publisher re-checks a version on its timer (as for a missing table's refusal), or re-derives an unversioned package's plan on the same backoff, until a read plans it; a run that plans the source re-derives the plan at once | A host keeps what it holds for an omitted source, as for any `omittedSources` entry, and treats `upstream_check_incomplete` as "not planned yet", not as a refusal |
| **(0.25.5)** A bind (a manifest bind, a load's bind, a run's commit) whose read of a bound table's column types, or their collations, the session broker turns away | The table was left out: "Could not read a database table's column types at bind; its sources answer live" (`catalog_query_failed`), so a freshly built table answered live, with a `database-table-unreadable` warning | Retried within the read's bound or the load's deadline; still turned away, the table **stays bound** on the column contract its build recorded and is read again on the bind's unread retry, which re-reads a table the broker keeps turning away a minute apart until a read completes or a bind replaces it, never giving up. Checks that need no read still apply: a source whose declared type moved takes it out (`declared_moved`), and a DuckLake 128-bit column is left out of reads. No `database-table-unreadable` warning: it is not answered live. A read that later finds it changed takes it out as before. A table a query's read failed on stays withdrawn until a read completes. A bind of a **new** manifest over a table already served, whose read is turned away, is not applied: the served table keeps its previous binding. A host's bind (`onFailure: refuse`) answers `503` (transient) and the new manifest must be bound again; a configured manifest is marked `bind_failed` and retried on its own. A rebind of the manifest bound now stays `bound`, serving its tables as last read | Nothing for a table bound or rebound. A host whose new-manifest bind answers `503` binds it again, after `Retry-After` |
| **(0.25.5)** An extract's describe at load the session broker turns away | `extract-origin-unreachable`: an extract with no generation bound was refused (readers `409 SOURCE_REFUSED`) | Retried until the load's deadline; still turned away, an extract with a generation bound keeps serving it (warned, as before), and one with none awaits its build, **not refused** | Nothing |
| **(0.25.5)** The binding check's read of an input the session broker turns away | `load-check-incomplete` after one wait of `sessions.waitMs` | `load-check-incomplete`, after retrying within the load's deadline | Nothing |
| **(0.25.5)** `publisher_materialization_plan_omitted_total{reason}` and `publisher_materialization_plan_findings_total{code}` | — | Each gains `upstream_check_incomplete` | A dashboard over a closed set of these labels adds it |

### Defaults that changed

| Configured | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `duckdb.memoryLimit` unset | A warning at boot; each DuckDB instance sized its own `memory_limit` at about 80% of the container, so N instances could commit N times that | Derived: half the memory ceiling (`memory.maxBytes`, else the tightest cgroup limit on the process, a container's or a systemd unit's `MemoryMax`, else the host's memory) divided by `duckdb.memoryBudgetInstances` (default `8`), at least `128MiB`, on every instance; a storage destination may hold the whole half, and an admin load keeps `admin.memoryLimit`. A query that needs more fails with a DuckDB out-of-memory error instead of the pod being killed | Nothing, or set `duckdb.memoryLimit` (and `duckdb.destinationMemoryLimit`) to choose it; `off` restores DuckDB's per-instance default. Watch `/status` `duckdbMemoryOvercommit` and the boot warning | #2483 |
| Package sandboxes, and environment `duckdb` connections locked as they open | DuckDB's 512 MiB `allocator_bulk_deallocation_flush_threshold` | `duckdb.bulkDeallocationFlushThreshold` (64MB), as every other session | Nothing | #2483 |
| The memory governor (`memory.maxBytes`) under pressure | Refused loads and queries until RSS fell on its own | Also gives memory back: flushes DuckDB's allocator and squeezes idle unlocked instances when it activates and every 30 s after; after 60 s of pressure, unloads the least recently used idle version that is not its package's `latest` (it loads again on its next request) | Nothing. `publisher_memory_releases_total{action}` counts what it released | #2483 |

## 4. Check before you upgrade

1. **Find stored sources** (`grep -rnE '#@ persist|#\(materialize\)|#\(rollup\)' --include='*.malloy'`),
   and run a dry-run publish (`POST …/packages?dryRun=true`) of each package that has one against a
   0.25.0 server (a preview started from the new release, not the running 0.24.x one, whose planner
   still reports the 0.24.x verdicts, `persist-not-materializable` among them): read its
   `materialize-*` warnings and serve verdicts before the upgrade. Under either spelling, look for
   `upstream_table_unusable` (a stored base reached only through another file's refinement, or two
   stored sources of one build placed apart by `name=`), `generated_build_failed` (a stored source its
   file's `export { … }` list leaves out) and a `materialize-not-built` warning naming a
   dot-directory ([section 1](#one-rule-for-stored-bases-across-files-2495)), as
   [materialization-migration.md](materialization-migration.md#upgrading-to-0250-persist-on-a-source-is-materialize)
   describes.
2. **Find dashboards and alerts that filter materialization metrics on `kind` or `origin` `persist`**;
   a `#@ persist` source's metrics read `materialize`.
3. **Find clients that read `persist` from v0 `PersistSourcePlan.origin`, `RefusedSource.origin`,
   `MaterializationItem.kind` or `SourceMaterialization.origin`, or v1 `BuildPlanEntry.kind` or
   `SourceMaterialization.kind`**, or match `persist-not-built`, `persist-invalid`,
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
   ([section 3](#the-admin-listener)). Find callers that `PUT` or load into a table a
   materialization build wrote: they now get `409 TABLE_OWNED_ELSEWHERE`
   ([section 2](#http-statuses-and-request-shapes)).
7. **From 0.24.0 only** (0.24.1 already refuses it): **find DuckDB connections whose `setupSQL`
   begins a transaction** it does not end, where `PUBLISHER_ALLOW_DUCKDB_SETUP_SQL` is set, and end
   it ([section 3](#configuration-and-startup)).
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
11. **Find Postgres databases several connections or environments reach.** Each now shares one cap
    of `sessions.perDatabase` (default 5), where each connection had its own `postgres.poolMax`;
    raise it (a connection's `sessionLimit` can only lower it), so the sum over your servers stays
    under the database's `max_connections`. At the default cap of 5, one attached Postgres database fits per
    database ([section 3](#postgres-sessions-2461)).
12. **Update clients** that read `503 DATABASE_BUSY` from a package load, `400` for a statement
    timeout, or retried after 30 s ([section 2](#2-api-clients-and-hosts)).
13. **Find malformed `#(column)` notes on extract query outputs** with a dry-run publish against
    0.25.0 ([section 1](#extracts-2494)), and find hosts that gate on `materializationSummary.counts`
    or the `/status` digest's `counts`, `notServed` or `hiddenNotServed`: they now count extracts.
    Clients with a closed enum for `MaterializationItem.kind` or `tier` accept `extract`, and
    clients that count a package status's `serveVerdicts`, or read every row as a stored table's,
    exclude rows whose `tier` is `extract` ([section 2](#response-fields)).
14. **Find clients that switch over `LoadFinding.severity`** and handle `info`
    (`load-input-columns-added`, [section 2](#response-fields)).
15. **Find hosts that store and serve manifests**, and pass `mergeKeyNotUnique` and `lateRows`
    through exactly as Publisher wrote them ([section 2](#response-fields)).
16. **Find clients that retry a raw write after a `504`**: on any dialect, DuckDB included, the
    statement may have completed, so check before resending it ([section 2](#http-statuses-and-request-shapes)).
17. **Find where `duckdb.memoryLimit` is unset** (`PUBLISHER_DUCKDB_MEMORY_LIMIT`, `--duckdb-memory-limit`
    or `duckdb.memoryLimit` in `publisher.config.json`): those servers now derive a limit from the
    memory ceiling ([section 3](#defaults-that-changed)). After the upgrade, read the boot log and
    `/status` for `duckdbMemoryOvercommit`, set or derived.
18. **Read `/status` `inputFindings` before the upgrade, on a 0.25.0 preview** of each published
    package: every error finding there refuses its sources once 0.25.0 serves it. Restore the
    tables, or republish the versions, first; or start 0.25.0 with `refuseOnDrift=false` and turn
    it on once the list is empty. Make clients treat `409 SOURCE_REFUSED` as not retryable on
    another replica, with one exception: an extract not built here (`finding.code`
    `load-table-unbuilt` with an `extract` object; over MCP `details.finding.code` and
    `details.extract`) is retried once on another replica. Branch on those, not on
    `detail.legacyReason`; `load-table-expired` is never retried.
19. **Find SQL Server databases several connections or environments reach.** They now share one
    cap of `sessions.perDatabase` (default 5), where each connection had the driver's pool of up to
    4; raise it (a connection's `sessionLimit` can only lower it), so the sum over every database on
    the instance and every server stays under the instance's `user connections`
    ([section 3](#sql-server-sessions-2468)).
20. **Find hosts and clients that read `ManifestEntry.error`, or send `storageDestinationName` in
    place of `destination` on an extract's manifest entry** ([section 2](#response-fields)): read
    failures from `BuildManifest.failures`, and send `destination`.
21. **Find clients and alerts that read a `/status` `loadErrors` entry's `transient` with `sources`**,
    or match upstream-table sentences in a stale message or a `model-recompile-failed` warning, and
    read upstream drift from `/status` `inputFindings` instead ([section 2](#response-fields)).
22. **(0.25.1) Find hosts that set a table's freshness through the build manifest**
    (`freshnessWindowSeconds`, `freshnessFallback` or `freshnessMaxSeconds` on its entries) where
    the model declares a different window, fallback or bound, or none: 0.25.1 ignores the
    manifest's, so declare them in the model before the upgrade, and find clients that read the
    window or fallback from a run's manifest
    ([section 2](#the-declaration-alone-decides-freshness-0251)).
23. **(0.25.1) Find model text that reads a storage destination's schema by physical name, or
    reads at a version** ([section 1](#model-text-reads-only-its-own-packages-extracts-0251)):
    `grep -rnE "AT \(VERSION|__x[0-9a-f]{16}__g[0-9]+|__p[0-9a-f]{8}|__g[0-9]+__[0-9a-f]{12}" --include='*.malloy' <packages>`.
    A package that loads on 0.25.0 with a `physical-table-read-by-name` warning reads one of those
    tables by name: on 0.25.1 that read is refused unless it is the package's own extract read
    through its target.
24. **(0.25.1) Find storage destinations that share a catalog with a managed connection and set no
    `destinationSchema`, or set it to `main`** ([section 1](#model-text-reads-only-its-own-packages-extracts-0251)): 0.25.1 warns
    `destination-builds-into-main` and leaves that destination's tables in `main` (extracts and stored tables) unprotected from other
    packages' model text; from 0.26.0 the environment fails to load. Create a schema of the
    destination's own and set it.
25. **(0.25.1) Find hosts that rely on a placement being refused over drift**: a publish that
    carries a `contractLocation` and no `strict` is no longer strict under `strictPublish`, so a
    worker places the version degraded where it answered `424 INPUTS_REFUSED`. Send `strict=true`
    on a publish that must be refused. A host's publish or re-publish of a version without a
    `contractLocation` still gets `strictPublish`, so it sends `strict=false`: the user's first
    publish strict; every placement, host publish or re-publish and reload `strict=false`, except
    the one-time capture load (`strict=true`)
    ([section 2](#a-placement-is-not-strict-under-strictpublish-0251)).
26. **(0.25.1) Find clients that show a package data file's `rowCount`**, and read it as optional:
    it is absent in a package with a gated model or one that did not compile. Find callers of
    `/compile` with `includeSql` in a package that serves no model yet: they get a
    `compile-sql-withheld` warning and no `sql` ([section 2](#http-statuses-and-request-shapes)).
27. **(0.25.1) Find alerts and hosts that read `load-table-unreadable`, or that run
    `POST …/checks {"mode":"refused"}` to heal refused tables**
    ([section 3](#input-refusals-that-heal-on-their-own-0251)): the binding check no longer reports
    a permission denial as a refusal, only as `load-check-incomplete`, and Publisher re-checks a
    table its own check refused on its own timer (a host's refusal it leaves to the host).
28. **(0.25.1) Find clients that retry a publish or a reload on `503 ADMISSION_REFUSED` with `Retry-After`**:
    a package load that runs out of time now answers `504 PACKAGE_LOAD_TIMEOUT` with no
    `Retry-After` (and so does a report write whose reload runs out of time, rolled back, where it
    answered `500`). Handle it as a failure of that request, not to retry automatically or at once,
    and raise `packageLoad.timeoutMs` for a package that needs longer
    ([section 2](#http-statuses-and-request-shapes)).
29. **(0.25.1) Find incremental extracts over another extract or a stored source**: each build is
    now a full generation, so expect more read and write per build, and a host that sends an
    `incremental` instruction for one gets back a full entry (`<address>__g<generation>`, no
    `base`) ([section 1](#extracts-2494)).
