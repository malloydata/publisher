<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Materialization (Malloy Persistence)

Materialization pre-builds a Malloy source into a physical table so queries read the table instead of recomputing the source. You annotate a source `#(materialize)`, and Publisher builds it, records a manifest, and serves queries from the built table.

This doc covers the open-source Publisher's materialization surface — how to declare it, the rules Publisher enforces, how to build on demand or on a schedule, the `malloy-pub` CLI, and how a self-hosted (standalone) deployment differs from a control-plane-driven (hosted) one.

Materialization decides which stored table answers a source. When a table can no longer serve, its source is unbound, and answers live or is refused by its declared fallback ([bindings](design/bindings.md)).

> **How to write it.** Materialize a **source** with `#(materialize)`: the table is built in the source's own warehouse, and `name=` is optional (it sets the start of the table's name, schema or dataset included, the whole name except under `scope: "version"`; without it Publisher names the table). Roll a **measure** up with `#(rollup) grain=[…]` ([preaggregation.md](preaggregation.md)). Store a **view** or a **named query**'s result with `#(materialize)` too ([persisted views](#persisted-views-materialization-v2), [persisted named queries](#persisted-named-queries-materialization-v2)), and `#@ -persist` opts a reader out. Both are always read: there is no server switch. A copy of a source in a lake is an extract, `#(extract) into=` ([extracts.md](extracts.md)). [The served copy](#the-served-copy-materialization-v2) documents how a materialized source is served.
>
> **`#@ persist` is retired.** A positive `#@ persist` an author writes, bare or keyed, on a source, a view or a named query, fails the publish and the load as `persist-retired`, and its message is the `#(materialize)` line to write in its place, carrying the same keys (a keyed line on a view or a named query fails as `persist-retired-key`, with the same rewrite). `#@ -persist` stays valid: it opts a reader out. Moving a query-shaped source from `#@ persist` to `#(materialize)` rebuilds it once, under a new entity id; a view or a named query moved builds exactly as before. `#@ preaggregate` and `#(preaggregate)`, the retired spellings of `#(rollup)`, fail the publish and the load as `preaggregate-retired`, naming the exact `#(rollup)` line to write ([preaggregation.md](preaggregation.md#the-retired-spellings)). [materialization-migration.md](materialization-migration.md) is the recipe for moving to `#(materialize)` and `#(rollup)`.

## Declare what to persist

Annotate a source with `#(materialize)`. No `##!` flag is needed:

```malloy
source: raw_orders is duckdb.table('data/orders.csv')

#(materialize) name="order_summary"
source: order_summary is raw_orders -> {
  group_by: category
  aggregate:
    total_orders is count()
    total_revenue is amount.sum()
}
```

A misspelled route fails the publish and the load with code `materialization-near-miss`, naming the spelling it meant: `#(materialise)` or `#(Materialize)` for `#(materialize)`, a misspelled `#(rollup)`, `#(extrct)` for `#(extract)` (within one edit, so `#(exact)` and `#(extra)` are not caught), `#(colum)` for `#(column)` (within one edit and bracketed, so `#(volume)` and the renderer's `# column` are not caught), and, for `#@ persist`, `#@persist` (no space), `# persist` or `#(persist)` (another route), and `#@ persits` (a misspelled directive). A near miss of a route that is not a materialization (`#(clasification)`) stays an `annotation-near-miss` warning. See [packages.md](packages.md#annotations-that-do-nothing) and [Fails the load, or refused alone](#fails-the-load-or-refused-alone).

`name=` is the physical table Publisher writes. Materialize the sources that are expensive to compute and reused by many queries; leave cheap or rarely-read sources live. The source need not be query-shaped: a plain `extend` over a table is stored as written, `where:` applied, as a query-shaped source (`raw -> { … }`) is. The [materialization tuning guide](../skills/malloy-materialization/reference/tuning.md) helps decide.

`name=` may also name the container the table goes in — `name="analytics.order_summary"` writes `order_summary` into the `analytics` schema/dataset rather than the connection's default one. The container must already exist; Publisher does not create it. On BigQuery a dataset is required, since a table cannot live outside one.

A database table's container is checked when the package is planned, once per connection and container: a BigQuery dataset in the project the `name=` names (`name="proj.analytics.t"`), else the connection's billing project, where the build's unqualified `CREATE TABLE` lands (not its default project, when the two differ), and in the connection's location when it declares one; a Postgres, Snowflake or DuckDB schema. A table whose container does not exist, or whose BigQuery dataset is in another location than the connection's, stays in the build plan with a `*-not-built` warning, reason `container_not_found`, naming the container (and both locations, for a mismatch). Its build fails until the container exists: create it, or change `name=` and publish again. No reload is needed. A read that fails (a permission, the network, its 15-second timeout) refuses nothing; the build checks again before it writes anything, and stops there with a `container_not_found` error, not retryable, rather than failing on the warehouse's own "not found". Other dialects are not checked.

A published version is checked when it is published, not when it loads; a package with no version is checked at each load. Either way the check only warns, under the same `*-not-built` code, with the same `reason`, and refuses nothing: the source stays in the build plan, so the plan does not depend on what the database holds at that moment. With no table built it follows its [fallback](#freshness-a-window-and-a-fallback): it answers live, or 409 `SOURCE_REFUSED` when `freshness.fallback` is `refuse`. The build checks the container before it writes anything and fails that source alone, and a run after the container exists builds it with no reload. The same holds for a BigQuery build that reads two locations, below: the publish or load warns, and the build fails.

On BigQuery the plan also reads the location of each dataset a build reads, once per connection and dataset, beside the `name=` containers. No one BigQuery query reads across locations, so a build whose reads span two locations (a table in a `US` dataset joined to one in `EU`) would fail at the warehouse. The publish or load therefore warns, under a `*-not-built` code with reason `cross_connection_location`, naming each location and its datasets. Nothing is refused: the source stays in the build plan and is not in `refusedSources`. A run that builds it fails that source alone and builds the others. With no table built the source follows its [fallback](#freshness-a-window-and-a-fallback), as above. Publisher never moves a source on its own: declare an `#(extract)` of each side into one database ([extracts](extracts.md)) and query the extracts, which read their copies there. No stored table is built over an extract (`extract_reader_stored`, [Stored tables over an extract](extracts.md#stored-tables-over-an-extract)), so the source that reads both extracts has no stored table of its own. A dataset whose location cannot be read, or that its read does not find, refuses nothing, and a build whose reads are not known (an `.sql()` source) is not checked. Other dialects are not checked.

The name is a plain identifier path: dot-separated segments of letters, digits, `_` and `-`. Publisher quotes each segment for the target warehouse itself, so case is preserved (`name="OrdersDaily"` creates `OrdersDaily`) and a reserved word works (`name="order"`). Don't quote inside the value: a name holding quotes, spaces, backticks or semicolons, such as `name="\"Orders Daily\""`, fails the publish and the load (`materialize-invalid`), because the name is written into the build's DDL.

Each source needs a table of its own. When two different sources' `name=` puts them on one table (two models each materializing a source at `name="summary"`, say), each build overwrites the other's, so the author's collision fails the publish and the load, code `materialization-table-collision`, naming the sources, until each has a `name=` of its own. That holds on every route: `#(materialize)`, persisted views and persisted queries. A source with no `name=` cannot collide this way: it takes a readable name that hashes its model and its name ([Whose table it is](#whose-table-it-is)), so two models each materializing a source named `summary` build two tables. In a published version of a `scope: "version"` package a `name=` only starts the readable name, so it cannot collide either; in an unversioned package a `name=` is written as given whatever the scope, so two equal ones collide. Two names are compared by their table segment: they collide when the containers of the shorter end the longer's, since a name written with fewer containers lands in the connection's default schema or dataset, which the load cannot see (`name="main.t"` and `name="t"` are one table on DuckDB, `proj.ds.t` and `ds.t` on BigQuery). So `name="t"` beside `name="other.t"` fails the load even when the default schema is not `other`: a deliberate false positive, since a missed collision would serve one source the other's rows. Write both names with their container to keep them apart. There is no opt-out: `PERSIST_COLLISION_ENFORCE` was removed, and a server that still sets it warns at startup that it is ignored. The same source reached from two models shares its table legitimately, since its content address is the same: only different sources on one table collide. A clash of names Publisher generates itself (a persisted view's or query's generated build source, a rollup's generated name across models, or a readable-name clash found at run time) is not the author's mistake, and stays a refusal of the source alone.

### Whose table it is

Packages, and environments, can share a connection, so Publisher's own builds (auto-run) never name a table after the source alone:

- **Without `name=`** (a `#(materialize)` source with none, a persisted view or query, or a rollup), the table takes a readable name: `<package>__<file>__<source>__p<8 hex>`, for example `ecommerce__orders__order_summary__pda155503` (in environment `prod`). See [Readable table names](#readable-table-names). Two packages that each materialize a source called `order_summary` on one schema build two tables, and each serves its own rows.
- **With `name=`** (on `#(materialize)`), the table is called exactly that, since the author chose it and a reader outside Malloy may rely on it. So before every build Publisher checks who holds the name, and marks the table it builds with a comment, `malloy-publisher:table owner=<environment>/<package>` (URI-encoded). A name that is free, or held by a table marked as this package's, is built. A table with no mark is built only when this package's own committed runs say they wrote it there (a table from before the mark existed), and is then marked. Anything else (a table another package marked, any view, including a `name=` view an earlier release made ([leftover `name=` views](#the-name-view-materialization-v2)), a table Publisher did not make, or a table with no mark this package's records do not name) refuses that source before anything is written, and it answers live: the run's `failures` names the holder, coded `table_owned_elsewhere`. A holder that cannot be read (the probe fails, or the dialect cannot be asked) refuses it too, coded `table_ownership_unverified`, since building would overwrite whatever is there. The package's older entries for a refused table are retired at once, so it never goes on serving rows another package wrote, and a retired entry never again counts as this package's record of the table (for the unmarked-table rule above). Give one of the sources another `name=`, or drop the other table if nothing needs it.
- **A `name=` that ends the way Publisher's own names do** (`__p` and 8 hex digits, or `__v<version>_` and 8 hex digits, the shape before readable names) fails the publish and the load, on every route (`materialize-invalid`, `persist-view-invalid`, `persist-query-invalid`, and `persist-invalid` on a v1 source): it could be another package's default-named table, which carries no mark and which that package builds without a check. The build-time check stays behind it, and refuses such a name coded `table_owned_elsewhere` should one reach a build.
- **Two builds of one `name=` at once** on one server are taken in turn, from the check until the mark is written, so the second sees the first one's mark and is refused rather than both building the table.
- **Reuse** (skip-if-unchanged) of a table at a `name=` holds only while the table is still marked as this package's; otherwise the source is rebuilt, and checked as above.
- **A reclaim** (an archived or deleted version's tables, a table a rename replaced) skips a table another package has marked since the run built it: it is that package's now. It is retired, not reported as owed. The table at an author's `name=` it drops only while the table carries this package's mark, naming the very place it is in ([what proves a table is the package's](#the-drop-route)): any other is kept and logged (`guard: "not_marked"`), and is not reported as owed. That holds for a table an earlier release built in a storage destination too. The staging or backup copy a crash may have left beside a kept table stays with it, and the log names where one may be (`copiesNotChecked`); when no table is found at the name, only those copies are dropped, the backup only while it carries this package's mark. A table without the mark (one built before the mark existed, or one whose mark was removed) is its owner's to drop. On a managed connection a reclaim never reads or drops a table outside the schemas its builds write (`guard: "outside_managed_schemas"`). It also skips any table whose table segment another committed run of the package names, in any place or container: that run's table may be this very one, so it is kept and logged `may_be_served` (see [the rename rule](#the-rename-rule)). And it skips a table a later release's ingest filled (some run of the package marks it with a `dlt`, on its manifest entry or its recorded write), whichever run names it, which a server rolled back from that release leaves in place, since its rows may exist nowhere else.

Host-orchestrated builds are not checked or renamed: the host chooses their names. From 0.16.0 they are marked, as is every other database table a build writes (an auto-run's default-named tables included), so a caller's drop can prove a table is the package's once its run's record is gone ([the drop route](#the-drop-route)). Under `scope: "version"` a `name=` sets the start of the table's name, schema or dataset included, and the version and hash follow it (`name="analytics.summary_t"` builds `analytics.summary_t__v1_2_0__p<8 hex>`; see [Readable table names](#readable-table-names)), so that table is the version's own and is not checked either. The hash and the mark keep packages apart within one server; two servers whose environments and packages have the same names must not point those packages at the same schema. The mark is written right after each build; a server that stops between the build and the mark leaves a table this package's own records name once the run commits, and otherwise a table its next build refuses, which dropping it clears.

**Upgrading from a release before package-owned names.** The first auto-run of each package rebuilds its default-named tables under their new names, once. The old tables are not dropped: deleting the old runs removes their records only, so drop each old table yourself through its connection once no remaining run, of any version, names a table with that name in any place ([Dropping a run's tables](#dropping-a-runs-tables)). Until that first build a package serves its old tables as it did before, so build every package once after upgrading. A `name=` table two packages both wrote (both their records name it) is claimed by the first of them to build again, and marked; the other is refused it from then on and answers that source live.

### Readable table names

A table Publisher names itself reads what it is in a warehouse listing:

```
[<container>.]<package>__<file>__<source>[__v<version>]__p<8 hex>
```

- `<package>` is the package's name, and `<file>` the declaring model's base name, with no directory and no extension (`models/sales/orders.malloy` reads `orders`).
- `<source>` is the source the table is built for. A persisted view reads `<source>_<view>`, a persisted named query its query's name, and a rollup `<base>_by_<grain dimensions>` (`orders_by_category_order_month`). A query, a view or a source whose names read alike (a query `top` beside a source `top`) still build two tables, since the hash is over the generated source's full name.
- `__v<version>` appears only under `scope: "version"`, as the release's numbers (`__v1_2_0`); a prerelease or build suffix is not shown.
- `__p<8 hex>` is always there: 8 hex of a hash over the table's identity (the environment, the package, the full model path, the source and the version). It keeps two packages, or two environments, on one schema apart, and tells apart what reads alike.
- `<container>` is a rollup's `name=` container (its own, or its base's), or a `name=`'s schema or dataset under `scope: "version"`.

Each part is lowercased, and every character outside `a`–`z` and `0`–`9` becomes `_` (runs collapse, so `__` only ever separates parts); a part that starts with a digit takes a `t`. The name is fitted to the warehouse's identifier limit, less the 13 characters a build appends to its staging copies: 50 characters on Postgres (and Redshift), MySQL, Trino and Presto, 115 on SQL Server, and 120 elsewhere. When it does not fit, the package and file are cut first and the source last; the hash is never cut. A hosted deployment names its tables with the same prefix, `<package>__<file>__<source>[__v<version>]`, and a tail of its own.

- **A `name=` sets the start of the name.** In an unversioned or `scope: "package"` package, where a table can sit at a stable name, a `name=` is the table's exact name, schema included, with nothing appended. Under `scope: "version"` it replaces `<package>__<file>__<source>`, and its schema or dataset is the container: `name="analytics.summary_t"` builds `analytics.summary_t__v1_2_0__p<8 hex>`, and `name="summary_t"` builds `summary_t__v1_2_0__p<8 hex>`. The `name=` part is written as you wrote it, lowercased (`name="Summary_T"` builds `summary_t__…`), and cut from its end if the whole does not fit; the version and hash are never cut. Lowercasing is the only change: a `name=` whose table part the name would otherwise rewrite (a space, punctuation such as `-`, a leading digit, or `__`) fails the publish and the load of that version with its route's code (`persist-invalid`, `materialize-invalid`, `persist-view-invalid` or `persist-query-invalid`), as a rollup's `name=` does in any package. Use letters, digits and single underscores, starting with a letter. In an unversioned or `scope: "package"` package the `name=` is the table's exact name and is not checked this way.
- **Two models with the same base name** (`us/orders.malloy` and `eu/orders.malloy`) give names that differ only in the hash. Nothing collides, but a person browsing the schema cannot tell them apart; rename one file (`us_orders.malloy`) if that matters.
- **A table several sources share** (one content address) is named after the source with the smallest model path, then the smallest name.
- **A different `name=` is a different table.** Two sources that compile to the same build SQL (they differ only in gates applied at read, such as `#(authorize)`) share one table only when they name the same one: the same `name=`, no `name=` at all, or the same source reached from two models. Two `name=`s that name different tables build two tables, each under its own name, and each source is bound to its own; a source with no `name=` beside one that has one keeps its own readable table. When two such sources also share one `name=`, they are two definitions writing one table, an author [collision](#whose-table-it-is): the package does not load until each has a distinct `name=`. Which table a source gets never depends on build order. Adding or removing a same-SQL source with a `name=` rebuilds once every source of that build with a `name=` of its own (an incremental one seeds in full), since each one's table moves to, or back from, an address of its own. Two `name=`s are one table when they meet as the collision check reads them: case folded where the warehouse folds it (`Orders` and `orders` on DuckDB), and a name with fewer containers meeting one that ends the same way (`main.t` and `t`), so such names share one table; names in different schemas or datasets (`s1.t` and `s2.t`), or quoted names differing in case where the warehouse keeps case (`"T"` and `"t"` on Postgres), get a table each. A bare name that may be either of two such tables (`t` beside `s1.t` and `s2.t`) shares with neither: it is an author collision, so the package does not load.
- **Two sources whose names would be one table** fail the load, as any author's [collision](#whose-table-it-is) does: neither is served from it. A run never builds the second over the first: should two names still meet (two sources of one model that share a name, such as a materialized source named like a persisted view's generated build source beside it, or a hash collision), the second source is not built, is answered live, and is listed in the run's `metadata.refusedSources` with reason `table_name_collision`.

**What renames a table.** A table keeps the readable name it was first built under while its source keeps its content address and its place: moving or renaming the model file, renaming a source whose SQL is unchanged, or another source coming to share the table does not rename it, unless another source of the run now takes that name itself (a source renamed beside a new source of its old name), in which case the renamed one moves to its own readable name. A new name comes with a change of the name's container (a rollup's `name=` container, a `name=`'s schema), of a `name=` under `scope: "version"`, or of the source's content address together with any of those or with its file or source name. What happens to the table at the old name is [the rename rule](#the-rename-rule) below. `<file>` is the model that declares the source, wherever it is imported.

**Upgrading to readable names.** A table built before them, at `<source>__p<8 hex>` (or `<source>__v<version>_<8 hex>` under `scope: "version"`), keeps serving until its source's next auto-run, scheduled or on demand, which builds it again under its readable name, and the old table goes by [the rename rule](#the-rename-rule). An incremental source is the exception: its ledger is keyed by its table's name, so it stays at the old name, and is built incrementally there, until it is next reseeded (`--reseed`), which builds it in full under its readable name. Anything that read a default-named table by name outside Malloy has to read the new name; give the source a `name=` where it needs a fixed one.

#### The rename rule

When an auto-run builds a source's table under a new name or in a new place, its old table (the one an earlier run of the package built for the same source, on the same connection) is reclaimed once the run has committed and every loaded copy of the package is bound to it, when Publisher can prove the table is its own, and is otherwise left where it is. It is its own only when all of these hold:

1. **Publisher named it.** The old name ends in one of Publisher's own suffixes (`__p<8 hex>`, or `__v<version>_<8 hex>` from before readable names), which an author's `name=` is refused.
2. **This package's records say so.** A committed auto-run of this package, on the same serving line (the unversioned package, the versions that share `scope: "package"` tables, or the one version under `scope: "version"`), built that name for the same source, on the same connection. A table a host's instructions named is the host's.
3. **No other package's mark is on it** (see [Whose table it is](#whose-table-it-is)).
4. **The replacement is live.** It committed, and it is what the package serves.
5. **Nothing else names it.** No source the package serves now is at a name that may be the same table, and no run outside the serving line (another version's own run, a host's run for another version) names it. "May be the same table" is by table segment alone, compared without quotes or case, whatever the container or the place: a table's name does not say where it is, two places can reach one table (two connections that are two names for one DuckLake), and nor does a container (on DuckDB a two-part name may be a catalog's or a schema's, so `memory.t` and `main.t` are one table). No config, and no read of the table, is trusted to tell them apart. An active run that has claimed a name that may be the table, to write (an orchestrated run of another version), keeps it too.

So a table a container-only change, or a place an earlier release built it in, left behind under the table segment the source is served under now is never dropped, whether or not the two are one table: it is kept and listed as `may_be_served` (below). A table served at that very name in that very place is the served table, and is simply forgotten.

The rule is decided, and the tables dropped, under the lock a run's start takes (the package's lock for an unversioned package; the version's and then the package's table lock for a version), from a fresh read of the runs, and only while the run is the newest the package serves and no run of its serving line is active; otherwise nothing is decided, and the records wait for the next auto-run to commit (a host-instructed run never reclaims). The probe that finds a kept table gone runs before the lock, a few tables at a time; on Snowflake and MySQL a table the session cannot see is not taken as gone. A source renamed again before its old table went (A to B to C) is judged against the table the package serves now, so the oldest table still goes. A table a run built under the source's own bare name before package-owned names is never offered: it is not provably this package's.

So these are reclaimed: a rollup whose `name=` leaf changed or was removed; a `name=` prefix or container changed under `scope: "version"` (in the version, as well as when the version is archived); and the readable-name table a source had before the author gave it a `name=`. A container change that keeps the table segment keeps the old table. A table named before readable names (`<source>__p<8 hex>`, before 0.14), or a persisted named query's table named before its readable name dropped the generated `_query` (`<package>__<file>__<query>_query__p<8 hex>`), is no longer moved since 0.25.0: it keeps its name.

**Kept, and listed.** A table at an author's exact `name=` (outside `scope: "version"`) that changed or was removed is never dropped: the author chose it, and a reader outside Malloy may rely on it. Nor is a table an earlier release's run built in a storage destination that is no longer configured, which Publisher cannot reach. Nor is a table left in another place under the name the source is served under now (`may_be_served`): it may be the very table the package serves, reached under another name for its place. That is the trade-off: a table in a place that is truly apart is kept too, since nothing Publisher can read proves it apart. Each is listed on the run record, `metadata.keptTables` (`{sourceEntityId, sourceName, physicalTableName, connectionName, storageDestinationName?, reason}`, `reason` one of `author_name`, `destination_missing` and `may_be_served`), carried forward by each later run until no committed run names it in its place any more (the runs that built it deleted; a delete is record-only), or its name is used again in its own place, or until a run finds it gone (dropped by hand), and raised as a package warning, `table-kept` (`warn`, `subject` the source or a rollup's base, `reason` the kept table's reason, the message naming the table and where it is). An `author_name` or `destination_missing` table whose table segment the source is later served under in another place or container is listed as `may_be_served` from then on. Drop an `author_name` table yourself once nothing reads it: check that no remaining run, of any version, names a table with that name in any place, then drop it yourself through its connection ([Dropping a run's tables](#dropping-a-runs-tables)). A `destination_missing` table may be one the package still serves, when the destination was renamed rather than removed: check before dropping it. A `may_be_served` table may be the table the package serves now: find out whether its place and the served one are one before doing anything with it. Publisher never advises dropping it, and never drops it.

**Clearing a `may_be_served` warning.** Once you know what the table is, delete the runs that built it in its old place (a delete is record-only); the next auto-run finds no committed run naming it there and stops listing it. Leave the table, or drop it by hand if you have found it is not the served one. On Snowflake and MySQL this is the only way to clear the warning: their catalogs hide tables a grant does not show, so a run never takes a kept table as gone, even after it is dropped by hand; deleting the runs clears it there too, for any kept table.

Out of scope, and left as before: a rename together with an edit to the source's SQL (a new content address), a connection change, and a source removed from the package. Those tables stay until you drop them yourself through their connection ([Dropping a run's tables](#dropping-a-runs-tables)).

A table that is not dropped is logged with the check that kept it (`Keeping a table a readable name replaced`, `guard`, which reads `author_name` for an author's name, `destination_missing` for a destination no longer configured, `may_be_served` for a table left under the served name in another place, and `still_served` for the served table itself). The run records each table it replaced, so one that is not dropped because the server stopped first, the drop failed or left it in place, the bind failed, or a check that may yet pass kept it (the replacement not committed or not yet served, another run still naming it) is tried again by the package's later runs. Reclaims count as `drop_tables_total{occasion="reclaim"}`. These checks read this server's records only: servers that share a schema must move to this release together, or one may drop a table another still serves.

| `guard`                     | Why the replaced table is kept                                                             |
| --------------------------- | ------------------------------------------------------------------------------------------ |
| `replacement_not_committed` | The run committed no table for the source.                                                 |
| `not_serving_replacement`   | The newest run of the serving line does not serve the replacement there yet.               |
| `not_in_package_records`    | No earlier run of the package built the old table there.                                   |
| `still_served`              | A served table at the old place may be the old table.                                      |
| `may_be_served`             | A served table elsewhere shares the old name's table segment (listed in `keptTables`).     |
| `still_referenced`          | A committed run off the serving line, or an active run, names the old table segment.       |
| `author_name`               | The old name is an author's `name=`, which Publisher never drops (listed in `keptTables`). |
| `destination_missing`       | The old table is in a storage destination no longer configured (listed in `keptTables`).   |

### `storage=` fails the load

`storage=` on a source or a rollup fails the load (`storage-retired`, since 0.28.0), naming the `#(extract) into=` note to write in its place: an extract of that destination's catalog, read only from its copy, never live ([extracts.md](extracts.md#retired-storage-declarations)). A rollup is told to remove it: it is built in its base's warehouse. On a view or a named query, `storage=` fails the load (`materialize-retired-key`, `persist-retired-key`), with the `#(extract) into=` line to write instead. A `storage=` that names nothing (empty, only whitespace, a list or a block) fails the publish and the load with the route's `*-invalid` code. A source on a `managed` DuckLake connection is built in that connection, like any database table.

### Opting a reader out: `#@ -persist`

`#@ -persist` is Malloy core's own opt-out, and it is not deprecated: Publisher honours it for `#(materialize)` sources ([materialization-migration.md](materialization-migration.md#persist-opt-out)).

A source that `extend`s a materialized source, and declares no `#(materialize)` of its own, reads the stored table too — the extension adds computed fields on top of the stored rows rather than recomputing them. Annotate the extension with `#@ -persist` when you want it recomputed live instead:

```malloy
#(materialize) name="order_summary"
source: order_summary is raw_orders -> { … }

// Reads the stored order_summary table, adds a field on top.
source: summary_with_margin is order_summary extend {
  dimension: margin is total_revenue / total_orders
}

// Recomputed from raw on every query — never reads the stored table.
#@ -persist
source: summary_fresh is order_summary extend {
  dimension: margin is total_revenue / total_orders
}
```

Reach for it when a reader must not see stale rows, and remember what it costs: the opted-out source recomputes its whole upstream on every query, so it forgoes exactly the work materialization was there to save. An extension that should have a table of its own declares its own `#(materialize)` instead ([extension tables](#the-served-copy-materialization-v2)).

### A query over a persisted source

A source whose query reads a materialized source — the private-fact / public-wrapper idiom — is not a build target of its own, but it reads the stored table too:

```malloy
#(materialize) name="orders_fact"
source: _orders_fact is raw_orders -> { select: * } extend {
  where: org_id = $ORG_ID
}

// Served from orders_fact's table, with the fact's where: applied per caller.
source: orders is _orders_fact -> { select: * }
source: totals is _orders_fact -> { group_by: org_id; aggregate: n is count() }
```

The wrapper is read by the served copy as written, over the re-rooted fact. A wrapper whose query or joins reach a materialized source whose table is past its bound (`freshness.max`, else twice the window) is served live instead.

### `#(access_filter)`-gated sources and materialization

A source protected by a `#(access_filter)` gate — its own, or one carried from a joined or derived
source — is admitted for a `#(materialize)` when the gate is _proven_ to be
the entry point's own row filter (or an `#(authorize)` lock), and refused otherwise ([the served
copy](#the-served-copy-materialization-v2), under gated sources). A
`#(rollup)` over it is built and read only under the conditions below.

- **A database materialized source and givens.** Distinct from the gate question, and decided by WHERE the
  given sits. A given the build reads — inside a query-shaped source's `-> { … }`, or in a field that
  query uses — is substituted at build time with its declaration default, so the artifact holds one
  caller's slice and every caller is served it; that shape is **refused**. A given applied when the
  source is READ — a `where:` in its extend block, or a dimension, measure or join declared there —
  never reaches the build and binds per caller over the materialized rows; that shape is admitted,
  and is the documented form (see [row-level-access.md](row-level-access.md)).

- **A database materialized source** is not served frozen with respect to the gate at all: persistence
  changes only where the rows are read FROM, never whether the entry point's own `#(access_filter)` is
  re-evaluated — the substitution swaps only the source's relation SQL, and the gate applies as the
  reading query's own `WHERE` on top of it, so filtered rows come back filtered. When the compiler can
  _prove_ the gate is the entry point's own row-level filter and nothing else is reachable beneath it,
  the source is eligible and serves correctly filtered from the materialized table. It is still
  refused when that cannot be proven — a gate reachable only through a join (refused by rule, see
  [below](#a-gate-reached-through-a-join-is-never-frozen)), an inherited gate the compiler cannot attribute cleanly, or a gate that
  does not classify as a row filter at all. Drop `#(materialize)` from the source, or restructure it so the
  condition is the entry point's own proven row-level gate.
- **A rollup** (`#(rollup)`) over a gated source is built, in
  its base's warehouse, and answers a gated query per caller with live's
  rows, when every field each gate reads is a grain dimension the source reads through no join,
  and every gate is the source's own (or a lock reading no row field). The query is then
  redeclared over the rollup with its gates, and each gate is grafted and proven there as on live;
  a lock an extension adds over the base's row filter is decided on the live entry point the same
  way. Otherwise the rollup is
  not built (a `rollup-not-built` warning, reason `access_filter`, or `authorize` for a lock) and
  its queries are answered live (or refused, where its fallback is `refuse`): when a gate is inherited, when a gate reads a field the grain
  drops, a gate that reads through a join or a source that joins a gated source, or a row filter
  inherited through a `->` derivation (which filters the derivation's base, not the rows the
  rollup holds). A caller's own join into a gated source keeps the query off every rollup too.
  [preaggregation.md](preaggregation.md#rollup-materialization-v2) has the full rule, which v1
  and v2 rollups share.
- <a id="what-an-access-rule-may-compare"></a>**Under an access rule every condition compares
  unchanged columns of real tables, or the query is answered live.** An access rule is a gate
  (`#(access_filter)`, `#(authorize)`), or any expression that reads a protected given, wherever it stands: in a
  source, a view, a query, a join's `on:` or a measure. A given is protected when it is marked
  `#(secure)` or when a gate of any file in the package reads it. Stored tables of every kind (a
  materialized source, view or query, and a rollup) answer such a query only when every condition
  in it does the same as the rule. That is each gate, `where:`, `having:` and filter of a measure,
  and the `on:` of each join that the query uses, in the query, in what the caller adds, and in
  every source and stage it reads. All of them count. A condition may use `and`,
  `or` and `not`, and each side of a comparison is an expression that reads no field, or a field
  that is
  - a column of a database table that holds its values, as its database says when a version is
    bound and before and after each build:
    - Postgres: a table, a partitioned table or a materialized view, but no column of a type that
      an extension adds, such as `citext`;
    - DuckDB: a table of its own or of a DuckLake, and a data file read by its path;
    - BigQuery: a whole-number, boolean or string column of a table, a clone or a snapshot. A
      string column only when it has no collation, and only while the dataset gives none to the
      stored table;
    - Snowflake: a whole-number or boolean column of a permanent or transient table that is not
      dynamic, hybrid or Iceberg.

    A view, `.sql()`, a foreign table, a table of an attached database of another kind and a
    generated column that is computed as it is read are not, nor is a field inside a record
    column, nor what the database does not say. **On any other database, and for text on
    Snowflake, a query with a rule that reads a field is answered live**;
  - carried unchanged: selected, renamed, grouped by or read through a join, through any number
    of stages. A cast, a function, arithmetic, an aggregate and a window are not;
  - compared by value: `=`, `!=`, `<`, `<=`, `>`, `>=`, `in` or a null test. A pattern (`~`), a
    function, `sql_string()` and the like are not.

  A gate that reads no field, such as `#(authorize) $ROLE = 'admin'`, does not matter here, and a
  computed value may be shown and grouped by. What no condition reads is free. A
  query that is kept live reads no stored table at any depth, and its path report says
  `ROW_LEVEL_GATE`. The package warns of a source like that with `access-rule-answers-live`
  ([where it is shown](authorize.md#where-the-warnings-of-access-rules-are-shown)),
  for its own conditions and the joins it declares, and it can name a composite source that is
  still answered from a table. It does not warn of a condition that only some queries have: a
  computed filter in a measure or a view of the source, or in what a caller adds. A query with one
  is answered live too, and only its path report says so. To answer it from its table, store the
  computed value as a column of the database table the source reads, and compare that column. A
  given that is not protected is a filter and is not held to
  this. `given-may-be-access-rule` warns where the `where:` of a source with a table compares one
  with a computed value, since only its author knows whether it decides who may see a row. It
  does not warn where one is compared with a plain column, not even a column of a view, of
  `.sql()` or of a type that is not counted as stored above. Mark the given of every rule
  `#(secure)`: a query whose rule compares such a column is then answered live. A rule
  over an `#(extract)` has its own section
  ([extracts.md](extracts.md#what-an-access-rule-over-an-extract-may-compare)).
- **The stored rows must compare as live's**, so that a gate filters the stored rows exactly as
  it filters live's. Each condition covers every field the gate reads, every field any `where:`
  reads that scopes the rows (gated or not: the source's own, one it extends, a composite member's,
  a joined source's, and a query-shaped source's base's and stages'), and every field those are
  computed from, through renames, joins and the stages of a query-shaped source. Every `where:`
  counts, not only one that reads a given: a scope written as a literal merges neighbours just the
  same. A database table is built by the source's own warehouse in its own types, so only a column
  its DuckLake catalog holds as a float or a 128-bit integer, as the bind reads it, is judged
  inexact; a gate over such a column answers live.
  - A row filter a source inherits is never kept by a rollup, a persisted view or any other stored
    answer when the source's `extend` chain redefines a field the filter reads (`except:` and a new
    definition, or `rename:` away and a new definition): live refuses such a query
    (`redefined_field`), and so does every stored answer. Such a rollup is not built, and the router
    re-proves every grafted filter on the live entry point before it answers from any table.
  - A query that sets its own `timezone:` (or reads a table built in another zone) answers live
    when the gate reads a time value the table stored in its build's zone: a truncation computed
    in a query stage, or a rollup's time grain. The path report says `TIME_ZONE`.
    A gate over a column the served copy leaves out answers live rather than denying every caller.
  - The stored side is read too, on every table read past a gate or under a scope: a DuckDB
    table answers live, when a gate or scope compares text, if any table, view or macro of its
    database is defined with a `COLLATE` (its own column altered after the build, or any other) or
    holds text with a collation inside a record, a list or a map, or the definitions cannot be read.
  - A database Postgres table is judged against its source, since it sits in the source's
    own warehouse and its build kept each column's collation. It is read past a gate or under a
    scope when every string the gates and scopes compare, and every stored column they read (by
    any name it goes by: a rename, a flattened join, a dimension computed when the table is read),
    resolve to one and the same collation, and the table's connection has the source's default
    collation (a literal or a given compares under it). Every operator then compares alike, an
    ordering, a pattern and a function included. Collations are matched by identity, never by
    name: provider, determinism, locales (collate, ctype, ICU locale and rules) and the library
    version the collation was recorded under, or for the database default the database's own
    provider, locales and version. So two clusters on different ICU or libc versions do not
    match, and a column given an explicit collation equal to the database default reads as another
    collation and answers live. A scope over a composite source, a scope the probe cannot trace to
    the queried source's own fields, and a caller's inline `extend` that adds its own `where:` or
    gate answer live too.

    The same judgement holds the query's own filters and its result's string ordering and
    grouping on a database table, each over the strings it reads, with one difference for the
    result: a string of a source the answer reads live (the parent beside a joined rollup), which
    no stored table holds under any name it goes by, is passed over, since no stored collation can
    change it. A scope's and a gate's columns must each be held. A query whose own filters or
    result fail this check answers live, and the path report says `COMPARISON_SEMANTICS`, before a
    gate or past one.

    **What it costs.** Nothing per query. How each source compares strings is read from the warehouse
    once per bind (a load, a reload, a publish or a rebuild) and kept with the model. How a stored
    table's columns compare is in the column contract its build recorded, and each bind holds the
    table to it, so an `ALTER … COLLATE` is seen at the next bind. On Postgres a bind makes a few
    catalog reads for each connection, and at least one more statement for each source that has
    string fields and can be answered from a stored table. The database plans that source's SQL and
    reads no row of it. No setting turns them off. Where a collation could not be read, the query is
    answered live, and the path report says `ROW_LEVEL_GATE` for a gate or a scope, and
    `COMPARISON_SEMANTICS` for the query's own filters or result.

Every refusal names the source and the remedy, and refuses that source alone rather than silently
serving the gated source to everyone: it is not built, its queries answer live, and the rest of the
package loads, builds and serves (see [Fails the load, or refused alone](#fails-the-load-or-refused-alone)).
A refusal does not fail the run that meets it: the run's other sources still build. A run in which
every source failed or was refused, and none was only held back behind a refused sibling, settles
`FAILED`, with each source's reason in its manifest's `failures`. Every valid declaration that is not built, whatever its mechanism, is one record in the
build plan's `refusedSources`, with a bounded `reason`, and one package warning (severity `warn`)
carrying its message, under its mechanism's not-built code: `materialize-not-built` for a `#(materialize)` source,
`persist-view-not-built` for a persisted view and `persist-query-not-built` for a persisted query
(`subject` the view or query), `rollup-not-built` for a rollup (`subject` its base, or
`<base>.<measure>` for one measure). Each warning carries the record's bounded `reason` as a field, so a client never reads
it from the message, and `neverLive`: `true` when the declaration's `freshness.fallback` is `refuse`,
`false` when it may be answered live, and `null` when that is not known, because its freshness could
not be resolved (it reads an extract whose table could not be read, say). From 0.33.0 `true` also means that queries on the source, view or named query answer 409
`SOURCE_REFUSED` until it has a table (one that refines a stored source is answered from that source's table while it can answer). Two
reasons are answered all the same: `connection_cannot_hold_table`, live, whose warning says `neverLive: false` from 0.33.0, and `extract_reader_stored`, from the
extract's copy. A rollup over a live source refuses the queries it would have answered, and one over a stored source leaves them to that source (`RefusedSource.reason` in the API reference). The warning for a table a published
version's plan keeps although no run can build it (its target schema is missing, say) carries it too.

#### A gate reached through a join is never frozen

This is a deliberate rule, not a gap waiting to be traced. No materialization mechanism
(`#(materialize)`, a persisted view or named query, a `#(rollup)`)
builds a table over any `#(authorize)` or `#(access_filter)` gate it can reach other than the ones
it keeps on every read, as listed above: the entry point's own proven row filter, or an
`#(authorize)` lock on its own `extend`/`->` chain (declared on it, or inherited from a source it
extends or derives from), and, for a rollup, its base's own gates over grain dimensions and locks
that read no row field. A gate
reached only through a join is never one of those. A source that joins a gated source is refused
(`materialize-not-built`, `persist-view-not-built`, `persist-query-not-built`, `materialize-view-not-built`, `materialize-query-not-built`
or `rollup-not-built`, reason `access_filter` for a row filter, `authorize` for a lock), and its
queries are answered live.

That holds even though a live query on the joining source does not apply the joined source's gate.
A gate follows the entry point's own `extend` and `->` chain, never a join (see
[authorize.md](authorize.md) and [row-level-access.md](row-level-access.md)), so live, a query on
`orders` that joins a gated `customers` reads `customers` without its gate. A frozen table would
not be the same thing as that live read, for three reasons:

- **It holds the joined source's rows at rest.** A live read reaches the joined rows only through
  a query Publisher compiles and governs. A table holds them in the warehouse, where other readers can
  reach them outside that path: whoever can read the warehouse's tables or files, another package
  on the same connection, or a data app.
- **A gate change does not purge it.** Tightening the joined source's gate changes the next live
  query at once. A table built before the change keeps the rows the old gate admitted until its
  next build replaces it.
- **The leak checks would have to count it.** `#(carries)` and [classification](classification.md)
  judge what each entry point may expose. A table that stored a gated source's fields through a join
  would expose those fields to every reader of the table, so those checks would have to treat the
  copy as exposing them, which is not what the model declares.

To materialize the joining source anyway, materialize a source that does not join the gated one,
and add the join in an unmaterialized `extend` over it, which reads the gated source live at query
time; or materialize the gated source on its own, under its own proven gate, as above. The `extend`
joins the gated source exactly as the original source did, so it raises the same `join-bypass`
warning the original raises, when its own gates do not cover the joined source's
([Author joins are checked at load](authorize.md#author-joins-are-checked-at-load)): the door it
opens is the same one, and the warning still asks whether you meant it.

### Sources that read the current time

A source **reads the current time** when its persisted relation reads `now` (a comparison with
`now` or an offset of it, `now.month` and other truncations, `now::date`), or a filter string over
a date or timestamp whose window is anchored to the clock: `ts ~ f'last 7 days'`, `f'today'`,
`f'yesterday'`, `f'this month'`, `f'last week'`, `f'next 2 days'`, `f'7 days ago to now'`,
`f'before 3 days ago'`, `f'monday'`, and any `or`, `and` or negation that holds one.
Such a filter compiles to no `now`, but its SQL reads the clock all the same. An absolute filter
string (`f'2024'`, `f'2024-01-01 to 2024-02-01'`, `f'after 2024-01-01'`, `f'2024-01 for 3
months'`) names fixed days and does not; neither does a filter string over a string, number or
boolean (`s ~ f'today'` matches the text). A `filter<…>` given in the persisted relation is
refused as `reads_given` whatever its default, as every given there is. A clock read in SQL text
Publisher does not parse is not detected: `now()` or `current_timestamp` written inside a
`conn.sql("...")` string, or a raw SQL function call (`current_timestamp!timestamp()`). Such a
relation is treated as reading no clock, so it is built and carried forward like any other; write
the window in Malloy (`now`, or a filter string) for it to be recognised. Never let an access decision
read such a relation: it is not refused as an access input, so a gate over it reads the rows as of
its build, and a grant can outlive its time.

A `#(materialize)` source's own `where:` follows its own rule, below; the rest of its relation,
the query of a query-shaped source above all, follows this one. For a
persisted view or named query, the persisted relation is what the
build runs:

- the persisted query: its `where:`, a field it computes, a filtered measure, any later stage;
- a view the source runs (`source: r is orders -> recent`);
- the `where:`, a dimension or a join of the source that query reads, when the query uses it,
  `select: *` included;
- the query of a query-shaped source the persisted source is built from, at any depth, in its own
  file or an imported one, a materialized upstream included;
- the query of a query-shaped source the persisted query reads through a join.

A base field the query does not read does not count, and neither does anything in the persisted
source's own extend block: a `where:`, dimension or measure there is not in the build and is applied
at every read.

**An ungated persisted view or persisted named query that reads the
current time is built and served as of its build**, like any stored table: its table holds the rows the
build saw, and every answer from it is as of that build, not of the query. So that it is never
older than its last run, such a table is **rebuilt on every run**, scheduled or on demand, and never
carried forward as unchanged. Its build plan entry says so (`sources[…].asOfBuild: true`): a host
that instructs its own runs and reuses a ready table by its `sourceEntityId` must rebuild such a
table on every run too, or it serves the same rows indefinitely. The package carries a `persist-reads-current-time` warning, or
`materialize-reads-current-time` for a view or named query declared with `#(materialize)` (severity
`warn`, `subject` the source, the view as `<source> -> <view>`, or the query), that says its answers
are as of its build, names where its relation reads the clock (`` `where: ts ~ f'last 7 days'` ``,
`` the field `recent` ``), and gives the alternatives below; its serve verdict's message says the same.
Each statement of a run reads the warehouse clock when it runs, so a build of several statements,
or a chain of builds, can see instants up to the run's duration apart; `dataAsOf`, where a table
declares a freshness window, is the run's start, as for every other table.

```malloy
// Answers as of each query: a rolling window, stored and applied again at every read.
#(materialize) name="events"
source: events is raw extend { where: ts >= now - 7 days }

// Answers as of its last build: the window is in the persisted query (persist-reads-current-time).
#(materialize) name="events_as_of_build"
query: events_as_of_build is raw -> { where: ts ~ f'last 7 days'; select: * }
```

**Still refused** (`current_time`, a `persist-view-not-built` or `persist-query-not-built` warning,
answered live), where a table as of its build is unsafe:

- **A gated source:** an `#(authorize)` or `#(access_filter)` gate anywhere beneath it, its own,
  inherited or joined (a persisted view over a gated source, and a persisted query that reaches a
  gate, as before). The gate's decision would read a clock frozen at the build.
- **An access input:** a relation an access decision of the package reads. A source, a model
  `query:` or a view that carries an `#(authorize)` or `#(access_filter)` gate, or reads a given
  anywhere (a `where:`, a dimension, a measure, a join's `on`, a query's or refinement's
  `where:`), is an access decision; every source it depends on, at any depth, is an access input:
  one it extends, renames (`source: a is b`), derives from with `->` or runs as a query
  (`query: q is b -> { … }`, `b -> view + { … }`), one it joins (directly, through another
  source's join, or from another file), a composite's member, and the base of a `#(materialize)`
  source, rollup, persisted view or persisted query over it, whether the access decision is itself
  stored or answered live. So is a source whose own extend-block
  `where:` reads a given, or that joins a given-scoped source. Its rows decide what a
  caller may see, so a frozen clock is a grant that outlives its time. The check reads every model
  of the package and what each imports, and fails closed: a definition it cannot read counts.
  **At read, independently of that check,** a query that carries a gate or reads a given (in the
  model, or in the caller's own text, such as an ad-hoc join that filters by a given) never reads a
  table stored as of its build: such an answer is declined and the query
  answers live, on every serving path (the served copy, a rollup, a persisted view or query). A
  legacy `.malloynb` notebook cell never reads one.
- **`refresh="incremental"`:** a delta reads only rows past its watermark, so a window over the
  clock would never drop the rows it has passed.
- **A rollup:** a `#(rollup)` whose base, measure or grain reads the
  current time is left unbuilt by the rollup's own rule (`rollup-not-built`, reason
  `current_time`), including a grain that reads it through a join to a query-shaped source whose
  query does.

**`#(materialize)` keeps its own rule.** A `#(materialize)` source has no separate relation: its
`where:` is the build's, and the served copy applies it again at every read. A clock term built
into its table would therefore apply twice, as of the build and as of the read, which is neither.
So a [rolling window](#the-served-copy-materialization-v2) (one comparison of
a stored timestamp with `now`, `where: ts >= now - 90 days`) is stored and re-applied at read, and
answers as of each query; any other `where:` that reads the current time, a relative filter string
included, and an `inline=` join whose rows read it, leave the source unbuilt (`materialize-not-built`,
reason `current_time`), and it answers live. To get as-of-build semantics, persist a named query
over the same relation (`#(materialize)` on a `query:`, as above); to answer as of each query from a
table, use the rolling-window form.

That rule covers the source's own `where:` only. The query of a query-shaped `#(materialize)`
source (`source: recent is raw -> { where: ts ~ f'last 7 days'; select: * }`), and of a
query-shaped source it is built from, is the build's and is not applied again at read, so it
follows the rule for a persisted relation above. Ungated, such a source is built and served as of
its build, rebuilt on every run, flagged `sources[…].asOfBuild: true`, with a
`materialize-reads-current-time` warning (the same as `persist-reads-current-time`, for a
`#(materialize)` source) and the same serve verdict message. Gated, an access input, or
`refresh="incremental"`, it is refused (`materialize-not-built`, reason `current_time`) and answers
live.

**To answer as of each query instead of as of the build:**

- **The time column survives into the output:** move the window out of the persisted query and
  onto a `#(materialize)` source's `where:` as a rolling window, as above.
- **The window is the caller's choice:** read a `filter<timestamp>` given there instead
  (`where: ts ~ $WINDOW`, with `given: WINDOW :: filter<timestamp> is f'last 7 days'`): the table
  holds every row, and each caller's window is applied at read.
- **The persisted query aggregates, so the time column does not survive:** materialize a finer source
  that keeps it (one row per day, `group_by: day is ts.day`), with no window in the build, and
  filter it at query time or in its extend block (`where: day ~ f'last 90 days'`).

### Tenant-scoped sources: where a given may sit

A source scoped to the caller — `where: org_id = $ORG_ID` — can be materialized and served per
caller. It is built **once**, holding every tenant's rows, and each
caller's term is applied when they read it.

Without this the options are one artifact per tenant, each with its own build, schedule and
freshness, or no materialization at all. One shared artifact replaces both.

That works because of how a materialized source is built: its **own** given-reading `where:` is left
out of the build, and the served copy applies it again when the table is read. So the given was
never frozen into the artifact, and the serve path re-applies the term with the value that caller
supplied.

What is refused is a given the **build substitutes**, because then the predicate is inside the frozen
rows with one caller's value already in it and nothing downstream can undo it. The only value
available at build time is the declaration's default, so that is whose rows everyone gets.

Put the other way round: a predicate that varies per caller is part of the **question**, not part of
the relation being stored. Materialization stores relations, so such a predicate was never a
candidate for freezing in the first place.

That gives you a rule you can apply to a shape not listed below. **If changing a caller's value would
change the SQL the build runs, the predicate is in the artifact, and the source is refused. If it
would not, the predicate is read-time and is re-applied per caller.**

**Write the term on the source you materialize.** A plain extension of a table carries it:

```malloy
given:
  ORG_ID :: number is 1

// Served per caller: the term is the materialized source's own `where:`.
#(materialize) name="orders"
source: orders is raw extend {
  where: org_id = $ORG_ID
}

// Refused: the source's query reads the given, so `org_id = 1` is in the build SQL.
#(materialize) name="orders_baked"
source: orders_baked is raw -> { where: org_id = $ORG_ID; select: * }
```

The second form is refused as `reads_given`, and the refusal names the move that fixes
it. It fires however the given reaches the query — including through the source the query reads, so
`source: scoped is raw extend { where: org_id = $ORG_ID }` followed by
`#(materialize) source: r is scoped -> { … }` is refused too: the query reads `scoped`'s filter, so the
value is substituted just the same.

A given-reading `where:` the materialized source inherits from a base (`source: scoped is raw extend
{ where: org_id = $ORG_ID }` followed by `#(materialize) source: r is scoped extend { … }`) is refused
as `inherited_where_with_given`: only the materialized source's own declaration is
applied again over its table at read, so it is not built and is answered live, under the term (409 where its fallback is `refuse`).
Move the `where:` onto the materialized source itself to serve it from a table.

The other read-time positions of a given are served: a declared `dimension:` or `measure:` that
reads a given itself, a join's `on:` condition, and a join to a given-scoped source. None is in the
table, and the served copy keeps each as written, evaluated with the caller's values at read, so
each caller gets the answer live gives them. A source with any of them still counts as feeding an
access decision for the [current-time check](#sources-that-read-the-current-time).

#### A join to a given-scoped source

A materialized source can join a given-scoped source: the visibility idiom, where a source scoped to
the caller's org joins a grant table scoped to the caller's org and user, and a dimension decides
what the caller may see by null-checking the join. Neither table holds one caller's rows. The join
is not in the source's build, and the joined source, when it is materialized itself, leaves its own
extend-block `where:` out of its build like any other. At read the served copy keeps the join as
written and the joined source's `where:` with it, bound to the caller's givens, so the join reads
exactly the rows the live query would join. A joined source that is refined inline or not
materialized is read live beside the table, in the same warehouse.

The grant table's freshness is the revocation latency: a grant revoked in the warehouse is still
honored until the grant table rebuilds, unless its binding is withheld (past its bound, `freshness.max` or else twice the window, with
a live fallback), when the join reads the live grants.

A model that joins sources on two different origin connections does not load at all: Malloy
refuses a join across connections (`join-connection-mismatch`) for the whole file, whatever is
materialized. Put the joined sources on one connection.

#### Where the per-caller value comes from

Serving per caller is only a boundary if the caller cannot choose their own value — and
**Publisher does not decide that**. A given's value is whatever the request supplies, so on
a bare Publisher every given is a convenience filter rather than an access control.

`#(secure)` marks a given whose value must come from the HOST rather than the caller. It is
a contract with whatever fronts Publisher: a gateway that authenticates the caller,
resolves their assigned values, and replaces anything the request supplied. Publisher does
not itself strip or resolve it. If nothing in front of Publisher implements that, marking a
given `#(secure)` changes nothing about who can send what.

A host learns which givens it must set from `GET …/packages/{pkg}/entities`: each model's
`givens` lists every given the model surfaces, with `secure: true` on the ones declared
`#(secure)`. It is computed when the package loads, so the host does not compile the package
again. It covers `.malloy` models only, not `.malloynb` notebooks, and a model that failed to
compile has an entry with `error` and no `givens`: read that model's givens as unknown, never as
none. A server before 0.27.0 also listed them as `secureGivens` on the package that
`POST …/packages` and `GET …/packages/{pkg}` return while `PUBLISHER_PACKAGE_INLINE_FIELDS` was
`on`; 0.27.0 removed both.

**A `#(secure)` given must be set-valued**, and the shape that scopes by one is therefore
`in`, not `=`:

```malloy
// A boundary: the caller cannot supply ORG_IDS, and an unassigned caller sees nothing.
#(secure)
given: ORG_IDS :: number[]

#(materialize) name="orders"
source: orders is raw extend {
  where: org_id in $ORG_IDS
}
```

The reason is that it has to fail closed. A set has an empty list as a natural
impossible value, so a caller with nothing assigned filters to zero rows whatever
operator the model uses. A scalar has no equivalent — there is no value of `number` that
matches nothing — so a caller with nothing assigned cannot be given one.

This matters because a host implementing the contract has nothing to fail on: a scalar
declaration is the shape it cannot honour, so the safe outcome is that the given is simply
never resolved and the caller's own value is honoured — by a model that reads as though it
were gated. Declare the attribute as a set and scope with `in`.

### `partition=` is not supported

A stored table is written unpartitioned. `partition=` on `#(materialize)` is a
retired key, and a package that carries it fails the publish and the load (`materialize-retired-key`,
or `persist-retired-key`) with a message that says to remove it. It once laid the table out as one
directory per value; that was a layout and never isolation, since every stripped term is re-applied
at read either way, so removing it costs scan time and changes no caller's answer.

### The freshness contract for a gated database table

This section holds for a gated materialized source. Its first two paragraphs
are upgrade notes for sources that v1 wrote as `#@ persist`, a form that now fails the load (`persist-retired`); read them for `#(materialize)`.

Admitting a proven row-level gate applies unconditionally. The refusal it relaxes never fired at
_load_: it fires inside the build path (`deriveSelfInstructions` / `executeInstructedBuild`), so a
package with a database `#@ persist` on a `#(access_filter)`-gated source already loads, appears in
`plan.sources`, and serves live — what was refused was its _materialization_, not the package.

**So such packages already exist.** On upgrade, a run that used to fail succeeds when the gate proves
row-level and attributed to the entry point, and the next auto-run or scheduled build materializes the
source and binds it for serving **with no author action** — a source that served live yesterday serves
from a possibly-stale artifact afterwards, subject to the staleness below.

The given refusal above runs the other way, and such packages may also already exist. On upgrade a
database `#@ persist` whose persisted query references a given stops materializing: the package
still loads and the source still serves — live, correctly, per caller — but its next materialization
run skips it and records the refusal, and an artifact built before the upgrade is unbound on the next
reload rather than served.
The remedy is to move the given out of the persisted query, which the refusal message names.

What goes stale between rebuilds is the **row data**, not the gate. The gate expression and the
querying principal's attributes (givens, roles) are still evaluated live, on every query, against the
frozen table — only the column values the gate filters ON are frozen at build time. So a row whose
access decision changes (say, it changes owner) keeps being served under the OLD decision to the
principal who no longer should see it, until the next rebuild recomputes that column. This is a
narrower staleness than an ordinary materialized source's (which goes stale on every column), but for a
gated source it is a staleness that maps directly onto who can read what — treat it accordingly.

Because row-data-dependent revocation is only as fresh as the artifact, a gated materialized
source needs a declaration that says how long a stale access decision may be served. Two controls are
on offer, and only one of them **bounds** that.

**`materialization.freshness` — `{ "window": …, "fallback": "live" }`, with `freshness.max` on the
source — is the bound.** The tables a package serves are fixed when its manifest binds, but each
one's age is judged at the start of every query. Past its window a table still serves, marked
stale, until its bound: its source's `freshness.max`, else twice the window. Past the bound it drops
out of the serving set and the query recomputes live, correctly filtered — whether or not any
rebuild ever lands. So the revocation ceiling is the bound, not the window: with
`freshness.window="1h"` and no max, a decision is served for up to 2h; declare
`freshness.max="1h"` when 1h is the ceiling you mean.
That is a ceiling no refresh cadence can offer: a build that fails, or a scheduler that is off, leaves
a schedule-only source serving its old decisions indefinitely. The cost is that `freshness` is
[mutually exclusive with `schedule`](#the-persistence-policy-the-publish-gate), which is why advice
framed around a cron steers away from it — for a gated source, take the ceiling. (The window holds
on a standalone server too: see [Freshness](#freshness-a-window-and-a-fallback).)

**A full rebuild is the refresh that actually re-reads the gate column.** A source with no incremental
declaration rebuilds its whole table on every run, so every run recomputes the values the gate filters
on. An incremental source needs `reseed` to do the same.

**`refresh="incremental"` does not bound revocation.** The [delta](#incremental-refresh) wraps the
seed's own SQL in a predicate over its range (from the newest stored watermark through the source's newest), so a row whose access decision
changes _without its watermark advancing_ falls outside every future delta and is never re-read.
Take `orders`, gated with `#(access_filter) org_id = $ORG` and declared
`refresh="incremental" watermark="order_date"`: order 7 (`order_date` 2026-01-02) moves from org 1 to
org 2, every later run advances past that date, and principal `ORG: 1` keeps reading it
indefinitely — while the entry
reports `refresh: delta` and an advancing `coveredThrough`, so the cadence reads as healthy.
`merge_key=` does not close it: it changes how a delta is applied, not which rows the delta reads.

A gated source with neither a freshness window nor a full-rebuild cadence is a source whose
revocations have no bound at all.

#### A gate field read through a join the table stores

When the gate reads a joined value that the stored table holds, the table holds it as of its build:
moving a carrier to another region reaches the gate only when the table is rebuilt, however current
the carriers table is. A table holds a joined value in two cases.

- **An `inline=` join.** `#(materialize) inline=["carriers"]` stores the inlined join's fields, and
  the dimensions that read one hop through it, as columns of the table, and the served copy answers
  the join from them. A gate that reads that join reads the stored value, whether by a dotted path
  (`carriers.region in $REGIONS`) or through a dimension (`dimension: region is carriers.region`, or
  one over it such as `dimension: loud is upper(region)`). A gate cannot read through a join_many,
  so a pair table never meets this.
- **A query that computed it.** A query-shaped source (`source: s is flights -> { select: id, region
is carriers.region }`), or a source that extends one, stores the query's output, joined values
  included.

A join the table does not inline is read live at every query, so a gate through it is never stale:
without `inline=`, a `#(materialize)` table stores the source's own columns only, and
`carriers.region`, or a dimension over it, is read from `carriers` at query time. Nor is a dimension
that reaches two hops past an inlined join (`c.owners.region`), which keeps the join live in the
served copy.

A database table in either case with no freshness bound (no `freshness.max` and no
`freshness.window`, whose bound is twice the window) loads with the package warning
`gate-field-through-join-no-freshness`,
naming the source and the gate fields. It is a warning only: the package publishes, loads and builds
as before. Declare a `freshness.max` on its materialization for the ceiling you mean (a window alone
also clears it, with a bound of twice the window), so a table past its bound is not read: the source
answers live, or is refused under `freshness.fallback="refuse"`:

```malloy
#(access_filter) carriers.region in $REGIONS
#(materialize) inline=["carriers"] freshness.window="1h" freshness.max="1h" freshness.fallback="live"
source: flights is flights_raw extend {
  join_one: carriers with carrier
}
```

### Connections that cannot write

A database build creates a table in the source warehouse, so it needs a connection that can. A
connection whose static attributes report `canPersist: false` (SQL Server today: the connector is
read-only) has a database `#(materialize)` refused at load with reason `connection_cannot_hold_table`; the source
serves live and the package's warnings carry the refusal. A source on a `managed` DuckLake
connection is built inside that catalog, which runs only SQL Malloy generated, so one that carries
author SQL (an `.sql()` source, a `sql_*` expression, or a file or URL read as a table) is refused at
load with reason `managed_author_sql`: it is not built, its queries are answered live, and a
run builds the rest of the package.

A managed connection's build, ownership marks and drops write with the catalog and storage
credentials of the storage destination over the same catalog, so the connection itself may carry
a catalog role that only reads. With none, the connection's own credentials are used. With more
than one, and no single one that also states the connection's data path, the source is refused at
build time with `refusalReason: managed_build_destination_ambiguous`, naming the destinations; only
that source, never the run. The table still lands in the connection's `main` or a `readableSchemas`
schema, never the destination's `destinationSchema`. See
[connections.md](connections.md#a-managed-connection-writes-with-its-destinations-credentials).

A `BuildInstruction.destination` on an instruction for such a source is refused with 400
`BUILD_INSTRUCTIONS_INVALID`, as on any other stored table's (since 0.28.0; it was accepted and
ignored from 0.26.0): omit `destination` for a stored table.

**Tables an earlier release built in a destination's schema.** A release that placed a managed
connection's stored table in a storage destination recorded the destination on the run's manifest
entry (`storageDestinationName`). Such a table is dropped through
`DELETE …/packages/{pkg}/storageDestinations/{destination}/materializedTables/{table}?materializationId=<that run>`,
with the destination's own credentials, while the run record that names it still exists; the
route's guards apply (409 `TABLE_IN_USE` while a committed run of a loaded version other than the
named one records it, or while the named run is the newest one served). Archiving or deleting the
version that ran it reclaims it the same way. Once no run record names the table, Publisher cannot
prove it is the package's (404 `TABLE_NOT_FOUND`), and the host drops it through its own catalog
access.

### Stored column types follow the model, not the warehouse

A database table is built by the source's own warehouse, in the types the warehouse returns. The
served copy declares its columns as the plan's, typed as Malloy declares them, and reads a column
whose stored type Malloy does not read as its declared type as described below.

**A table altered outside a build.** A table in the source's own database (a
`#(materialize)` or a rollup) is read
with the column types it holds when it is bound, not only those its build wrote. Each bind (after a
run, a reload, a restart, or a rebind from the store) reads every bound table's columns, never per
query: for a database table, one catalog query per schema or dataset
(`information_schema.columns`), one for every Postgres table, and DuckDB's in-process `DESCRIBE`
per table, at most four at once, each bounded by 15 seconds; the tables it did not read are
unread. A rebind of the manifest already bound, holding the same entries, with nothing
changed since (no other bind, reload or re-derived plan, no edit of a connection or a storage destination,
no source kept serving over an upstream a refresh could not read, and every extract planned with none refused), after a bind that read every table, left no entry out for any reason and found none incompatible,
reads nothing and commits nothing; the top-level `builtAt` and the order of the entries do not
count. So it does not notice a table altered since the last bind: a changed entry, a restart, or
clearing the binding and naming the manifest again reads the tables.
A table whose column has changed since
the build (an `ALTER TABLE` outside Publisher: a column retyped other than by a lossless widening,
recollated, or gone) no longer matches its column contract, so it is left out whole as
`incompatible` and every query on it answers live until it is rebuilt; it is never cast or narrowed
into serving ([the column contract](#the-column-contract-and-what-a-bind-checks)). The package warns
`materialization-table-incompatible` and the serve verdict names the columns. One exception is a fact of
what the build wrote, not a change: a column a DuckLake table holds as a `DOUBLE` whatever it was
built as (a 128-bit integer) leaves the table serving, but never that column. Rebuilding does not
clear it: DuckLake writes a 128-bit integer as a `DOUBLE` on every build, so a fresh table holds
the same `DOUBLE`. To serve the column, cast it in the source to a type DuckLake holds exactly,
such as a 64-bit integer when its values fit.

### What moves an address

A stored table's content address is its text address, `publisher-stored/1`: a digest of its
environment and package, its connection's stored identity, the Malloy text that defines it (its
declaration without its name, each ancestor's text, the imports' renames, the `given:` declarations
it reads and those their defaults read, the compiler flags, and the `#(materialize)` keys that
define content, such as `inline=`), the upstream columns it reads with their types, and the
package files it reads. An imported name is followed as Malloy resolves it, through each file's
`export { … }`, to the file that declares it; where two definitions share a name, the address also
holds which one each name stands for. A definition that reads a name no import resolves has no
address: no table is built for it (`address_unresolved`) and it is answered live, or refused under `refuse`. The address
never reads the SQL a Malloy release compiles to or how a release spells a type, so an upgrade
that changes only those moves no address; a deliberate per-dialect epoch bump, named in the
release notes, is the one way a release rebuilds what it changes. The connection's identity names
the dataset it reaches (host, port, database, path, catalog) and never a credential, the
principal it runs as, a `setupSQL` or a host's `fingerprint`: rotating a credential, changing the
principal or setting a fingerprint moves no address ([below](#one-stored-table-serves-every-principal-on-a-connection)). Three changes can lead a connection to other data and move no address, so the tables built before go on answering:

- an edit to `setupSQL` that changes the data the connection reads (a different `ATTACH`, a secret, a search path);
- a MotherDuck token of another organization, since a database's name is the organization's own;
- on a BigQuery connection that names no project (no `defaultProjectId`, and no `project_id` in its key), other
  default credentials or another default project of the server: a table written without its project is
  then read from the new one.

After each of them, build every stored table on the connection in full: a run with `forceRefresh`, and with
`reseed` for incremental sources. A plain run may keep an unchanged table, and an incremental refresh would add
rows of the new data to the old table. An edit that does change the identity takes every stored table on that connection out of serving at once, before the edited
connection answers a query: each source answers by its `freshness.fallback` until the build plan is
made again and holds the table's address, or a build makes the new table. A run in progress during
such an edit fails and records none of its tables. Two
definitions of one text share one table; two of different texts are two tables, whatever SQL they
compile to. A source whose text address cannot be computed is refused, as `address_unresolved`.

**A column retyped upstream re-addresses the sources that read it.** A source's content address
folds in the native column types of every table its build reads (its plan entry's `reads`, each
with its `upstreamSchemas`: `NUMERIC(12,4)`, `FLOAT64`, `DOUBLE`, read from the warehouse's catalog,
DuckDB's `DESCRIBE`), keeping only the columns the source reads, so such a column retyped
or dropped upstream moves the address even though the build's SQL is unchanged (one added,
dropped or retyped beside it does not): the table built from the old column is no longer the
source's, the source answers live, and the next run builds a new table rather than carrying or
reusing the old one. The types are read when a package is first loaded in a process and again on
every explicit reload or publish, as Malloy's own schemas are. **A published version is the
exception, from 0.30.0:** its types come from its [input contract](inputs.md#2-contracts), so
its addresses never move while it is served, and each incremental refresh looks for a retyped column
itself ([below](#a-retyped-column-under-an-incremental-table)). A read whose catalog query or
connection fails is retried with backoff within the read's 15-second timeout; a read that still
fails keeps the table's last reading, so a passing failure never moves an address. A table this
process has never read is not addressed by an unknown schema: each source whose build reads it is
refused alone, with reason `upstream_unread` and a `*-not-built` warning naming the table, so it
answers live, no run builds it, and a host's instruction for it is refused, until a reload (or a
connection change's plan refresh) reads the catalog and plans it at its address, where a table
already built for it serves again. A source, view, named query or rollup declared
`freshness.fallback="refuse"` does not answer live meanwhile, here or under `address_unresolved`: a
query it covers answers 409 `SOURCE_REFUSED` (`load-table-unbuilt`). A failed read does not clear by
itself, nor by a build: reload the package once the database answers, and then build it. A table the dialect gives no catalog to read reads `unparseable`,
one the catalog does not hold `not_found`, and an unqualified name the catalog holds in more than one
schema `ambiguous`. A BigQuery wildcard table such as `events_*`, which no catalog lists, takes its
types from a dry run; behind a `publisher` proxy it has none. From 0.31.0, a source that reads a column
whose type no database gives, in a table read so or in one whose catalog leaves that column out, has no
address, since a change of the type would go unseen: it is refused alone, with reason
`address_unresolved` and a `*-not-built` warning naming the table or the column, and answers live,
unless it is declared `refuse`. A
file of the package needs no types, since the address holds the file. A version published on an earlier
release keeps its addresses, and its extracts, until it is published again. A manifest entry's `upstreamSchemas` records each
table's reading, `unread` one of the `UnreadReason` values (the same set a
`database-table-unreadable` warning's `reason` takes): `not_found`, `ambiguous`, `unparseable`, or
the failed read, `connection_failed`, `timed_out`, `catalog_query_failed` or `not_read`. An `.sql()`
source folds the name and type of every column of its output, as its compile read them, and a raw SQL
expression folds every column of each table it is written over; neither has `reads` or
`upstreamSchemas` on its plan entry, since the tables its SQL names are not known. Each build
records the tables it read on its manifest entry (`upstreamSchemas`).

<a id="a-retyped-column-under-an-incremental-table"></a>**A retyped column under an incremental
table.** From 0.30.0 a full build of a `refresh="incremental"` table records, on its ledger entry
(`LedgerEntry.upstreamTypes`), the types of the upstream columns it read, taken from the database just
before its SQL ran. Each type is the database's own, precision included (`DECIMAL(10,2)`), but for the
output of an `.sql()` source outside DuckDB and MotherDuck. Postgres names its type without the
precision (`numeric`). On BigQuery and Snowflake it is Malloy's type, which tells a whole number from
any other number (`INT64` to `NUMERIC` is seen). It does not tell BigQuery's `NUMERIC`, `BIGNUMERIC`
and `FLOAT64` apart, one scale from another, Snowflake's `FLOAT` from a `NUMBER` with a scale or its
`TIMESTAMP_NTZ` from its `TIMESTAMP_LTZ`, or what an array, a struct, or a Snowflake object or map
holds. A change those types do not show does not rebuild the table, which can then hold rows from
before and after it: rebuild it with `--reseed`.
Before each later refresh the run reads those types again, one catalog read per
upstream table and one describe per `.sql()` read, and compares. When they differ, that refresh is one
full rebuild, which records the new types, and the next is incremental again; a column the source does
not read changes nothing. When the types cannot be read, the refresh fails and the table keeps its rows
and its record. A query never reads them. A table built before 0.30.0 is compared with its bound
manifest entry's `upstreamSchemas` when that entry is the build its boundary names; one that reads
through `.sql()` or uses a raw SQL expression has none, and is rebuilt in full once. This holds with
`refuseOnDrift` on or off.

A reload or a save that fails to compile keeps the previous model serving, reported `stale`, with
every table it reads: what Publisher compiles over that model to answer a query (a rollup's query,
a persisted view's or query's call) is compiled from the files as that model read them, not from
the broken files on disk, so a rollup keeps answering from its table as the served copy does,
whether or not it had answered a query since the save.

A reload or publish that refetches the schemas and then fails to compile (a column a source
reads was dropped, say) keeps the previous model serving. A failed reload is reported `stale`, with
the compile error as its message. A bind compiles no model (0.31.0; before, one that could not
compile a file again kept its model and warned `model-recompile-failed`). Since 0.25.0 the stored
tables of those sources keep serving within their freshness bound, whether their upstream changed,
was dropped, or could not be read, for a transient reason or a permanent one
([inputs §5](inputs.md#5-serving-and-refusal)). A rebuild over a broken upstream fails, and the
table keeps serving until the model compiles and a run rebuilds it, or the table passes its bound.
Upstream drift on a published version is reported by its
[binding check](inputs.md#4-the-binding-check), as `inputFindings` on `/status` and refusals.

A manifest bind reads the columns of every table it binds. When that read fails on a transient
database error for a table at an address the package serves from a stored table now, the bind
stops before it applies anything: the tables bound before keep serving, `manifestBindingStatus`
reads `bind_failed`, and `boundManifestUri` and `boundManifestDigest` still name the manifest bound
before, so a host that checks the digest sees the new build has not landed. The bind is tried again
in the background with the same backoff and window as other transient work (a new bind of a
different manifest, not a retry, starts a window of its own), and once the window passes `/status` reports it with `stale: true`,
`transient: true`, `attempts` and `lastError`; the previous binding serves until a bind succeeds. A
refusable bind (a version's `PUT …/manifest`, or a `PATCH` naming a `manifestLocation`) answers 503
`MANIFEST_UNAVAILABLE` with `Retry-After`, and applies nothing. The manifest bound now, named again,
stays `bound`, serving its tables as last read. A table at an address served live now (nothing bound
yet, a new source, a table unread before), and a read that fails for any other reason, bind as
before: that table answers live and is read again.

A bound table is also left out when the table did not move but its source did, and the address
did not move with it (the type was read before the retype, with no reload since, or the source has no `reads`): a
warehouse column retyped upstream after the build, so the source now declares a type the table's
value does not read as (an integer column now declared `string`). The bind finds the table as
built, but its source now declares another type than the contract records, so the table is
`incompatible` (`declared_moved`), left out whole and answered live until it is rebuilt, on every
mechanism. A column the table holds as a naive timestamp declared `date`, or as an integer declared
`boolean`, is not such a move: those are the types a build writes by design for a `date`
truncation and a `boolean` flag, recorded in its contract. A table
whose columns cannot be read at the bind (missing, unreadable, or slower than the bound) is answered
live, or refused under `freshness.fallback="refuse"`, with a `database-table-unreadable` package
warning that names the table, a fixed reason (an `UnreadReason`), the
first line of the read's own error, secrets redacted and no path of the server's in it
(the log carries it whole, with whether this server's session broker turned the read away) and whether a retry is pending, and read
again with backoff (after 1 second, doubling to at most a
minute, ten times), and by any later poll of an unchanged manifest, until a read succeeds, when the
warning clears. A read that failed for a reason of its own (the catalog query or the connection
failed, not on a transient database error, a timeout or this server's session broker) is read again
once, then left to the next poll or bind, since reading it again only repeats the failure. A change made after a bind is read at the next bind that reads (a changed
manifest, a reload, a restart), or found when a query's read of the table fails.

**A table that is gone needs a new build, not another read.** The tables on a package's own `duckdb` connection are
in memory ([where it lives](local-state.md)), so a restart of the server loses them. Until the next run builds the
table, the source is answered live or as its `freshness.fallback` says. An environment's DuckDB connection with a file
keeps its tables.

**A column the served copy cannot carry sends a `#(materialize)` source live as a whole.** A
`#(materialize)` source leaves a column out per query only when the column is stored: a
list (a DuckDB `BIGINT[]`, a BigQuery `ARRAY<INT64>`), a struct holding such an integer, a MAP, a
UUID and the like. An `inline=` join_one's
column is left out per query the same way: one no `type:` declares, or that live types as
warehouse-native or JSON (a BigQuery `GEOGRAPHY`, a DuckDB `UUID` or `MAP` on the joined source), is
left out of the join's record, so only a query that reads it (`j.geo`) is answered live, with a
`detail` naming it, and the publish and the load warn about it before any build
(`materialize-inline-column-live`, naming each such column). The exception is a source whose own
field reads such a column (a measure such as `geo_n is count(j.geo::string)`, or an extension's
dimension over it): its served copy cannot compile without the column, so that source answers live
as a whole (`served-copy-not-served`, reason `column_types`, naming the column). One kind of column is never on its
table, and sends **every** query over the source live, whatever the query reads:

- a nest of a database table outside DuckDB, which its warehouse stores as JSON (`column_types`).

The answers are live's, so nothing is wrong, only slower. Each query's path report says
`servedBy: live` and skips the table as `SERVED_COPY`; the package's
`served-copy-not-served` warning names why, in its message and its `reason` field. For
`column_types`, the warning's message and the path report's `detail` also name each column, with
its declared type and its stored type (or that the table does not hold it); a hidden column is
named only as "a hidden column", with no types.

**A number of an `inline=` join in a condition.** On Postgres, Snowflake and MySQL, an access rule,
a `where:` and a query's own filter compare a joined number on its stored table only when the
column's type is one of these: an integer of 32 bits or fewer, an 8-byte float, or a whole number
declared with a precision of 15 or less (`NUMBER(15,0)`). On any other, such as a `bigint`, a
`numeric` with decimals, a `real` or a domain, the query is answered live. The path report says
`ROW_LEVEL_GATE` for a rule or a source's `where:`, and `COMPARISON_SEMANTICS` for the query's own.
To answer such a condition from the table, declare the number as a dimension of the source itself
(`dimension: tenant is accounts.tenant_id`) and compare that: it is stored as a column of its own.
On Postgres the same holds for a query that reads such a number in any other way, as an output, a
group or in an aggregate, and for a rollup's joined grain and a pair table: it is answered live, and
the path report says `MISSING_FIELD`. Such a query takes as long as it would without the table. A
`double precision` column is read from the table, but it is not exact above 15 digits. On Snowflake
and MySQL, such a number that is only shown, grouped or summed is still read from the table, and may
not be exact above 15 digits. Every other query still reads the table. A source with
`freshness.fallback="refuse"` answers such a query live too.

**A name that is declared again.** An extension, or a query, can leave out (`except:`) or rename a
field of a materialized source and declare its name again. A stored field that reads that name, at
any depth, has another value there, so a query that reads it is answered live, and the path report
says `MISSING_FIELD`. The fields that do not read the name, and the new field itself, are still
answered from the table, and so is a source where the name is only left out. A query that is answered
live here is slower, as it no longer reads the table.

A stored table, view, query or rollup whose own build would read such a field from the other
source's table is not built (`upstream_table_unusable`, whose message names the field), nor is a
stored table that reads that one. Each is answered live, or, with `freshness.fallback="refuse"`,
with 409 `SOURCE_REFUSED` until the model changes. To have it built, declare the field that the
message names again as well, in the same extension, or give the new definition a name of its own.

**A sum or an average of a field that reads a join.** Where a dimension of a source with `inline=`
reads a field of a join (`dimension: rate is carriers.rate`), Malloy takes `rate.sum()` and
`rate.avg()` once per row of that join, and the source's table holds `rate` once per row of the
source. So a query that has one, in a measure too, is answered live, on every database, and the path
report names `sum(rate)` and `avg(rate)`, which count each row of the source and are answered from
the table. A stored table, view or query whose own build would take such a sum over the source's
table is not built (`upstream_table_unusable`). It is answered live, or, with
`freshness.fallback="refuse"`, with 409 `SOURCE_REFUSED` until the model changes. To have it built,
take the `inline=` off the source, or write the aggregate through the join (`carriers.rate.sum()`).
A query that takes such a sum over a source whose own table is built is answered live with
`freshness.fallback="refuse"` too.

**Integers past 2^53.** A stored table's columns are declared to Malloy as plain numbers, which it
reads through a JavaScript number, so 9007199254740993 would come back as 9007199254740992. A
column whose field Malloy types as a big integer (a DuckDB `BIGINT`, `HUGEINT` or `UBIGINT`, a
BigQuery `INT64`, a Snowflake `NUMBER(p,0)`, or a sum or max over one) is therefore read through a
native cast to the
column's own warehouse type (a 128-bit integer column in DuckLake is not exact; see below), which each database build reads from the warehouse's catalog and
records on its manifest entry (`nativeSchema`). Malloy types the cast as a big integer, so the
value comes back with every digit and the field keeps live's `bigint` subtype; selecting,
grouping, filtering and aggregating it all stay served from the table, and a `primary_key:`,
dimension or measure over it keeps compiling. Because the cast is to exactly the stored type, no
value is narrowed: a DuckDB `UHUGEINT` past 2^127 − 1 is read as `UHUGEINT`, and SQL Server's
`decimal(38,0)` as itself. A sum of `BIGINT`s can be stored as a type that Malloy reads as a float:
Postgres stores it as `numeric`, and a build into DuckLake as `DECIMAL(38,0)`. Both hold every digit,
and since 0.33.0 both are read as a big integer: the `numeric` with a `bigint` zero added, which
Postgres still computes as `numeric`, and the `DECIMAL(38,0)` through `HUGEINT`. Before, such a
column was left out, as below. A `numeric` column of an inlined join is still left out. A `count()` or a sum of 32-bit integers is an ordinary integer live too,
and is not touched. A column no cast reads exactly is left out per query: a query that reads it is
answered live, every other query still reads the table. Where the model's own text names the column,
as a measure of an extension does, the copy does not compile without it, and the whole source is left
out with a `served-copy-not-served` warning: it is answered live, or refused under
`freshness.fallback="refuse"`. Left out is a column stored as a float, whose
digits are already gone; a database column of any other warehouse type that Malloy does not read as a big
integer; a MySQL integer column, since
MySQL's `CAST` names no integer type; and a database column whose type its build did not record (a
table built before this, a manifest whose producer does not record it, or an unqualified table name
the warehouse's `information_schema` finds in more than one schema, where the build cannot tell
which table it wrote). A database column whose type its build did not record is the one exception
on BigQuery: BigQuery has exactly one integer type, so the column is read as `INT64` and still
serves. Either way the package reports the source as a warning with code
`database-native-type-missing`, naming its columns and whether each is read as `INT64` or answered
live; the next full rebuild records the types and clears it. Served never exceeds live where Malloy's dialect says live rounds: on a source whose live answer
itself rounds such values (Postgres returns its rows through JSON), a database table reads it
as Postgres's own `bigint` or `numeric`, on live's own path ([known limitation
12](materialization-v2-plan.md#known-limitations-to-revisit)). Snowflake's `NUMBER(p,0)` keeps every
digit live as well as served (see "Snowflake: how live reads integers and timestamps" below).

**A 128-bit integer in DuckLake.** DuckLake (DuckDB 1.5) writes a `HUGEINT` or `UHUGEINT` column to
its Parquet files as a `DOUBLE`, while its catalog still reports the 128-bit type, so a value past
2^53 is rounded at rest: a sum of `BIGINT`s, 4530000000000225187, reads back as 4530000000000225280. Only rows DuckLake keeps inlined in its catalog stay exact, and a reader
cannot tell which it has. A plain DuckDB table keeps every digit. So:

- A 128-bit integer column in a database table in a DuckLake catalog (on
  a `ducklake` connection, or one a DuckDB connection attached), is never read as exact or
  re-aggregated, whatever its field's type or the source's dialect. A `#(materialize)` table (or a
  v1 `#@ persist` one) leaves the column out, so only a query that reads it is answered live
  (an inlined join holding one leaves its source live). A rollup, persisted view or persisted query
  whose table stores one answers live; the path report skips that table with `MISSING_FIELD` and
  names the stored column.
- A chained build never stacks on a table holding such a column, and is never built by
  recomputing its upstream from raw in its place: the downstream fails, and answers live, so the
  rounded values are never stored again as exact.
- A 128-bit integer inside a list or struct is not cast, so DuckLake stores that leaf rounded too.
  Such a column is left out at serve (a list or struct holding a big integer has no stored
  declaration, above), and a chained build never stacks on its table, so the rounding is never
  served; only the stored table holds it.
- A column that a database build into a DuckLake catalog computes as a 128-bit integer, such as a
  sum of `BIGINT`s, is stored as `DECIMAL(38,0)` since 0.27.0, and read back as a big integer since
  0.33.0 (above). Only a value past 38 digits is still stored as the 128-bit type, and a table built
  before 0.27.0 holds it until a full rebuild: those are answered live as above.

**Snowflake: how live reads integers and timestamps.** Every Snowflake connection Publisher
builds, password or key pair, reads its rows so that a live answer equals the served one:

- _Integers._ An integer column (a `NUMBER(p,0)`, or a `sum()` over one) is read with every digit,
  as Malloy's Snowflake connector does by default (`jsTreatIntegerAsBigInt`); the connector applies
  that default only to options it reads from the environment or a TOML file, so Publisher sets it
  itself. A value within ±2^53 is a number, as before; past it, a `bigint` field's value keeps every
  digit and a compact answer gives it as a JSON string, as for a DuckDB `BIGINT`. A `sum()` over a
  `NUMBER(38,0)` of 4530000000000225187 answers `"4530000000000225187"` live and served. Until 0.17
  live answered the rounded number 4530000000000225300.
- _Dates and timestamps._ A `DATE`, `TIMESTAMP_NTZ`, `TIMESTAMP_LTZ` or `TIMESTAMP_TZ` value is
  answered as its instant in UTC ISO form: a
  `TIMESTAMP_TZ` of `2026-01-15 10:00:00 -08:00` answers `2026-01-15T18:00:00.000Z`, and a `DATE`
  `2026-01-15T00:00:00.000Z`. A `TIMESTAMP_TZ`'s own offset is not kept, live or served. Until 0.17 a compact live
  answer rendered each in the session's text format (`2026-01-15 10:00:00.000 -0800`,
  `2026-01-15T18:00:00.000+00:00`, `2026-01-15`). The full result's `timestamp_value` and
  `date_value` were already UTC ISO and are unchanged.

An integer inside a nested (array or record) column is not covered: a Snowflake nest arrives as
JSON, which the driver parses into JavaScript numbers, so a value in it past 2^53 is rounded live.

**What a host's manifest must carry.** The bind holds each bound table to the column contract its
build recorded ([the column contract](#the-column-contract-and-what-a-bind-checks)), so a host that
binds its own manifest must store each entry's `contract` and send it back unparsed, beside its
`nativeSchema` (and an extract's `schema`). An entry with no contract is
`contract_missing` and answers live until it is rebuilt.

A run's record (`GET …/packages/{packageName}/materializations/{materializationId}`, and the
listing) returns its build manifest. Each entry names the physical table it built, and a database
entry's `nativeSchema` lists every column of that table with its warehouse type, including columns
the model marks private or internal. No row value is returned. Publisher does not authenticate
callers, so the gateway in front of it must restrict the materialization routes to operators (see
[the operating model](security-posture.md#operating-model-a-microservice-behind-your-gateway)).

### One stored table serves every principal on a connection

The principal a connection runs as (its user, role, impersonated service account or auth client)
is not part of a stored table's identity, so every principal on a connection is served the same
stored table:

- **Different rows per principal.** A connection whose principals see different rows or values
  must not use stored tables: Snowflake row access and masking policies, Postgres row-level
  security, BigQuery authorized views. Or give each visibility class its own connection:
  connections are separate identities, so their tables never meet.
- **The first build decides.** A stored table holds what the principal that built it could see,
  and every principal on the connection is served that table.
- **Name resolution.** An unqualified `conn.table('orders')` resolves through the principal's
  `search_path` or default namespace when the table is built, and does not follow a later principal
  change. Use fully qualified names where principals differ.
- **Rotation rebuilds nothing.** Changing or rotating a principal (Vault dynamic users, per-lease
  service users included) moves no address. The one exception is a connection whose identity is
  the driver's own digest, which can include the user: there a principal change still rebuilds.

Before 0.28.0 a change of `user` on Postgres, MySQL and Trino rebuilt every stored table of the
connection; it no longer does. Publisher's own access controls (givens, `#(access_filter)`,
`#(authorize)`) are unaffected: they are evaluated per request on the table, as before.

### Build failure codes

A source a run could not build is one entry in the manifest's `failures`, with its `reason` in
words and, where a client may branch on it, a `code`:

| `code` | Means | Retryable |
| --- | --- | --- |
| `contract_capture_failed` | The build wrote its table but could not read back its column contract. | yes |
| `schema_incompatible` | An upstream's stored table is not what the build was planned over. | yes |
| `definition_changed` | The instruction's source no longer compiles to the address it was dispatched for. | no, until the plan is read again |
| `instruction_unresolved` | No source in the run's plan resolves to the instruction. | no, until the plan is read again; yes where its file was left out for something that was away |
| `upstream_connection_unproven` | A stored upstream's entry does not prove it was built on this source's connection. | no (yes when only a digest could not be read) |
| `table_owned_elsewhere` | The build's `name=` is held by a table this package does not own ([whose table it is](#whose-table-it-is)). | no |
| `table_ownership_unverified` | Who holds the build's `name=` could not be read. | no |
| `incremental_merge_key_null` | A stored incremental build's delta held a NULL merge key; nothing was written. | no |
| `cut_swap_unsettled` | A re-sent instruction found a swap another runner cut short at its table, and could neither put the previous table back nor prove the table at the name is a committed build; no build started, though the settle may have moved tables at that name, and its target reports what it `owes` ([local-state.md](local-state.md#what-a-run-records-as-it-builds)). | yes |
| `fence_stale` | A stored table's instruction has a generation older than its table's build (before 0.32.0, refused only on a run that sent a fence, as an extract's still is), or a newer epoch than the run's `buildInstructions.fence` wrote the table or the extract's address; nothing was written ([the fence](host-integration.md#the-fence-an-epoch-per-placement)). | no |
| `source_refused` | The build reads an input that no longer holds what the version was published with, as the check at the start of the run finds it, or the one before the new table replaces the one that serves: a table or column gone, or a column of another type ([inputs.md](inputs.md#4-the-binding-check)). Or it reads the stored table of a source that this run was to build and that failed so. In 0.30.0, only a column this server's DuckDB reads as another type, or an input that waits for its first check after the upgrade. The table that serves is kept. Also an extract that reads a table which 0.30.1 or 0.30.2 could not read when it published the version, until this server has read it ([`load-extract-unchecked`](inputs.md#2-contracts)). `retryable` is always sent. | no, until the input is repaired or a new version is published; yes while an input waits for its check |
| `extract_finding` | An extract's build failed; `extractFinding` carries the finding, its `code` saying which ([extracts.md](extracts.md)). | only `extract-build-conflict` |
| `connection_pool_exhausted` | The session broker had no database session for one of the build's statements; that statement wrote nothing. An earlier step of the build may have written its staging table: if its drop could not get a session either, the table is left and the next build of that source drops it first. `pool` says why (its `cause`: `queue_full`, `cap`, `breaker`, `login_rate` or `total`; see [connections.md](connections.md#sizing-database-sessions)), and `retryAfterSeconds` when to build again, the 503's `Retry-After`. Also on an extract's failure. | yes |

## Fails the load, or refused alone

Every problem with a materialization annotation has one of two outcomes.

**A mistake fails the load.** An annotation that is wrong as written, or code it covers that Publisher cannot plan, fails the package on every path that loads it: a publish or PATCH, a reload, a restart, a watch-mode save, and a load from a control plane's storage that never passes a publish. A publish answers 400; a load reports the package in `/status` `loadErrors`. A failed reload or watch-mode save keeps serving the model compiled before it, marked `stale: true`, as a compile error does. The message has one line per mistake, each ending with its code in brackets:

```
model.malloy: … `nmae=` is not a key `#(materialize)` reads, so it does nothing (did you mean `name=`?) [materialize-unknown-key]
```

Fix the annotation each line names, then publish or reload. What fails the load:

- A `#@` line that does not parse (`persist-unparseable`), and a `#(materialize)` or `#(rollup)` line that does not parse (`materialize-unparseable`, `rollup-unparseable`).
- A key the route does not read: every route's key set is closed (`persist-unknown-key`, `materialize-unknown-key`, `rollup-unknown-key`). A retired key, `partition=`, `sharing=` or `schedule=` (`persist-retired-key`, `materialize-retired-key`). Any of Publisher's keys on a `#@ persist` line (`name=`, `refresh=`, `freshness.*`, `watermark=`, `merge_key=`, `lookback=`, `query_metadata`) on a view or a named query is `persist-retired-key`, its rewrite the `#(materialize)` line carrying them. On a source the line fails as `persist-retired`, with the same rewrite.
- A value that is wrong as written (`persist-invalid`, `materialize-invalid`, `rollup-invalid`, `persist-view-invalid`, `persist-query-invalid`, `materialize-view-invalid`, `materialize-query-invalid`): an empty or non-text `storage=`, an `@env.` reference, an unsafe `name=` or one that ends the way Publisher names its own tables, `#(materialize)` beside the source's own `#@ persist`, an `inline=` that is not a list of joins of the source, a carried key of the wrong shape, a list `watermark=` anywhere but an incremental pair table, an incremental key on a persisted view or query, and an invalid [incremental declaration](#incremental-refresh).
- A rollup that cannot be what it says (`rollup-not-a-measure`, `rollup-unknown-grain`, `rollup-not-mergeable`), on every rollup ([preaggregation.md](preaggregation.md)).
- Two different sources on one table, by their `name=` ([`materialization-table-collision`](#whose-table-it-is)).
- A `#(column)` note on any field that does not parse, sets a key other than `compare=`, or a `compare=` other than `"exact"` (`column-unparseable`, `column-unknown-key`, `column-invalid`; [extracts.md](extracts.md#declaring-how-a-column-compares)).
- A route Malloy reads with its payload glued on, such as `#(extract)into="credible.orders"`, `#(materialize)name="t"`, `#(rollup)grain=["day"]` or `#(column)compare="exact"`, which Malloy routes nowhere (`materialization-near-miss`, whose fix is a space after the route).
- A misspelled route or directive: `#(materialise)`, `#(Materialize)`, `#(extrct)`, `#(colum)`, `#@persist`, `#@ persits`, `# persist`, `#(persist)` (`materialization-near-miss`).

**A valid annotation Publisher cannot build is refused alone.** An annotation that is right, but asks for what this environment, dialect, capacity or governance cannot give (a gate, a free parameter or given, a read-only dialect, author SQL on a managed DuckLake connection, an incremental source on a dialect without a bounded range, a hidden field in a rollup), refuses that item only: it is not built, its queries are answered live with live's rows (or, for one declared `freshness.fallback="refuse"`, answer 409 `SOURCE_REFUSED`, from 0.33.0), the rest of the package loads and serves, and the package carries a warning with severity `warn` saying why.

The code says which outcome it is:

| Outcome                                                                       | Codes                                                                                                                                                                                                                                        |
| ----------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Fails the load, never a warning                                               | `*-invalid`, `*-unknown-key`, `*-retired-key`, `persist-retired`, `*-unparseable`, `storage-retired`, `rollup-not-a-measure`, `rollup-unknown-grain`, `rollup-not-mergeable`, `materialization-table-collision`, `materialization-near-miss` |
| Refused alone, severity `warn`, and a `refusedSources` record with its reason | `persist-not-built`, `materialize-not-built`, `rollup-not-built`, `persist-view-not-built`, `persist-query-not-built`, `materialize-view-not-built`, `materialize-query-not-built`                                                           |

**A source with an unbound parameter is never stored.** A source that declares a parameter with no value (`source: s(x::number) is …`) is refused `free_parameter` on every mechanism (`#(materialize)`, a `#(rollup)` of it), whether or not its rows read the parameter, and its queries are answered live, or refused where its fallback is `refuse`. A source whose parameters are all bound (`source: east is s(x is 1) -> { select: * }`) is an ordinary source.

**A table holds the rows of its source's defaults.** A stored source with a parameter default (`source: s(x::number is 1) is …`) is built at its defaults. A query that reads it with another argument (`s(x is 50)`), itself, through an extension or in a join, is answered live, and the path report names the table `GRAIN_TOO_COARSE` with the arguments; the same argument as the default reads the table. A source built on it that declares a parameter of the same name with another default (`source: t(x::number is 50) is …`) reads `s` at that default, so it is answered live too. Publisher compares the two as written, so an expression that works out to the default (`concat('a', '')`) is answered live too. A stored source, view or named query that reads `s(x is 50)` is built from the warehouse, not from `s`'s table, and so is one built on it.

**An extension of a bound invocation of a source that reads its parameter is refused by name.** `#(materialize)`, a `#(rollup)`, a persisted view or a persisted named query on `source: e is s(x is 50) extend { … }` (or on a source that extends one), where `s` reads `x` (a `where: amount > x`, a field), cannot be keyed as a stored relation. It is refused `bound_invocation_unkeyable` (an extension of a `#(materialize)` source refused so is refused `upstream_table_unusable`, as an extension of any unbuilt parent is), with the mechanism's `*-not-built` warning and a `refused` serve verdict, and its queries are answered live. Write it as a query source over the invocation, `source: e is s(x is 50) -> { select: * } extend { … }`, which is stored. An extension of a call whose source reads no parameter (`ignores_x(x is 50) extend { … }`), or one that only joins such a call, is stored as before.

**One source that cannot be keyed never stops a run.** Should a source whose build Malloy cannot key reach a run, of a shape not refused at plan, the run refuses that source alone (`bound_invocation_unkeyable`, else `address_unresolved`), and builds every other source of the package; a host-instructed run records it as that instruction's error, the same way.

Renamed codes:

- `table-kept-after-rename` is now `table-kept`: it also fires for a table left in another place under the served name and for a destination no longer configured, and its `reason` field says which.
- `RefusedSource.reason` `empty_storage` and `env_reference` name mistakes that fail the publish and the load (`persist-invalid`), so no served package reports them. The plan still refuses such a source with them as a backstop, and a plan computed without the load's check can carry one.

The package manifest's own policy is not an annotation and keeps its own rule: [refused at publish, a warning at load](#the-persistence-policy-the-publish-gate).

## Every build is strict

A table that reads another persisted source is built over that source's table, or not at all. No
build, standalone, scheduled or a host's, recomputes a persisted upstream from raw in its place:
that would rebuild a table nobody asked to rebuild, and store rows that need not match the table
every other reader of the upstream sees. A downstream that cannot be built over its upstream's
table answers live instead, through the served copy, which reads that table.

Two cases are planned otherwise. Where a `timezone:` other than `'UTC'` is set in what a source, view
or named query reads, its own build always reads the original data, not the other table (**Time
zones**, under [the served copy](#the-served-copy-materialization-v2)): the days in that table may be
cut in another zone than the live query's. The same holds for one that reads a stored source with an
argument other than its default (`s(x is 50) -> { … }`), since that table holds the default's rows. A
`#(rollup)` is never built this way: one whose source reads another table so is refused, and its
measures are answered from the source's own table, when it has one, or live.

An extract follows the same rule: one whose query reads a stored table is built over that table,
through the serve router, and waits for it in the build graph. It has no live answer, so where a
stored downstream answers live, an extract over a refused upstream is refused, and one no stored
table answers fails its build ([docs/extracts.md](extracts.md#targets-and-running-them)). There is
one exception: where the table is there and current and does not hold a field as the extract's query
reads it live, the whole extract is built from its origin.

The other direction is refused: no stored table is built over an extract's copy, so an extract's
new generation rebuilds nothing stored. A stored source over an extract's reader is refused
alone (`extract_reader_stored`) and answers from the extract's bound generation
([Stored tables over an extract](extracts.md#stored-tables-over-an-extract)).

`strictUpstreams` and `warehouseReach` in `buildInstructions` are removed (`strictUpstreams` in
0.27.0): every build is strict, and a request that sends either, with any value but `null`, is a
400 that names it.

**Refused when the package is planned.** What the plan can see, it refuses before any run, as
`upstream_table_unusable` in `refusedSources`, with a `*-not-built` warning and a `message` naming
the upstream and why. Until the model changes, each is answered as if it were not declared: live, or by
the stored source it reads, which may itself refuse (`freshness.fallback="refuse"`, 409
`SOURCE_REFUSED`):

- a downstream over an upstream that is itself refused, or not planned;
- a persisted view, named query or rollup whose stored upstream (`#(materialize)`)
  it reads only through another file's import, at any depth: its model must import the upstream's
  file itself;
- a persisted view or named query whose compile over its upstream's table fails, one that reaches
  several `#(materialize)` sources, one whose `#(materialize)` upstream is declared in another file
  and has no table it can build from there, and one that reads that upstream in another time zone
  than its table was built in;
- a rollup over a pair table, over an extension of a `#(materialize)` source in another file, over
  a base whose `where:` reads a given and is re-applied at read, with a grain that reads a private
  dimension, or over any persisted base whose build over the base's table did not compile;
  **Failed by the run.** What only a run can find fails that source's build, and the source answers
  live: a persisted upstream the run neither built nor was handed by reference
  (`chained_upstream_missing`), a build that would recompute a stored upstream from its definition
  (`chained_shape_not_carried`), or an upstream whose table moved since the plan was proven over it
  (SourceFailure code `schema_incompatible`). `schema_incompatible` is non-terminal and `retryable`:
  the build reports the table to the drift handler, which reads the package's tables again and
  derives the plan again from them, so the next build is proven over the table as it is, or refused
  at plan. One table generation never fails `schema_incompatible` twice in a row. A `#(materialize)`
  extension holds its parent's table to the parent's recorded columns as any chained build does.
  An upstream whose table is gone or cannot be read fails it too. One whose database does not answer the read of its
  columns (a timeout, a lost connection) has not been found changed: the build fails with no `code`,
  `retryable: true`, and names the upstream it could not check. A rollup fails
  `schema_incompatible` in that case as well. An upstream
  whose own build recorded no column types cannot be checked: a `#(materialize)` source built over it
  fails `schema_incompatible`, and one that only joins it is built, with a warning in the log.
  A host's instruction matched to its source by `sourceID` is built only at the `sourceEntityId` it
  was dispatched for: a source whose definition compiles to another address in the run (what it
  reads changed at its origin since the plan the host read, an upstream table gaining a column, say)
  builds nothing and fails `definition_changed` under the dispatched address, never moved to the new
  one; not `retryable` until the host reads the plan again and dispatches the address it names.
  Before such a run settles, Publisher derives the package's build plan again, refetching the schemas
  of the tables it reads as a reload does, so the next read of the plan names the new address. A
  derivation that fails (the upstream cannot be read now, say) keeps the plan in force, and the package
  carries a `materialization-plan-rederive-failed` warning naming the sources and why, until a
  derivation succeeds. The same sources are not derived again for 30 seconds after a failure, doubling
  with each failure in a row up to 30 minutes, since each try refetches every schema the package reads.

A standalone run of named sources (`sourceNames`) also takes in every persisted upstream they read,
through the plan's edges. It carries each upstream whose table it can serve and rebuilds the rest:
a missing table, one in another place, one past its freshness window, one with no
contract, or one a bind found incompatible.

Every standalone run, named sources or not, first reads each table it would carry and holds it to
the contract its build recorded, as a bind does (one catalog read per table, on its warehouse). A table altered since its build, by an
`ALTER` the package's last bind never saw, is rebuilt in full rather than carried, and its
downstreams build over the rebuilt table in the same run. Only the tables the run carries, and the
incremental tables a delta advances in place, are read (never one it rebuilds anyway, refuses, or
leaves out of a run of named sources), within 60 seconds in all. A carried table not read in time is
carried, held by the bind and each downstream build's upstream check; an incremental one is reseeded
rather than advanced (`contract_unverified`). A delta starts only from a boundary a committed
manifest records: a table a run seeded and then failed before it committed has none, so it is
reseeded (`no_boundary`). A forced run reads nothing and advances as before.

A run a host instructs (`buildInstructions`) ends every instructed source in exactly one of the
manifest's `entries` or `failures`, never neither. Each source the run builds is held to the plan's
gate, and a refusal fails only that source. An instruction the run's own plan refused
(its plan, judged against the tables the package has bound since the host read its plan, can
refuse a source the host's did not) is a failure carrying the plan's reason (`refused: true`,
`refusalReason`); any other instruction no planned source resolves to fails with
`SourceFailure.code` `instruction_unresolved`, `retryable` only where its file was left out for
something that was away. A run whose every instruction is refused fails.

An extension's own `#(materialize)` table is held to the same rule: one whose build over its
parent's table does not compile, or cannot be written, is refused at plan as
`upstream_table_unusable`, naming the parent and why, and is never built over the chain from the
warehouse ([extension tables](#the-served-copy-materialization-v2)).

**The regression suite.** These specs pin the rule; a change that breaks one has let a build read
something other than its upstream's table, or serve a table its contract does not describe:

| What it proves                                                                                     | Spec                                                                                      |
| -------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------- |
| A downstream reads its upstream's table, never raw (the drop-raw proof)                            | `tests/component/downstream_reads_upstream_table`                                         |
| A persisted view or query reads its source's table                                                 | `tests/component/persisted_result_upstream_reuse`                                         |
| An upstream altered since its build is refused `schema_incompatible`, never read or recomputed     | `tests/component/chained_build_upstream_drift`, `tests/component/upstream_column_dropped` |
| A host's reference is held to the `nativeSchema` it carries                                        | `tests/component/reference_upstream_types`                                                |
| Before its upstream is bound, a view over a `#(materialize)` table is judged at plan by its source | `tests/component/r4/materialize_collation_plan`                                           |
| A fleet mid-rollout reads older workers' manifests                                                 | `src/service/materialization/run/v1_mixed_fleet_manifest`                                 |

### The column contract and what a bind checks

Every build records what its table holds column by column in the entry's
`contract`: each column's type as the engine holding it names it, its collation, how a stored read
of it compares with live (`compare`: `exact`, `equality` or `none`), whether a row-level gate over
it reads the same rows as live (`gateExact`), and the type the source declared for it. Its `keys` record the key checks
the build ran: a pair table's leaf key, a rollup's own key, the primary keys of the sources that
read a rollup through a join_many, and a stored source's own primary key, each named
`<level>:<subject>.<keyColumn>` (the API reference lists them), so a join to a rollup serves from
a host's manifest as from this server's own run. The contract is read back with the same catalog reads a bind makes, before the swap
or commit, so a table straight out of a build always matches it. Each type is recorded, and compared, as the engine keeps it once committed: on DuckDB a `GEOMETRY` with a coordinate reference system reads `GEOMETRY('OGC:CRS84')` inside the build's transaction and `GEOMETRY` after it in DuckLake, whose catalog keeps no CRS, so it is recorded and compared as `GEOMETRY` (no query reads a stored geometry column, which Malloy types as `sql native`, so the CRS changes no stored answer). A BigQuery column whose catalog `collation_name` is the string `'NULL'` has no collation and is recorded `binary`, and a `bigquery:NULL` an earlier build recorded is read as `binary`. A build whose contract cannot be
read back fails that source with `contract_capture_failed`, which is retryable, and leaves the
previous table as it was.

Every bind (a run's commit, a manifest bind, a reload, a restart) reads each bound table and holds
it to its contract with one comparator, except a run's commit or a full manifest bind whose entries are
byte-identical to the last bind's, when no table that bind failed to read is outstanding: it reads
nothing, because nothing moved. A table the last bind could not read is read again, and a PATCH
manifest bind always reads. A table whose recorded column is gone,
holds another type or another collation, or whose source now declares another type than it was built for,
is `incompatible`. A type is compared by the rule an input's binding check uses
([inputs §4](inputs.md#4-the-binding-check)): one spelled another way (case, spacing, a synonym
such as `INT8` for `BIGINT` or `character varying` for `text`) or losslessly widened (a wider
integer or decimal, a longer text) holds as built, and a widening is reported as the warning
`load-type-field-widened` on `/status` `inputFindings`, as an input's is. A type that an input's check
only warns of with `load-type-field-narrowed` holds too, with that warning. An integer read now as a
float is not: each value holds, but a sum over the float rounds past 2^53, so it is `column_retyped`. A collation is compared
by case on Postgres, whose collation names are case sensitive, and without regard to case
elsewhere. So a reader that spells a type or a collation another way never withdraws a table; one with no contract is `contract_missing`. Both are left out whole and answer
live; neither is ever cast or narrowed into serving. Both are non-terminal, never a plan-time
refusal: a rebuild fixes them, and a standalone run rebuilds such a table in full (an incremental
source reseeds). Each verdict names the table generation it judged (`table`), so a host drops one
about a table it has since replaced and rebuilds once per generation. A catalog read that fails or
times out leaves the table unread, answered live and read again, never `incompatible`.

From 0.26.0, every build also records the content address it built the table at, as the entry's
`builtAddress`: a stored source's, a persisted view's or query's, and a rollup's entry carry it. A
host stores it and echoes it unchanged, and never files an entry under another `sourceEntityId`.
Malloy substitutes a table by its address alone, so the pre-edit table of a source whose definition
moved its address (a filter edit), filed under the new address, would answer the old rows as
current. Every bind declines an entry whose `builtAddress` is not the address it is filed under:
the source is unbound and follows its declared fallback (live, or `409 SOURCE_REFUSED` under
`freshness.fallback=refuse`), and the decline is logged and counted on
`publisher_served_copy_bind_total` with reason `address_moved`. An entry without the field, written
before 0.26.0, binds as before. A build holds its upstreams to the same rule: a host echoes
`builtAddress` on each `referenceManifest` entry, and a reference whose `builtAddress` is not its
`sourceEntityId` neither seeds the run's builds nor is carried onto its manifest (logged as
`address_moved`; nothing else stands in for it, so a build that reads it fails as one whose upstream
is missing), and neither does such a bound manifest entry. An extract's entry has no `builtAddress`: its generation is matched
to its address by `extract.address`, which every extract entry carries.

**After an upgrade to this release, every stored table built by an earlier release answers live**
(`contract_missing`) until it is rebuilt. Run a full build once, `POST …/materializations` on a
standalone server or a host's full build of every materialized package, to rebuild them. On a
fleet, run it once every worker is on this release: entries written by an older worker carry no
contract, so a host that rebuilds on `contract_missing` during a rolling deploy may rebuild the
same source more than once until the rollout completes.

## Will it serve? The serve verdict

Every source a package materializes (each `#(materialize)` source, `#(rollup)` rollup and
persisted view) carries a **serve verdict**: whether queries are answered from its table, and when
not, why and what to change. A materialized table that no query reads otherwise looks exactly like
a working one: the build succeeds, the manifest binds, and every query is quietly answered live.

`GET …/packages/{pkg}/status` reports the verdicts as `serveVerdicts`, recomputed from the build
plan and the binding on every read. Its `tier` is where queries read the table: `database`, the
source's own connection. Since 0.25.0 the list also has a row for each `#(extract)` its load did
not refuse, `tier` and `origin` `extract`: `serves` while a generation its readers accept is
bound, else `awaiting_build`, and never `live`, since an extract is never answered live
([extracts](extracts.md#status-extracts-per-version)).

| `verdict`        | Meaning                                                                                                                                                                        |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `serves`         | Its table is bound, and queries can be answered from it.                                                                                                                       |
| `awaiting_build` | Nothing is bound yet; queries are answered from its table once a build binds it. Not the `*-not-built` warning suffix, which names a declaration refused here and never built. |
| `live`           | No query is answered from it until something changes. `reason` says why and `fixes` says what to change.                                                                       |

An `awaiting_build` verdict has the `reason` `manifest_unread` (since 0.31.0) where this server could not
read the manifest that names the version's tables, and has no record of what it named. The table may be
built. Until the manifest is read, which is tried after 2 seconds, then less and less often, down to once a minute, a source with
`freshness.fallback=refuse` and an extract answer 503 `PACKAGE_MANIFEST_UNAVAILABLE`, and every other
source answers live.

A `live` verdict's `reason`:

| `reason`                       | Why                                                                                                                                                                                                                                                                                                                                                                                                                                               | Fix                                                                                                                                           |
| ------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------- |
| `refused`                      | The plan refused to build it (the build plan's `refusedSources` names why).                                                                                                                                                                                                                                                                                                                                                                       | Remove what the refusal names.                                                                                                                |
| `unreachable`                  | No source on the package's published surface reads it: `index.malloy` hides it, and nothing it publishes is built on it, extends it or joins it.                                                                                                                                                                                                                                                                                                  | Publish it, or a source built on it, or drop the annotation.                                                                                  |
| `row_level_gate`               | Every query through it carries an `#(authorize)` or `#(access_filter)` gate the table does not keep: a rollup's.                                                                                                                                                                                                                                                                                                                                  | Move the gate onto the stored source itself, or onto an entry point over the table.                                                           |
| `connection_cannot_hold_table` | Materialized in its own warehouse, on a connection whose type creates no tables.                                                                                                                                                                                                                                                                                                                                                                  | Drop the annotation, or declare an extract (`#(extract) into=`) for a copy in a lake.                                                         |
| `contract_missing`             | Its table is bound, but its manifest entry carries no column contract: it was built by an earlier release, its contract capture failed, or a host sent none. The bind cannot tell whether the table still holds what it was built to hold, so it is never served from. Non-terminal: a rebuild fixes it. The warning is `materialization-contract-missing`.                                                                                       | Rebuild the table. A host stores each entry's `contract` and sends it back.                                                                   |
| `incompatible`                 | Its table is bound, but no longer holds what its contract records: a column gone, retyped or recollated, the source now declaring another type (`declared_moved`), `incompatibility` says which and names the columns. (Since 0.25.0 a table whose upstream changed under it keeps serving within its bound, so `upstream_altered` is no longer produced.) Non-terminal: a rebuild fixes it. The warning is `materialization-table-incompatible`. | Rebuild the table; a standalone run rebuilds it in full on its own.                                                                           |
| `upstream_unread`              | No longer a serve verdict since 0.25.0. A table whose upstream could not be read keeps serving within its freshness bound when this process holds an earlier reading of that upstream; otherwise the plan refuses its source, with reason `upstream_unread`, and it answers live ([What moves an address](#what-moves-an-address)). Kept in the enum for older servers.                                                                           | —                                                                                                                                             |
| `stale`                        | Its table is past its freshness bound (`freshness.max`, or twice its window): it has lost its binding, and the source answers per its `freshness.fallback`. Within the bound a table serves, marked stale on the path report, with no verdict.                                                                                                                                                                                                    | Run a build, or widen the window or `freshness.max`.                                                                                          |
| `materialization_off`          | A `#(materialize)` source, which only the served copy reads, in a package none of whose model files has a served copy (every one is a notebook or a report). Its queries are answered live, or 409 under `refuse`.                                                                                                                                                                                                                                                                                      | —                                                                                                                                             |
| `served_copy`                  | A source the served copy reads (`#(materialize)`) whose table is built and bound, but no model's served copy reads it, so every query on it is answered live, or, from 0.31.0, refused under `freshness.fallback="refuse"` (`load-table-withdrawn`). `notServedIn` says where and why (below).                                                                                                                                                                                                                                           | Fix what the `served-copy-not-served` warning names; for `#(materialize)`, or drop it if a source it is built on already answers its queries. |

**Built but not served.** A table can build `READY`, and the run report success, while no query
reads it: the served copy that reads it did not compile, or left the source out. The build, the
manifest and the Builds page all show the table built; the serve verdict is where it shows as not
served. `notServedIn`, read from the same compile of record as the `served-copy-not-served`
warnings (never by running a query), says where and why. It is the same for a `#(materialize)`
source and a v1 `#@ persist` one, and present exactly when some model that holds the source does not
read its table. Each entry is one model file whose served copy holds the source (declares or
imports it) but does not read its table, with `reasons`:

- every `served-copy-not-served` reason that model's warnings give for the source, on the source or
  on the model's whole copy, most actionable first:
  for example `inline_join_kept` before `fields_not_carried`, or `sql_embed_bare`
  (a `.sql()` source embeds it bare, `%{ x }`, which Malloy allows only of a source it can compile
  to SQL, and a stored table read through `virtual()` is not one). It leaves
  the source alone as written; the model's other stored sources, in every file its copy compiles
  (an imported file compiles whole, whatever the import names), still serve. A
  `%{ x -> { … } }` reads its table. `cross_connection_join`, `cross_connection_unbuilt` and
  `sql_embed_cross_connection` are no longer produced;
- `inherited_gate`, last, beside any reason a warning names (alone when none does), because the copy
  re-roots the source, or reads it through a re-rooted base, but cannot graft a row-level gate
  (`#(access_filter)`) declared on a source the re-root replaces: its queries are declined and answered live, under that gate, and no
  stored table answers them. Declare the gate on the stored source itself to serve it from its table;
- `through_base` alone when no warning names one because the source is left as written by design:
  declared by refinement alone (`x is base extend { … }`, not a query) over a base chain that
  applies a `where:` or a gate, its table holds its root's rows, so the served copy does not
  re-root it on that table. It reads the re-rooted source it refines by name, so that source's
  table answers its queries and its own table is unread. This is only a table with no
  `#(materialize)` plan of its own: an extension that has one (a `#(materialize)`) keeps its ancestors' blocks and is re-rooted on its own table, so it never reads
  `through_base`. Not a defect; declare it as a query to serve it from its own table, or drop its
  persist;
- `not_rerooted` alone when no warning names one and none of the above applies. Every
  case an author can fix has a reason of its own, so `not_rerooted` means a Publisher defect: each such source is counted in
  `publisher_materialization_not_rerooted_total` and logged once at WARN, with `environmentName`,
  `packageName`, `sourceName`, the models and `reason`, once per source per compile of a served copy that leaves it. Report it.

When a model's whole copy is off, every stored source it holds lists it, not only the one whose join
failed it. A source no model's copy holds and none reads lists its declaring model, `not_rerooted`.
A source "read" by a model means re-rooted on its table there, or, for an extension that declares no
`#(materialize)` of its own and shares its base's table, read through that base; an extension with a table of its
own that the copy reads through its base does not read that table.

**`serves` does not mean every model.** A source two models hold can be served in one and answered
live in the other (an importer whose own copy is off). Its verdict is `serves`, because queries
through the first model read its table, and `notServedIn` names the second. A consumer must read
`notServedIn` on every verdict, not only on a `live` one.

**Final when a commit returns.** Every change to the tables a query reads is a commit: each
model's served copy, the source of `notServedIn` and a `served_copy` reason, is compiled over the new
tables before they are swapped in, and models read the previous tables until then. A bind is one
commit. A freshness window that lapses is another: the tables a query reads change with no bind, so
the package arms a commit at the next instant a bound table stops being read (its window lapses and
its fallback does not serve stale), and compiles every model's copy over the tables read from that
edge, with no query or status read needed. **A verdict read after a bind returns is final for that
bind**. The lapsed table
itself is judged `stale` from the edge, by its own freshness; between the edge and the commit
landing (the copy's compile time), a query compiles or reuses the copy over the tables it reads, as
it always does. A copy whose compile fails outright is recorded as `compile_failed` and is retried
by the next query.

For example, a model whose copy fails to compile reports every table it holds, either
kind, as:

```json
{
  "sourceName": "carriers_s",
  "origin": "materialize",
  "tier": "database",
  "verdict": "live",
  "reason": "served_copy",
  "notServedIn": [{ "model": "m.malloy", "reasons": ["compile_failed"] }]
}
```

A join the copy leaves out alone (the source still serves the queries that do not use it) keeps the
source `serves` with no `notServedIn`: only its `served-copy-not-served` warning, and the path
report of a query that uses the join, say so. A table that is stale reads `stale`, with no
`notServedIn`. A
rollup, persisted view or persisted query is read by a leg of its own, never by the served copy, so
it never carries `notServedIn`. To check a package after a build, read `GET …/packages/{pkg}/status`
and look for a `live` verdict with reason `served_copy`, and for `notServedIn` on any verdict; a host
joining verdicts to its own build records joins on `sourceID`, or on the build plan's
`sourceEntityId` for that `sourceID`.

`unreachable` is also a publish warning, code `materialization-unreachable`: the table is built
for no query. So is `connection_cannot_hold_table`, with code
`materialization-connection-cannot-hold-table`. The package still loads and the source serves live. The other `live` reasons already carry warnings of their own.

**Preview before publishing.** `POST …/packages?dryRun=true` answers the same verdicts, plus the
`buildPlan` and the [materialization summary](#the-materialization-summary), for a package that
is not published. Use it to learn what a change builds and serves without a publish and a build
per attempt.

### Index queries read the table or nothing

A model query sent with `queryClass: index` (a dimensional-index build's scan of every distinct
value) on a source that declares a stored table of its own (`#(materialize)` on the source; an extension of one does not count) is never run live. With a
table of it bound, it is answered as any query is. With none (not built yet, refused by the plan,
left out by the bind), it answers 409 `INDEX_SOURCE_UNBUILT` with `unbuiltReason`
`awaiting_build` or `refused`, after every surface and gate check has admitted the caller, and the index
build retries once the table is built. A bound table the served copy declines for that query
(another time zone, past its freshness window, a column left out) is still answered live, as is a
stored run that fails and falls back. See [the API overview](api-overview.md).

This is a cost guard on the run target's **own** declaration, not a guarantee for every spelling
of the same data. An import rename (`import { pub is orders } from "…"`) keeps the source's
identity and is refused like the source itself. These still run live, built or not: a rename in a
model file (`source: renamed is orders`), an inline extension in the query
(`run: orders extend { … } -> { index: * }`), a `compose(…)` that resolves to a stored member, and
an index through a join into a stored source (`run: joiner -> { index: lk.* }`, with `lk` joined to
a source that declares `#(materialize)`): the guard reads the run target's own declaration, and
`index: *` does not descend into joins.

## The materialization summary

A source's fate is spread over the plan's refusals, the last build's failures, the bound tables and
its serve verdict. The **materialization summary** joins them into one row per `#(materialize)`
source, view or named query, and `#(rollup)` rollup. It is computed from the
verdicts above, never apart from them, and reported in five places:

| Where                                                                             | Field                                                   | What it holds                                                                                                                                                                         |
| --------------------------------------------------------------------------------- | ------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `--check`                                                                         | a `note:` line per item                                 | See [check mode](configuration.md#check-mode-for-ci).                                                                                                                                 |
| `compile_model` at scope `package`; `POST …/models/{path}/compile` with `package` | `materializationSummary`                                | The rows of the draft the compile plans, before a save. `serves` is `not_judged`: a compile binds nothing. `bound` and `failed` read the served package's tables at the same address. |
| `reload_package`; `GET …/packages/{pkg}?reload=true`                              | `materializationSummary`                                | The rows of the package as reloaded, with each verdict.                                                                                                                               |
| `POST …/packages?dryRun=true`                                                     | `materializationSummary`                                | The rows of the tree as the publish would leave it, judged by the dry run's verdicts. A dry run builds and binds nothing, so no row is `bound` or `serves`.                           |
| `get_status`; `GET /api/v0/status`                                                | `materialization` (MCP), `materializationDigest` (REST) | Counts by state, and the items not answered from a table, with reason codes.                                                                                                          |

A `materializationSummary` is `{ mode, counts, items }`. `counts` has `bound`, `awaiting_build`,
`not_buildable`, `refused` and `failed`. Each item:

| Field             | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| ----------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `name`            | The declared name: the source's, the view's, or the named query's. A rollup's is the name the plan generated, with `source` (its base) and `grain`.                                                                                                                                                                                                                                                                                                                                                                                                              |
| `kind`            | `materialize`, `view`, `query` or `rollup`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `source`          | A view's source, or a rollup's base.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `sourceID`        | `name@modelPath`, package-relative on every surface: the `buildPlan` key with its file URL read relative to the package.                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `modelPath`       | The model that declares it.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `tier`            | `database`, as the verdict judges it.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `destination`     | The connection the table is built on.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `mode`            | `local` (an unversioned package this server builds in place) or `published` (a published version, or one whose tables a host bound). `simulated` for a package [simulated materialization](#simulated-materialization) serves, its tables predicted and never built; `draft` is reserved.                                                                                                                                                                                                                                                                        |
| `state`           | `bound` (a table is bound), `awaiting_build` (valid, planned, nothing bound, and a build would make one), `not_buildable` (planned, but a build skips it here: `connection_cannot_hold_table`, `materialization_off` or `upstream_unread`, so it is answered live, or 409 under `refuse`, until that changes), `refused` (valid, and the plan or the bind does not build or serve it here, for `reason`; its queries are answered live or, when it is declared `freshness.fallback="refuse"`, 409 `SOURCE_REFUSED`), or `failed` (this server's last build of it failed since the package loaded, until a build or a host's manifest binds a table at its address; an older table may still serve). |
| `serves`          | How queries are answered right now: `serves` (from its bound table), `after_build` (nothing bound yet; live now, from its table once a build binds one), `live` (answered live, for `reason`, and a build alone does not change it; a failed item with nothing bound), `extract` (a refused item over an extract's reader, `extract_reader_stored`, answered from the extract, never live), or `not_judged` (any other refused item, or a compile's draft).                                                                                                      |
| `queries`         | What a query names to be answered from it: the source (a rollup's base), `source -> view`, or the named query.                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `reason`          | A `RefusedSource.reason` when refused, `build_failed` when failed, else the verdict's `reason`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `message`         | The verdict's or the failure's sentence.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `fixes`           | The verdict's fixes.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `facts`           | `{ fact, value, basis }`: `table` and `builtAt` of a bound table, `basis: exact`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `freshnessWindow` | The planned table's freshness window, as declared. Absent with none.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `freshnessOrigin` | Where the window came from: `table` (its own declaration) or `package` (the package default).                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `freshnessState`  | The bound table's state now: `fresh`, `stale` or `expired` ([freshness](freshness.md)). Absent while nothing is bound.                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `nextDueAt`       | When its next refresh is due: under the package schedule, the first fire after it was last built (a missed fire stays past due until a run builds it); else when its data's age reaches its window (in the past when it is due now). Absent with no window and no schedule (built once), or with a schedule this server does not arm: the scheduler off, a host owning the binding, or a policy that disarms it. Absent, too, for a [simulated](#simulated-materialization) table.                                                                                                                                                 |
| `lastSkipReason`  | Why this server's last run skipped its due refresh: `inputs_unchanged`, a table built only from the package's own stored tables, none of which had new data. Cleared once a run builds it; kept in memory.                                                                                                                                                                                                                                                                                                                                                       |

The `/status` digest, `materializationDigest` on each loaded package's entry, is `{ mode, counts,
hiddenNotServed, notServed }`. `counts` covers every item. `notServed` lists each item that is not
`bound`, or is bound and answered live, as `{ name, kind, sourceID, modelPath, tier, state, serves,
reason }`, but only items on the package's published surface: an `index.malloy` export names the
item's source (a view's source, a rollup's base, a named query) as declared in the item's own file,
so a hidden source that shares an exported name in another file does not count. `/status` is
unauthenticated, so an item off the surface is counted in `hiddenNotServed` and never named. A
package that curates nothing, or declares `queryableSources: "all"`, lets every source be queried by
name, so every item is named there. A package that materializes
nothing carries no digest. It is recomputed at most every five seconds while the plan, the bindings
and the recorded failures stand.

## Freshness: a window and a fallback

> **Freshness design v1.** 0.26.0 builds its declaration half: the model file's `##` layer goes,
> a table takes only its own declaration or the package default, sources sharing a table no
> longer fold, a rollup over a stored table follows that table, and the new rules warned on
> 0.26.x and 0.27.x; from 0.28.0 they fail the publish and the load. This section describes that,
> and notes what 0.25.0 did. See [freshness §3](freshness.md#3-planned-freshness-design-v1)
> for the design and [§4](freshness.md#4-0250-as-built-vs-v1) for each difference.

A stored table can say how old its data may be before a query stops reading it:

```malloy
#(materialize) freshness.window="24h" freshness.fallback="live"
source: daily is orders -> { group_by: order_date; aggregate: total is amount.sum() }
```

The keys mean the same thing on every stored-table mechanism (`#(materialize)` on a source,
a view or a named query, `#(rollup)`, `#(extract)`, and the v1 source annotations), and whether a
standalone run or a control plane built the table ([inputs §5](inputs.md#5-serving-and-refusal)).
A table is **fresh** within its window, **stale** from its window to its bound, and **expired**
past its bound. An [extract](extracts.md#the-build-plan) takes no `fallback`: it has no live
answer, so past its bound its readers are refused.

- **`freshness.window`** is how old the table's data may be: a whole number and one unit, `s`, `m`,
  `h`, `d` or `w` (`90s`, `30m`, `24h`, `7d`), at most 24855 days, as every duration is (a longer
  one fails the load with the route's `-invalid` code). A table is aged from the instant its data is as of
  (the start of the run that built it), not from when the build finished. Age equal to the window is
  still fresh.
- **`freshness.max`** is the table's bound: past it the table loses its binding. The declaration
  owns it, for every kind, read from the table's own declaration only (never from the package),
  except that a rollup over a stored base that writes no `freshness.max` takes that base table's
  bound. Otherwise, with no `freshness.max`, the bound is twice the window. No manifest entry
  changes it. One shorter than a window the same declaration writes fails the load; one shorter
  than a window the table takes from the package default or a stored base, or a rollup's own window
  longer than the bound it takes from its base, fails the load as `freshness-max-below-window`
  (a warning before 0.28.0).
- **Within the bound** the table serves, whatever its fallback: past its window it is marked
  `stale: true` on the path report's `servedBy` and in the access record. A table with no window
  and no `freshness.max` never expires.
- **`freshness.fallback`** is what the source answers once no stored table satisfies its contract
  (none built, or past its bound): `live` (the default) answers from the warehouse, provided its
  upstream input is bound (one refused by its binding check refuses the source too), and the path
  report names the table with `STALE`; `refuse` answers `409 SOURCE_REFUSED` with
  `load-table-expired`, for a source whose live query costs too much. Like `freshness.max`, the
  declared fallback alone decides: no manifest entry changes it. A `refuse` table whose `dataAsOf` is missing or
  unreadable is expired, never fresh. `stale_ok` and `fail` are retired: a package that declares
  either anywhere (a source's `#(materialize)` or `#(rollup)`
  line, the model file's `##`, or `publisher.json`) fails to load with
  "`freshness.fallback="fail"` is no longer supported: remove it, or use "live" or "refuse"". Any
  other value outside `live` and `refuse` fails the same way (see "One grammar, checked at load"
  below). A build manifest entry has no fallback: a `freshnessFallback` a host still sends is
  ignored, as any key an entry does not have is.
- A table whose DuckLake catalog the worker cannot reach (a catalog missing from the worker's
  DuckDB instance) answers live unless its fallback is `refuse` (then the error is returned and
  nothing is read from the warehouse), and the path report names it `READ_FAILED`. The worker logs it at error level with code `ducklake_catalog_unavailable` and
  reopens the connection, so the next query reads the table again.
- A stored read that finds its table changed since the bind (a column, or the table, gone: renamed
  or dropped after the build, say) answers live in that same query, on every leg, with
  `servedFrom: live_fallback` and the table named `READ_FAILED`, unless its fallback is `refuse`:
  then the error is returned and nothing is read from the warehouse. The table is failed
  closed at once (unread, so no later query reads it) and the package reads and binds its tables
  again in the background, where the bind's contract check judges it: `incompatible`, answered live
  until a rebuild, or served again if it reads as its contract recorded it.
- A stored read that fails at run time for any other reason answers live under
  `freshness.fallback="live"`, the same way: a table the served copy reads. Under any other fallback
  the error is returned. A rollup answers live this way on any store failure, unless it or its base
  declares `refuse`: a table whose fallback refuses live is never
  retried on the warehouse, on any leg and for any failure. None is retried live for a bad given or
  a cancelled query.

A source whose upstream changed since its table was built, or could not be read while this process
holds an earlier reading of it, keeps serving that table within its bound: a rebuild over the
changed upstream fails, and the table keeps serving ([inputs §5](inputs.md#5-serving-and-refusal)). Before 0.25.0 such a table was withdrawn
and its source answered live (`upstream_altered`, `upstream_unread`).

A table's freshness is its own declaration, else `materialization.freshness` in
`publisher.json`, per key; `freshness.max` is the declaration's alone. Nothing else is consulted
(since 0.26.0, [freshness v1](freshness.md#22-where-a-window-comes-from)): a model file's
`## freshness` (or `## materialization.freshness`) is no longer read, and warns
`freshness-key-unknown`. A rollup over a stored base follows that base's table for every key it
does not write; one over a live source takes its own keys, else the package default (see
[preaggregation.md](preaggregation.md#freshness)).

**One table, one freshness.** Several sources can read one table: two that build the same SQL
into it, or an extension (or a parameter application) that only inherits its base's
`#(materialize)`, which has no table of its own and is served through its
base's. An extension with no table of its own follows its base's table and that table's
freshness. A freshness key it writes of its own fails the load as `freshness-key-on-follower`
(before 0.28.0 it warned, and folded into that table). Sources that build the same SQL into one
table must declare the same freshness, compared after resolution (`24h` equals `1d`); since 0.26.0
nothing folds them together. When they disagree, the load fails as
`freshness-shared-table-mismatch` (before 0.28.0 a warning).

**The declaration alone decides a table's freshness.** A run, standalone or a control plane's,
stamps each entry of the manifest it commits with `dataAsOf` and nothing else about its
freshness; the bind holds every table to its declarations' window, fallback and bound, whoever
built it. A window, fallback or max an entry carries (a control plane's manifest written for a
Publisher before 0.25.0, or this server's own store from then) is ignored, neither obeyed nor
refused.

**A table is never fresher than what it read.** A table built from another stored table (a chained
build, or a rollup over its base's table) is anchored at that table's `dataAsOf` when it is older. A
table of unknown age is never read as new: when a run rebuilds a table that declares a window, a
carried table it reads through a chain, whose age is unknown (it declares nothing) or past that
window, is rebuilt in the same run, and a rollup reads its base's table only when the base was built
in this run or its `dataAsOf` is inside the rollup's window; otherwise the rollup builds from the
warehouse.

**A standalone run rebuilds a table past its window.** A run normally carries an unchanged table
forward rather than rebuild it. A table past its declared window at the run's start is rebuilt
instead, as is any stored table whose entry has no `dataAsOf` (one built before tables were
stamped), window or none; a table inside its window is carried, keeping its anchor and taking the window declared
now. A run is what refreshes a table: nothing rebuilds it the moment its window passes, and the
package's `schedule` cron cannot be declared beside a freshness policy
([the publish gate](#the-persistence-policy-the-publish-gate)). So on a standalone server a table
with a window serves stale once its window passes, and past its bound answers live (or is refused,
under `refuse`), until a run started on demand or by a scheduler of your own rebuilds it.

**Under a control plane, the control plane decides when to build, and the declaration decides
freshness.** A run with `buildInstructions` stamps each entry's `dataAsOf` only, and the manifest
the package binds from `manifestLocation` gives each table its `dataAsOf`: the window, fallback and
bound are the model's declaration, whatever the manifest says. A reference the run fills in from
this server's own records takes no `dataAsOf` from them. The plan reports each source's resolved
declaration under `freshness`, and its `freshnessMaxSeconds`, for the control plane to schedule
builds by.

**One grammar, checked at load.** On every mechanism (`#(materialize)` on a source, a view or a
named query, `#(rollup)`, and the v1 source annotations), a window that is not a whole
number and a unit, a `freshness.max` that is not one or is shorter than the window the same
declaration writes (one shorter than a window taken from the package default or a stored base
fails as `freshness-max-below-window` instead), or a fallback
other than `live` or `refuse` (the retired `fail` and `stale_ok` included), fails the load with the
route's `-invalid` code (`materialize-invalid`, `rollup-invalid`, `persist-view-invalid`, `persist-query-invalid`, `persist-invalid`), and a key
in the group other than `window`, `fallback` and `max` with its unknown-key code. The same rule holds
everywhere else a window or a fallback is written: a source served through its
base's table that writes its own `#@ freshness` group fails with `persist-invalid`; a `storage=`
declaration fails the load (`storage-retired`); `materialization.freshness` in `publisher.json` fails the package's load,
and a publish answers 400, as for the same mistake on an annotation (every other unusable
`publisher.json` key answers 424). An invalid value is never dropped or read as another one. A
build manifest entry carries no window or fallback: a `freshnessWindowSeconds` or
`freshnessFallback` a host still sends is not a declaration, and is ignored, whatever its value.

### A query over several stored tables

Since 0.31.0 one choice is made for the whole query. While every stored table that it reads is bound, within its bound
and where its connection points, each source reads its own table. When one of them is expired or lost, all
the sources that the query reads from stored tables are read live for that query, the ones with a good table too.

| Beside the expired or lost table, the query reads                             | What it gets                                                             |
| ----------------------------------------------------------------------------- | ------------------------------------------------------------------------ |
| only sources that may be answered live                                        | the answer, live                                                         |
| an `#(extract)`                                                               | the answer: the extract's rows from its own copy, the rest live          |
| a source with `freshness.fallback="refuse"` that has a good table             | 503 `STORED_TABLE_UNAVAILABLE`, to retry after the rebuild               |

Where the expired table's own source says `refuse`, the query gets 409 `SOURCE_REFUSED` (`load-table-expired`), and where the lost
table's does, the same retryable 503.

**An extract is never read live.** It is read from the copy that is bound for it, whatever happens to the tables beside it, and a
query whose extract has no copy to read is refused with 409 `SOURCE_REFUSED`, as when it is read alone. Where the extract's
storage destination has moved since its build, the query gets the retryable 503, until a build at the new place. Such
an answer has two moments: the extract's rows are as old as its copy, and the live rows are of now. The [path
report](#which-table-answered-a-query-the-path-report) says which part came from where: `servedBy` has `kind` `extract` and lists each extract with
its `dataAsOf`, and `considered` names the table that was not read, with `STALE`. Access filters, gates and givens hold on
each part as they do when both are read from storage.

A table that was never built, or that the bind left out, changes nothing for the others: its own source is read live, or
refused under `refuse`.

## The persistence policy (the publish gate)

Package-level persistence policy lives at the root of `publisher.json`:

```json
{
  "name": "orders",
  "materialization": {
    "scope": "version",
    "schedule": "0 6 * * *"
  }
}
```

`scope` at the manifest root is the original home and still works, with a deprecation warning on the package. Declare it inside `materialization` alongside the other build knobs.

Whenever the server rewrites a manifest — any package PATCH, including a description-only one — it writes **both** homes with the same value, so a package edited through the API keeps loading on an older Publisher that reads only the root. An author who moved to the envelope alone will see the root key reappear after such an edit; the two never disagree. This dual write is deprecated too: a later release writes only `materialization.scope`, and then the root form is removed ([#1540](https://github.com/malloydata/publisher/issues/1540)). The same holds for `queryMetadata`, written both at the root (canonical) and as the deprecated `materialization.queryMetadata`.

Editing a manifest by hand, change `materialization.scope` and delete the root key rather than editing the root copy. Two homes holding different values is not a warning — the package fails to load, disappears from the server, and says so only in `/status` `loadErrors`. The rejection is deliberate (guessing which one the author meant could reuse a table across versions that was never meant to be shared), but it means the reappearing root key is a copy to delete, never one to edit.

Publisher enforces these rules identically at **publish** (strict — rejected), at **PATCH** that edits the policy (strict), at **package load** (warn — the package still serves), and in the **scheduler** (an offending package is skipped):

1. **`scope` is a single package-level mode** — `package` (default) or `version`. There is no per-source scope or per-source schedule; those are declared once for the package, not on individual materialized sources. Declaring it in both homes with different values is rejected: scope decides whether an artifact is version-owned, so an ambiguous intent is never guessed.
   - `package`: persisted artifacts are reused across the package's published versions while they satisfy freshness.
   - `version`: each artifact is owned by one published version.
   - **Each version keeps the scope it was published with; the package's scope is its `latest` version's.** Versions of one package may declare different scopes, and nothing compares them: a publish, an unarchive and a move of `latest` are never refused for it (0.27.0 to 0.30.x refused them with 409 `PACKAGE_SCOPE_CONFLICT`). A `version` version builds, reads and reclaims only its own tables, and a `package` version only the package's shared ones, so neither reads or drops a table of the other. A `package` version is built by an auto-run or its schedule only while it is `latest`, whatever scope `latest` declares; until then it answers from the shared tables its own definition built, or live. A version that declares no scope (neither `materialization.scope` nor the deprecated root-level `scope`) is `package`.
2. **A `schedule` holds in either scope.** When the cron fires, everything the package builds is rebuilt, inputs first, except a table built only from the package's own stored tables, none of which has new data: that one is skipped, and rebuilt when one of them next advances ([freshness](freshness.md)). Before freshness design v1 a schedule required `scope: version`.
3. **`schedule` and a freshness window are mutually exclusive.** Declare either a `schedule` or a `freshness.window` (on the package or on a source), never both. Under a schedule, `freshness.fallback` and `freshness.max` are allowed: `max` is optional and has no default, since there is no window to double.
4. **`schedule` must be a valid 5-field UNIX cron** (`minute hour day-of-month month day-of-week`), evaluated in **UTC**. Extensions (`L`, `W`, `#`, `?`) are rejected, so a garbage cron can't pass publish and then silently never fire.

`materialization.freshness` reads `window` and `fallback`. Any other key in it, `max` included, and
any key in `materialization` other than `scope`, `schedule`, `freshness` and `queryMetadata`, is
not read and not reported.

> **Planned (freshness design v1).** A schedule no longer requires `scope: version`. A schedule
> beside any window (the package default, or a window on any source, rollup or index) fails the
> load, not only the publish. Any key under `materialization` other than `scope`, `schedule`,
> `freshness` (with `window` and `fallback`) and the deprecated `queryMetadata` fails the load,
> `freshness.max` with its own message pointing to the table's annotation. Under a schedule, a table built only from the package's stored tables is skipped when
> none has new data. In 0.26.0 the schedule and key rules warn (`freshness-schedule-with-window`,
> `materialization-key-unknown`, `freshness-key-unknown`), and a fallback beside a schedule is
> allowed; the rest is not built; see [freshness §2](freshness.md#2-as-built) and
> [§3](freshness.md#3-planned-freshness-design-v1).

## Build a materialization

A materialization run compiles the package, builds every materialized source (and rollup, persisted view and persisted query) into its table, writes a manifest, and loads it so queries serve from the built tables. It settles at `MANIFEST_FILE_READY` (success) or `FAILED` / `CANCELLED`. An auto-run reaches `MANIFEST_FILE_READY` only after its manifest is loaded into the package it built, so a query sent once the run reports `MANIFEST_FILE_READY` is answered from the new tables. A load that took is `autoLoad: "loaded"` in the run's `metadata`. The load and the move to `MANIFEST_FILE_READY` run under the package's lock, so a reload, publish or version load that lands meanwhile waits and then binds this run's manifest, never the one before it.

**Cancelling a run.** A cancel stops the run before its next source, and also reaches the statement the source in flight is reading with. The CTAS, an incremental delta and a rollup's build are handed the run's signal; a swap, DROP or backup never is, so a cancel never leaves a half-swapped table. A cancel, or the run deadline, also ends the wait of any of the build's statements still queued for a database session behind other builds ([database-sessions.md](database-sessions.md#3-per-connection-pools)); once the build writes its table (a swap, a delta's commit, an extract's commit), the reads after it finish. A database-tier build cancelled while it read drops its staging table at once and is never swapped into place, and the run settles `CANCELLED`, even when the cancel lands during its last source: the run's status is the signal. The drop is best effort: a warehouse job the cancel did not reach (BigQuery's, say) may still commit its table afterwards, and the reclaimer is the backstop for it. An incremental delta's script carries the cancel inside its transaction, so a cancelled delta is rolled back; on Snowflake, whose delta is one scripting block that rolls itself back, a delta already running is not cancelled and the build stops after it. On every warehouse, a cancel that lands before the delta's script starts (while its range is planned or probed) stops the build there, with the table and its recorded boundary as they were. How far the cancel reaches depends on the driver: BigQuery, Snowflake and Databricks cancel the query in the warehouse. On Postgres and SQL Server the CTAS, an incremental delta's script, the reads before the delta (the source frontier, the stored watermark) and the late-row check run under the run's signal, so the session broker sends the database a cancel and closes their session when the run is stopped or its package deleted; the build's own cleanup (dropping its staging table, the rollback) runs on a fresh session, and the previous table is untouched. The reads that record a seed's boundary run after the swap and finish, so the boundary is kept and the next run applies a delta. DuckDB's own statement is not cancelled on the database, so it runs to completion and the build stops after it, and neither is a read DuckDB makes through its postgres extension. An extract's build interrupts its DuckDB session, which stops at DuckDB's next poll, and refuses every statement after the cancel, so a cancel that lands while the session waits between statements is not lost. An extract's build that reads BigQuery through DuckDB also cancels its BigQuery job, which DuckDB's interrupt alone does not reach: each read carries a comment unique to the build (`/* publisher_build:<id> */`, visible in the job's query text), and on a cancel Publisher lists the connection's own running jobs through BigQuery's API, with the same service account key the read used, and cancels the ones that carry it. The job ends with error reason `stopped`, and the build ends once it has. It is best effort and bounded at 15 seconds: the key needs permission to list its own jobs (`bigquery.jobs.list`, which a labelled build's cost lookup already needs), and a listing or cancel that is refused is logged and leaves the job to run to completion, as before. The comment makes each build's query text unique, so BigQuery's cached results do not answer an extract build's read. A database-tier build on the native BigQuery driver cancels the job through the driver. An extract's read over BigQuery does not honour the connection's `maximumBytesBilled`, because the extension cannot set it, and the cancel is no substitute for that cap.

If the load does not take, the run still settles at `MANIFEST_FILE_READY`, since its tables were built, with `autoLoad: "failed"`, `autoLoadStep` and `autoLoadError` in its `metadata` and its `error` set to "Built, but not served …". What is served then depends on the step that failed: `reload` (the package was not loaded, or its load stopped before the bind), `bind` (none of the run's tables are served, and what was served before still is; or a host owns what the package or version serves, a host manifest bound while the run built included, and the `error` says so) or `timeout` (the load did not finish within ten minutes; what is served is undecided until it does). Unless a host owns what is served, the package's next reload or restart binds this run's manifest from the store; a host-owned package or version binds the host's manifest when it has one, and serves live until the host sends one, so the host sends a manifest that names this run's tables. A hung load holds the package's lock until it returns, as a hung reload always has: queries keep being answered, but that package's reloads, publishes and metadata PATCHes wait. `malloy-pub materialize --wait` prints "built but not served" and exits 2 for such a run (and for a run whose manifest loaded but an item its manifest names is answered live for a reason that is not by design). It exits 1 when any source in a settled run failed to build, read from the run manifest's `failures`: those off the published surface are counted but never named, and an upstream source a `--source` run built along the way counts too. That takes precedence over exit 2 when the manifest also did not load. A refused source does not. The Console shows it as a warning. A stop that lands while the manifest loads does not cut the load short: the run settles at `MANIFEST_FILE_READY` with `stopIgnored: true`. Other loaded versions of the package that share the run's tables are rebound just after. An orchestrated run never loads its manifest (the host distributes it), so for it `MANIFEST_FILE_READY` means built.

**What a run is planned from.** A run of a version builds what the version's load saved, with the column types in its input contract. A run of a package with no version reads the files as they are when it starts, over the table columns of its last load: a reload reads those again. A load worker makes what the build needs of them, behind any load that waits, so queries are answered meanwhile. If the worker exits, or runs past twice `packageLoad.jobTimeoutMs`, the run settles `FAILED` before it builds anything, with `errorRetryable: true` in its `metadata`: the tables built before stay, and the run can be started again.

**A file that a run cannot use.** A model file whose text does not compile, or that reads a table or a connection that is away, does not stop the others: the run goes without it and builds the rest. The sources in such a file are not known, so the run's `failures` do not name them. The run's `metadata.omittedFiles` lists the file, with `retryable`: `true` when what it reads was away, so that a later run may build it with no edit, and `false` when its text does not compile. The server's log says why (`Not built: files that a run goes without`), and `/status` and the build plan's `omittedFiles` name the file too. A run that ends `MANIFEST_FILE_READY` built everything only when it lists no such file, no `failures` and no refused source.

- A run without instructions keeps the tables that the file declared when they were built, as long as the text of the file and of what it imports is the same. They answer again as soon as the file compiles, with no build. After an edit to the file, or when the last run was of a release before 0.33.0, they are dropped from the run's manifest.
- When nothing else is built or kept, the run settles `FAILED`, its error names the files, and the manifest before it stays in force. A file that declares no stored table never fails a run.
- An instruction for a source of such a file fails as `instruction_unresolved`, with a reason that names the file, and the same `retryable`. Once the build plan lists the file in `omittedFiles`, the instruction is refused with a 400 and no run starts: read the plan again.
- When a database has no free session or cannot be reached, the whole run fails and can be started again. A run of a package with no version whose last reload was refused is refused as before.

A build ignores the package's [published surface](discovery-and-access.md). It builds every materialized source in every model, including one `index.malloy` does not export, so a hidden intermediate can be persisted and an exported source that reads it reads the built table.

Each run records a **trigger** in its metadata: `on_demand` (a manual/API build) or `scheduler` (a scheduled fire), the words `RunContext.trigger` uses. Runs recorded before 0.15 say `ON_DEMAND` and `SCHEDULER`. The API and the CLI accept both; since 0.16.1 the scheduler reads only `scheduler`, so a scheduled fire a release before 0.15 recorded is not read when it anchors a schedule. Only one materialization can be active per (environment, package) at a time — a second concurrent build is rejected with HTTP 409, and the scheduler holds the occurrence behind the running build rather than stacking a second one, firing it once that build settles. A package with published versions builds per version, under the rules in [package-versions.md](package-versions.md#materializations): a run under `scope: "version"`, or one with `buildInstructions`, holds its own version's slot instead.

On demand, via the CLI ([installing it](#manage-it-with-the-cli)):

```bash
malloy-pub materialize --environment <env> --package <pkg> --wait
```

`--source <name>` (repeatable) builds only the sources it names. With `--wait` the CLI waits up to 900 seconds (`--timeout <seconds>`) for the run to settle, then prints the package's materialization summary, read from `GET …/packages/{pkg}/status` (`materializationSummary`): one line per item with its state, whether queries are answered from it, and the reason and fix when not. It exits 0 when built and served, 2 when built but not served (the manifest did not load, or an item the run's manifest names, narrowed to `--source` when given, is answered live for a reason other than `unreachable` or `row_level_gate`, which are by design), and 1 when the build failed, any source in the run failed to build, the run went without a file (which it names), or the wait timed out.

### Telling a slow build from a stuck one

A single build statement (one large extract, say) can run for a long time with nothing in the run's own record changing. Each table a run builds carries two timestamps that let a caller tell a build that is still running from a server that stopped:

- **`startedAt`**: when the table's build first entered `building`. It is written once and never changes.
- **`updatedAt`**: when the table's row last changed. Besides each phase change, it moves on every renewal of the run's lease, every 30 seconds, while the table is `building`, `built` or `swapping`. A table that has settled (`swapped`, `failed`) or not begun (`planned`) is left alone.

The renewal is the heartbeat and nothing more. It says the server running the build is alive and still holds the run. It does not say the warehouse statement is advancing: a statement that is slow, queued in the warehouse, or blocked on a lock keeps its table's `updatedAt` fresh for as long as the server keeps renewing.

So, for a table in `building`, `built` or `swapping`:

- **`updatedAt` within about the last 90 seconds:** the server is alive and holds the run. The build may be slow, but it has not been abandoned. A run with no end in sight is ended by `materialization.runTimeoutSeconds` when that is set (it is off by default), or by a cancel.
- **`updatedAt` older than about 90 seconds (three missed renewals):** the server stopped renewing. Either it is gone (crashed or killed), or it is alive but cannot reach its store, or is stalled; in the last two cases the build may still be running, and a renewal that gets through again brings `updatedAt` back. A server that is gone never renews: its lease lapses two minutes after the last renewal, and the run is failed as interrupted by the lease sweep of another process that opens the store, or by the next boot ([local-state.md](local-state.md#run-leases-and-stops)), which frees its slot: `LEASE_EXPIRED` on the planned `/api/v1` run, `metadata.errorCode: RUN_INTERRUPTED` on the legacy route. A process never fails its own runs by the sweep, so a live server that cannot renew keeps the run until it ends, is cancelled, or `materialization.runTimeoutSeconds` ends it.

`now − startedAt` is how long the build has run. `startedAt` is absent on a table that has not entered `building` (one an earlier run already built goes straight to its later phases), and a table that returns to `building` keeps its first start.

The legacy run route, `GET …/materializations/{id}`, answers both on each entry of `targets`. The planned `/api/v1` run answers the tables in flight as `Run.targets`, each with `sourceEntityId`, `tableName`, `phase`, `startedAt` and `updatedAt`.

## Incremental refresh

By default a refresh rebuilds a materialized source's whole table. A source that only ever gains rows at one end can instead declare that a refresh applies a **bounded delta**:

```malloy
#(materialize) name="daily_orders" refresh="incremental" watermark="order_date"
source: daily_orders is orders -> {
  group_by: order_date
  aggregate: revenue is amount.sum()
}
```

`watermark=` names one of the source's own output columns, and it has to be a real, orderable, non-aggregate one — the column a new row's position along is decided by. Publisher records how far each refresh reached (`covered_through`) and the next one recomputes only a bounded range. The range is **closed**: it reads the rows from the previous mark, less `lookback=`, through the new mark, both inclusive. Reading either end again is safe, because every incremental write either replaces exactly the range it reads (no `merge_key=`) or merges by key. Extracts read the same range ([Incremental extracts](extracts.md)).

- **The new mark** is the source's newest watermark, `max(watermark)` read from the source just before the delta. The delta reads through it, every row there is, a future-stamped one included, so nothing lags the source. The refresh records it as `covered_through` only up to a cap, so a row stamped in the future never becomes a mark and causes no later row stamped before it to be skipped: it is copied at once, and read again by each refresh (a range replace replaces it, a merge rematches it) until the cap passes it. A number watermark has no clock, so it records the source's newest value. **The cap's clock and zone.** The cap is Publisher's clock in UTC, taken once per run (for an extract, when its read starts). A `timestamptz` watermark is an instant, capped at that clock. A `timestamp` or `date` watermark has no zone, and its source may write any zone's wall time, so it is capped twelve hours earlier, the widest any zone runs behind UTC: a local-time row stamped in its own zone's future never becomes a mark, wherever its source is. For a stored table the cap is twelve hours back for every date or timestamp watermark, since a stored watermark has no zoned type. A newest value that is not finite (a NaN number, an `infinity` timestamp) is refused: the refresh skips with step reason `frontier_unreadable` until the value is gone. **Which rule placed a mark.** The manifest entry's `ledger.markRule` (v1 `incremental.markRule`) names it: `zoneless_clock_minus_12h` for a date or timestamp watermark, `zoned_clock` for a zoned one (extracts only), and `newest_value` for a number or string. A refresh that applies nothing reports the rule of the boundary it keeps, and a boundary an earlier release recorded reads `unknown`; one recorded before 0.22.0 has no twelve-hour margin, so rebuild once if its first refresh reports `lateRows`.
- **The previous mark** is the recorded boundary. For a `date` or `timestamp` watermark the range starts at the newest watermark the stored table holds at or below that boundary, read with one `max()` over the table's watermark column, so a boundary that runs ahead of the table (one an earlier release recorded as its run's start time) never skips a row. The start is inclusive, so the rows stamped exactly at the previous mark are read again: one that lands late at that very instant arrives, and a merge matches the rest by key while a range replace deletes them before it re-inserts them, so neither writes a row twice. A table with no stored watermark at or below the boundary (all NULL) keeps the recorded boundary.

**Every delta also re-reads the rows whose watermark is NULL.** A NULL watermark falls in no range, so each delta reads the range and every NULL-watermark row of the source: a new NULL row arrives, a range replace deletes the stored NULL rows and inserts the source's, so one the source dropped is removed, and a merge updates a row whose watermark became NULL. A source with many NULL-watermark rows re-reads all of them on every refresh.

**Without `merge_key=`, a refresh replaces the whole range it re-reads.** A range replace deletes the range and inserts what the source holds in it, and that range starts at the newest stored row at or below the recorded mark (further back with `lookback=`). Because a date or timestamp mark is capped twelve hours behind the run's clock, that reaches at least twelve hours back on a `timestamp` watermark, and one to two days on a `date` one. So a stored row the source no longer holds in that range is removed, and the table matches live over the range it re-reads, as any window-replacing refresh does. Most sources never notice; one that drops or trims recent rows will, such as a staging table that keeps only the latest day: its older rows inside the re-read range leave the stored table too. If a source's stored rows must stay once written (append-only), declare `merge_key=`: a merge updates and inserts, and never deletes.

**What each refresh re-reads.** A refresh re-reads from its start through the source's newest value, even when nothing newer arrived: at least twelve hours on a `timestamp` watermark, one to two days on a `date` watermark, plus `lookback=`, and every row stamped in the future, on every run, until the cap passes it. So a forward-dated watermark (a booking or due date, which runs into the future by design) re-reads all its future rows on every refresh; use an ingest or updated time as the watermark instead. The gain is that a row landing late within those twelve hours, below the newest stored row, still arrives. A refresh whose range is empty, because the source's newest value is below where it starts, skips with step reason `not_advanced`.

**Rows stamped further back: `lookback=`.** A row stamped _below_ the newest stored row, and loaded after that row was stored, is still below where the next delta starts. When rows can arrive that late, declare how late with `lookback=`, and each delta starts that much further back:

```malloy
#(materialize) name="events" refresh="incremental" watermark="loaded_at" merge_key=["event_id"] lookback="2d"
source: events is raw_events -> { select: event_id, loaded_at, amount }
```

The delta then reads from `newest stored watermark − lookback` through the new mark, both inclusive, and the merge key matches every row it reads again to its stored copy. `lookback=` takes a positive whole number and one letter unit, as `freshness.window=` does: `s`, `m`, `h`, `d` or `w` (`"36h"`, `"2d"`, `"1w"`); there is no month or year, whose length varies. A unit spelled out (`"2 days"`) is an old key form: it fails the load (`annotation-old-key-form`) and names the letter rewrite (`"2d"`). On a `date` watermark it moves back by whole days, rounding a part day up. There is no lookback unless you declare one. It is valid only on an incremental source with a `date` or `timestamp` watermark and a `merge_key=`, and at most 365 days; anything else fails the load like any other invalid declaration (below), `materialize-invalid` on `#(materialize)`. Each day of lookback is a day of the source read again on every refresh, so size it to how late rows really arrive.

**Rows a delta never reads are counted.** After each delta commits, Publisher runs one check: of the source's rows in the window directly below where the delta started, how many does the table lack? The window is as wide as the delta's own range, capped for a `date` or `timestamp` watermark at seven days or the source's `lookback=`, whichever is longer, so a source that went quiet for months does not read months of history on every refresh. With `merge_key=`, a source row counts when no stored row has its keys and its watermark, so a restatement the delta skipped counts as well as a row it never saw; without one, it is the source's rows in that window less the table's. Any it finds are reported on the run's manifest entry as `lateRows` (`count`, and the window `from` and `to`), logged, and raised on the package as a warning (code `incremental-late-rows`). They stay reported, carried from run to run with each later delta's findings added (a slice is checked once, so a row is counted once), until the source is rebuilt in full: those rows are missing from the served table until then. Rebuild it once with `reseed` to recover them, and set `lookback=` to cover how late they arrive. Two limits: the count is a lower bound, since a slice is checked once and a row that lands in a slice already checked is not counted; and the report stays until a full rebuild even when a `lookback=` widened later has since written the rows. A row stamped older than the window is not seen. So the check catches a row that lands within about one refresh of the slice it is stamped in, not an arbitrarily old one. The check does not run for a pair table (whose delta replaces whole parents), or a string watermark (a window has no width). It is best-effort: it gives up after 60 seconds, cancelling its statement where the connection can, and a check that fails or gives up is logged and leaves what was carried, since the delta it checks has already committed.

**A stored watermark that does not read back as a UTC value rebuilds the source.** For a zoned timestamp watermark (Postgres `timestamptz`, DuckDB `TIMESTAMPTZ`) on a connection whose setup sets a session time zone other than UTC, the newest stored value reads back with that zone's offset, which Publisher does not convert (in a zone with daylight saving, one hour a year is two instants), so it rebuilds the table in full rather than guess where a delta starts, and logs why at `warn` on each refresh. A plain `timestamp` or `date` watermark has no zone, reads back the same in any session, and is not affected. On Postgres the value is read with an explicit format, so a changed `DateStyle` does not cause it. A value keeps its fraction of a second, and each bound is written as the same timestamp literal an extract's is (BigQuery's names UTC). A source whose newest value is `infinity` is refused, as above. A table whose newest stored value at or below the boundary is `-infinity` reads, on Postgres, as having none (it prints no text for it), so its delta starts at the recorded boundary.

Add `merge_key=["col", …]` when a row can be **restated** with a new watermark value — an order that moves to a later day. Publisher then applies the delta as a `MERGE` on the declared identity columns instead of deleting the watermark range and re-inserting it, which is the only strategy that tolerates a row changing which range it belongs to. Without it, a refresh replaces the range wholesale, which is correct exactly when a row's watermark value never changes. A range replace reads and deletes only its range and the NULL-watermark rows, so it cannot see a row whose watermark moves out of the range it was stored under: a row whose watermark becomes NULL, or moves to another date, is inserted under its new value while its old stored copy stays, and the table holds both until a full rebuild. That is this strategy's assumption, that an incremental source's rows do not change after their watermark; declare `merge_key=` for a source whose rows do.

**A column widened upstream rebuilds the table.** Malloy reads an `INTEGER` and a `BIGINT`, a `REAL` and a `DOUBLE PRECISION`, all as `number`, so an upstream column widened after the table was built changes nothing a model shows. Before each delta, Publisher reads each delta column's type, without reading a row, and compares it with the stored column's; when the stored type cannot hold the delta's values exactly (a wider integer, a wider float, a float or decimal into an integer, a wider decimal), or the delta's types cannot be read, the source is rebuilt in full at the source's types (reason `shape_mismatch`), and the refreshes after deltas again. It covers number types. The delta's types are read on a database table in Postgres (`pg_typeof` over an empty read) or DuckDB and MotherDuck (`DESCRIBE`, which runs nothing). BigQuery has one integer and one float type, so neither can widen. On Snowflake the delta's types are not read, because describing them there could run the query, so a widened Snowflake column is not caught. A Postgres `numeric`'s precision is not compared.

**The merge key must be unique in the source.** A merge cannot store two rows under one key: Postgres refuses the delta, and DuckDB would keep one of them. So a delta that reads one key on two rows of the source (two versions of a row, or two rows tied on the watermark) is rolled back, and the source is rebuilt in full, which stores the source's rows as they are (reason `merge_key_not_unique`). How that is found depends on the dialect: on Postgres and DuckDB a guard in the merge statement fails it (a CASE that raises); on BigQuery the same guard raises with `ERROR()`; Snowflake has no function that raises an error, so after each merge commits one probe reads whether the keys the delta's range wrote now repeat in the table, and a repeat (or a probe that fails) records no boundary, so the next refresh rebuilds in full. Snowflake's own refusal of a key matching a stored row twice ("Duplicate row detected during DML action", under its default `ERROR_ON_NONDETERMINISTIC_MERGE`) is read as the same `merge_key_not_unique`, and the probe covers it when that setting is off. After any full rebuild of a merge source, one check reads whether the table holds a key twice; when it does, or the check fails, no boundary is recorded, so the source is rebuilt in full on every refresh while the source repeats a key, rather than merged into a table where one delta row would rewrite every stored copy of its key. That check is one aggregate over the stored table's key columns after each full rebuild, never per delta, and those later rebuilds are counted under `no_boundary`. Either finding raises a package warning, code `incremental-merge-key-not-unique`, naming the source and its `merge_key=`; it clears when a rebuild finds the key unique or a delta commits. Declare a key the source holds once per row, or drop `merge_key=` to refresh by watermark range. Since every delta re-reads the rows whose watermark is NULL, a key repeated among those rows is repeated in every delta, so it fails every refresh, not only one whose range holds both rows; the warning says so. **A NULL merge key fails the build.** A NULL key has no identity, so no merge can say which stored row it replaces: a delta that holds one is rolled back and the source fails (`incremental_merge_key_null`, not retried), and it is not rebuilt in full, which would copy the NULL keys a next delta cannot merge. A row whose key is NULL fails every refresh whose delta reads it, and a reseed does not help. Filter the rows with a NULL key out of the source, or merge on a key that is never null.

These checks cover a key repeated within one delta, and a table holding a repeated key after a full rebuild. They do not cover a key repeated _across_ refreshes: when the table holds a key and a later delta reads it at a later watermark, the merge replaces the stored row, which is exactly what `merge_key=` declares (a row restated with a later watermark), and telling that apart from a second row would take reading the whole source. A source whose `merge_key=` is not a row's identity over time (an append-only log of versions, where live keeps every version) breaks its declaration: the stored table keeps one row per key where live has several, and nothing warns of it.

**A check that cannot run is warned of.** When the repeated-key check after a rebuild, or the read of a delta's column types (below), fails, the source is rebuilt in full on every refresh until it runs, so it is never merged on an unproven table. That shows as a package warning, code `incremental-check-failed`, naming the source, the check and its error's code (a SQLSTATE such as `42883` for a `json` merge key on Postgres, which has no equality), not only as `refresh: full` on each run. It clears when the check passes.

A repeated key is on the run's manifest entry for the source, as `mergeKeyNotUnique: { mergeKeys }`, and the `incremental-merge-key-not-unique` warning is read from the bound manifest, so every replica that binds the version's manifest shows it, and so does a server after a restart. Under a host, a replica's warning changes when the host binds a run's manifest, not when the run ends. A run that does not build the source carries its entry, and the finding with it, unless the host's reference for it carries another `builtAt`, another table or connection, or a `ledger` whose `advancedBy` is missing or differs from the entry's; a run whose check finds the key held clears it, and a run whose check could not run reports `incremental-check-failed` in its place. A host that stores and serves manifests keeps `mergeKeyNotUnique` as written. A manifest written before 0.23.0 has no such field, so it shows no warning until the next run checks the key. `incremental-check-failed` is held in the memory of the server that ran the build: other replicas do not show it, and after a restart it is absent until a run finds the same thing again.

**On a caller-scoped source, the merge matches on more than you declared.** A source whose
term is stripped and re-applied per caller is stored once holding every caller's rows, so a
key you chose against the source as you wrote it — `order_id`, unique within one org — is
ambiguous over what was actually stored, where the same `order_id` appears once per org. A
merge on that key alone would match another caller's row and update it.

So the match also carries the columns those stripped terms filter on, and the effective
identity is your key plus that scope. This restores the relation you chose the key against,
and there is nothing to change in the model: declare `merge_key=` exactly as you would for a
source that is not scoped.

Scoping is all or nothing. If a stripped term resolves to no column of the source — one
reaching through a join, say — the source is refused (`merge_key_scope_unresolved`) rather
than scoped by the terms that do resolve, since a partial scope is narrower than the bare key
but still wider than your relation, and would look like it works. Scope such a source with a
term over its own columns, or drop `merge_key=` and refresh by watermark range.

Two things to know about the narrowed match. A row whose **scope column value changes**
between refreshes no longer matches its stored copy, so it is inserted beside it rather than
updated — a duplicate. The same happens with a term whose columns are combined with `or`
(`where: org_id = $ORG_ID or user_id = $USER_ID`), because the match carries both columns and
is therefore narrower than the disjunction you wrote. Both fail in the same direction: a
duplicated row, never a row belonging to another caller. If either applies to your source,
rebuild it rather than refreshing.

**An invalid declaration fails the package, it does not downgrade it.** The rules below are checked wherever a package is admitted — a publish or PATCH answers 400, and a package **load** fails outright, the same severity a model that does not compile has. So a broken declaration cannot sit in a log while the source quietly rebuilds in full forever: an unknown `refresh=` mode, a malformed key value, `watermark=` or `merge_key=` without `refresh="incremental"`, `merge_key=` without `watermark=`, `refresh="incremental"` without `watermark=`, a watermark or merge key that names no materialized column (or names an aggregate, or a watermark of a type with no ordering), a `merge_key=` that repeats the watermark, or a `lookback=` that is not a duration, is longer than 365 days, or is declared without `merge_key=` or on a watermark that is not a `date` or `timestamp`. Each line of the failure ends with its route's code: `persist-invalid`, `materialize-invalid` or `persist-view-invalid`. Every rejection is reported at once, so a model with two broken declarations takes one republish to fix. An unrecognized key (`materialize-unknown-key`, or `persist-unknown-key` on a `#@ persist` line) fails the load too ([Fails the load, or refused alone](#fails-the-load-or-refused-alone)). A keyless delta stays a warning on the package (code `incremental-no-merge-key`), since it is legal but probably unintended.

**A valid declaration this deployment cannot honour refuses the source alone.** An incremental source on a dialect that cannot derive a bounded range (see below), a `merge_key=` on a dialect without `MERGE`, and an incremental source with any `calculate:` window field are not built: the source is refused as `materialize-not-built` (a `#(materialize)` source), `persist-view-not-built` or `materialize-view-not-built` (a persisted view, by its spelling), severity `warn`; a run does not build it, it is answered live with live's rows, and the rest of the package loads. Use `refresh="full"` to build it. An invalid declaration on such a dialect still fails the load.

Details that decide whether a run advances or rebuilds:

- **It is exempt from skip-if-unchanged.** A content address does not move when data does, so an incremental source is instructed on every run and its `covered_through` boundary — not its address — decides whether there is work to do.
- **`forceRefresh` never re-seeds.** It means one thing — build even though the content address is unchanged — and an incremental source is exempt from that carry-forward anyway, so the flag has nothing to say about how one is built. Ask for a full rebuild with `reseed` (`malloy-pub materialize --reseed`, or per source with `BuildInstruction.reseed`). Keeping them separate is what lets a schedule drive deltas at all, since the scheduler forces on every single fire.
- **Two sources of identical text share everything.** The content address that keys the boundary is the text address — not the source name, not `name=`, not the model file — so a copy-pasted source body collapses onto one table and one boundary however you name it. If their declarations also differ, neither can ever advance: each refresh finds the other's lineage recorded and rebuilds. Publisher warns when this happens and names both sources (code `incremental-shared-address`), since nothing in the model text shows it.
- **Anything unproven falls back to a full rebuild**, which is always correct and merely expensive: no recorded boundary, a boundary describing a different table or watermark, a table whose columns no longer match what the source computes, or `MERGE` asked for on Postgres 14 or older (it requires 15).
- **DuckDB, Postgres, BigQuery, and Snowflake only**, and that is the SOURCE's dialect — the engine that has to express the bounded range. Declaring it elsewhere refuses the source alone rather than silently refreshing it in full, so it never looks like it is advancing when it is not — which does mean a source on any other dialect (MySQL, say) has to say `refresh="full"` to be served from a table at all.

### Driving it from a control plane

An orchestrated build works the same way, but the host, not the publisher, decides what gets built, so three things are the host's responsibility. An [incremental extract](extracts.md#incremental-extracts) is the exception: each refresh is a generation of its own, so none of this applies to it. Each of the first two fails _quietly_ if you get it wrong — a full rebuild every run, which succeeds and looks like a refresh.

- **Give an incremental source a STABLE physical table name.** The boundary is recorded against the table it was measured on, so a generational name (a fresh one per run) makes every run re-seed. That fallback is not a bug: the newly named table is empty, so applying a delta to it would drop everything the old one held. It is reported under its own reason code, `table_renamed`, to distinguish it from the source's definition having moved (`lineage_changed`) — which, where packages are immutable, means a refresh instructed through a different version than the one that established the boundary rather than an edited model.
- **Do not expect `forceRefresh` to do anything.** On an orchestrated build it means nothing at all: it exists to defeat skip-if-unchanged, which never runs when the host supplies the instructions. It does not re-seed — nothing does, in any mode.
- **Ask for a rebuild with `reseed`.** Per source on the instruction, or run-wide in the request body; the two are OR-ed. That is the escape hatch for a boundary or a table you no longer trust, and the per-source form means one source can rebuild while the rest advance by delta in the same run.

Every stored table's instruction, incremental or not, names its build's `generation` from 0.28.0: an integer of 1 or more, monotonic per the address the table is built at. An instruction without one is refused (400 `BUILD_INSTRUCTIONS_INVALID`), and from 0.32.0 one older than the build its table holds fails its source with `code: fence_stale`, where the table's stamp can be read. The entry the build writes carries the generation of the build that last wrote the table, which a refresh that applied nothing keeps, and the wire names a build by it (`builtFrom[]`, an extract's stored upstream, the ledger's `parent`); `builtAt` is provenance. A bound stored entry written before 0.28.0 has none: it is read as a build of its own and counted (`stored_entry_without_generation`), and refused from 1.0.0.

Each manifest entry reports the coverage its source reached on a `ledger` object, whose `coveredThrough` (with its `coveredThroughType`) makes progress something you read rather than infer: a value that advanced between runs is a delta that applied. A skipped source reports the boundary that stays in force, and a seeded one reports the boundary probed from the table it just wrote, so it means the same thing whatever the step did. The boundary is reported only there, alongside the watermark and source address it was measured under, because the value alone is not comparable across runs — see [Supplying the ledger yourself](#supplying-the-ledger-yourself), which is the same object you send back if you hold the ledger. Alongside it, `refresh` says what the run actually DID to the table — `delta` (advanced in place), `full` (rebuilt), or `none` (nothing to apply, the boundary stands) — because nothing else on the entry distinguishes them: every fallback above answers success and rebuilds, so a source quietly rebuilding on every run looks exactly like one advancing. It is present exactly when a source is refreshed incrementally, so its absence means only that this one is not.

### Retiring tables the plan no longer lists

A host that retires a table when its source leaves a version's build plan (a v1 rollup renamed by the v1 cutover in 0.13.0, or renamed back by a rollback, moves its `sourceEntityId` with no change to the package) needs to know the plan it is reading is complete. A source absent from `sources` and `refusedSources` has left the plan only when the plan's `omittedSources` and `omittedFiles` are both empty.

`omittedSources` lists, sorted by `sourceID`, each source the plan would have held but left out because planning it **failed**: `{ "sourceID": "<name>@<model URL>", "reason": "<code>" }`. A source the plan decides not to build is refused or warned on instead and is never listed here, and an entry never names a sourceID that is in `sources`. Every entry is a real sourceID; there is no wildcard, because a source may be named anything, `*` included.

`omittedFiles` lists, sorted by `file`, each file whose sources the plan could not name, because the planner that would have named them failed first: `{ "file": "<file URL>", "reason": "<code>" }`. `file` is the URL the file's sourceIDs carry after their `@`: a generated companion's own URL (`<model>.preaggregate.malloy`, `<model>.persist-view.malloy`), or, for `#(materialize)`, the author's model file, whose sources the generated ones are presented as. Treat an omitted file as "retire nothing declared in it": any source whose sourceID ends `@<file>` may have been lost.

In both lists `reason` is a code, never the failure's message (which could quote SQL or a value; the message is logged at the Publisher with the model it was planned from), and the set of codes is open, so read an unknown one as a failure:

| `reason`                           | What failed                                                                                                                     |
| ---------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| `unkeyable`                        | Malloy could not key the source's build (an unbound parameter, a given with no value) and no eligibility gate refused it first. |
| `eligibility_check_failed`         | An eligibility gate failed with an error rather than a refusal.                                                                 |
| `projection_failed`                | The source's plan entry could not otherwise be computed (also: its connection did not resolve).                                 |
| `rollup_companion_failed`          | The rollup companion (`<model>.preaggregate.malloy`, which holds every `#(rollup)`) did not plan or compile.                    |
| `rollup_companion_blanking_failed` | That companion was not built because a `#@` line of the author's files could not be set aside.                                  |
| `materialize_companion_failed`     | The generated `#(materialize)` companion did not plan or compile.                                                               |
| `persisted_view_companion_failed`  | The persisted-view companion did not plan or compile.                                                                           |
| `model_refused`                    | A published version refused the model file: it did not compile (`omittedFiles` only).                                           |

Two more codes say why a source has no content address, and tell a host to stop serving and binding whatever it holds at that address. `address_shared_across_connections`: a source on another connection compiles to the same address (or the same compiler key), which happens when connections share a digest, such as one `fingerprint`; no table at it is told apart by connection, so neither source is built or served. `upstream_address_shared_across_connections`: the source reads such a source, or shares a table with one, so it is neither built nor served either. Give each connection a fingerprint of its own and both are planned again. `upstream_check_incomplete`: this server had no free database session to read the catalog of a table the source reads (or that a source it reads reads), it waited and retried within the load's deadline, and it holds no earlier reading of that table. The check did not finish, which says nothing of the table, so the source is not refused (no `upstream_unread`); a host should keep what it holds. Publisher reads it again on its own timer (it re-checks a published version, and re-derives an unversioned package's plan) until a read plans it, and a run that plans the source re-derives the plan at once.

So: retire an anchor whose source is absent from `sources` and `refusedSources` only when no `omittedSources` entry names the source and no `omittedFiles` entry names the file it is declared in. A plan that carries `extractsUnplanned` says nothing about the package's extracts ([the build plan of an extract](extracts.md#the-build-plan)): retire no extract's anchor or copy by it. A plan from a Publisher that predates the fields carries neither; read their absence as "completeness unknown", not as empty. Both fields are on every surface that returns a build plan, `[]` when nothing was lost: `GET …/packages/{pkg}/build-plan`, the dry run (`POST …/packages?dryRun=true`) and the deprecated `Package.buildPlan`. A plan that could not be derived at all (a file that cannot be planned, or does not compile when a connection edit derives the plan again, or a failure that is no one file's) still answers 409 `BUILD_PLAN_UNAVAILABLE` rather than a partial plan, and the package's `warnings` carry `build-plan-unavailable`. A failure while planning one model file is contained to the leg that failed (the `#(materialize)` companion, persisted views and queries, rollups, or the `#@ persist` sources): that leg's sources in that file are reported here, and every other leg and file still plans. When the `#(materialize)` leg fails, the file's views and rollups are reported too, since they read its stored tables. A source in another file built over one the failed leg would have stored (a `#(materialize)` extension, a chained `#@ persist`) is refused `upstream_table_unusable`, never built over a table no build writes, and a `#@ persist` source whose declaring file's leg failed stays omitted even where another file imports it. An invalid annotation the failed leg read still fails the load. The package's `warnings` carry a `build-plan-incomplete` warning for each such file. A reason found only when a version is bound (a source with no address there) adds no such warning. From 0.33.0, what was left out for any reason above and declares `freshness.fallback="refuse"`, itself or by the package's default, answers 409 `SOURCE_REFUSED`, as when the whole plan fails (below); the rest of the file answers live.

A failure outside those legs, in a file that compiles, fails the whole plan: the file is still served, and other files' tables may depend on what was not read from it. Since 0.30.0 the `build-plan-unavailable` entry is an error that names the file. With no plan its sources answer live, except one declared `freshness.fallback="refuse"`, by its own line or by the package's default: that one is refused, as before its first build, and so is every query on a source with such a rollup, stored view or stored query. A stored query straight over a table or SQL text is refused when run by its name, and answers live when its text is sent as an ad-hoc query. A published version that refused a model file (`MODEL_REFUSED`) keeps the rest of its plan since 0.30.0. The file and its two generated files are listed in `omittedFiles` as `model_refused`, and the package's `warnings` carry a `build-plan-incomplete` warning, because `inputFindings` already reports the file. Neither the file nor any file that imports it is served until the version loads again and its plan is derived with them ([docs/inputs.md, §5](inputs.md#5-serving-and-refusal)). A run plans the package the same way.

**A mixed fleet mid-rollout** (some workers on a release where the v1 cutover is the only path, some on a release before 0.13.0, which shipped it) is safe to bind one manifest to: each worker matches a manifest entry only against its own plan, by `sourceEntityId`. An entry built on the other side matches nothing and is ignored, so its source answers live until this side builds its own table: it costs a rebuild, never an answer from the other side's table.

### Re-embedding dimensional indexes after a run

An `#(index)` dimension's `indexFingerprint` on `…/entities` names its logical definition, so a
rebuild of a table beneath it does not change it: an index over `orders_live is orders extend { … }`
keeps its fingerprint when `orders` is rebuilt with new rows. To re-embed only the indexes a run
changed, read the build plan's `indexes`, one entry per fingerprinted dimension (what each
dimension's note declares is its `indexPolicy` on `…/entities`, and on its entry in
`annotatedFields` on `GET …/models/{path}`, present whether or not a fingerprint compiled):

```json
{
  "modelPath": "orders.malloy",
  "sourceName": "orders_live",
  "fieldName": "region",
  "sqlHash": "<the field's indexFingerprint.sqlHash>",
  "requiredFilterDimensions": ["tenant"],
  "readsSourceEntityIds": ["<sourceEntityId of orders>"]
}
```

`readsSourceEntityIds` is every planned source whose table the index's queries may be answered
from: through extends, joins at any depth (declared ones included, whether the query uses them or
not), query stages and `%{}` embeds (`#(materialize)`),
every rollup over a source on that reach, and every planned extract the index reads, by its address
(an index on an extract's reader, `credible.table('orders')` or `orders extend { … }`, lists it). An
extract's address is the same for each of its generations, so a run that builds a new generation
names it in its manifest's entries and the recipe below re-embeds the index; an extract the plan
refuses has no table and is not listed. It is transitive through stored tables, so an index over
`y` built on stored `z` lists both. It stops at an extract: an index on an extract's reader lists
that extract and not the extracts its query reads, since the reader reads only that extract's
generation, which does not change until that extract is rebuilt, and that rebuild names it in the
run's manifest. It is deliberately an over-approximation: an extra id costs a needless re-embed, never
a stale index. They are content addresses, the keys of `BuildManifest.entries` and of a run's
failures, unlike `BuildNode.dependsOn`, which names sourceIDs.

The recipe, per run:

1. Read the plan of the version the run built, at the time you plan the run, and keep each entry's
   list with the run.
2. Group the entries by the index id you derive from `sqlHash` and `requiredFilterDimensions` (two
   sources that extend each other can share one index). Union their lists; `null` in any entry
   makes the union `null`. Merge only within this one plan, never across versions: another
   version's entries describe its own sources.
3. After the run, re-embed an index whose union meets any `sourceEntityId` the run built (its
   manifest's entries), and every index whose union is `null`. An `[]` index never changes with a
   run.

`null` means the reach is not known, so the index re-embeds after every run. Today that is a
`compose()` source on the reach, an upstream whose build the plan refuses or whose relation reads a
given, a source the plan omitted, and anything else Publisher could not place; each is counted on
`publisher_index_upstreams_unknown_total` by reason. In a plan that stores nothing at all (no source
planned, refused, skipped or omitted, and no rollup) no source is walked, since no run changes any
table: an index that a walk would have made `null` for a `compose()` source, its depth limit or a
source it could not resolve on the reach is `[]` there, and is not counted. One whose fingerprint
compile recorded no lookups, or whose own source did not resolve, is still `null`. A plan with no
`indexes` at all comes from a
Publisher that predates the field: treat every index as `null`. The list covers the queries an
indexer sends over `sourceName` in that model file (a value scan, a count, a probe filtered on the
value), reading only the indexed dimension, the `requiredFilterDimensions` and `count()`, under
any givens. A query reading other fields is outside that promise.

A connection edit re-derives the plan and moves every address on that connection; the plan's
`indexes` follow, so a run planned after the edit joins its own manifest. A source the re-derived
plan now refuses, or whose connection no longer resolves, is dropped from the list (it has no
table); one it now omits makes the entry `null`.

### Where the boundary comes from

From 0.27.0 the publisher keeps no ledger of its own: a boundary is the `ledger` object on a committed manifest entry. A standalone run reads each incremental source's boundary from the newest manifest entry the package's runs committed for its table, the same supersession its other reads use, so a table another version rebuilt since (two `scope: "package"` versions with different SQL share one table) rebuilds in full rather than taking a delta onto rows it did not write. A run a host instructs reads the echoed `buildInstructions.ledger` below when it sends one, and otherwise the bound manifest's entries. A run that committed its delta to the table and then failed before its manifest did leaves the boundary where the last committed manifest put it: the next delta reads that range again, which is safe because a delta's range is idempotent. Every full rebuild writes a staging table and swaps it in, so the served name holds the old table or the new one at every step, never a partial one. Just before the swap, the run records on its own run record that it rebuilt the table, and the generation it wrote there (a `rebuilt` record in its `writes` metadata); a boundary of an earlier generation is not read, whatever became of the run. Generations order these records, never clocks: a record of the table at another address (a `name=` table two definitions write) counts as a rebuild since the boundary while it is the newest record of the table, until a rebuild at the boundary's own address follows. A record an earlier release wrote (`reseededTables`) is still read as it was, by when it was recorded. So a run that swapped its rebuild in and then stopped before its manifest committed, leaving rows the older boundary does not describe (a `merge_key=` seed may even hold a key twice), is followed by a full rebuild, never a delta from that boundary. A host run that echoes no ledger skips the same boundaries of the manifest it bound, as far as this server's run records show; one that echoes its ledger is trusted as sent. The record lives on the run's record, so deleting that record before the next run forgets it.

Before 0.27.0 the boundary lived in a per-process store. The first run after upgrading reads it from the newest committed manifest instead, so nothing reseeds; a source whose newest entry predates the `ledger` object (written before 0.17) seeds once.

### Supplying the ledger yourself

If you dispatch a package's refreshes across several interchangeable workers, each reads the boundary from the manifest bound on it, which may lag the newest run another worker committed. A refresh on a worker that has not bound that manifest re-reads a range it already covered, or seeds a table it has no record of, and a seed is a full rebuild of a source whose whole purpose is avoiding them.

The fix is to hold the ledger yourself, and the whole protocol is one sentence: **store each manifest entry's `ledger` object, and send the stored objects back as `buildInstructions.ledger` on the next run.** Every incrementally refreshed source reports one — the table it belongs to, the boundary, and the source definition it was measured under — and none of its fields needs to be understood to be used correctly: only the publisher derives them, and it derives a boundary only after the DML that earned it commits. The entry is **opaque**: store it whole (as JSON, say) and send it back unchanged, never rebuilt from the fields you know, because the publisher may add keys to it at any time and a key you drop is lost to the next run. A key the publisher does not know on an entry you send is carried, unchanged, onto the entry it reports next (a release before the one that made the entry opaque dropped such keys).

When `buildInstructions.ledger` is present — even empty — it _is_ the ledger for that run, read whole: the publisher reads every boundary from it and seeds any incremental source with no entry, which is what a first build looks like: an orchestrator that has stored nothing sends `ledger: []`. Omitting a table's entry from a ledger you send forces that table to reseed, even when the bound manifest records a boundary for it. When the field is absent the publisher reads each boundary from the bound manifest's entries — and you can start _storing_ the reported entries before you start sending them.

Keys beyond the documented fields say which build of a table a boundary describes. They are Publisher-owned and opaque: the publisher writes them, and a host returns them with the rest of the entry, never reading, rebuilding or editing them. `advancedBy` is the run that last changed the table: a delta or a rebuild; a run that applied nothing keeps the one before. `generation` is the generation of the build that last wrote the table (the entry's own `generation`, counted at the table's address); a run that applied nothing keeps it. `seededGeneration` and `advances` are the table's history since its last full rebuild, by generation: `seededGeneration` is the generation that rebuild wrote (or, on a table rebuilt before these keys existed, the generation its first recorded delta started from), and `advances` lists each delta since, oldest first, at most 8: the generation it started from, the generation it wrote, and the lowest watermark it restated. A rebuild starts the history over, and a run that applied nothing keeps it. On an incremental extension table (built over its parent's table), `parent` names the build of the parent's table the boundary was reached over: the parent's `sourceEntityId`, its `generation`, `advancedBy` and `builtAt`, and `coveredThrough` (with `coveredThroughType`) when the extension read it. The next refresh deltas when the parent's table is still that generation, or was reached from it by deltas alone, in that run or in earlier ones the parent's `advances` list (the generation it read is no older than the parent's `seededGeneration`); its delta then starts no later than the lowest start of the deltas since. Generations are compared, never clocks or run ids, so a host that skips generation numbers loses nothing, and a host that sends one generation twice for one address makes two builds look like one. Otherwise it rebuilds in full (`upstream_generation_skipped`): the parent was rebuilt in full since, a record is missing, or the parent was refreshed more than 8 times since the extension last read it (logged, with the warning code `materialize-extension-generation-unproven`). A ledger whose history is keyed by run (`seededBy`, and `advances` by run), as releases before 0.28.0 wrote it, proves nothing: each extension over such a parent rebuilds in full once, then follows it by generation. A ledger that also holds `seededBy` was last changed by a release before 0.28.0 (after a rollback, say), which carries keys it does not know unchanged, so its generation keys prove nothing either, rather than describing a build that no longer wrote the table. Store and return them as written, like every other field. An entry without them still validates, but each incremental extension then rebuilds in full whenever its parent moved (`upstream_generation_skipped`, and the package warns when nothing names the parent build at all), because nothing proves it did not miss a parent refresh. In a call that refreshes the extension without its parent, the parent is not instructed, so its entry cannot go in `buildInstructions.ledger` (one there is dropped as stale, and its history is not read). Send it instead as the `ledger` of the parent's `referenceManifest` entry: the parent's ledger entry exactly as Publisher reported it, whole. The parent's history is read from there first, then from the bound manifest's entry, then from this worker's own newest entry for the build the reference names by its `generation`; a worker with none of them rebuilds the extension in full, so a host that dispatches to interchangeable workers should always send it. A reference's `ledger` must name the reference's own table and source (the same `connectionName`, `physicalTableName`, `storageDestinationName` and `sourceEntityId`). One that does not, or whose own shape is malformed as above, is dropped with a logged warning (`reference_ledger_dropped`) and the request goes on as if it were absent: never a 400. Unknown keys on it are kept. A standalone run reads them, like its boundary, from each source's newest committed manifest entry. Like `coveredThrough`, these keys are trusted as returned: a host that edits them can make an extension skip a rebuild it needs.

An entry you send is checked at create, and only a request error refuses the run:

- **At create (a 400, before any work starts):** a `ledger` that is not an array, or two entries that name one table.
- **A stale entry is dropped, not refused:** one that names a table the run's instructions don't build, or belongs to a source that doesn't declare `refresh="incremental"`, is ignored; one whose `sourceEntityId` is no longer the source's makes that source seed and report a fresh entry, counted under the reason `lineage_changed`. The publisher logs a warning naming the table and why. The `sourceEntityId` case is the one you will meet in normal operation: it is the publisher's content address for the source (`PersistSourcePlan.sourceEntityId`), so a publish or rollback that changes the source's text moves it, and the entry you stored — echoed faithfully — was measured under the old one. Before 0.26 each of these was a 400 that refused the whole run, so one stale entry stopped every build of the package.
- **Mid-run (a failed run, rare):** a mismatch only the compiled model reveals, such as a `watermark=` or `merge_key=` that moved without moving the SQL.
- **A malformed entry is dropped, not refused:** not an object, a required field missing, empty or not a string, an unknown `strategy`, `mergeKeys` not an array of strings, an unusable `physicalTableName`. It is dropped before the checks above, so it cannot trip one: the outcome is the same as deleting it. The publisher logs a warning naming the table and the defect, and that source seeds and reports a fresh entry, counted under the reason `ledger_entry_malformed` rather than `no_boundary` so a corrupted entry is told apart from a missing one; every other entry still applies. An entry you courier whole can only be malformed by corruption, and one corrupted entry should not stop every build of the package. A worker older than the release that made this change still answers a 400 for it.
- **`reseed` bypasses all of it.** An entry for a source being reseeded is ignored, unvalidated.

Facts about the _table_ are not input errors and still rebuild rather than fail, exactly as they do on a standalone run: an emptied or unreadable table, drifted columns, or an entry that lags where the table actually is (a delta's range is idempotent, so a delta from a stale-but-lagging boundary recomputes rows into themselves). `refresh` is how you watch all of this from outside: after you flip, the rate of `refresh: "full"` for unchanged sources should fall to about zero.

One Snowflake-specific mechanic: its driver executes exactly **one statement per call**, each on a possibly different pooled session, so the range-replace's delete-then-insert cannot travel as a `BEGIN;…;COMMIT;` script the way it does on Postgres and BigQuery. On Snowflake the same transaction is carried as a single [Snowflake Scripting](https://docs.snowflake.com/en/developer-guide/snowflake-scripting/blocks) anonymous block (`EXECUTE IMMEDIATE $$…$$`) whose `EXCEPTION` handler rolls back — inside the statement, because a follow-up `ROLLBACK` call would reach a different pooled session than the one holding the open transaction. Snowflake also folds bare identifiers to **UPPERCASE** (Postgres folds to lowercase), which is why the warehouse probes quote their output aliases. A table Publisher writes is named case-exact on every dialect: `analytics.orders` is created as `"analytics"."orders"`, and every read of that table, the incremental probe of its columns included, looks for `analytics` and `orders`. Only a name written as SQL (one holding a quote character) has its unquoted parts folded as the dialect folds them, as does a table an author or caller names (`.table('analytics.orders')` reads `ANALYTICS.ORDERS` on Snowflake).

### Materializing on Postgres

One Postgres-specific invariant to know if you touch the build path, because it has bitten twice and both times the symptom was far from the cause.

Malloy compiles a query's SQL in a **finalized** form: it appends the dialect's `sqlFinalStage` wherever `Dialect.hasFinalStage` is true. Postgres is the only such dialect, and its final stage is `SELECT row_to_json(finalStage) as row FROM …` — the whole result collapsed into a single JSON column named `row`, which is the shape Malloy's own Postgres driver expects to unwrap.

Anything that **materializes** SQL needs the opposite: the bare `SELECT`, projecting real columns. `PersistSource.getSQL()` is that form ([malloydata/malloy#2964](https://github.com/malloydata/malloy/pull/2964) made it compile unfinalized, after the finalized version made `CREATE TABLE AS` produce a one-JSON-column table), and a compiled query's SQL is not — there is no supported way to ask a query for its unfinalized SQL. So **every build path takes its SQL from `PersistSource.getSQL()`**, never from a `PreparedResult`. The incremental delta follows the same rule: it wraps the seed's own SQL in a range predicate rather than compiling a filtered query, which also makes the delta write the seed's shape by construction.

The reverse direction applies when you hand-write SQL for Postgres to run through a Malloy connection: `runSQL` unwraps each row as `row.row`, so a raw `SELECT max(x) AS m` comes back as `[undefined]` and has to be wrapped in `row_to_json` yourself. Both directions are pinned in `incremental_compiler_contract.spec.ts`.

## The standalone scheduler

A self-hosted Publisher can rebuild packages on their cron cadence with no control plane. The scheduler is **opt-in and off by default**:

```bash
PUBLISHER_MATERIALIZATION_SCHEDULER_ENABLED=true \
PUBLISHER_MATERIALIZATION_SCHEDULER_INTERVAL_MS=60000 \
  <start Publisher>
```

See [configuration.md](configuration.md) for the env vars. Fire semantics:

- **Sweeps already-loaded packages, and every published version in service.** It never forces a package's load; a not-yet-loaded package simply isn't scheduled until something else loads it. A published version's schedule is read from its `publisher.json` without loading it, and the version is loaded only when its cron comes due; archiving a version takes it out of the sweep. See [package-versions.md](package-versions.md#materializations).
- **Arms to the next occurrence.** On first sight it computes the next cron time (strictly future), so a freshly-scheduled package does **not** fire on the arming tick.
- **Recovers one missed occurrence across a restart.** On first arm after a (re)start it re-anchors from the newest recorded scheduler run: if an occurrence came due while the process was down, it fires exactly one catch-up and then jumps forward, rather than skipping it. (A schedule set while the scheduler was _disabled_ has no prior run to anchor from, so it is not caught up on first enable.)
- **Skips what it must not fire:** a control-plane-driven package (one with a `manifestLocation`), a package whose policy is invalid, or one with an unparseable cron, and a published version whose `publisher.json` cannot be read from its tree (warned once as it begins). Each is **disarmed**, not silent: the package's `materializationSchedule` reads `state: "disarmed"` with its `reason` (`host_owned`, `invalid_policy`, `invalid_cron`, `publisher_json_unreadable`; `scheduler_off` with no scheduler, `not_latest` on a version a package-scoped schedule does not fire for), and `/status` counts it under `materializationScheduler.schedules.disarmed`.
- **Reports every schedule's state.** A single-package read carries `materializationSchedule`: its cron, `state` (`armed`, `due`, `held` behind the run `heldBy` or at the cap with `reason: "at_capacity"`, `stuck`, or `disarmed`), `nextFireAt`, `lastFireAt`, `lastRunId`, `lastOutcome` and `failureStreak`. `/status` and `get_status` carry the counts by state, with `enabled`, `intervalMs`, `maxRuns` and `inFlight`, under `materializationScheduler`.
- **Caps fires per tick** at 10 so a burst of due packages doesn't stampede; a capped package fires on a later tick. (The cap was once a setting, `materialization.schedulerMaxFiresPerTick`; setting it now only logs a startup warning.)
- **Caps the runs it has in flight** at `materialization.schedulerMaxRuns` (default 4), across every environment and package of the server, counted from each fire's create until its run settles. A schedule that comes due at the cap is not dropped: it stays due, every occurrence that passes meanwhile is coalesced into one fire, and the due schedules fire **most overdue first** as runs settle, each at the first sweep after a run settles. The first hold of a schedule is logged as `materialization.schedule.skipped` with `reason: at_capacity` at `info`, and once it has waited longer than one sweep interval (`materialization.schedulerIntervalMs`), once more at `warn` with `waitedMs`: the runs in flight are slow or stuck, and its data is going stale behind them. Only the scheduler's own runs count, and only they wait: a run started through the API, the CLI or a host is never held back. The cap changes when a scheduled run starts, never what it builds; `0` turns it off. A catch-up after a long outage, or every package on the same `0 * * * *`, so starts its builds a few at a time instead of all at once.
- **Coalesces behind a running build.** An occurrence that comes due while a run holds the package's (or the version's) slot stays due, held behind that run, and fires once when the run settles, however many occurrences passed meanwhile. A run that began after the occurrence came due and committed covers it, so nothing fires again until the next occurrence, provided it built the whole package: a run limited to some sources (`sourceNames`), or a host's instructed run, does not cover it. The hold is logged once, as `materialization.schedule.skipped` with `reason: run_active` and the run's id in `heldBy`. A fire refused because a host owns the package or version (below) is logged as `reason: host_owned` instead, warned once when the refusals begin, and asked again at each occurrence, so a cleared binding fires on the next one.
- **Reports a stuck schedule, and stops nothing.** When one run has kept a schedule from two of its cron's occurrences (the first after the run began and the next) and has not settled, the schedule is stuck, whether the run holds its slot or is its own run filling the cap on runs in flight: logged once as `materialization.schedule.stuck` at `warn`, with the run's id, `runningForMs` and `heldSince`, and counted on `publisher_materialization_schedules{state="stuck"}`. The run is not stopped, since a long build may be a legitimate one; stop it (`POST …/materializations/{id}?action=cancel`) when it is not, or set a whole-run deadline with `materialization.runTimeoutSeconds` (off by default), which aborts any run still running at it and records it `FAILED` with `metadata.errorCode: RUN_TIMED_OUT` and `metadata.timedOut: true`, not retryable: the schedule's next occurrence is its retry. When the run settles, `materialization.schedule.unstuck` is logged at `info`, with `ranForMs`, and the held occurrence fires.
- **Reports a failing schedule, and keeps firing it.** The scheduler counts each schedule's fires that failed in a row: a run it fired that ended `FAILED` (one `materialization.runTimeoutSeconds` ended included; one a shutdown, restart or a lapsed lease interrupted, `RUN_INTERRUPTED`, is not counted), or a create refused for a reason that does not clear (a stop by hand counts neither way). A retry of a failed run (below) is a fire of its own, so one occurrence whose run and retry both fail counts two. At three it logs `materialization.schedule.failing` once at `warn`, with the streak, the last failed run's id and its error `code`, and counts the schedule on `publisher_materialization_schedules{state="failing"}`. It is not disarmed and does not back off: it fires on its cron as before, so a fix to the model or the warehouse is picked up at the next occurrence. A run that commits ends the streak, logged as `materialization.schedule.recovered` with `failedFires`.
- **Tries a fire again after a create error that clears on its own.** A create refused for a reason that passes (the error's `retry` is `same_target`: a busy store, an exhausted session pool, the memory governor's refusal) leaves the occurrence due, tried again 1 minute after the create failed, then 2, 4 and so on, each wait lengthened by up to a quarter at random so schedules that failed together do not retry together; a wait that would reach the next occurrence is not taken, and that occurrence's fire covers it. Any other create error waits for the next occurrence. Each failure is logged as `materialization.schedule.failed`, with `transient`. A restart whose first sweep cannot read the last scheduler run reads it again on the next sweep, and arms from now, giving up the catch-up, only after three sweeps in a row fail.
- **Retries a run that failed retryably, once.** When a run the scheduler fired ends `FAILED` with `metadata.errorRetryable: true` (a lost connection, an exhausted session pool, a warehouse error a retry may clear), it fires the occurrence once more 2 minutes later, logged as `materialization.schedule.retry_due` and then `fired` with `retryOf` naming the failed run. It does so only when that leaves 2 minutes again before the next occurrence, which is otherwise the retry, and never retries a retry, so a failing schedule costs at most two builds per occurrence. A failure a retry would not help waits for the next occurrence.

A package or version bound to a host manifest (one with a `manifestLocation`) refuses a local on-demand run with 409 before anything is built, since it serves the host's tables and never this server's (a run that passes `buildInstructions` is still accepted), and the scheduler skips it. So does a version a host has bound or built before, now cleared: a host owns a version once a manifest it named has bound, or a run it instructed has run, even one whose commit failed, and that version serves the host's manifest or live, never this server's own runs ([package versions](package-versions.md#bind-a-version-to-a-build-manifest)).

> **Never set `PUBLISHER_MATERIALIZATION_SCHEDULER_ENABLED` on a control-plane-driven (orchestrated) worker.** A version the control plane has bound or built is skipped even while it serves live, but an unversioned package serving live under a control plane, or a version it has neither bound nor built yet, has no `manifestLocation` and no host mark, so the per-package skip does not cover it — the flag being off is the primary guard against the standalone scheduler double-driving refresh the control plane already owns.

## Manage it with the CLI

The CLI is `malloy-pub`, published to npm as `@malloy-publisher/cli` and released in lockstep with
the server. It needs Node.js 24 or newer. Run it with `npx @malloy-publisher/cli@latest <command>`,
or install it once with `npm i -g @malloy-publisher/cli`; the examples below assume the global
install. It talks to `http://localhost:4000` unless `--url` or `MALLOY_PUBLISHER_URL` says otherwise.
[`packages/cli/README.md`](../packages/cli/README.md) lists every command.

```bash
# View / set / clear a package's schedule (set also sets scope: version). set and clear apply
# only to a package with no published versions. A published version is immutable, so the server
# refuses them with 409 PACKAGE_IS_VERSIONED, and the CLI adds where its schedule belongs:
# "materialization": { "scope": "version", "schedule": "<cron>" } in its publisher.json,
# then bump version and publish the new version. view prints the version it read.
malloy-pub schedule view  --environment <env> --package <pkg>
malloy-pub schedule set "0 6 * * *" --environment <env> --package <pkg>
malloy-pub schedule clear --environment <env> --package <pkg>

# List a package's runs (ID, Status, Trigger, Started, Completed, Error)
malloy-pub list materialization --environment <env> --package <pkg>

# Inspect one run (timings, sourcesBuilt/sourcesReused, manifest entries)
malloy-pub get materialization <id> --environment <env> --package <pkg>

# Delete a materialization record (its tables stay)
malloy-pub delete materialization <id> --environment <env> --package <pkg>
```

The `schedule` commands share the server's publish-gate validation: an invalid cron or an illegal scope/freshness combination is rejected, so a rejection means the change was unsafe.

> **Deleting a run is record-only: it never drops a table.** Deleting a run re-derives the package's serve bindings from the latest remaining ready run (or clears them, so queries compute live), so a delete does not break queries, and it leaves every table the run built where it is. A request that sends `dropTables`, in any value, is refused with 400 and deletes nothing; `dropTables=false`, which older clients sent, was accepted and ignored until 0.27.0.

<a id="dropping-a-runs-tables"></a>

**Dropping a run's tables.** Table cleanup is the caller's job. Auto-run assigns stable table names and carries unchanged sources forward, so an old run's manifest can name a table a newer run still serves. Before dropping a table:

1. Read the run's manifest (`get materialization <id>`) for each entry's `physicalTableName` and `connectionName`.
2. Check every remaining run, of every version. The runs list (`GET …/materializations`, and `malloy-pub list materialization`) answers for the latest version only, so list the package's versions (`GET …/packages/{pkg}/versions`) and the runs of each with `?versionId=<version>`. If any remaining `MANIFEST_FILE_READY` run names a table with that name (its last segment), in any place, leave the table: it may be the one served. Two places can reach one table (two storage destination names for one DuckLake, a connection that reaches a destination), so a run that names it elsewhere does not prove it is another table.
3. Drop it. A table in the source's own warehouse goes through `DELETE /api/v0/environments/{env}/packages/{pkg}/connections/{connectionName}/materializedTables/{physicalTableName}` (URL-encode the name), which makes the check in step 2 itself (below). A table an earlier release built in a storage destination, whose entry names `storageDestinationName`, goes through `DELETE /api/v0/environments/{env}/packages/{pkg}/storageDestinations/{destinationName}/materializedTables/{physicalTableName}` (`drop-storage-materialized-table`), which also makes the check in step 2 itself and needs the run record, so drop the table before deleting the run. That run still names the table, so pass `?materializationId=<the run>` (as for the drop route below), or the drop may answer 409 `TABLE_IN_USE`: it does, unless the run's version is archived or deleted and no registered version serves its runs, since a destination drop does not count such a run as holding the table. The admin API's table `DELETE` refuses a table in a destination's build schema, or in a schema one of an environment's syncs lands in (`409 SCHEMA_IS_DESTINATION`, from 0.26.0 for a destination, 0.27.3 for a sync's schema), while an environment on that server holds the destination or the sync; one no run record names any more is dropped with it on an admin-only listener (`role: admin`).

<a id="the-drop-route"></a>

**The drop route** (`drop-materialized-table`, from 0.16.0) drops one database-tier table a materialization of the package built, on a connection the package reaches, with the staging and backup copies a crashed build can leave when a run record still names the table (best-effort: a copy that cannot be dropped is logged and counted as a failed drop, and the answer is still 204). It works on every dialect, and on `duckdb`, `ducklake` and `motherduck` connections, whose raw SQL routes run only a single `SELECT`. It answers 204 when it drops the table. It decides and drops under the package's run lock and the table name's lock (taken only when free), so no run of any version starts, commits or claims the name in between, and it refuses rather than guess:

| Answer                           | When                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| -------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 400                              | The name cannot be quoted in the connection's dialect, or it is the staging or backup copy a build makes of a table a run of the package records, in any container or case: that copy is dropped only with its table.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| 404                              | The package reaches no connection by that name (a storage destination is not one), or the environment, package or `materializationId` does not exist.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| 409 `MATERIALIZATION_CONFLICT`   | A run of the package is active, or (from 0.26.0) a build of a table with the same last segment, in any package on this server, holds the table name's lock (only a `name=` build or another drop takes it); the drop no longer waits for that build. Retry once it settles.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| 409 `TABLE_IN_USE`               | A committed run of the package, of any version, other than the one `materializationId` names, names a table with that last segment in any place; or the run `materializationId` names is the newest one the package or one of its versions serves from; or a loaded copy of any package in the environment is bound to a table by that name; or a registered version on this server, loaded or not (an archived one included), or an unversioned package's `manifestLocation`, binds a build manifest that names it, as its bytes read at the drop (bytes rewritten at the same location during the drop are judged as read before its locks), or one that cannot be read, or changed while the drop was checked; or the warehouse refused the drop because other objects depend on the table (Postgres `2BP01`: a view, a foreign key). Delete or replace that run, delete or rebind that version (archiving does not release a connection's table: an archived version's manifest still holds it), or remove the dependent objects, first. A manifest that could not be read (a timeout or a server error) is retried on the same server. The body's `heldBy` names the holder when one is named (from 0.26.0); without it, the message says what to do. |
| 409 `TABLE_OWNED_ELSEWHERE`      | The table carries another package's ownership mark, or the name is held by another package's view or a view Publisher did not create; or the warehouse refused the drop because the connection may not drop it (`42501`) or the name holds something other than a table (`42809`). The answer does not say who holds it; the server's log does.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| 409 `TABLE_OWNERSHIP_UNVERIFIED` | The table carries no mark this route accepts (see below) and the run `materializationId` names did not commit it on this connection (a failed or cancelled run's record is no proof); or who holds the name could not be read. Name the run that built it, or drop the table in the database. On a managed DuckLake connection, a table outside `main` and the connection's `readableSchemas` answers this too, marked or not.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| 404 `TABLE_NOT_FOUND`            | No table holds the name, and no run record of this package names it on this connection.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| 204, nothing dropped             | No table holds the name, but a terminal run record of this package names it there: an earlier drop already did the work, so a retry succeeds.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |

**What proves a table is the package's.** From 0.16.0 every database table a build writes carries the package's ownership mark ([Whose table it is](#whose-table-it-is)), whoever named it: `malloy-publisher:table owner=<environment>/<package> table=<location>`. The `location` is where the table actually is, fully qualified as the warehouse's own catalog spells it when the mark is written (`<database>.<schema>.<table>`; `<schema>.<table>` on MySQL; each part URI-encoded, dots included, so a name holding a dot cannot spell another place), read by one probe after the build, so it does not depend on how the build's name was written or which schema a search path or default schema resolved it to. A comment travels with its table: a rename, a move to another schema, a Snowflake `CLONE`, a BigQuery copy, or a copy that keeps comments all carry the mark of the table they came from. So the route asks the warehouse's catalog where the name it was asked to drop resolves to now, and accepts the mark only when its `location` is exactly that place. A table whose mark names another place (renamed, moved, copied, or another schema's table that a search path now finds first under the same name), a mark an earlier release wrote (it has no `table`), and a mark written where the location could not be read are treated as unmarked, which needs the run record below. The comparison is exact on the catalog's own spelling, so it does not depend on a dialect's or a collation's case rules. **A mark is only as good as who may write it:** it proves ownership only if everyone who can edit a table's comment or description in the warehouse could also drop that table. That is not so everywhere: on BigQuery `bigquery.tables.update` changes a description without `bigquery.tables.delete`, and on Databricks `MODIFY` allows `COMMENT ON` but not `DROP`. Grant comment and description edits on the schemas Publisher builds into only to principals that may also drop their tables; otherwise someone who can only comment could plant a mark and have the route drop a table they could not drop themselves. With a mark that names its table, the record and the drop can go in either order: delete the run, then drop its tables, or the other way round. A table built by an earlier release, or one whose mark could not be written, carries no accepted mark: drop it first, passing `?materializationId=<the run that built it>`, and delete that run's record after. Passing the id also stops that run counting as a user of the table, unless it is the run the package serves from. The answer for a table already gone depends on the record: 204 while a run record still names it there, 404 `TABLE_NOT_FOUND` once none does, since then nothing proves the table was ever the package's. Each drop the warehouse is asked to make counts on `publisher_materialization_drop_tables_total` with `occasion="caller"` ([configuration](configuration.md)), `outcome="failed"` when the warehouse refuses it (the `2BP01`, `42501` and `42809` answers above included); a drop the route refuses before it reaches the warehouse is not counted.

**What the in-use check does not see.** `TABLE_IN_USE` reads this server's run records, its loaded packages, and (from 0.26.0) the current bytes of the build manifest every registered version and unversioned package here binds, loaded or not, by table name. A version or package that is not loaded but whose manifest names the table is therefore refused: delete or rebind it before the drop (archiving it is enough only for a storage destination's table). The manifests are read before the drop takes its locks and their locations checked again under them; bytes rewritten at the same location in between are judged as they were read, so a host does not rewrite a manifest in place while it drops. It does not see another server's (another replica's) registry or loaded copies, a manifest a host has stored but not yet placed, a placement or bind on its way to any server (a bind that lands here after the check included), another package or tool that reads the table by name outside Malloy, another environment pointed at the same schema, or a connection re-pointed at another database since its runs were recorded. The host that owns the lifecycle must rule those out before it asks for a drop: check every serving replica's `/status`, and serialize its own placements and drops for a package.

Publisher does not authenticate the caller: the gateway in front of it decides who may call the route ([security posture](security-posture.md)). The route's own checks are what keep a caller it admits from dropping a table that is not the package's, or one in use.

To remove a persisted source, delete its annotation, `materialize --wait`, delete the old runs that name its table, then drop the table as above.

## Which table answered a query: the path report

Every query result carries `path`, the path report. It says which materialized table answered the query, or that it ran live, and why every other table that could have answered did not. `servedFrom` names the tier that answered (`database`, a table in the source's own database, or `live_fallback`), as `path.servedBy.tier` does, or `extract` when the query read an [extract](extracts.md#the-path-report).

```json
"path": {
  "query": { "sourceName": "daily", "groupedBy": ["region"], "filteredBy": [], "measures": ["total"] },
  "servedBy": { "kind": "materialized", "tableId": "9f1c…", "dataAsOf": "2026-11-01T00:00:00.000Z" },
  "considered": [
    { "tableId": "4ab0…", "kind": "rollup", "outcome": "skipped", "reason": "COUNT_SEMANTICS", "detail": "aggregate count() is computed over the rollup's rows, not from a stored partial" },
    { "tableId": "9f1c…", "kind": "materialized", "outcome": "used" }
  ],
  "notConsidered": [
    { "tableId": "77de…", "kind": "materialized", "sourceName": "by_region", "relationship": "sibling", "built": true }
  ]
}
```

`servedBy.dataAsOf` is the moment the answering table's rows reflect, read from its manifest entry.
A table's `dataAsOf` is the older of two instants: the start of the run that last built or refreshed
it, and the `dataAsOf` of each stored table that build read (a chained build's upstream, a rollup's
base). A table is only as fresh as its oldest input, so a rollup rebuilt today over a base built
yesterday reports yesterday. See [Freshness](#freshness-a-window-and-a-fallback).

- `tableId` is the table's `sourceEntityId`, the content address the build plan and manifest key on. Sources of one text that name the same table share one table, so they share one id. An entry of `considered` has no `tableId` (since 0.31.0) when the package refused to build the table before its address was computed: it is `skipped`, with `reason` `REFUSED`, and the package's `*-not-built` warning says why. A rollup refused before it was planned also has no `grain`, `queryKind` or `viewCount`, and one entry stands for all of its source's rollups refused so. A client must accept an entry without one.
- `kind` is `materialized` (a stored source), `rollup`, `view` (a persisted view's table), `query` (a persisted named query's table) or, on `servedBy`, `live` or `extract` (the query read an extract's copy: [the extract path report](extracts.md#the-path-report)). A client treats a kind it does not know as a stored table it cannot name.
- `considered` lists the tables on the queried source's chain (the source, what it extends or renames, and the source its query reads from), a joined source's table that is expired or lost and so kept the stored tables from answering, and the rollups of a source on the chain: rollups, then database tables nearest first. That is not the order they are tried: the router tries a persisted view or query first, then rollups (coarsest first), then the served copy. A table that was not tried because an earlier one answered is left out.
- A rollup in `considered`, used or skipped, also carries (since 0.31.0) `queryKind` and `viewCount`, so you can count which kinds of query your rollups answer and which they do not. `queryKind` is the first of these that fits: `through_join` (the rollup is of a source that the query joins, or of one that such a source is built on), `extension` (the query runs on a source built on the rollup's: one that extends it, also with `except:` or in the query's own text, or a query over it; another name with nothing added does not count), `query_measure` (the query defines a measure of its own), `named_views` (it reads named views) or `no_view`. `viewCount` is how many of the source's named views the query reads, nested ones included. A nest that the query writes itself under the name of a view counts as that view, so the count can be too high, and `queryKind` can then say `named_views`. A view run on a source that is extended after `run:` (`run: s extend {} -> v`) is not counted. The [access record](access-record.md) has both. A join that the query does not read lists no rollup. This covers the usual ways to write a query, not every one, so read counts of these as estimates. Neither holds a name or a text of the query.
- `reason` is one of `NOT_BUILT` (not bound to this package yet), `STALE` (past its freshness bound: `freshness.max`, else twice the window), `ROW_LEVEL_GATE` (the entry point has a row-level gate, which stored data cannot keep yet; an access rule of the query compares [something else than an unchanged column of a real table](#what-an-access-rule-may-compare); every published entry point over the table has one; the source's ungated `where:` reads a column the table does not hold exactly or does not compare as its source does, or an access decision, a gate or a given, would read a table stored as of its build), `COMPARISON_SEMANTICS` (the query's own filters, or a string its result orders or groups by, compare a string the table does not compare as its source does, a collation or a zoned timestamp, or could not be read to tell; or the table is a rollup of text that [reads different spellings as equal](preaggregation.md#what-does-not-route)), `MISSING_FIELD` (the query does not compile against the stored form, or reaches a field a rollup does not carry), `SHAPE_MISMATCH` (the query is not the shape a persisted view's or query's stored result answers: not a call of it, a refined call, or text naming beside the call a name the stored result takes over), `COUNT_SEMANTICS` (a rollup cannot reproduce an aggregate the query computes), `GRAIN_TOO_COARSE` (a rollup's grain does not hold the query's groups, or the query reads the table's source with an argument other than its default), `TIME_ZONE` (built in another time zone), `READ_FAILED` (the stored read failed and the query answered live: the freshness fallback allowed it, or the failure answers live whatever the fallback says, as a stored table changed since the bind (a column or the table gone), DECIMAL arithmetic past what the destination holds, a destination catalog missing on the worker, and a rollup's failed read do), `OPTED_OUT` (the queried source opts out with `#@ -persist`), or one of the seven below. The list is closed, and codes may be added.
- Seven more reasons say that the table itself does not serve. `REFUSED` (the package refuses to build or serve it), `UNREACHABLE` (nothing the package publishes reaches it), `CONNECTION_CANNOT_HOLD_TABLE` (its connection creates no tables), `MATERIALIZATION_OFF` (a `#(materialize)` source in a package with no model file a served copy reads), and `INCOMPATIBLE` and `CONTRACT_MISSING` (the bind left the table out against its [column contract](#the-column-contract-and-what-a-bind-checks)) are its serve verdict's reason, in capitals. `SERVED_COPY` is that too, and also a served copy that does not read the table for this one query: it re-roots nothing the query reads, a gate on the queried source cannot be grafted on it, the query's result (through a wildcard such as `select: *`) needs a column the copy leaves out of the table's type, the source exposes a field the compile of record does not classify or carry, or a composite resolves to another member than live. A `#@ persist` table whose verdict is `served_copy` keeps the served copy's own decline on its path report, which says more about the one query; its verdict's `notServedIn` says the same for every query. A query that itself names a column the table leaves out is `MISSING_FIELD`.
- A verdict replaces what one query alone showed where the router never tried the table, and where the served copy declined it: a source the bind refuses reads `REFUSED`, not `NOT_BUILT`. Any other skip the router reached by trying the table (`MISSING_FIELD`, `SHAPE_MISMATCH`, `GRAIN_TOO_COARSE`, `COUNT_SEMANTICS`) keeps its own reason, and `STALE`, a failed read and `OPTED_OUT` stay as they are, since only the query knows them.
- A string comparison a stored table does not reproduce also carries `comparison`: `field`, the dotted path of the queried source it compares, as the query names it (absent when the decline is not about one field); `compare`, how that field compares at its source (`unread`, not known; `none`, not byte for byte; `equality`, byte for byte for equality only, so it cannot order); and `why`, from a closed list: `strings_unread` (how its source compares the string could not be read), `collation_mismatch` (its source compares it under a collation the stored table does not keep, such as BigQuery's `und:ci`) or `caller_collate` (the query's own text sets a collation). Such a skip's `detail` names the same field path and why; it never names a table, dataset, project or connection.
- `warnings` has one entry per such table that has a `tableId`, with its `code` (the verdict's reason, in lower case), `tableId`, `sourceName` and a sentence for a person. A table whose source the caller cannot list gets no warning, though its skip keeps its reason. The package's own warnings and `GET …/packages/{pkg}/status` carry the full message and the fixes.
- `detail` is in the caller's own terms: the field path or aggregate in the query that a rollup cannot reproduce, or, where a verdict is the reason, its fixed sentence, which names no table, connection or gate. A compile error against the stored form or a run-time read error carries no `detail`, since its message can name storage paths and generated sources; it is in the server log.
- `notConsidered` names up to ten tables near the queried source that the query cannot use: on a source that extends it (`below`) or that shares an ancestor with it (`sibling`). Querying that source instead, or moving an annotation, would let one answer. A source the caller cannot list (hidden by the package's `index.malloy` or the file's exports) is never named, unless the caller may see hidden sources.

The report is assembled after the query runs and never changes which table answers. It is absent only if it could not be assembled.

### The served copy (materialization v2)

A query on a built `#(materialize)` source may be answered from the model's **served copy**: your own files, held in memory, with the source's definition replaced by its stored table under the same name. Its trailing `extend { … }` blocks, its annotations and every other line are your text, so an extension, a join to it, a view, a named query or a source in a file that imports it reads the stored table with no change to how it is written. The served copy compiles when the package binds its stored tables; a query it cannot answer is answered live. When it answers, the path report's `servedBy` carries `via: "served_copy"`.

- **`#(materialize)`**: the table is the one the source's generated build source builds, which stores the source's rows with its `where:` applied, so a source of any shape re-roots. A computed dimension is stored under its own name, so the served copy drops its definition and the stored column is the field; the dimension's annotations (`#(doc)`, `#(classification)` and the rest) are written on that field, so they read back as before. A timeframe truncation (`order_date.month`) keeps its timeframe: its definition is rewritten in place to truncate the stored column again, so results, charts and filters see a `month` field as they do live. A dimension the source inherits from its base is simply its stored column. A query that sets its own `timezone:` over a table that stores a time-zone-dependent dimension (one declared on a base; see below) is answered live, since the build computed it in the default timezone. A source whose base declares a measure, view or join it inherits keeps them: the base's `extend` block is written again over the stored columns, in the source's own file, whichever file imports it (the base named by its own name, in that file or one it imports whole). One whose base's block cannot be carried that way (a base imported under another name or selectively, or a block that reads a name its own file imports) is left as written (its table does not carry them) and warned about (`fields_not_carried`).

  **Column names that differ only by case.** Some tables cannot hold two column names that differ only by case:
  - **Which tables.** BigQuery refuses the second name. DuckDB keeps the second as `name_1`, so reading one name reads the other's value. Databricks, Trino, Presto, MySQL and SQL Server cannot hold both either. The dialect's `caseBlindColumnNames` below says which. A Postgres or Snowflake table keeps the case of its quoted names, so it holds both, and stores them as before.
  - **A dimension your source's own `extend` writes.** On such a table, one whose name equals a column's once case is ignored (`scientific_name is SCIENTIFIC_NAME`) is not stored. The served copy keeps its definition and computes it at read from the stored column.
  - **On DuckDB, a dimension that only renames the column.** One that is only the column under another case (`scientific_name is SCIENTIFIC_NAME`) is stored as before. DuckDB keeps the second name as `scientific_name_1`, and both names read the same values (`renamesCaseFoldedColumn` below).
  - **An inherited dimension.** One the source inherits from a source it extends (a base, or a stored parent) is not in the served copy's text, so it cannot be computed at read. On such a table the source is not built and is answered live, with a `materialize-not-built` warning (reason `column_name_case_collision`). The warning names the dimension and the fix: rename it where it is declared, or, if it only renames the column, replace it there with `rename: scientific_name is SCIENTIFIC_NAME`. When the other name is a dimension rather than a column, the warning leaves out the `rename:` advice, which renames only a column. The rest of the package is unaffected.
  - **An inherited pair on DuckDB.** A pair where one name is only the other under another case still builds, for the same reason (`scientific_name is SCIENTIFIC_NAME`, or `loud is LOUD` beside `LOUD is upper(region)`).
  - **An inlined join.** In an inlined join's columns, on such a table, the joined source's column is stored. A query that reads the joined dimension named like it is answered live.

- A reader that opts out with `#@ -persist`, or any source built on one, is never answered from the served copy.
- **Table names.** A `#(materialize)` source's `name=` names its table and places it ([Whose table it is](#whose-table-it-is)): an unversioned or `scope: "package"` run writes the table at exactly that name, schema or dataset included, checked and marked as this package's; a `scope: "version"` run takes that name, schema or dataset included, as the start of the table's name, lowercased, and appends the version and hash (`summary_t__v1_2_0__p<8 hex>`; a `name=` the readable name would otherwise rewrite fails the load, [readable table names](#readable-table-names)); a host-orchestrated run writes the physical name the host assigns, in that name's container. No view is made at `name=` in any of these. Without `name=`, its table takes its [readable name](#readable-table-names) in Publisher's own builds. If another source of the package writes the same table (the `name=`s compared as the run writes them, case-folded on a warehouse that folds case: DuckDB, Trino, Presto, Databricks, SQL Server; MySQL is compared as written, since its folding depends on `lower_case_table_names`), the publish and the load fail (`materialization-table-collision`, saying to give each source a distinct `name=`). Only two equal author `name=`s can meet: a defaulted name is a readable name, hashed over the source's model and name, so it never meets another source's table, and in a published version of a `scope: "version"` package every name, `name=` included, is such a readable name (an unversioned package writes a `name=` as given whatever its scope). A source whose table name changes (a `name=` added, removed or changed) is rebuilt under the new name by the next self-instructed run, never carried forward at the old one, which goes by [the rename rule](#the-rename-rule): reclaimed when it was Publisher's name, kept and listed when it was an author's exact `name=`. A source that extends or renames a stored source has no table of its own; `#(materialize)` on it gives it one, built over that source's stored table with its own refinements applied in its build, whether that source is declared in the same file or another.
- **Database.** A `#(materialize)` source is built into its own warehouse: at its `name=` when it has one (a table there that this package did not write, or a view Publisher did not make, fails that source's build before anything is written), otherwise under the source's name and its package's (or version's) suffix, a name no table of yours carries. On BigQuery a table needs a dataset, so a database `#(materialize)` there with no dataset-qualified `name=` is not built (a `materialize-not-built` warning says to give it one, reason `needs_qualified_name`) and serves live; a persisted view or query, and a rollup with no container are refused at plan the same way, each under its own `*-not-built` code, rather than failing at build. The served copy reads it on the source's own connection, and everything on this list applies to it: stored computed dimensions and timeframes, `inline=` joins and pair tables, private and internal fields, `where:` terms re-applied at read, extension tables, gates. Since the table and the source share a connection, a join to another source on that connection stays one query, so a source reached only through a join, or joined beside a warehouse table, reads its table too. Its columns are the plan's, typed as Malloy declares them, plus each zoned timestamp its build read back from the table it wrote, so a `timestamptz` column is declared as one, as live types it, and a driver-specific type live types as `sql native` (a UUID) is left out, so only a query that reads it is answered live. A nest outside DuckDB, where it is stored as JSON, leaves that source served live as a whole, and so does a `timestamptz` in a table built before its build read its columns back, whose columns come from the plan. An undeclarable column of an inlined join is left out per query instead (see "A column the served copy cannot carry" under [stored column types](#stored-column-types-follow-the-model-not-the-warehouse)). An answer that read only database tables reports `servedFrom: "database"` (it read the source's own database); its path report names the table, with `via: "served_copy"` and `tier: "database"`. A `#(materialize)` source's serve verdict follows the served copy: `serves` where some model's served copy reads its table.
- **Private and internal fields.** A `#(materialize)` source's own `private` and `internal` dimensions, and the `internal` ones it inherits, are stored under their own names: the build reads a copy of the source's file with its own access modifiers lifted (a query cannot select a hidden field), and the served copy keeps your modifiers, so a caller can no more select a hidden column from the stored table than live. A hidden dimension your source's own `extend` defines keeps that definition and is computed at read from the stored columns it reads; one an `include { private: … }` on the source's head hides, or one it inherits, is the stored column, hidden again as you wrote it. A hidden timeframe field (`internal dimension: order_month is ordered_at.month`) is stored too, and keeps its timeframe in the served copy exactly as a public one does, redefined under your modifier; the stored column it reads is `private` there, so no caller reaches it by any path. A field private on a source it extends, which your source cannot read, and an `except:`-ed field are never stored; the served copy leaves out an `except:` item that names a column the table does not hold, so the source is still served from its table, the field absent there as it is live. A served source whose fields are not exactly as hidden as yours is not answered from the copy (`served-copy-not-served`, `fields_not_carried`). A rolling window over a hidden dimension your source's own `extend` defines (`internal dimension: t2 is ts; where: t2 >= now - 60 days`) is applied at read by that `extend`, as you wrote it; a served source whose compiled filters lack it is not answered from the copy (`read_terms_not_kept`). A pair table beside a column an `include` keeps hidden under its own name is served too; an author `rename:` of a stored column behind that `include` is not (Malloy refuses a `rename:` right after an `include`), and that source answers live (`definition_not_parsed`).
- **Rolling windows.** A `#(materialize)` source whose `where:` keeps the last stretch of time, one comparison of a stored timestamp with `now` (`ts >= now - 30 days`, optionally `now` alone or offset by a whole number of one unit), builds with the window as of the build and is re-applied at every read at the read's own clock, a window inherited from the base included, so a read between refreshes trims to its own cut-off. An incremental refresh appends above the watermark and then deletes the rows below the new cut-off, less a day's margin, in the same transaction. A window that keeps rows _older_ than a moving cut-off (`ts < now - 30 days`) is left out of the build, so the table holds every row there is when it is built, and is re-applied at every read, own or inherited from a base in the same file; with no refresh interval to bound it, that is the widest set any later read can need, and it needs no scheduler. A two-sided window, `ts >= now - 60 days and ts < now - 30 days` (or the same as two `where:` terms, or the range `ts ? now - 60 days to now - 30 days`), builds its lower bound and leaves its upper bound out; an incremental refresh deletes below the lower bound only, and an upper bound alone deletes nothing. Any other `where:` that reads `now` (an `or`, a bound `and`ed with another condition), or a relative time filter string (`where: ts ~ f'last 7 days'`, `f'today'`), directly or through a dimension or a join that reads it (`where: is_recent`), is not a shape Publisher can store, nor is one `where:` term that reads both `now` and a given, nor an upper bound written in another file than the source's model, which the build cannot leave out, nor one inherited from a base that a join named in `inline=` also reads, whose stored columns would hold the rows it leaves out: each leaves the source unbuilt, and it serves live. A query that sets a `timezone:` is answered live from a source with a window, since Malloy takes the offset in that zone's wall time and across a daylight-saving change the read needs up to an hour the table does not hold. A dimension whose value depends on the current time, directly or through another dimension or a join, is never stored; the served copy computes it at read. An `inline=` join whose joined rows read `now` (its own `where:` or `on`, or the query of a query-shaped source it joins) leaves the source unbuilt too, since its stored columns would hold the rows as of the build. A dimension that reads such a join, like one that reads `now` itself, is computed at read only when the materialized source declares it; declared on a base the source extends, it leaves the source unbuilt (`materialize-not-built`, "the dimension … reads the current time and is not declared on this source"), so declare it on the materialized source.
- **Dimensions that depend on the caller.** A `#(materialize)` dimension whose value depends on what the caller sets is not stored: one that reads a given (directly or through another dimension), the current time, or the query's time zone (`hour(ts)`, `ts.month`, `ts::date`; a `date`'s own truncations are civil and do not). The table stores its inputs, and the served copy keeps the dimension's definition and computes it at read, so each caller gets its own value and no table holds one caller's. Publisher finds these by compiling small probe queries against your model (never running them) beside its own reading of the compiled model; either one marking a dimension keeps it out. Where the dimension is declared matters, because the served copy computes it from a definition it keeps, and it keeps only the materialized source's own declaration. A dimension that reads a given or the current time and is declared on a base (in the same file or another) refuses the source (a `materialize-not-built` warning naming the dimension and saying to declare it on the materialized source itself; it serves live), and a time-zone-dependent one declared there is stored as built, so a query over that table that sets a time zone is answered live, whether the query writes `timezone:` itself or runs on a source that declares one (`ny is orders extend { timezone: 'America/New_York' }`, or anything on its chain). What counts is the zone of the query that reads the table, which may belong to another source: `by_day is visits -> { group_by: visit_day }` reads `visits`' stored day in its own zone, UTC when it sets none. If `visits` cut the day in `'Europe/Paris'`, a query on `by_day` is answered live (`TIME_ZONE` in the query's `path`), and an `#(extract)` over `by_day` fails its build, since it may not read the origin instead. To read the day from the table, read it on `visits` itself, in the zone it was cut in (`visits -> { timezone: 'Europe/Paris'; group_by: visit_day }`): a query that names the day through another source is answered live even when both set that zone. A table can also store a day that another source's query cut, which its own query passes on or reads through a join. Publisher takes such a day as cut in a time zone only when every stage that query reads through runs in that one zone: its own stages, those of the sources it is built on or joins, and their nests. A stage with no `timezone:` runs in the zone of what it reads (its source, or the stage before it), and so does a nest, whatever zone the stage around it sets; a stage with an `extend:` block and no `timezone:` runs in UTC. When they do not all agree, or a query reads the day in another zone, the query is answered live; one that does not read the day is answered from the table. So write the same `timezone:` in every source and stage of such a chain. A day inside a nest needs none of this: it is stored whole and read back as it is, not cut again, so a query on the source that stores the nest is answered from its table in any zone. A source whose time-zone-dependent dimensions are all ones the served copy keeps answers a `timezone:` query from its table, unless its rows depend on the zone: a `where:` with a timestamp literal (`where: ts > @2026-03-08 09:00`), its own or one a base it is built on writes, filters different rows in every zone, and the table holds the rows of the build's, so a `timezone:` query over it is answered live. An `inline=` join through which a given is read is refused the same way, since its stored columns would hold one caller's values.
- **A base scoped by a given.** The common governed shape is a base that keeps one tenant's rows (`source: tenant_orders is orders extend { where: org_id = $ORG_ID }`) with extensions over it. Only a materialized source's **own** given-reading `where:` is left out of the build and applied again at read; the served copy keeps only that source's declaration. A given-reading `where:` the source inherits from a base, wherever the base is declared (the same file or another, one or several `extend` or rename hops up, or a materialized parent), refuses the source at plan: it is not built and is answered live, under the term, with a `materialize-not-built` warning that says to move the given-reading `where:` onto the materialized source itself. To serve the shape from a table, write the term on the source you materialize: `source: tenant_orders is orders extend { where: org_id = $ORG_ID }` with `#(materialize)` on it, and extensions over `tenant_orders` that declare none read its table, its term applied for each caller. An extension that declares its own `#(materialize)` over such a parent is refused at plan too, as `upstream_table_unusable` (its own rows depend on the caller's given, so one shared table cannot serve every caller), and its queries are answered from the parent's table. This is a speed limit, not a correctness one: the refused source answers exactly what it answers live. A term that reads its given through a dimension (`where: is_mine`) is refused for the dimension, as above. The source's own term must also read only fields its table stores, its own dimensions: one over a join's field or a measure cannot be applied again over the table and refuses the source (reason `given_where_over_unstored_field`), as a rollup's term over a field its grain drops does. A served source whose compiled filters lost a given-reading term is still never answered from the copy (`served-copy-not-served`, `read_terms_not_kept`).
- **Incremental extension tables.** Either side of an extension may be `refresh="incremental"`: the parent's table is then the extension's raw, and its own watermark, `lookback=`, merge key and rolling window apply to the parent's rows. A **full extension of an incremental parent** is rebuilt over the parent's table whenever the parent's table moves. An **incremental extension of a full parent** deltas over the parent's freshly built table with its own lower bound. When **both are incremental on one watermark** (the same stored column, not renamed on the way), the extension's delta starts no later than the parent's own delta in that run, so every row the parent's `lookback=` or merge restated is read again and written once, by the extension's range replace or merge. A range-replace extension (no `merge_key=`) of a parent that merges by `merge_key=` keeps the old copy of a row whose watermark the parent's merge moves, since its range replace deletes only the range it reads, as it would over raw; the package warns (`materialize-extension-keeps-moved-rows`, naming both), and declaring the parent's `merge_key=` on it replaces such a row instead. Its read runs through the newest value of the parent's table, as over raw. For a date or timestamp watermark over a parent carried into the run, the mark it records is also no later than the parent entry's own ledger `coveredThrough` (else its `dataAsOf`), so it never records coverage its parent's table lacks. It deltas only over the build of the parent's table it last read (its ledger entry's `parent`, below), or one reached from exactly it by deltas alone: in that run, or in earlier runs without it (the parent on its own schedule, say), which the parent's ledger lists (`advances`), its delta then starting no later than the lowest of their starts. Otherwise (the parent was rebuilt in full since, or refreshed more than 8 times since the extension last read it) it is rebuilt in full over the parent's table, with step reason `upstream_generation_skipped`. When no record says which build it last read, the package also warns (`materialize-extension-generation-unproven`) until a run proves it again. When **both are incremental on different watermarks**, a range of the extension's cannot tell which rows the parent moved: it is rebuilt in full over the parent's table whenever that table changed, with step reason `upstream_watermark_differs` and a `materialize-extension-full-refresh` package warning naming both watermarks; declare the parent's watermark on it to refresh it by delta. The delta is computed and applied in the warehouse. Refused at plan (`upstream_table_unusable`) for now: an incremental side with a pair table on either side, and any extension of a parent whose own incremental refresh is not built here (a MySQL source, say), which has no table to build over.
- **Joined stored sources.** A `#(materialize)` source whose build reads a join (its `inline=` columns, a `where:` through it, or, for a query source, a join of the source its query reads from, whether that source is named (`s2 is trips_j -> { … }`) or written in place (`s2 is trips extend { join_one: s1 … } -> { … }`); a join a query source's trailing `extend` adds is read only by queries over its table) to a source that has a table of its own (`#(materialize)`), declared in the same file or in a file it imports whose own model stores it, reads that source's table rather than recomputing it from its origin: its build re-roots the joined source on its table, as an extension's re-roots its parent (in a copy of the joined source's file, for one in another file), and runs after it; the build plan lists it among the reader's upstreams. The joined source's build is part of the reader's, so a change to it moves the reader's address and rebuilds it. The reader's inlined `join_one` uniqueness check reads the joined source's table too, compiled through the same re-rooted copy and the build's manifest, on a host-driven run as on an auto-run: it counts the keys of the rows the build joins. A join the build does not read is no input of it. A joined source declared in a file the reader's file does not import itself, a pair table, a join with arguments, and a build that does not compile over the joined source's table (counted as `joined_side_not_rerooted`) read the joined source from its origin, as before. Builds run in levels, each source above its parent and every joined source whose table it reads; sources whose builds read each other's tables in a cycle have no such order, and each is refused at plan (`stored_join_cycle`, the message listing the cycle) and answered live.
- **Extension tables.** An extension that declares its own `#(materialize)` has a table of its own (one that declares none reads its parent's). Its build reads its parent's table rather than recomputing the chain, and runs after the parent's, reading it in the warehouse. The parent may be declared in another file, imported directly or through any number of files between: the extension's build imports a copy of each file on the way, each pointing at the next one's copy, the last with the parent re-rooted on its table, and Publisher compiles the extension both ways and keeps that build only when it stores the same columns, with the same types, as the build over the chain. A file between that declares a `#(materialize)` it refuses is passed through, since that source has no table. A walk that cannot reach the parent (a file outside the package, an import cycle, a file whose model or build companion does not compile, an import it cannot rewrite) refuses the extension at plan (`upstream_table_unusable`, naming the file and why), unless no persisted source lies past that point; so does a build over the parent's table that does not prove the same columns. It is never built over the chain from the warehouse. Across files, as in one, a windowed extension never reads a parent's table of unknown or stale age: the run rebuilds the parent first. A join the parent inlines (`inline=`) is read in that build from the parent's stored `j__<field>` columns, as the served copy reads it, so an extension that reads `j.<field>` still builds over the parent's table. One whose build over the parent does not compile (a field it reads that the parent's table does not carry) is refused when the package is planned, as `upstream_table_unusable` with a `message` naming the parent and why, and answers live; it is never built over the chain from the warehouse. That refusal is per extension: every other extension in the model still builds over its parent's table. A source elsewhere in the file that reads the parent and would not compile over the parent's table (a sibling extension refused itself, say) is left out of the extension's build as an empty source, so it cannot cost the extension its parent's table; if the extension reads that source, its build does not compile and it too is refused. An extension of a pair table (a parent that inlines a join_many, a path of join_manys, or several as blocks) builds over that table read back one row per parent, with its join_many put back as a join over the table's own rows, as a persisted view over it does, so it neither counts a parent once per child nor reads the warehouse. That read relies on the leaf key check of each inlined join_many, which the parent's build records in its contract: when the parent's table is already bound and records a check failed (or none), the extension is refused at plan (`upstream_table_unusable`, naming the parent and the key); when the parent is built in the same run, the extension's build is refused (`schema_incompatible`) instead, once, and refused at plan after that. Neither side may be incremental (refused at plan). An extension of a parent whose build leaves a current-time `where:` holding an upper bound out (`ts < now - 30 days`) builds over the parent's table with that term left out of the parent too, so it holds every row the parent's table holds, and each read applies the window again. An extension of a parent whose `where:` reads a given is refused at plan (`upstream_table_unusable`) and answers live: its own rows depend on the caller's given, so one shared table cannot serve every caller. So is a persisted query over such a parent (`reads_given`). Its served copy keeps the `extend { … }` blocks of every source it is built on, ahead of its own: those in its own file, and those in a file it imports, whole or selectively, when each name the blocks read is bound in the extension's file to the same source as in the parent's file, or to nothing there, so each name reads what it reads in the parent's file. Malloy imports are not transitive, so a source the parent's file imports (a join target, say) is usually no name in the extension's file; the served copy then imports it into its copy of that file selectively, from the file that declares it (`import { users } from "users.malloy"`), and no file importing the extension's file sees it. An extension that meets that is served from its own table as one in the parent's file is; one that does not (its file declares or imports a different source under a name the blocks read, say) is served from its parent's table with its own blocks applied over it while that table is bound, and otherwise keeps its own blocks only, and a parent's measure, join or view it reads then answers live; so a measure, join or view a parent declares is still the extension's; a stored computed dimension's definition is dropped from them as from its own. A `rename:` in those blocks reads its stored column by the field's new name; one with an access modifier (`internal rename:`) keeps the source from being served from its table. A private or internal field stays exactly as hidden on the extension as on the source you wrote, whichever source declared or hid it. A query on the extension reads its own table, and the path report lists its table and its parents' on the chain, nearest first. A source in an importing file that declares no `#(materialize)` of its own, and a `where:` it adds, are served from its parent's table, whatever the column's type.
- **Query tables.** A query-shaped `#(materialize)` source over a stored source (`monthly is daily -> { … }`, directly or through sources between them that are not stored, in its file or another) builds over the parent's table, as an extension does: its `dependsOn` names the parent, and its manifest entry carries `upstreamReuse: "reused"`. A stored source it reads through the parent's join is read from its table too, in whichever file it is declared. It is built from the warehouse instead when a time zone is set in what it reads (**Time zones**, below), when it reads the parent with an argument other than its default (`daily(region is 'EU') -> { … }`), when the parent's build leaves a current-time `where:` out, when a source between opts out with `#@ -persist`, or when the query refines the parent inline in its own statement; over a parent whose `where:` reads a given it is refused (`reads_given`).
- **Time zones.** A `#(materialize)` source, view or named query that reads another one, by `extend`, query or join, is built from the warehouse, not from that table, when a `timezone:` other than `'UTC'` is set in anything it reads. A stored table keeps the days its own build cut, so a build over it could store a day cut in another zone than the live query's. Publisher asks for any zone, not for two that differ, so a chain that sets one zone throughout is built this way too: each of its steps reads the original data. Tables with no `timezone:`, or only `'UTC'`, build over each other as above.
- **Joins are references by default.** A `#(materialize)` source's table holds its own rows only; its joins stay as you wrote them, and read the joined source (from its own table, when that source is materialized) at query time. A dimension whose value reads through a join is computed at read, not stored.
- **`inline=["j"]`** on a join_one stores the dimensions that read through `j` (one hop) and the joined source's own dimensions as `j__<field>` columns, for tools that read the table outside Malloy. The served copy answers the join from those columns, with no join at read: it replaces the join with a record of the stored fields under the join's name, so `j.<field>` reads the table, and an unmatched row reads nulls as the live LEFT JOIN does. What the columns cannot answer is answered live: a measure, view or join of the joined source (`MISSING_FIELD` in the path report), an aggregate at the join's own grain such as `j.x.sum()`, `j.count()` or a measure that reads one, in `having:` or filtered too (`COUNT_SEMANTICS`; a record would compute it once per row of the source, where the join computes it once per joined row), a `j.*` selection, and a query that sets a `timezone:`. Row-grain aggregates such as `sum(j.x)` and `count(j.k)` read the table. Each joined field keeps its annotations and classification on the stored copy, so a classified joined source stays served, and a query that returns an annotated field of `j` as a column (`group_by: j.name`) reads the table with the column live returns: the record's fields are given the joined fields' `#(doc)`, `#(classification)` and render tags before any query compiles against the copy. A view of the source read by name that returns one is answered live (`MISSING_FIELD`), since the copy compiles its views before the record is given them; the same `group_by:` written in the query, or in a `nest:` of it, reads the table. If the source's own text reads the join past what the table stores (a join of the joined source), the served copy keeps the join as written and raises a `served-copy-not-served` warning naming the join and why. A join you hide (`internal join_one:` or `private join_one:`) is inlined too: the record keeps the join's modifier and the stored columns behind it are `private`, so a caller reads `j.<field>` exactly where live lets it (an `internal` join through the caller's own `extend`, a `private` one never), while your own dimensions, measures, views and gates over it read the table. A hidden join_many is inlined the same way (see the pair table below). The join must be keyed by one equality on a column of a declared source on the same connection, or by several such equalities joined by `and` (`on: dt = spend.dt and campaign = spend.campaign`, parentheses and either side's order allowed, written over several lines or one), and a build first checks that key is unique in the joined source: a key held twice fails the build, naming the join, rather than storing a row once per match. For a key of several columns the check groups every column together and fails on a combination held twice (`holds a ('dt', 'campaign') combination more than once`); a combination with a NULL in any column is left out, since plain `=` never matches a NULL, as a NULL single key is. A condition is read as a key only when every term is an equality between a field of the joined source and a field of this source (or a cast to its type): an `or`, a `not` or `!=`, a side computed from the joined source (`upper(j.c) = c`), and any other term (a filter on either side such as `j.label = 'x'`, `j.a = j.b`, `>`, `= null`) are each refused, naming the shape and the fields it reads. A key of several columns compares each column to a plain field of this source or a cast to its type; another expression is refused. A parenthesised or repeated single key (`on: (j.k = k)`, `on: j.k = a and j.k = b`) is checked as the one column it pins, under the single key's rule. The check groups the joined column in its own type, reading the joined source as declared, so two more things must hold for it to prove one row per match. The join must not invoke a parameterized source with arguments other than its defaults (`join_one: j is s(p is 6)`), since the check would read the defaults' rows; remove the arguments to inline it. This holds for an inlined join_many and each join of an inlined path too, whose key checks read the joined source the same way. And the other side of the key's `=` must have exactly the key's type: the same Malloy type, the same number width and the same native type where both record one, with the key a string, number, boolean, date, timestamp or timestamptz. Integers of one family are accepted across widths (an integer against a bigint), since one converts to the other exactly; a float, or a decimal by its native type, against an integer is not. That side is a field of the source (its compiled type) or a cast to a Malloy type (`ts::date`); any other expression (`coalesce(k, 'x')`, a literal, a cast to a native type name) records no type. Otherwise the warehouse converts a side before comparing, and two keys the check tells apart (two bigints) can equal one value of the other side (a double). To key it across types, compare the key to a dimension that casts to its type (`dimension: k_big is k::"BIGINT"`). Malloy records DuckDB's `HUGEINT` and `UHUGEINT` alike, as a bigint, and DuckDB compares the two as `DOUBLE`, so two keys one apart past 2^53 equal one value of the other side. On DuckDB a build therefore also describes the native type of each side of every bigint key, an inlined join_one's and each join of an inlined path's, and fails before writing anything (`inlined_join_not_unique`, naming the key and both types) when one side is a `HUGEINT` and the other a `UHUGEINT`, or when the types cannot be read; the source answers live. A dimension that casts one side to the other's type (`dimension: k_h is k::"HUGEINT"`) builds. No other supported dialect has an unsigned 128-bit integer. The same type rule applies to the key of an inlined join_many and of each join of an inlined path, whose pair table takes each joined row to meet the rows of one value of its key. Each column of a key, single or one of several, must also be one the check groups as the join compares it. On Snowflake a `timestamptz` key (`TIMESTAMP_TZ`) is refused until a real-warehouse run proves GROUP BY puts one instant written at two offsets in one group, as its `=` matches it. A string key is inlined only where a build can prove its two sides compare under one collation, since the check groups the joined column under its own and the join compares under the one both sides resolve to, which, when they differ, can be coarser (MySQL compares two charsets under the superset's, often case-blind): on DuckDB the instance must set no `default_collation` and hold no definition naming a `COLLATE`, and neither source's text may write one; on Postgres and BigQuery both sides must be plain columns of tables, whose collations the build reads from their catalogs and which must be one (else the build fails, naming the key); on any other dialect, whose collations Publisher does not read, a string key is refused. A `float` key is any fractional number (a double, a real, or a decimal), so it would be accepted only where both sides record one native type: every fractional key is refused, on every dialect Publisher supports today (none records a native type for one). When an auto-run's build reads the joined source's stored table, the check reads that table too. An auto-run skips the check only when its answer cannot have changed: the joined source is itself a stored table that the build reads, that table was not written since a check over it passed in the run before, every other run of the package had finished before that run began, and the check's SQL is the same. Otherwise it runs, on every build: a joined warehouse table's rows change without its address changing, and so do an incremental table's. A control plane's builds (with `buildInstructions`) always run it. Each run records the checks in its `metadata.inlineUniquenessChecks`: the passes the next run may rely on, and whether each check ran or was skipped. Deleting a run's record forgets the passes every other run of the package records, so the next run checks again: the record is part of what shows the table was not written since. `inline=` on a join_cross is refused until a later release. An `inline=` that is not a list of names, or that names something that is not a join of the source, fails the publish and the load (`materialize-invalid`). A refused `inline=` (a join_cross, a join keyed through another join, a join_one whose condition is not one or more equalities joined by `and`, a join_one whose key's two sides do not have exactly one type, a Snowflake `timestamptz` key, a string key whose collation cannot be proven, a join invoking its source with other arguments than its defaults, a join defined in place, one on another connection, a join through which a given is read, or a `j__<field>` column that clashes with one of the source's own) is a `materialize-not-built` package warning naming why, and the source serves live. A join through which a given is read is one whose joined source's `where:`, `on`, fields or own joins read a given (`where: region = $REGION`): its stored columns would hold one caller's rows, so the source is refused ("inline= names `j`, through which a given is read") and answers live for each caller, while the model's other sources build and serve; reference the join instead of inlining it. More generally, a source whose generated build text does not compile is refused on its own (`materialize-not-built`, "its generated build did not compile", a Publisher bug worth reporting) and the rest of the model builds.
- **`inline=["j"]` on a join_many** stores a **pair table**: one row per row of live's LEFT JOIN through the join (each `j__<field>` column beside the source's own), so a parent with no child keeps one row with null child columns. One flag is written at build: `__parent_row` is true on exactly one row per parent. A tool reading the table outside Malloy counts parents with `WHERE __parent_row` and pairs with `count(*)`. The served copy reads the table as the source itself, with no join at read: `j` is a record of the child columns (`j.miles` reads the column on the same row), each measure over the source's own fields aggregates only the `__parent_row` rows, and an aggregate through the join reads every row, the null-extended row of a parent with no child included. Since Malloy 0.0.438 ([malloydata/malloy#3208](https://github.com/malloydata/malloy/pull/3208)) live's `count()`, `sum` and `avg` through the join skip that row (they read only the rows where `j`'s key is not null). So the served copy re-declares each measure that counts through the join (`seg_n is j.count()`, a filtered count, a ratio over one), or sums or averages a value that is not a stored column of `j` (`j.sum(1)`, `j.sum(j.miles ?? 0)`, `j.avg(1)`, a column of the source summed through the join, a stored computed field of `j`), over the rows where `j`'s stored key is not null, and serves it; a view or query that reads such a measure is served too. A sum or average of a stored column of `j` (null on that row) is served as written, and a `min`, `max` or distinct count is served, as live reads that row too. Every `count()`, `sum` and `avg` through the join is served only when `j`'s key is unique and never null on a row of the joined source: a child with a NULL key is one live skips and the table holds, and two equal children of one key are stored as one row. Every build, an auto-run's or a host's, checks that key over the joined source once the table is written, without failing the build, and records the answer in the table's column contract, under the key it checked; where the check failed or could not run, the contract records none, or it was taken under a key the joined source no longer declares, those aggregates are answered live (`COUNT_SEMANTICS`). A check that could not run is recorded `unverified`, and the next standalone run rebuilds the table in full and checks the key right after that write, as at any build: a check is taken only over the rows the table was built from, never over the joined source's rows of a later day. A table rebuilt for that reason whose check still cannot run is recorded `unverified` with `rebuiltToVerify`, carried, and not rebuilt for it again; the views over it stay refused until a rebuild for another reason checks the key. A host's run carries what it was handed. Still answered live (materialization v2 known limitation 40): a count, or a sum or average of such a value, written in the query or in a view's own `aggregate:` (`aggregate: n is j.count()`) rather than in a measure, and a measure that pairs one with a `min` or `max` of a value not null on that row. A many-to-many join_many is served the same way. Each query is checked before the table answers it, and one the flat table cannot reproduce exactly is answered live (path report reason `COUNT_SEMANTICS`): an aggregate over the source's own fields written in the query rather than declared as a measure, a parent measure grouped or filtered by a field of `j`, an aggregate that reads both sides at once or goes through another join, a window or `all()`/`exclude()`, a `select:`, and a join to the source from another source. The joined source's own measures and views are not on the record, so a query that reads one (`j.seg_miles`) is answered live (`MISSING_FIELD`). A query that returns a classified or annotated field of `j` as a column is served with live's annotations on it, and a view read by name that returns one is answered live, exactly as for an inlined join_one (each child column keeps its field's annotations and class, an inferred class included, by the same rule as a join_one's). A source whose own text reads one of `j`'s measures or views is not served from the table. A dimension of the source that reads through the join_many is computed at read. A query that reads no field of `j` (no field, aggregate, filter, group-by or nest through it) is not answered from the pair table, which would scan every pair row to count each parent once (about 2 to 5.5 times live up to five children a parent): it goes to the next table that can answer it, or live, and the path report shows the pair table skipped with `COUNT_SEMANTICS`. A row-level gate that reads `j` counts as a filter on `j`, so parent measures under it are answered live. Child and mixed queries read the table faster than live (about 0.2 to 0.4 times, up to five children a parent). A join_many you hide (`internal join_many:` or `private join_many:`) is stored the same way: the record keeps the join's modifier and every stored column behind it is `private`, so a caller reads `j.<field>` exactly where live lets it (an `internal` join through the caller's own `extend`, a `private` one never) and the stored columns never, while your own dimensions, measures, views and gates over it read the table; a caller's own `extend` or `include` over a pair source is answered live, as for a public join_many. The pair table needs a declared primary key on every side that is stored, and a joined source with no joins of its own other than the path below it; a path through a join the joined source hides is refused, since nothing reads through it. Its build groups by every stored column, so on BigQuery, whose `GROUP BY` refuses GEOGRAPHY, JSON, ARRAY and STRUCT columns, a pair table holding one, on either side, is refused with reason `inline_unsupported` naming the column; leave the column out, or inline no join_many. Anything else is a `materialize-not-built` warning.
- **A path of join_manys**, `inline=["items.options"]`, stores one pair table with one row per row of live's LEFT JOIN through every join of the path (`items__options__<field>` beside `items__<field>` and the source's own), and one more flag per level above the last: `__child_row` is true on one row per order and item (an order with no item included). `items.options.kind` reads the column on the same row. An aggregate at the last join (`items.options.extra.sum()`, a measure over it) is answered from the table, grouped or filtered by any level, under the same rule as one hop: a measure that counts there (`items.options.count()`), or at a flagged middle level (`items.count()`), is re-declared over the rows where that level's stored key is not null, since the flag also marks an order with no item, and a count written in the query is answered live. A measure over `items` (`items.price.sum()` declared on the source) is answered from the table when the query reads nothing of `items.options`. Once it does, live aggregates each item once by its key (and an order with no item as none). The table still answers a sum or an average of a stored column of `items` (`items.price.sum()`, `items.price.avg()`), and a measure re-declared over `items`' key (`items.count()`, an average of a computed field of `items`), beside `items.options`, when each item has exactly one order: every join down to `items` keyed on the level above's primary key (`join_many: items on items.order_id = id`, with `primary_key: id`), which the build checks unique and never null, so `__child_row` marks each item once whichever order groups it. A count or an aggregate of a computed field of `items` written in the query, and a level whose join is keyed on anything else (a dimension, or another source's field, where an item may meet several orders), are answered live beside the deeper level. As at one hop, an aggregate written in the query above the last join, or a measure grouped or filtered by a level below its own, is answered live. Naming `"items"` too adds nothing: the path's table answers it. A path through a join_one (`planes.maintenance`) is refused: live counts each maintenance row once however many flights share the plane, which no stored row can reproduce.
- **More than one join_many**, `inline=["items", "payments"]`, stores one table in blocks, one per join_many: each block is that join's own pair table, marked by `__pair_lane` (0, 1, …), with the other blocks' columns null on its rows, so a tool reading the table outside Malloy filters on `__pair_lane` first. Each query is answered from the one block it reads; a query that reads both (`items.count()` beside `payments.count()`, or a filter on one with measures of the other) is answered live, since live counts each over their cross product. A path's table and a table of several blocks refresh incrementally as a one-join table does (below), replacing whole parents.
- Every pair table is built only when the source's primary key, and on a path the key of every level between it and the last join, are unique and never null: each build checks them first (a full build and an incremental refresh alike), as it checks an inlined join_one's key, and a repeated or null key refuses the build (a level's row flag marks one row per key, where live counts each row), so the source answers live. The check is one `GROUP BY` of the source on its primary key, and of each middle level on its key, per build. The last join's key is checked by one more `GROUP BY` of its joined source, after the build and without failing it (above): a count, sum or average through the last join is served only where it passed. The source's own check reads the rows the build stores: a given's term or a rolling window's upper bound that the build leaves out is left out of the check too, so a key held by two tenants, or repeated past the window's cut-off, refuses the build. It reads the source itself, so it is never skipped as an unchanged joined table's check can be. The pair leaf's, a rollup's and a parent's key checks run after the build, like the last join's: they never fail it, and their verdicts are recorded on the table's column contract, so only a query that needs a key that failed answers live. Another block's number columns are stored as nulls of a type the union does not widen, so an integer or decimal column keeps its type.
- **Key checks run in two phases.** Before the build: the source's primary key and a path's middle keys, and an inlined join_one's key; a repeated or null key refuses the build, and the source answers live. After the build, once its table is swapped in and marked: the last join's key, the pair leaf's, a rollup's and a parent's; a failed one never fails the build, and is recorded on the table's column contract, so only a query that needs that key answers live. A build's steps in order are: the pre-build checks, the staging table, its column contract, the swap onto the served name, the ownership mark, the post-build checks into the contract, and the run's commit.
- **A persisted view, named query or `#(materialize)` source over a pair table** is built from the pair table, never from raw. Its build reads the table with the join put back: one row per parent (the rows `__parent_row` marks), and each level of the path a join_many over the table's own rows, keyed by that level's key. So every count, sum and average it writes, through the join or not, in a measure or in its own `aggregate:`, is live's, a childless parent included. It is built in the warehouse. It relies on the last join's key check (above): a build over a table whose check failed or is not recorded is refused `schema_incompatible`, naming the upstream and the check, and is never built from raw. A view or query that reads a measure or view the joined source declares does not compile over that text and is refused at plan.
- A row-level gate that reads a join_many the pair table does not inline, at any step of its path (one reached through a join_one included), or another block's join, is answered live: grafted over the pair rows, it would repeat each row once per match. A query that filters, groups or computes a filtered measure through such a join (`where: hub.gates.gate = 'A1'`, `group_by: hub.gates.gate`, or a dimension that reads it) is answered live for the same reason (`COUNT_SEMANTICS`), on a one-hop table as on a path or a table of blocks.
- **An incremental pair table is rebuilt in full on every refresh.** A pair table has no incremental delta: a refresh would replace whole parents by their key, which no database build applies. So `refresh="incremental"` on an `inline=` join_many (one join, a path, or several blocks) is accepted, and the table is rebuilt in full on each refresh and served, with a `materialize-pair-full-refresh` warning that says so. Where the declaration is itself incomplete (a `watermark=` naming only the source's own fields or only the joined source's, a field that is not stored, fields of different types, a `merge_key=` other than the source's primary key, a rolling window that reads a field of the join, or a level of a path with no field), the warning names that instead. A list `watermark=` on any other source fails the publish and the load (`materialize-invalid`).
- **Sources from different origin connections, joined.** A file whose own join crosses two origin connections is invalid Malloy, and Publisher serves it no differently: the package fails to load with Malloy's `join-connection-mismatch` diagnostic (a `loadErrors` entry on `/status`, and the publish response), and the rest of its environment loads. Put the joined sources on one connection.

**Gated sources.** A source whose gate is proven to be its entry point's own row filter or lock (an `#(access_filter)`, an `#(authorize)` lock, or both, including a lock it inherits from a source it derives from or extends; not a row filter it inherits, not a gate reached through a join, and not one whose build would substitute a given) is built and served past that gate: a `#(materialize)` source. The table holds every caller's rows, ungated, in the author's warehouse, and the served copy grafts and proves the gate on every read exactly as on live, so each caller gets live's rows, or live's denial. A query whose entry point carries a row-level gate (`#(access_filter)`, or an `#(authorize)`) is answered from a stored table only when every table the answer reads is such a table. The table counts, not the name: an extension under its own gate may share its base's table, so that table counts, and so does any other source that shares a gate-kept source's table (same SQL, same content address). A gated entry point joining such an ungated sharer is then served from the table. Nothing leaks: the rows are the same, and the entry point's own gate is grafted and proven on the answer as on live. **A gated entry point over an ungated stored source is served from the table**: `#(access_filter) region = $REGION`, or an `#(authorize)` lock alone, on `source: regional is orders extend {}`, over an ungated materialized `orders`, is answered from `orders`' table, the gate grafted and proven on the answer exactly as on live (a lock admits or denies the caller as live does). [The rules a stored answer is held to](#the-rules-a-stored-answer-is-held-to) apply here too: a gate whose columns, or the columns they are computed from, a DuckLake catalog holds as a float or a 128-bit integer is never read past; a time value a query stage stored at build is not read past the gate in a query or base with another zone; and a composite is served only from the member live resolves to. A `#(rollup)` rollup over a gated source is built and read past the gate only when every gate of its base is the base's own and reads grain dimensions only, or is a lock that reads no row field (inherited at any depth); any other is not planned (`rollup-not-built`, reason `access_filter`, or `authorize` for a lock). A gate reached only through a join, a row filter the source inherits, and a gated source whose build would substitute a given are refused (`materialize-not-built`, reason `access_filter` for a row filter, `authorize` for a lock). The verdict for a stored table reached only through gated entry points reads `serves` rather than `live` for `row_level_gate` when the table is admitted past its own gate. A gate is grafted as a caller-level `extend`, which reads an `internal` field and never a `private` one, so a gate over a private column denies every caller, live and served alike: give the gate's column `internal`. `internal` keeps it out of a plain `select:`, but a caller's own `extend` or `include { public: org_id }` still reads it, live and served alike, only in the rows the gate admits; hide a value no caller may see behind `private`, in a field the gate does not read. A caller's `rename:` or `except:` of the gate's column, a raw `connection.table(...)` or `.sql(...)` read, and a caller's own join into the gated source are answered exactly as live. A served-copy answer to a gated query is denied (`403`) if governing it on the served copy finds no gate there, and its access record's `path.servedBy` carries `via: "served_copy"`. Publisher does not authenticate callers: the gate holds only behind the gateway that sets the givens from a verified identity ([operating model](security-posture.md#operating-model-a-microservice-behind-your-gateway)), and it holds only on reads through Publisher, never on a direct read of the warehouse. **Never configure a storage destination's catalog, schema, data path or DuckDB file as an environment connection that models can name.** Extracts' tables are named predictably, so through such a connection any package could read another package's gated rows by name. Publisher logs a warning at environment load when a DuckLake connection names a destination's catalog and metadata schema, or a data path that overlaps the destination's. The check is not exhaustive ([security-posture.md](security-posture.md#row-level-access-rows-are-protected-the-schema-is-not)). `PUBLISHER_MATERIALIZE_GATED_SOURCES` was removed, and a server that still sets it warns at startup that it is ignored.

A served copy that does not compile, or a source it cannot re-root, is a `served-copy-not-served` package warning, and those sources serve as they did without it. The served copy is compiled once per model, so a failure is traced to the source whose re-root it is in, and that source alone steps back (`reroot_not_compiled`: it answers live, after first keeping its inlined join_ones as written, or, for an extension table, its own blocks only); the model's other sources keep their tables. Only a failure outside every re-root costs the whole copy.

To move a v1 `#@ persist` source to `#(materialize)`, and for what each v1 form becomes, see [materialization-migration.md](materialization-migration.md).

### The rules a stored answer is held to

A query answered from stored tables is checked once more before its answer is used, by one decision
(`admitRead`, in `packages/server/src/service/materialization/domain/admission.ts`) over the tables
the answer read and these facts about the query. Most rules hold for every stored answer; the last
two only for one read past an entry point's row-level gate. Where a rule's facts cannot be read, it
fails closed (the query is answered live, and its path report names the skip), except where the
table below says it is skipped.

| Fact                            | The rule                                                                                                                                                                                                                                                                                                                                                                                                         |
| ------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| The row scope                   | For the served copy and a rollup: a `where:` the stored table re-applies at read reads only columns stored exactly (not a float or 128-bit integer its DuckLake catalog holds; the served copy's rule, a rollup judges its own grain) and compared as its source compares them. Skipped when the entry point is gated, where the gate's rules below decide, and when the query lists no stored columns to judge. |
| The caller's own filters        | Each string comparison the query makes on the stored rows compares as live (its collation, on both sides). Fails closed when the filters, or a persisted result's table, cannot be read.                                                                                                                                                                                                                         |
| The result's order and grouping | The stored side is judged as for a gate: the stored column must still compare as its source does (an `ALTER … COLLATE` after the build answers live). Fails closed when the result cannot be read.                                                                                                                                                                                                               |
| Past an entry-point gate        | The leg is one that may read past a gate, every table it read keeps the gate (by kind and the deployment's switches), and no row filter is declared on a composite the entry point reads.                                                                                                                                                                                                                        |
| The gate's columns              | Past a gate: every column a gate reads, on every table the answer reads, is stored exactly and compares as its source compares it.                                                                                                                                                                                                                                                                               |

The collation facts are read from the warehouse once per bind (a load, a reload, a publish or a
rebuild) and kept with the model, so a query looks them up and never reads the warehouse for them. An
`ALTER … COLLATE` is seen at the next bind. DuckDB does not say how a column compares, so when any
table, view or macro of a DuckDB database is defined with a `COLLATE`, a table holds text with a
collation inside a record, a list or a map, or its definitions cannot be read, a query over that
database that compares, groups or sorts text answers live. What a build compared counts too: a stored
view that groups by text, or a source whose own query filters on it, answers live there. Publisher does
not read an author's SQL (`.sql()`, a raw SQL expression), a view's or a generated column's, so there
every query over one, or over a table with a generated column, counts as comparing text, a total
included. Until these facts are read, or when that read failed, any query over a DuckDB database may
answer live. A table that DuckDB cannot plan a read of counts as using a
`COLLATE`, and the bind logs its database, schema and name. `govern()` still proves the gate on whatever answers, routed or live.

### The `name=` view (materialization v2)

Publisher makes no `name=` view. A `#(materialize)` source's `name=` sets the start of its table's name, schema or dataset included: the whole name where the table can sit at a stable name (an unversioned or `scope: "package"` run), and the prefix a `scope: "version"` run appends its version and hash to ([Table names](#the-served-copy-materialization-v2)). A run that names the table by its generation (a `scope: "version"` run, or a host's instructions) gets no alias view at `name=`, and no build, commit or reclaim creates, repoints or restores one.

Earlier releases made a view at a `#(materialize)` source's `name=` when a run named its table by generation (a host's instructions, or a `scope: version` run). Such a view may still be in a warehouse, carrying the comment `malloy-publisher:name-view owner=<environment>/<package> target=<table>` (each value URI-encoded), and its run's metadata may still list it under `nameViews`. Publisher no longer reads either, and never drops, replaces or repoints such a view:

- **Reclaim** drops the tables of an archived or deleted version and leaves any such view in place. A view AT a table's name makes that table's drop fail, on DuckDB and on Postgres alike: the failure is logged, and the table's staging and backup names are still dropped (at an author's `name=`, whatever holds the name is kept without trying: see [Whose table it is](#whose-table-it-is)). A view OVER the table (reading it) makes the drop fail on Postgres, where a view binds to its table; the failure is logged and the table stays.
- **A `name=` build** (`#(materialize) name=`) whose name holds such a view refuses that source, coded `table_owned_elsewhere`, as for any view, and it answers live.
- **A caller's drop** (`drop-materialized-table`) of a name such a view holds is refused as another holder's.

Find such a view by its comment mark and drop it by hand once nothing reads it; the next build at its `name=` then builds the table there. A table an interrupted replacement left under `<table>_o<id>` is still dropped with its base table.

### Persisted views (materialization v2)

`#(materialize)` on a view stores the view's result (a positive `#@ persist` there fails the load, `persist-retired`), and that table answers a query only when the query calls the view exactly, or starts from it:

```malloy
source: flights is duckdb.table('flights') extend {
  measure: flight_count is count()
  #(materialize) name="flights_by_carrier"
  view: by_carrier is { group_by: carrier; aggregate: flight_count }
}
```

- **What it answers.** `run: flights -> by_carrier`, and `run: flights -> by_carrier -> { … }`, whose later stages read the stored result. Not a refinement (`flights -> by_carrier + { limit: 3 }`, skipped `SHAPE_MISMATCH`), a nest of the view, a hand-written query with the same SQL, or the view called on a source that extends `flights` (its own `where:` or gates could differ): those are answered as they would be without the annotation. So is a query text that, anywhere outside the call itself (a statement before the `run:` or a later stage, `-> { extend: { join_many: f is flights … } }`), names the run target, any named query, or any source from another file: the answer gives `flights`'s name to the stored result, so such a name could read the stored rows (skipped `SHAPE_MISMATCH`). A later stage that joins a source declared in another file answers live; join it in the model instead. The caller's own definitions before the `run:` (a report's definition cells), a dimension-only `extend:` and a join to another source of the declaring file are served. The answer keeps the view's name, its columns in their order, its ordering and its render tags, and each column carries the annotations live's does (`#(classification)`, `#(doc)`, `# currency`, `# label`).
- **Which source it belongs to.** The source whose own statement puts `#(materialize)` on the view: its `view:`, a redefinition after `except:`, an alias (`view: by_carrier2 is by_carrier`) carrying its own line, or an `include:` that re-annotates the view (`include { #(materialize) public: by_carrier }`). A source that only inherits the view (an extension, a rename, an import, or a `rename:` of the view) does not persist it, and calls on it are answered live; annotate it there to store it there too.
- **Where it is stored.** In the source's own warehouse (a `storage=` on it fails the load as `materialize-retired-key`; write `#(extract)` to copy it into a managed database). The table is built from the source's own rows, never from a table the source itself is persisted to, and rebuilt whole.
- **Fails the publish and the load** (`materialize-view-invalid` on `#(materialize)`): an incremental key (`watermark=`, `merge_key=`), an `@env.` reference, or a `name=` that ends the way Publisher's own names do. On `#@ persist`, any of Publisher's keys is `persist-retired-key`, with the `#(materialize)` line to write instead. A `#@` line that does not parse is `persist-view-unparseable`, an unknown key is `persist-unknown-key`, and the retired `partition=` and `realization=` are `persist-retired-key`. A `#@` line spanning several lines is still refused alone (`persist-view-not-built`).
- **Not built, with a warning** (`persist-view-not-built`, severity `warn`, and the view is answered live): a view whose result reads a given (reason `reads_given`, as for any build that reads one) or reads the current time over a gated source (`current_time`; an ungated one is built as of its build, [Sources that read the current time](#sources-that-read-the-current-time)): it differs per caller; a view whose result nests (reason `nested_result`: a nest's stored rows cannot be rebuilt exactly, so no read could use its table; persist a view over the same data without the nest instead). A view over a gated source is not built either (see **Gates** below).
- **Gates.** A query on a gated source is not answered from a persisted view: it is answered live, and the view over a gated source is not built (`persist-view-not-built`, reason `access_filter` for a row filter, `authorize` for a lock), since it could not be read past the gate, so no table holds the gated groups. The same holds for a gate on a source the view's source only joins, whether the view reads that join or not: live does not apply such a gate (gates are never walked through a join), but a table is never built over a gate it reaches, on any mechanism, so the view and a persisted query refuse exactly the same shapes. Reading a persisted view past a gate stays off until a security review. Publisher does not authenticate callers: the gate holds only behind the gateway that sets the givens from a verified identity ([operating model](security-posture.md#operating-model-a-microservice-behind-your-gateway)).
- **The path report.** A query that calls a persisted view lists its table first, as `kind: "view"`: `used` when it answered (`servedBy.kind` is `view`), else skipped with `NOT_BUILT`, `STALE`, `ROW_LEVEL_GATE`, `SHAPE_MISMATCH` (the query is not a call of the view as written), `COMPARISON_SEMANTICS` (its filters or result compare a string the table does not compare as its source does) or `MISSING_FIELD`. A query that calls no persisted view does not list one. A persisted view's answer reports `servedFrom: "database"`.
- **The build plan** lists each persisted view as a generated source named `<source>__<view>__view`; its serve verdict reads `The persisted view \`<view>\` of \`<source>\``, reached through the source.

### Persisted named queries (materialization v2)

`#(materialize)` on a top-level `query:` (a positive `#@ persist` there fails the load, `persist-retired`) stores the query's result, and that table answers a query only when it calls the query exactly, or starts from it:

```malloy
source: flights is duckdb.table('flights') extend {
  measure: flight_count is count()
}

#(materialize)
query: top_carriers is flights -> { group_by: carrier; aggregate: flight_count; order_by: flight_count desc; limit: 10 }
```

- **What it answers.** `run: top_carriers` in every spelling a caller sends: the REST or MCP `queryName`, a single-query report naming it, a report tile naming it, and `run: top_carriers` written by hand; and `run: top_carriers -> { … }`, whose later stages read the stored result. Not a refinement (`run: top_carriers + { where: … }`, skipped `SHAPE_MISMATCH`: a `where:` and the query's `limit:` do not commute), nor any use of the query inside another definition (`source: s is top_carriers`, `query: q2 is top_carriers -> { … }`, a join to it), which are answered as they would be without the annotation; as for a persisted view, so is a query text that, anywhere outside the call, names the run target, any named query (the query itself included), or any source from another file (skipped `SHAPE_MISMATCH`). A later stage that joins a source declared in another file answers live; join it in the model instead. The answer keeps the query's name, its columns in their order, each column's kind (an aggregate is still a measure) and annotations, its ordering and its render tags. Rows that tie on the query's `order_by:`, or come from a query or later stage with no `order_by:`, may come back in another order than live's, as two live runs may. A linear report is a notebook, which answers live, as for persisted views.
- **Where it is stored and what it is called.** In the source's own warehouse (a `storage=` on it fails the load as `materialize-retired-key`; write `#(extract)` to copy it into a managed database). The build plan lists it as a generated source named `<query>__query` (the `__query` marks it a query's, so a source of the same name never shares its table). Without `name=` its table takes the [readable name](#readable-table-names) `<package>__<file>__<query>__p<8 hex>`, as a persisted view's reads with no `_view`; a table built under the earlier `<package>__<file>__<query>_query__p<8 hex>` is renamed and rebuilt once by the next auto-run, and the old one goes by [the rename rule](#the-rename-rule). `name=` is honoured as on a source's `#(materialize)`. It is rebuilt whole.
- **Fails the publish and the load** (`materialize-query-invalid` on `#(materialize)`): an incremental key (`watermark=`, `merge_key=`), an `@env.` reference, or a `name=` that ends the way Publisher's own names do. On `#@ persist`, any of Publisher's keys is `persist-retired-key`, with the `#(materialize)` line to write instead. A `#@` line that does not parse is `persist-query-unparseable`, an unknown key is `persist-unknown-key`, and the retired `partition=` and `realization=` are `persist-retired-key`. A `#@` line spanning several lines is still refused alone (`persist-query-not-built`).
- **Not built, with a warning** (`persist-query-not-built`, severity `warn`, and the query is answered live): a query whose result reads a given (reason `reads_given`), through its own stages or its source's `where:` (its result differs per caller); a result that nests. A query whose result reads the current time is built as of its build and rebuilt on every run ([Sources that read the current time](#sources-that-read-the-current-time)). A query whose result the variant cannot regroup row for row (the persisted view's rule: its last stage must group by at least one dimension and nest nothing) is built but answered live (skipped `MISSING_FIELD`): one that aggregates with no `group_by:`. Also not built: the governance cases below.
- **Gates, fail closed.** A query that reaches a row-level gate (`#(access_filter)`, or an `#(authorize)`) is never built: its source's own gate, one it inherits from a source it extends, renames or derives from, one on a source it joins, and one an inline or imported run target reaches. It is answered live under the gate, and the query leg is never tried past an entry-point gate (the route counter counts it `leg="query"`, `skipped`, `ROW_LEVEL_GATE`). A persisted view over a gated source is not built either. To serve a gated source from a table, put `#(materialize)` on the gated source itself, whose served copy grafts the entry point's own gate on every read (**Gated sources** under [The served copy](#the-served-copy-materialization-v2)). Publisher does not authenticate callers: the gate holds only behind the gateway that sets the givens from a verified identity ([operating model](security-posture.md#operating-model-a-microservice-behind-your-gateway)).
- **The path report.** A query that calls a persisted query lists its table first, as `kind: "query"`: `used` when it answered (`servedBy.kind` is `query`), else skipped with `NOT_BUILT`, `STALE`, `ROW_LEVEL_GATE`, `SHAPE_MISMATCH` (the query is not a call of the query as written), `COMPARISON_SEMANTICS` (its filters or result compare a string the table does not compare as its source does) or `MISSING_FIELD`. Its serve verdict reads `The persisted query \`<query>\``.

To store a named query's result where a refinement, another definition or a join can read it, materialize a source over the query instead; queries on that source read its table:

```malloy
#(materialize)
source: top_carriers_result is top_carriers
```

A misspelled key fails the load as on a source (`materialize-unknown-key`). A persisted query that loads never refuses a build run.

**`#@ persist` with a key fails the load here too.** `#@ persist name="flights_by_carrier"` on a view, or `#@ persist freshness.window="6h"` on a named query, fails as `persist-retired-key`, and the message is the rewrite, `#(materialize) name="flights_by_carrier"`. Moved, the view or query builds exactly as before, under the same table and entity id. A bare `#@ persist` there fails the load too, as `persist-retired`.

### `#(materialize)` on a view or named query

`#(materialize)` on a view or a top-level `query:` declares the stored result there, carrying Publisher's keys. What a note does is decided by where it sits, not by which route spells it, so everything in the two sections above holds for it: what it answers, where it is stored, its table name, gates, the path report and the build plan's generated source.

```malloy
source: flights is duckdb.table('flights') extend {
  measure: flight_count is count()
  #(materialize) name="flights_by_carrier"
  view: by_carrier is { group_by: carrier; aggregate: flight_count }
}

#(materialize) freshness.window="6h"
query: top_carriers is flights -> { group_by: carrier; aggregate: flight_count; order_by: flight_count desc; limit: 10 }
```

- **Keys.** `name=`, `freshness.window=`, `freshness.fallback=` and `query_metadata.*`, as on a source. An unknown key is `materialize-unknown-key`, and a retired one (`partition=`, `sharing=`, `schedule=`) is `materialize-retired-key`.
- **Fails the publish and the load** (`materialize-view-invalid`, `materialize-query-invalid`): `inline=`, which lays a source's joins into its table; an incremental key (`refresh="incremental"`, `watermark=`, `merge_key=`, `lookback=`), since a result is rebuilt whole; an `@env.` reference; a value of the wrong shape; a `name=` that ends the way Publisher's own names do; and `#(materialize)` beside `#@ persist` on the same view or query. A note that does not parse is `materialize-view-unparseable` or `materialize-query-unparseable`.
- **`storage=` is refused** (`materialize-retired-key`): it is never rewritten into an extract here. To copy a view's or query's result into a managed database, write `#(extract) into="<connection>.<table>"` on it instead ([extracts.md](extracts.md)).
- **Not built, with a warning** (`materialize-view-not-built`, `materialize-query-not-built`, severity `warn`): the same cases as `persist-view-not-built` and `persist-query-not-built`, with the same reasons on the `refusedSources` record.

## Simulated materialization

Simulated materialization is an authoring mode for a local watch-mode server. For every package
watch mode mounts in place, it plans every materialized source, simulates its build, binds what the
build would produce and serves through the real router, over tables that are never created, with
rows coming back live. An author learns locally, before publishing, what each table would be, whether
each query would be answered from one, and what only the host can say. The design is
[materialization-dev-experience-design.md](materialization-dev-experience-design.md#step-2-simulated-materialization).
Start the server with `PUBLISHER_MATERIALIZE_SIMULATE=true` (or `--materialize-simulate`) and
`--watch-env <environment>`. A workspace `create-malloy-package` scaffolds does both: its `npm start`
and `reset` scripts carry `--materialize-simulate` beside `--watch-env`, and
`npm start -- --no-materialize-simulate` starts it without (see [scaffolding.md](scaffolding.md)). A source on a **direct connection** (DuckDB, Postgres,
BigQuery and the rest) is read with your own credentials. A source on a `publisher` proxy is planned
as the type of the host connection the proxy stands for (see **A proxy's remote type**
below), and its stats come from the host. Reading the host's DuckLake lake, and the facts only the
host's configuration decides, come later: those facts are `not_knowable_locally`.

**What a simulated build makes.** On each load, reload and save that compiles, the package's plan is
made as a run's is, in a load worker, and the run's instructions derived as an auto-run derives them, so each
table has its real content address and physical name (never a `preview_` name). Then, for each table,
everything a build makes but the data:

- **the build SQL**, rendered over the database tables the run would build before it;
- **the column schema**, from the build's own stored-type rules over the build SQL's output as the
  warehouse types it, read without running it: a database table as its `CREATE TABLE AS` would hold
  it. A column that is a plain copy of a warehouse column keeps that column's
  catalog type, modifier and all (`numeric(10,2)`). When the output cannot be described, the build
  source's declared output is used, and the `storedTypes` fact says `method: declared`;
- **the column contract**, from the real contract writer, with each string column's collation read
  off the build SQL without running it (`WHERE false`, or a BigQuery dry run), as a build's
  contract capture would record it;
- **the key checks** a build records on its contract, predicted (below);
- **a manifest entry** with `mode: "simulated"`, the real address and name, and `builtAt` and
  `dataAsOf` set to the simulated build's time. A simulated table never ages: a `freshness.window=` or
  `freshness.max=` never turns its routing off, however long the session, and its `freshnessState` is
  `fresh` with no `nextDueAt`.

Nothing is written: no table, no ledger row, no run record, no manifest commit. The reads are the
metadata reads a bind and a contract capture make, plus one aggregate per key check, on your own
connections. Every read is made over the build SQL with each stored upstream **inlined**, so a
chained table (a `#(materialize)` extension) is read in full, and no
read reaches a table at a name a build would write, neither the placeholder simulation never
creates nor a table an earlier local run left there. Each read is bounded (15 seconds, and 2
minutes for all of one package's), so a reload never holds a package's load on a slow warehouse; a
read that fails or runs out of time is logged by its code and its fact says `not_knowable_locally`.
A read that failed, never started because the package's 2 minutes were already spent, or ran out
of time when what was left of them was less than its 15 seconds, is not cached: the next save reads
it again, so a large package's tables are read over successive saves rather than never. A read that
had its full 15 seconds and ran out of time is cached as unread until
`reload_package`: asking again on every save would issue the same too-slow scan each time. When its
time is up a key count, a stats read or a native-type read is aborted where its driver takes the
signal (BigQuery); on Postgres and DuckDB the driver does not, so the statement is abandoned and
keeps running in the warehouse until it finishes. A describe and a collation read are abandoned on
every connector.
What did not read never reaches the contract as if it had: a database string column whose collation
read failed (it errored, ran out of time, or answered no judgment for that column) is recorded
`compare: none, compareFrom: unread`, as a build whose catalog read failed records it, and when the
native-type read fails after a describe the types are Malloy's guesses, said `method: declared`, and
never recorded gate-exact. BigQuery is the exception: a string recorded with no collation would read
as byte-wise there, so a string whose collation read failed is predicted `unknown`, which answers
live, and the read is asked again on the next save.
Which connectors are described is decided per dialect (`describesWithoutRunning`), never inferred
from another capability.

What is read, by connector:

| Connector                                               | Columns                                                                                                                                                             | Native types                                                                                                                                                      | Collations                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| ------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| DuckDB (and MotherDuck)                                 | `DESCRIBE` of the SELECT, planned, never run                                                                                                                        | the same `DESCRIBE`                                                                                                                                               | the instance's `default_collation` and `COLLATE` definitions                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| Postgres                                                | the row descriptor of a `LIMIT 0`                                                                                                                                   | `pg_typeof` of each column of an all-NULL row joined to the SELECT `WHERE false` (no modifier: `numeric`, not `numeric(10,2)`, unless the column is a plain copy) | `pg_collation_for` under `WHERE false`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| BigQuery                                                | a dry run                                                                                                                                                           | the dry run's schema, as Malloy reads it                                                                                                                          | a dry run of the build SQL: each column's collation as its result schema names it, as a build records it. A column reads `binary` only when every table the SQL reads lists no collated column in its dataset's `INFORMATION_SCHEMA`, and the destination dataset sets no default collation, which a build's column would take. A column the dry run does not settle, and every column through a `publisher` proxy, is unknown. The dry run bills nothing, but each `INFORMATION_SCHEMA` read is billed (10 MB minimum for each catalog view it reads); each dataset is read once per simulation |
| MySQL, Snowflake, Databricks, Trino, SQL Server, others | not described: their connector may run the statement (MySQL's `CREATE TEMPORARY TABLE … AS`) or create an object (a temporary view), so the declared output is used | the declared output's                                                                                                                                             | not read: `not_knowable_locally`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |

**Binding and serving.** The simulated entries bind as a run's manifest does. Every read of a
simulated table's columns (the bind's, a rebind from the catalog, a retry's) answers its prediction,
so the bind holds each table to its contract as it would a built one, and the served copy re-roots
onto the placeholder tables. A query routed to a simulated table is answered from live: the routed
SQL is prepared, never run, and the query is governed again on the author's own source, with the
same gates as live, and run there. It is not a failure: no warning, no failure metric, and no drift
report. `servedFrom` stays the routed answer's, so it names the tier that would have answered:
**a consumer that tells a stored hit from a live answer must read `mode` and `measuredOn`**, never
`servedFrom` alone. An index query on a source whose table is simulated is refused
(`INDEX_SOURCE_UNBUILT`), as it is when no table is built, since none exists.

| Where                                                          | What says it is simulated                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| -------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| The path report                                                | `path.servedBy.mode: "simulated"`, `measuredOn: "live"`, and, in the full response only, `tableSql`, the SQL that would have read the table                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| The materialization summary, `/status` digest and status entry | `mode: "simulated"`; each item's `table` and `builtAt` facts are `predicted`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| The access record                                              | `mode: "simulated"` and `path.servedBy.mode`/`measuredOn` (never the SQL)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| Query metrics                                                  | `malloy.materialization.mode: simulated`, with no `served_from`, so a dashboard of stored hits never counts one (the query's span also says `malloy.model.query.measured_on: live`). No route metric (`publisher_query_route_total`, `publisher_query_route_duration_ms`) counts a simulated query, and the simulated build and its bind record no eligibility refusal, key check, bind or served-copy outcome, since none of its tables exists; the models they compile are counted (`publisher_model_compiles_total`), since that CPU is spent; once they finish, `publisher_materialization_simulation_reads_total` counts the warehouse reads the simulation made |

`path.servedBy.tableSql` and `measuredOn` are given in every mode, `tableSql` only in the full
response, beside the result's own `sql` (a `compactJson` response stays SQL-free): on a server that builds, a stored
answer is `measuredOn: "table"` and one that fell back to live `measuredOn: "live"`. A latency or cost
measured on `live` is never the table's.

**Facts.** Each summary item's `facts` say what a built table would supply, each with `basis`
(`exact`, `predicted` or `not_knowable_locally`), `method`, and a `band` where approximate:

| Fact                                            | Basis                       | How                                                                                                                                                                                                            |
| ----------------------------------------------- | --------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `storedTypes`                                   | `predicted`                 | the stored-type rules over the described build SQL (`method: described`), or the declared output (`declared`)                                                                                                  |
| `collation`                                     | `exact`                     | read off the build SQL (`build_sql`); a column whose read did not answer, and every column on a dialect whose collations are not read (Snowflake, MySQL, Trino, ...), is a second fact, `not_knowable_locally` |
| `rowCount`, `bytes`                             | `predicted`, an upper bound | the table stats of the tables the build reads, summed; `not_knowable_locally` when it reads none Publisher can name (inline SQL)                                                                               |
| `keyUniqueness`                                 | `predicted`                 | one aggregate per key check (`aggregate`); `not_knowable_locally` when it failed or ran out of time                                                                                                            |
| `buildCost`                                     | `predicted`, an upper bound | the bytes the build reads                                                                                                                                                                                      |
| `reuse`                                         | `predicted`                 | the content address: no host table is visible locally, so a rebuild                                                                                                                                            |
| `freshness`, `limits`, `sameCatalog`, `managed` | `not_knowable_locally`      | they depend on the host's build times, limits and connection configs                                                                                                                                           |

**The facts are package metadata.** Row counts, bytes, key verdicts and stored types describe the
package's tables, as a summary and `/status` do; no row-level gate applies to them, any more than
to the rest of the summary. Like every surface, they are for a caller behind the gateway that may
read the package ([the operating model](security-posture.md#operating-model-a-microservice-behind-your-gateway)).

**Key checks are predicted, and only counts come back.** A served copy's pair leaves, and rollups
whose join reads need a key unique, read verdicts only a build records. Simulation predicts each
check a build of the table would run (a rollup's own key, its grain joins' keys, the query sources'
keys, a pair table's leaf keys) by one aggregate over that check's own input: `SELECT COUNT(*)` of
the rows the check finds, never a row it finds, so each check keeps its own rule for a NULL key. The
verdicts are recorded on the predicted contract, so the bind reads them (the primary key and its
column) as it reads a build's.

**A table a run would refuse is not predicted.** Simulation walks the tables in the run's build
order and makes the run's own decisions, with the run's functions, for each:

- a build over a pair table (a persisted view, named query or `#(materialize)` source, an extension
  table) relies on the pair table's leaf key check; when the predicted check fails or records no
  result, the table is left out (`pair_leaf`);
- a `#(materialize)` table's inlined `join_one` must match at most one row, its key types must
  compare exactly and its string keys under one collation; the run's own check is made, with each
  check's rows counted rather than read, and a table it fails is left out (`inline_join`). It checks
  the joined source as compiled, even where a run whose build reads the joined source's stored table
  checks that table. A failed key-type read or collation read refuses the table, as it fails a run.
  A row count that fails or runs out of time leaves the table predicted, its verdict not knowable
  locally; that includes a count that fails on an error the run would fail on too, such as one in
  the check's SQL;
- the build SQL is rendered strictly over the tables predicted before it, as a run renders over the
  tables it built, so a table whose build reads an upstream that was left out is left out too
  (`upstream_not_built`), and a chain loses every table past the first refusal. An upstream counts
  only when the table's build reads its table: a join declared on a stored source for its
  readers, which its build never reads, refuses nothing;
- a table whose build would not render for any other reason is left out (`render`).

A table left out is answered live, and the server logs it at `info` with its step and its source,
and the upstream it was left out for when there is one (`pair_leaf` and `upstream_not_built`).

**Watch mode.** A save that compiles re-runs the plan, the simulated build and the bind. A save that
does not compile keeps the previous simulation serving, and the package is `stale: true` until a
save compiles. Only packages watch mode mounts in place are simulated (one with a
`manifestLocation` serves live, as its `simulation-manifest-bound` warning says), and only the first watched
environment recompiles on a save; a second is simulated at load and on `reload_package`. A
published version plans as it does without simulation, and binds nothing. What simulation reads of
the warehouse (column metadata, collations, stats, key counts) is cached in memory by table address,
so a save reads only new tables; `reload_package` clears it, which is when a warehouse schema or
permission change is seen, as it is for models.

**Known gaps.**

- **Denials.** The live answer is held to live's ceiling, since the served copy no longer answers. So
  simulation can deny a query a served copy would answer. The live answer never bypasses a gate,
  since gates apply at the entry point, but such a denial is a prediction the host may not repeat.
- **Build SQL is `unvalidated`.** It is compiled and planned, never run, so a warehouse-side failure
  (a permission, a dialect gap, a statement limit) first shows in a real build.

**The setting is a variable or a flag only.** A config file can travel between servers, so the file
cannot turn it on: `materialize.simulate` in `publisher.config.json` is ignored, with a warning.
It is off by default and the Docker image never sets it, which is what keeps it off hosted workers;
only a scaffolded workspace's `npm start` turns it on.

**Startup refuses** (`PUBLISHER_INIT_FAILED`, a non-zero exit, before anything binds) a server with
simulation on and `frozenConfig` on, since a frozen server cannot be authored, or with no watched
environment (`--watch-env <environment>`), since simulation authors the packages watch mode mounts in
place. Once the environments load, and before the server reports ready, every watched environment
must have loaded, from the config or the database (one created over the API), and watch mode must
start for the first; otherwise the server prints `PUBLISHER_INIT_FAILED`, never `PUBLISHER_READY`,
naming each environment that did not load, and exits non-zero.

**While it is on, every materialization write answers 409 `SIMULATION_ACTIVE`,** on every package of
the server, watched or not. A real build means restarting with `--no-materialize-simulate`. Refused:

| Write                                                                                                                          | Where                                                                                                                                                                                                                                                         |
| ------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Create or stop a materialization                                                                                               | `POST …/packages/{pkg}/materializations`, the CLI, and the scheduler; `POST …/materializations/{id}?action=cancel`                                                                                                                                            |
| Delete a materialization; drop a materialized table                                                                            | `DELETE …/materializations/{id}`; `DELETE …/connections/{conn}/materializedTables/{table}`                                                                                                                                                                    |
| Every admin catalog write                                                                                                      | the admin API's catalog, schema, table, load and snapshot writes                                                                                                                                                                                              |
| Delete or archive a version; delete a package that has versions, run records or incremental-ledger rows; delete an environment | `DELETE …/versions/{v}`, `PATCH …/versions/{v}` archiving it; `DELETE …/packages/{pkg}`; `DELETE /api/v0/environments/{env}`                                                                                                                                  |
| Publish a version whose id a deleted version left run records under                                                            | `POST …/environments/{env}/packages`                                                                                                                                                                                                                          |
| Change watch mode at runtime                                                                                                   | `PUT` and `DELETE /api/v0/watch-mode` on the admin API                                                                                                                                                                                                        |
| Bind a manifest                                                                                                                | `PATCH …/packages/{pkg}` or `POST …/environments/{env}/packages` (a publish or an install) with a `manifestLocation`; `PUT …/versions/{v}/manifest`. A reload re-applies the manifest a package already names, which binds nothing here, so it is not refused |

The deletes are refused because each hands tables to the reclaimer, which is skipped, or removes the
records naming them. So is the publish: it would clear the records a deleted version of the same id
left for its reclaim. A package with no run records and no incremental-ledger rows still deletes, and
a publish that clears nothing still publishes. Writes to the
author's own connection, such as `POST …/connections/{conn}/sqlTemporaryTable`, still work.

**Nothing runs in the background, and nothing real is bound.** The scheduler does not start, even with
`PUBLISHER_MATERIALIZATION_SCHEDULER_ENABLED` on, and the reclaimer is skipped, at startup and on every
occasion, and the boot sweep that marks an earlier server's unsettled runs `FAILED` does not run. No
host manifest is bound and no table this server's run store records is rebound, so an
earlier local run's tables never serve beside simulated ones. A package or version with a
`manifestLocation` (in its `publisher.json` or on its version row) loads serving live with a
`simulation-manifest-bound` warning; its manifest is never fetched.

**A host's lake as a destination entry.** Under simulation a `storageDestinations` entry of type
`publisher` (a proxy to another Publisher's connection, which needs `PUBLISHER_ALLOW_PROXY_CONNECTIONS`)
is accepted, for the coming simulation to read the host's existing tables from. No lookup of a
destination by name finds it, so nothing builds into it, drops from it or queries through it. Without
simulation it is rejected, as before.

**A proxy's remote type.** Every `publisher` proxy under `connections` is now recorded with the type
of the connection it proxies (`duckdb`, `ducklake`, `postgres`, ...), read from its remote's
`getConnection` answer. Planning against a host needs the type: the proxy's dialect is the remote's,
and a dialect does not tell DuckDB from DuckLake. Under simulation, an unversioned package plans a
source on a proxy as that type. A proxy whose host named no type is refused as a proxy. Its
simulated stats are the host's (`method: "host"`), except for a table named without a schema on a
host other than DuckLake: the host would read a bare name in a schema this server does not know, so
that table's catalog is read through the proxy instead. A BigQuery source's string collations are
read from the host too, from its `include=collations` answer. No catalog SQL goes through the proxy, which a host may refuse. A table the
host does not answer for (`host_unreachable`), or answers that a read of its own failed
(`host_read_failed`), is read again on the next save. The host does not say why a read of its own
failed, so an account refused BigQuery's `tables.get`, which a later read does not clear, is
labeled `host_read_failed` too. One it answers for without proving each string's collation
(`host_table_unread`, settled until a reload) is not read again. That includes a table with too many
fields for the host to read their collations, and an answer whose column list the proxy cut (past
10,000 columns and fields) or held a column it could not relay. Either way the table is
unread, and its string reads answer live. The answer proves a table only when it says `relationKind: "table"` and
`collationRead: "information_schema"`: a BigQuery view's columns can read as binary over a collated column, a
table the host could read only from its own metadata (`table_metadata`) is not proved as a catalog read proves it, and a host on
an earlier release says neither. So until the host runs the release that added these fields, every
BigQuery table behind a proxy answers live. A `STRUCT` column, or an array of one, is proved by its
fields: the host lists each by dotted path with its own collation, and the table is proved only when
a field is listed for every `STRING` the column's type holds.

A `publisher` destination entry's type is not
recorded yet: no destination connection is built for it, so the coming simulation reads the lake's
type itself.

## Standalone vs. hosted (control-plane) deployments

The same package definition behaves differently depending on who drives materialization. Honest divergences to be aware of:

- **Who refreshes.** Standalone: the opt-in scheduler above. Hosted: the control plane drives refresh; the standalone scheduler stays off and skips control-plane-driven packages.
- **Tables-only vs. two-phase.** A standalone fire is a single-phase build that materializes sources into **tables**. A hosted deployment runs a two-phase job — tables, then a second pass over indexed dimensions — so index behavior is a hosted-only concern and can't be exercised locally.
- **Per-version tables.** Both build them. Standalone, an auto-run of a `scope: "version"` package builds each version into tables of its own, named with the version (`<package>__<file>__<source>__v1_2_0__p<8 hex>`, or a `name=` prefix in its place), reuses only that version's earlier runs, and reclaims them when the version is archived ([package versions](package-versions.md#materializations), [readable table names](#readable-table-names)). Hosted, the control plane assigns each version's build targets in its instructions.
- **Incremental refresh.** Available to both, with the same declarations and the same delta. Standalone, the scheduler drives it; hosted, the control plane does, subject to the three host responsibilities in [Driving it from a control plane](#driving-it-from-a-control-plane) — a stable physical name per incremental source, `reseed` rather than `forceRefresh` to ask for a rebuild, and the boundary read back from each manifest entry.
- **Who owns the boundary.** The committed manifest does: the publisher keeps no ledger of its own (from 0.27.0). Standalone, a run reads it from the newest manifest entry the package's runs committed for the table ([where the boundary comes from](#where-the-boundary-comes-from)). A hosted deployment that spreads one package's refreshes over several workers can instead hold the boundary itself and echo it back on the instructions ([Supplying the ledger yourself](#supplying-the-ledger-yourself)), because a worker that echoes nothing reads the manifest bound on it, which may lag another worker's newest run. The publisher still derives every boundary and still validates every one it is handed.
- **Physical-table GC.** What a delete drops depends on what is deleted:
  - **A materialization:** its record only, never a table.
  - **A package, its last version, or an environment:** first every table the package's auto-runs built, then the records. A delete that cannot finish answers 503 `DELETE_INCOMPLETE` ([Delete a version](package-versions.md#delete-a-version)).
  - **A version, or archiving it:** the tables that are the version's own (`scope: "version"`).

  A delete keeps, and logs, a table another run or a loaded copy still uses, one another package has marked, one on a connection that is no longer configured, and a table at an author's `name=` that does not carry this package's mark for the place it is in ([Whose table it is](#whose-table-it-is)). A table a host's instructed run built is always kept. A kept table is its owner's to drop: through the drop routes where they accept it, else in the database.

  The drop routes check this server's runs, loaded copies and registered manifests (a version that is not loaded included); the host still checks the other replicas, and deletes or rebinds a version (or, for a storage destination's table, archives it) before it drops the tables that version's manifest names. An auto-run that a package's delete or unload aborts drops the tables its builds wrote before it settles, Publisher-named ones only, so a retire leaves no table that no record names. It keeps a table at an author's `name=` (it may have stood before the run), one any other committed run of the package, of any version, names, and one another package has marked since.

## What each dialect is known to do

Publisher decides what it may build, refresh and serve on a warehouse by one table of capabilities per Malloy dialect (`packages/server/src/service/materialization/domain/dialect.ts`); a dialect the table does not name gets every capability's safe value, so whatever asks refuses, rebuilds in full or answers live. A cell that claims more than its safe value is backed by evidence: a conformance probe that runs the real engine in CI (**bold**), or a note that it is taken on trust (ending in `?`, unverified). Plain cells are at their safe value. The table below is generated from the evidence file (`domain/dialect_evidence.ts`) and checked by its spec, so it cannot drift.

<!-- dialect-evidence:begin (generated by dialect_evidence.spec.ts) -->

| Capability                      | `duckdb`             | `postgres`         | `standardsql` | `snowflake`      | `databricks` | `trino` | `presto` | `mysql` | `sqlserver` |
| ------------------------------- | -------------------- | ------------------ | ------------- | ---------------- | ------------ | ------- | -------- | ------- | ----------- |
| `answersInexactLive`            | no                   | **yes**            | no            | no               | no           | no      | no       | no      | no          |
| `bigIntegerSumCast`             | **`HUGEINT`**        | none               | none          | none             | none         | none    | none     | none    | none        |
| `bigIntegerSumType`             | **`DECIMAL(38,0)`**  | **`numeric`**      | none          | none             | none         | none    | none     | none    | none        |
| `binary64Types`                 | **2 types**          | **1 type**         | none          | 6 types?         | none         | none    | none     | none    | none        |
| `bytewiseStringCompare`         | yes?                 | yes?               | yes?          | yes?             | no           | no      | no       | no      | no          |
| `caseBlindColumnNames`          | **yes**              | no                 | yes?          | no               | yes?         | yes?    | yes?     | yes?    | yes?        |
| `caseSensitiveCollationNames`   | no                   | **yes**            | no            | no               | no           | no      | no       | no      | no          |
| `castsToIntegerType`            | **yes**              | **yes**            | yes?          | yes?             | yes?         | **yes** | yes?     | **no**  | yes?        |
| `catalogHidesTables`            | no                   | no                 | no            | yes?             | no           | no      | no       | **yes** | no          |
| `containerCatalog`              | **`duckdb_schemas`** | **`pg_namespace`** | `dataset`?    | `schemata`?      | none         | none    | none     | none    | none        |
| `decodedTablePath`              | **yes**              | **yes**            | yes?          | yes?             | no           | no      | no       | no      | no          |
| `describesWithoutRunning`       | yes?                 | yes?               | yes?          | no               | no           | no      | no       | no      | no          |
| `driverKeepsBigIntegers`        | **yes**              | no                 | no            | no               | no           | no      | no       | no      | no          |
| `foldsTableNameCase`            | **yes**              | no                 | no            | no               | yes?         | **yes** | yes?     | no      | yes?        |
| `incrementalSourceRange`        | **yes**              | **yes**            | yes?          | yes?             | no           | no      | no       | no      | no          |
| `incrementalTargetDml`          | **yes**              | **yes**            | yes?          | yes?             | no           | no      | no       | no      | no          |
| `leafBudget`                    | **120**              | **50**             | 120?          | 120?             | 120?         | 50      | 50       | 50      | 115?        |
| `liveRoundsBigIntegersMeasured` | no                   | **yes**            | no            | no               | no           | no      | no       | no      | no          |
| `liveWritesFloat4Shortest`      | no                   | **yes**            | no            | no               | no           | no      | no       | no      | no          |
| `merge`                         | **yes**              | **yes**            | yes?          | yes?             | no           | no      | no       | no      | no          |
| `mergeGatedByServerVersion`     | no                   | **yes**            | no            | no               | no           | no      | no       | no      | no          |
| `mixedBigintKeys`               | **yes**              | no                 | no            | no               | no           | no      | no       | no      | no          |
| `naiveWatermarkExact`           | yes?                 | yes?               | yes?          | yes?             | yes?         | no      | no       | **yes** | yes?        |
| `needsQualifiedTable`           | no                   | no                 | yes?          | no               | no           | no      | no       | no      | no          |
| `nestedColumns`                 | **yes**              | no                 | yes?          | no               | no           | no      | no       | no      | no          |
| `onlyBigIntegerType`            | none                 | none               | `INT64`?      | none             | none         | none    | none     | none    | none        |
| `passthroughNumericAsDouble`    | no                   | **yes**            | no            | no               | no           | no      | no       | no      | no          |
| `realColumns`                   | `read`?              | `read`?            | `read`?       | `text_unproved`? | none         | none    | none     | none    | none        |
| `relationProbe`                 | **yes**              | **yes**            | yes?          | yes?             | yes?         | **yes** | no       | no      | yes?        |
| `renamesCaseFoldedColumn`       | **yes**              | no                 | no            | no               | no           | no      | no       | no      | no          |
| `stringCollation`               | **`instance`**       | **`column`**       | `dataset`?    | none             | none         | none    | none     | none    | none        |
| `tableOwnership`                | **yes**              | **yes**            | yes?          | yes?             | yes?         | **yes** | yes?     | **yes** | yes?        |
| `transactionalSwap`             | **yes**              | **yes**            | no            | no               | no           | no      | no       | no      | no          |
| `ungroupableTypes`              | none                 | **11 types**       | 4 types?      | none             | none         | none    | none     | none    | none        |
| `unprovenKeyGrouping`           | none                 | none               | none          | 1 type?          | none         | none    | none     | none    | none        |
| `utcSessions`                   | **yes**              | no                 | no            | no               | no           | no      | no       | no      | no          |

<!-- dialect-evidence:end -->

## Attribute a build's cost

`queryMetadata` at the `publisher.json` root (and the per-source `#(materialize) query_metadata.*`) tags every statement a build issues — the staging CTAS, the swap, the rename — and every statement a _query_ against the source issues, so the backend's own reporting can attribute both. Separating build cost from query traffic is the context layer's job, not the declaration's: publisher adds `class=materialize` plus the package, source, trigger and run id to a build, and `class=interactive` with none of those to a served query. It sits at the root because it declares what the source is, not only how it is built; its old home, `materialization.queryMetadata`, still works and is deprecated. See [query-metadata.md](query-metadata.md).

## Tune for cost and performance

The materialization history (`list` + `get` above) records per-run timings and how many sources were built vs. reused — enough to decide what to persist, what to stop persisting, and how to schedule it. The [materialization tuning guide](../skills/malloy-materialization/reference/tuning.md) walks an agent through reading those signals and proposing (recommendations-only) changes.

On Postgres, each bind of a package with stored tables asks the warehouse how its sources compare strings. A query asks nothing ([what it costs](#access_filter-gated-sources-and-materialization)).

## Pre-aggregation

`#(materialize)` stores a source you wrote. [Pre-aggregation](preaggregation.md) stores a rollup Publisher derives for you: annotate a measure with a grain, and covered queries read a small pre-grouped table instead of the base, with no change to the queries themselves. Rollups appear in the same build plan (as `origin: "rollup"`) and build through the same manifest and scheduler described above.

A query on another source that reads a rollup's measures through a join, or a query on an extension of the rollup's source, is answered live ([Pre-aggregation](preaggregation.md) says what a rollup answers).

**A rollup over a caller-scoped source is refused**, with the reason every mechanism gives the same case: `reads_given` when its build reads the given, `given_where_over_unstored_field` for the source's own `where:` over a field the grain drops, and `inherited_where_with_given` for one it inherits.
A rollup is stored pre-grouped, so the only term it can apply per caller is the source's own given-reading `where:` over grain dimensions, which [Pre-aggregation](preaggregation.md) serves; any other given its build reads would hold one caller's aggregate and serve it to everyone.
