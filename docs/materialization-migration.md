<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Moving from v1 materialization to `#(materialize)` and `#(rollup)`

> **Always on.** `#(materialize)` and `#(rollup)` are materialization v2's annotations, and
> every server reads them. A `#(materialize)`
> source is built in, and served from, its own warehouse.
> **Required for `#@ persist` with a key.** A `#@ persist` line that writes one of Publisher's keys
> (`name=`, `refresh=`, `freshness.*`, `watermark=`, `merge_key=`, `lookback=`, `query_metadata`) on a
> view or a named query fails the publish and the load as `persist-retired-key`. On a source it
> builds and serves, with a `deprecated-persist-keys` warning: since 0.25.0 `#@ persist` on a source,
> bare or keyed, is read as `#(materialize)` ([Upgrading to 0.25.0](#upgrading-to-0250-persist-on-a-source-is-materialize)).
> Either message prints the `#(materialize)` line to write instead. A bare `#@ persist` on a source,
> a view or a named query is deprecated too: it builds and serves as before, warns `deprecated-persist`,
> and 0.28.0 fails the load. `#@ -persist` keeps working.

This page is the recipe for moving a package from v1 materialization (`#@ persist`, and the
retired `#@ preaggregate`) to v2. It maps each v1 spelling to its v2 spelling, with before and after Malloy,
and says what changes, what stays the same, and how to check the result. Each section says whether
the v2 form works on `main` today. "Works" means it was checked against `main`: a package loaded,
built in its own warehouse, served with `via: "served_copy"`, and queried, with each answer
compared to live.

## At a glance

| v1 spelling | v2 spelling | On `main` today |
| --- | --- | --- |
| `#@ persist name="t"` on a source | [`#(materialize) name="t"`](#database-build-into-the-sources-own-warehouse) | Read as that line since 0.25.0, with a `deprecated-persist-keys` warning; nothing rebuilds on upgrade ([Upgrading to 0.25.0](#upgrading-to-0250-persist-on-a-source-is-materialize)) |
| `storage="lake"` on a source, view or named query | [`#(materialize)` in the warehouse, or `#(extract)` for a copy in a lake](#storage-a-copy-in-a-lake) | On a source, rewritten into an extract at load, with a `storage-rewritten` warning; will fail the load in a future release. On a view or named query, fails the load (`materialize-retired-key`, `persist-retired-key`) with the `#(extract)` line to write |
| `#@ persist … refresh="incremental" watermark="col"` | [the same keys on `#(materialize)`](#incremental-refresh) | Read as that line since 0.25.0; on a source the v1 line warns (`deprecated-persist-keys`) |
| `#@ preaggregate grain=["a", "b"]` or `#(preaggregate)` on a measure | [`#(rollup) grain=["a", "b"]`](#preaggregate), one line per grain | Required: either spelling fails the load (`preaggregate-retired`) |
| `#@ persist name="t"` on a view or a named query | [`#(materialize) name="t"`](#persist-on-a-view) | Required: the v1 line fails the load (`persist-retired-key`) |
| A bare `#@ persist` on a source, view or named query | [`#(materialize)`](#persist-on-a-view) | Built and served as before, with a `deprecated-persist` warning; 0.28.0 fails the load |
| `#@ -persist` on a reader | [unchanged](#persist-opt-out) | Works |

<a id="upgrading-to-0250-persist-on-a-source-is-materialize"></a>

## Upgrading to 0.25.0: `#@ persist` on a source is `#(materialize)`

From 0.25.0, a `#@ persist` on a source, bare or keyed, is read as the `#(materialize)` line it
means: its own `#@` lines read together (a later `-key` clears an earlier key), without the
`persist` directive. Every `#(materialize)` rule applies to it: the plan entry (`origin`, `kind`
`materialize`), the refusals and warnings (`materialize-not-built`, `materialize-invalid` and the
rest), the readable table name, freshness, `query_metadata`, the served copy and the schedule. A
keyed line still warns `deprecated-persist-keys`, and does not fail the load until 0.28.0. A source that carries
both `#@ persist` and `#(materialize)` still fails the load (`materialize-invalid`). A `#@ persist`
with `storage=` is not read this way: it is rewritten at load into an extract, answered only from
its copy, never live. `#@ persist` on a view or a named query is unchanged in 0.25.0. From 0.27.0
every positive `#@ persist`, on a source, a view or a named query, warns `deprecated-persist`, and
0.28.0 fails the load ([what is deprecated, and when](#what-is-deprecated-and-when)).

**Nothing rebuilds.** A query-shaped `#@ persist` source stores its query's output, as its table
always held it, and the dimensions its `extend` block adds are computed when it is read. Its build is
the source itself, so its table keeps its content address: a bound table keeps serving, and an
incremental source does not seed again. Moving the line to `#(materialize)` rebuilds the source once,
since `#(materialize)` also stores the `extend` block's dimensions. One exception: a source that shares its build (the same build SQL, another `name=`) with a source now refused or left unplanned (a keyed extension that inherits a given-reading `where:`, a source its file's export list leaves out, one under a dot-directory) moves to its own address and rebuilds once, with the same answers: a source with no table is no member of its build's name fold.

**Nothing is answered live that was served from its table, with one exception.** A stored source
whose trailing `extend` writes `rename:` is served from its table, as before. The exception is an
extension that inherits a given-reading `where:` in one bare `#@ persist` statement: it is now
refused and answered live (see "What is now refused alone", below).

**What is now refused at load:** two `#@ persist` sources that write the same `name=` on one
connection (`materialization-table-collision`), as two `#(materialize)` sources always were: each
build would overwrite the other's table. Such a package was already refused at publish; give each
source its own `name=`.

**What is now refused alone, and answered live:** in one bare `#@ persist` statement that declares a
source and an extension inheriting its given-reading `where:` (`#@ persist source: m1 is (…) extend
{ where: … } m2 is m1 extend { … }`), the extension was planned at the source's address and served
from its table. It is now refused (`inherited_where_with_given`, a `materialize-not-built` warning)
and answered live, with the same answers. The source keeps its address.

**A stored source must be exported by its file.** A model file with an `export { … }` list that
leaves out one of its own stored sources does not plan it: the build Publisher generates imports
the source from its file, as any importer does. The source is refused (`generated_build_failed`,
"its file's `export { … }` list leaves it out") and answered live, and so is an extension built
over it; 0.24.x planned a `#@ persist` one. Add the source to the list to store it.

**A stored source under a dot-directory is not planned.** A file under a dot-directory
(`.shared/base.malloy`) is in no model list, so a stored source declared there, under either
spelling, is not planned: a model that reaches it warns `materialize-not-built` ("its file is
under a dot-directory"), the build plan lists it in `refusedSources` (reason `dot_directory`), and
it is answered live. Nothing is built over it: an extension, persisted
view, named query or rollup over it is refused (`upstream_table_unusable`) and answered live, however
many files are between; a query-shaped source over it is built from the warehouse. 0.24.x
planned a `#@ persist` one. Only the planning is dropped: its lines are validated as a model's own
are, so a deprecated key or an unparseable line is reported, and a malformed one (both annotations on
one source, an invalid key) fails the load. Move the file out of the dot-directory to store the
source.

**What now loads or builds that did not:**

- **A table-shaped source** (a filtered pass-through, a table with added fields, a source with a
  reference join): it failed the load as `persist-not-materializable` and now builds, as
  `#(materialize)` stores a source as written. The `persist-not-materializable` code is removed. To
  store a join's columns in the table, write `#(materialize) inline=[…]`: `inline=` is not a key
  `#@ persist` reads, and on it the load fails (`persist-unknown-key`), as before 0.25.0.
- **A `#(materialize)` source over a `#@ persist` source with a given-reading `where:` of its own,
  or one that needs its hidden fields:** a build copy no longer declares the upstream a second time,
  so the term is left out of the build and applied at read, as over a `#(materialize)` upstream. A
  query-shaped `#@ persist` extension of another is its own build from the warehouse, as before; a
  table-shaped one (an extension of a stored `t extend { … }` source, with its own `#@ persist`) is
  read as `#(materialize)` and built over its parent's stored table, so a refresh reads that snapshot.
- **A `#(materialize)` query over a `#@ persist` source** reads that source's table (unless that
  source's `where:` holds a current-time upper bound its build leaves out: then the query is built
  from the warehouse).
- **A `#@ persist` source whose `#@ persist` extension inherits its given-reading `where:`**,
  when the two do not write two different `name=`s (both bare, a keyed source with a bare
  extension, or one `name=` on both): both were refused; now the source builds, its `where:`
  applied at read, and only the extension is refused (`inherited_where_with_given`). With a
  different `name=` on each, the source kept its table, and now moves to its own address and
  rebuilds once.
- **A rollup on an extension of a stored source that declares its own gate** is planned over the
  base's table with its gate applied at read, as over a `#(materialize)` base.

**What builds the same:** a query over a `#@ persist` source (`monthly is daily -> { … }`) reads
`daily`'s table, as before, whichever annotation `monthly` carries: `daily`'s table is its own
query output, so its build is the source itself and its address does not move. One exception
is a `daily` whose `where:` holds a current-time upper bound its build leaves out (such a source was
refused before 0.25.0): `monthly` would consume rows that bound excludes, so it is built from the
warehouse. A `daily` whose `where:` reads a given is not read either: one shared table cannot serve
every caller, so `monthly` is refused (`reads_given`) and answered live. A source between them that
opts out with `#@ -persist`, and everything built on it, is built from the warehouse. So is a query over a refinement written in the query's own statement
(`monthly is daily extend { join_one: … } -> { … }`): it names no source over `daily`, so it reads
none of the stored tables its statement reaches and recomputes them (on 0.24.x it read them). Name
the refinement as a source (`source: daily_x is daily extend { … }`, then
`monthly is daily_x -> { … }`) for the query to read `daily`'s table. A persisted view,
named query or rollup over stored sources, joined or in another file, reads their tables when the
downstream's model imports each stored source's declaring file itself. A base reached through
another file's import (`m.malloy` imports `b.malloy`, which extends `orders` from `a.malloy`) is
refused (`upstream_table_unusable`, "only through another file's import") and answered live,
under either spelling and however many files are between, never recomputed from the warehouse.
That is stricter than 0.24.x, which read a `#@ persist` `orders`' table through the files between
and built a rollup over a `#(materialize)` `orders` from its base's definition. To read the base's
table, have the downstream read the stored source through its own model's import of the source's
file: declare the refinement it reads in that model (`import { orders } from "a.malloy"`, then
`source: s is orders extend { … }`). Adding a direct import beside a refinement another file
defines does not rebind that refinement, so the downstream is still refused.
A rollup records as its upstreams only the stored sources its build SQL reads, so a joined
source none of its fields reads is not one (from 0.25.0, #2480).
An extension that writes its own `#@` line inherits its base's keys, as before.

## What is deprecated, and when

**Write new work in v2:** `#(materialize)` on a source, a view or a named query, and `#(rollup)` on
a measure. A `#@ persist` line with a Publisher key is retired: on a view or a named query it fails
the load as `persist-retired-key`, and on a source it warns `deprecated-persist-keys`. The message is the rewrite, `#@ persist name="t" freshness.window="24h"`
becoming `#(materialize) name="t" freshness.window="24h"`. A bare `#@ persist` is deprecated as
well: on a source, a view or a named query it warns `deprecated-persist`, is read as `#(materialize)`,
and 0.28.0 fails the load (`persist-retired`). `#@ -persist` is not deprecated: it is Malloy core's own opt-out, which Malloy's persistence documentation teaches, and
Publisher keeps honouring it under `#(materialize)` too ([below](#persist-opt-out)). One v1 form has
no future in v2:

| v1 form           | Why                                           | v2 form                            |
| ----------------- | --------------------------------------------- | ---------------------------------- |
| `#@ preaggregate` | Retired: fails the load (`preaggregate-retired`) | [`#(rollup)`](#preaggregate) |
| `#(preaggregate)` | `#(rollup)`'s former name, retired: fails the load (`preaggregate-retired`) | [`#(rollup)`](#preaggregate) |

## The recipe

1. **Run a server**, somewhere other than production.
2. **Find the v1 annotations.** `grep -rn -e '#@ *persist' -e '#@ *preaggregate' -e '#(preaggregate)' --include='*.malloy' .`
   lists them. Leave `#@ -persist` lines as they are; every `#@ persist` line must move. One with a
   key fails the load now on a view or a named query, and warns on a source; a bare one warns
   (`deprecated-persist`) anywhere. 0.28.0 fails the load for each.
3. **Rewrite each one** by the sections below. Move a source at a time if the package is large: v1
   and v2 annotations can sit in one package, and in one file.
4. **Preview the publish.** `POST /api/v0/environments/{env}/packages?dryRun=true` with
   `{"name": "<package>", "location": "<path>"}` loads the tree, runs every publish check and
   discards it. The answer's `warnings` carry each v2 problem by code ([below](#warnings-to-expect)),
   and `serveVerdicts` lists every source the package would materialize. A source missing from
   `serveVerdicts` will not be built, and its warning says why. A malformed `#(materialize)` or
   `#(rollup)` (an unknown key, a line that does not parse) fails the publish here, and would
   fail the load on a reload or restart too
   ([fails the load, or refused alone](materialization.md#fails-the-load-or-refused-alone)).
5. **Publish, then build.** The dry run discarded the tree, so a build now would build the package
   as installed. Publish the edited tree: the same `POST …/packages` without `dryRun`, with the
   `version` in its `publisher.json` bumped (new content under a published version answers 409
   `VERSION_CONFLICT`). In watch mode the edited files are the package: reload it instead
   (`GET …/packages/{pkg}?reload=true`). On a standalone server nothing builds on publish: run
   `malloy-pub materialize --environment <env> --package <pkg> --wait`, or
   `POST …/packages/{pkg}/materializations`. Both build the package's `latest`. Under
   `versionPromotion: "explicit"` a publish does not move `latest`, so they would build the old
   version. Promote it first (`PUT …/packages/{pkg}/latest` with `{"version": "<new version>"}`)
   and then build as above. Building the new version by id (`POST …/packages/{pkg}/materializations`
   with `{"versionId": "<new version>"}`; the CLI takes no version) works only when its tables are
   its own (`"materialization": { "scope": "version" }`) or a host names them (`buildInstructions`):
   under the default `scope: "package"` a version that is not `latest` is refused
   (`409 VERSION_NOT_LATEST`), since its versions share the package's tables.
   Expect every migrated source to build once, even with
   `name=` unchanged ([addresses](#addresses-what-moves-once)). An incremental source starts again
   from a full build. A source whose build cannot be generated or compiled is refused on its own
   (`materialize-not-built`), and the rest of the package still builds; an extension whose build
   does not compile over its parent's table is refused (`upstream_table_unusable`) and answers
   live, never built over the chain from the warehouse.
6. **Read the serve verdicts.** `GET …/packages/{pkg}/status` reports `serveVerdicts`. Each migrated
   source should read `serves`. `live` with reason `served_copy` means its table is built but no
   query will read it; its `notServedIn` names each model and its reasons, the same as the package's
   `served-copy-not-served` warnings. Read `notServedIn` on a `serves` verdict too: it names a model
   that answers the source live while another serves it.
7. **Read the path report.** Every query result carries `path`
   ([the path report](materialization.md#which-table-answered-a-query-the-path-report)). A
   `#(materialize)` answer reads `servedBy.kind: "materialized"` with `via: "served_copy"`, a
   `#(rollup)` answer reads `kind: "rollup"`, and a persisted view reads `kind: "view"`. A
   table that was tried and not used is in `considered` with its `reason` (and, for `NOT_SERVED`, a
   `code`).
8. **Compare served with live.** Add a scratch model file that declares one opted-out reader per
   migrated source, run the same query on the source and on its reader, and compare the rows:

   ```malloy
   import "orders.malloy"

   #@ -persist
   source: east_orders_live is east_orders extend {}
   ```

   `run: east_orders -> { group_by: category; aggregate: order_count }` should report
   `via: "served_copy"`, and the same query on `east_orders_live` should report
   `servedBy.kind: "live"` with the same rows. Declare the reader in a file: a `#@ -persist` source
   written in the query text itself is not opted out, and is answered from the table. Compare right
   after a full build, since an incremental table legitimately lags rows that arrive with an old
   watermark. Delete the scratch file when you are done.

### Warnings to expect

| Code | What it means | What to do |
| --- | --- | --- |
| `materialize-not-built` | Publisher cannot build this valid `#(materialize)` source; the message names why, and its record in the build plan's `refusedSources` carries the reason (a database BigQuery source with no dataset-qualified `name=`, a refused `inline=`, an incremental source on a dialect without a bounded range, and so on). Severity `warn`; it serves live. | Fix what it names. A `#@ persist` source is refused the same way, so keeping the v1 form does not build it; it still serves live. |
| `rollup-not-built` | Publisher cannot build this valid rollup (a read-only dialect, a table name another rollup holds, a base scoped by a given); the message names the base, the grain and why. Its measures serve live. Every rollup refused alone carries this code; the reason (`access_filter`, `time_zone`, `hidden_field` and the like) is on its record in the build plan's `refusedSources`. | Fix what it names. |
| `materialize-unknown-key`, `materialize-unparseable` | The line cannot be read as written. The publish and the load fail. | Fix the key or the quoting. |
| `materialize-retired-key` | The line carries a key that is no longer read, `partition=`. The publish and the load fail. | Remove the key. |
| `materialize-invalid` | A value is wrong as written: both `#(materialize)` and the source's own `#@ persist`, an `inline=` that is not a list of joins of the source, a carried key of the wrong shape, a list `watermark=` off an incremental pair table, an unsafe or reserved `name=`, an invalid incremental declaration. The publish and the load fail. | Fix the value it names. |
| `materialization-table-collision` | Two different sources' `name=` puts them on one table (a source with no `name=` takes a readable name of its own, so it never collides). The publish and the load fail. | Give each source its own `name=`. |
| `materialization-near-miss` | A misspelled route, such as `#(materialise)`. The publish and the load fail. | Fix the spelling. |
| `served-copy-not-served` | The table is built, but the served copy cannot answer from it; the message and the `reason` field name why. | See [a base with measures, views or joins](#a-base-with-measures-views-or-joins) and [known limitations](#known-limitations-you-may-hit). |
| `database-native-type-missing` | A database table is bound with no recorded warehouse type for a big-integer column (a table built before Publisher recorded them). On BigQuery the column is read as `INT64` and serves; elsewhere a query that reads it is answered live. | Run a full rebuild of the source; it records the types. |
| `table-kept` | A source's table was renamed or moved, and its old table is kept rather than dropped: it is at an author's exact `name=`, which Publisher never drops; in a storage destination that is no longer configured; or left in another place under the name the source is served under now, which may be the very table served. The newest run lists it in `metadata.keptTables`. | For an author's `name=`: once nothing reads it, check that no remaining run, of any version, names a table with that name in any place, then drop it yourself through its connection. For a destination no longer configured: if it was renamed rather than removed, the table may still be served under the new name, so check before dropping it. For a table left under the served name (`may_be_served`): it may be the table served now; check whether its place and the served one are one before doing anything with it. Publisher never drops it. To clear the warning, delete the runs that built it (a delete is record-only); the next auto-run stops listing it. On Snowflake and MySQL, where a run never takes a kept table as gone, that is also how to clear the warning for a table dropped by hand. See [the rename rule](materialization.md#the-rename-rule). |
| `materialize-pair-full-refresh` | An incremental pair table rebuilds in full on every refresh: a pair table has no delta, or its declaration is incomplete; the message names which. | Nothing, for the first; for the second, what the message names. |
| `persist-view-not-built` | A persisted view cannot be built. | See [persisted views](materialization.md#persisted-views-materialization-v2). |
| `storage-rewritten` | A `storage=` declaration on a source was rewritten into an extract, read only from its copy ([below](#storage-a-copy-in-a-lake)); or a rollup's `storage=` was dropped, and the rollup builds in its base's warehouse. `storage=` will fail the load in a future release. | Write the `#(extract)` the warning names, or drop `storage=`. |
| `storage-rewritten-key` | A key on a rewritten `storage=` declaration was translated into the form its extract reads (`merge_key="id"` into `merge_key=["id"]`, `queryMetadata` into `query_metadata`), or dropped (`freshness.fallback=` or another `freshness.*` key an extract does not read, or `query_metadata` an extract's bag cannot hold); every other key is carried or fails the load ([extracts.md](extracts.md#rewritten-storage-declarations)). | Write the key as the warning says, or remove it. |

A run can also refuse one source before writing anything, in the run's `failures` rather than as a
package warning: `table_owned_elsewhere` when its `name=` holds a table another package marked, or
one no run of this package wrote, and `table_ownership_unverified` when the holder cannot be read
([whose table it is](materialization.md#whose-table-it-is)). The source answers live; give it
another `name=`, or drop the other table if nothing needs it.

## What changes when you move

`#(materialize)` stores the source you put it on, as written: every dimension under its own name,
computed or not (its private and internal ones too), with the source's `where:` applied. v1 stores
whatever the `#@ persist` source's own query produces. The served copy then reads that table under
the source's own name, so its extensions, views, joins, named queries and importing files are
unchanged ([the served copy](materialization.md#the-served-copy-materialization-v2)).

- **No `##! experimental.persistence` in your file**, for either spelling. Publisher plans
  `#(materialize)` and `#@ persist` sources itself, through build sources it generates, so a file
  needs the flag for neither; a v1 file that carries it is planned the same, every address unchanged.
- **Both are served by the served copy.** A v1 `#@ persist` table is read by the served copy,
  exactly as its v2 spelling is. Moving to v2 changes what you write, not how the table is read.
- **An extension does not inherit `#(materialize)`.** Only the source whose own statement carries it
  is built. A source that extends or renames it is not a second table: it reads the materialized
  source's table through the served copy, as its own text says. To give an extension a table of its
  own, put `#(materialize)` on it too
  ([extension tables](materialization.md#the-served-copy-materialization-v2)).
- **One annotation per source.** A source that carries both `#(materialize)` and its own
  `#@ persist` fails the publish and the load, as `materialize-invalid`.
- **A valid declaration Publisher cannot build serves live, with a warning.** The package loads.
  The warning is `materialize-not-built`, severity `warn`, and it names the reason. A declaration
  that is wrong as written (below) is different: it fails the publish and the load.
- **`#(materialize)` takes only these keys:** `name`, `refresh`, `watermark`,
  `merge_key`, `freshness.*`, `query_metadata.*`, and `inline` (v2 only;
  [joins](#joins-reference-by-default-inline-to-store-them)). `storage=` is also read, and turns
  the source into an extract ([below](#storage-a-copy-in-a-lake)). Any other key, a misspelled `name=`
  for example, is malformed rather than a default table: the publish and the load fail with
  `materialize-unknown-key`, naming the key it was likely meant to be, on every load path, a
  package already published included. A `#(materialize)` line that does not parse (`name="t` with
  no closing quote) fails the same way, as `materialize-unparseable`. `partition=`, `sharing=` and
  `schedule=` are retired on both forms: on `#(materialize)` each is `materialize-retired-key` (on
  `#@ persist`, `persist-retired-key`), and the load fails until it is removed. `realization=` is
  retired on `#@ persist` too (`persist-retired-key`; every table is built by CREATE TABLE AS
  SELECT), and has no v2 form. A misspelled route, such as `#(materialise)`, fails the load as
  `materialization-near-miss`.

## What stays the same

- **Queries.** Callers name the same sources, fields and views, and get the same rows.
- **Building and refreshing.** The build plan, the manifest, `malloy-pub materialize`, `--reseed`,
  `--force-refresh`, the standalone scheduler and the package's `materialization` block in
  `publisher.json` (`schedule`, `freshness`, `scope`) work for `#(materialize)` sources as for v1
  ones. A `#(materialize)` source appears in the plan, the manifest, warnings and the path report
  under your source name; the generated build source never does.
- **Names.** `name=` follows the v1 rules: a plain identifier path, which may name a container
  (`name="analytics.order_summary"`). Keep the same `name=` when you move, and the first build after
  the move replaces the old table under the same name, since this package's own runs wrote it. Two
  sources may not resolve to one table, and a `name=` another package holds is refused
  ([whose table it is](materialization.md#whose-table-it-is)). Under `scope: "version"` the table
  keeps the name's schema or dataset and its last segment takes the version's suffix, and a
  host-orchestrated run writes the name the host assigns in that container, for v1 and v2 alike; no
  view is made at `name=`. Without `name=`, Publisher's own builds give the table its readable name
  (`sales__orders__east_orders__p<8 hex>`, [readable table names](materialization.md#readable-table-names)),
  for v1 and v2 alike. A
  source whose table name changes (a `name=` added, removed or changed) is rebuilt under the new
  name, never carried forward at the old one.
- **Freshness and `queryMetadata`** are copied onto the generated build source as written.

## Form by form

<a id="a-base-with-measures-views-or-joins"></a>

### A base with measures, views or joins

Take a materialized extension of `orders`:

```malloy
#(materialize) name="east_orders"
source: east_orders is orders extend {
  where: region = 'east'
}
```

When `orders` declares a measure, view or join, `east_orders` inherits fields its stored table does
not carry. The served copy writes `orders`' `extend` block again over the table, so the source is
still served from it, through its own file and every file that imports it, whether `east_orders`
names `orders` by its own name, under another name or through a selective import (`import { o is
orders } from …`), and when the base's block reads a name its own file imports (a join to an
imported source): the served copy imports that name itself. When the served copy cannot carry what
a base declares, it leaves the source as written: the table is built, the serve verdict reads
`live` with reason `served_copy`, the package warns `served-copy-not-served` ("This source
inherits fields … that its stored table does not carry"), and every query is answered live. Then
use either of these:

```malloy
// Keep the query shape: its output carries no measures,
// so declare the ones you need after it.
#(materialize) name="east_orders"
source: east_orders is orders -> { select: * } extend {
  where: region = 'east'
  measure: order_count is count()
}

// Or build over a base that declares no measures, views or joins.
source: orders_base is pg.table('public.orders') extend {
  primary_key: id
}

#(materialize) name="east_orders_b"
source: east_orders_b is orders_base extend {
  where: region = 'east'
  measure: order_count is count()
}
```

Or materialize the base as well: an extension of a `#(materialize)` source keeps its parent's
measures, views and joins, and has a table of its own
([extension tables](materialization.md#the-served-copy-materialization-v2)).

### Database: build into the source's own warehouse

**Works.** A `#(materialize)` source is built into its own warehouse, a managed DuckLake
connection's included, and the served copy answers it from that table on the source's own
connection (stored computed dimensions, `inline=`, private and internal fields, terms re-applied at
read, extension tables, gates). When a query is answered from the table, the path report's
`servedBy` carries `via: "served_copy"`. A column whose type the served copy cannot declare as
stored (a `timestamptz`, a `json` or driver-specific type, or a nest outside DuckDB) leaves that
source answered live. A v1 `#@ persist` is read by the served copy too.

```malloy
// v1
##! experimental.persistence
#@ persist name="order_summary"
source: order_summary is orders -> {
  group_by: category
  aggregate: total_revenue is amount.sum()
}

// v2
#(materialize) name="order_summary"
source: order_summary is orders -> {
  group_by: category
  aggregate: total_revenue is amount.sum()
}
```

`name=` is optional on a database `#(materialize)`. With it, the build writes only where nothing
else stands: a `name=` that holds a table no run of the package wrote (one of your own tables, or the
one the source reads) fails that source's build before anything is written. Without it, the table is
its readable name (`<package>__<file>__order_summary__p<hash>`), a name no table of yours
carries. On BigQuery a table needs a dataset, so a database `#(materialize)` there with no
dataset-qualified `name=` is not built (`materialize-not-built`).

A v1 `#@ persist` on a source declared only by refinement (`source: x is orders extend { … }`)
stores its root table's rows. `#(materialize)` on the same source stores the source's own rows, with
its `where:` already applied.

Both forms store the columns a source hides (`private:`, `internal:`) in the table, and the served
copy hides them again, so a measure over one is answered from the table on either. A v1 table
stores the hidden columns the source's query produces; a `#(materialize)` table stores every hidden
dimension under its own name, computed ones included. Either way the hidden values are at rest in
the table, readable by anyone with direct access to it, and never exposed through Publisher.

<a id="a-v1-source-with-name"></a>

### A v1 source with `name=`

Keep the `name=` when you move. An unversioned or `scope: "package"` package's table stays at that
name: the first build after the move rebuilds it once (the content address moves), in place, since
this package's own runs wrote it. The rows are the same and so is the table's name; only the entity
id is new (`#(materialize)` builds the source's columns from its query, so its build text differs from
`#@ persist`'s), and until that rebuild the source answers live. Under `scope: "version"`, the table keeps the name's schema or
dataset and its last segment takes the version's suffix, as in v1; a host-orchestrated build writes
the name the host assigns, in that container. In neither case is a view made at `name=`, so a reader
outside Malloy that needs one stable name reads it from an unversioned or `scope: "package"`
package. Dropping `name=` instead moves the source to its readable name: it is rebuilt there, and
the old table stays in place: deleting the runs that built it removes their records only, so drop
the table yourself through its connection once no remaining run, of any version, names a table with
that name in any place ([Dropping a run's tables](materialization.md#dropping-a-runs-tables)).

### A query-shaped source

**Works.** v2 stores the query's output rows, plus any dimension that the `extend`
after the query adds.

```malloy
// v1: stores region and total; big is computed on every read
#@ persist name="region_totals"
source: region_totals is orders -> {
  group_by: region
  aggregate: total is amount.sum()
} extend {
  dimension: big is total > 20
}

// v2: stores region, total and big
#(materialize) name="region_totals"
source: region_totals is orders -> {
  group_by: region
  aggregate: total is amount.sum()
} extend {
  dimension: big is total > 20
}
```

A query-shaped source with a bare `#@ persist` is also served through the served copy, as written,
but it warns (`deprecated-persist`), as one whose line carries a key does (`deprecated-persist-keys`):
move it to `#(materialize)` before 0.28.0, which fails the load. The move rebuilds it once.

<a id="incremental-refresh"></a>

### `refresh="incremental"`, `watermark=`, `merge_key=`

**Works.** The keys are copied onto the generated build source and checked by the
[same rules](materialization.md#incremental-refresh), including the dialect rule: the origin must be
Postgres, BigQuery or Snowflake, so a DuckDB source must say `refresh="full"`. A
[rolling window](#a-rolling-window-a-current-time-where) adds a delete below the moving cut-off to
each incremental refresh.

```malloy
// v1
##! experimental.persistence
#@ persist name="daily_orders" refresh="incremental" watermark="order_date"
source: daily_orders is orders -> {
  group_by: order_date
  aggregate: revenue is amount.sum()
}

// v2
#(materialize) name="daily_orders" refresh="incremental" watermark="order_date"
source: daily_orders is orders -> {
  group_by: order_date
  aggregate: revenue is amount.sum()
}
```

The first build after the move starts the table again from a full build. The address moved (see
[Addresses](#addresses-what-moves-once)), so the recorded boundary no longer applies.

v2 adds one form v1 has no equivalent for: a source that inlines a join_many (a pair table) names a
watermark on each side of the join as a list, `watermark=["updated_at", "lines.updated_at"]`. A pair
table has no delta, so each refresh rebuilds it in full
([joins](#joins-reference-by-default-inline-to-store-them)).

### Freshness and `query_metadata`

**Works.** Each is copied onto the generated build source as written. A per-source freshness window
appears in the build plan, and the served copy drops a stale table per query, as v1 does.

```malloy
// v1
#@ persist name="orders_all" freshness.window="24h" queryMetadata.team="ops"

// v2
#(materialize) name="orders_all" freshness.window="24h" query_metadata.team="ops"
```

`partition=` is not migrated: it is retired on both forms and fails the publish and the load. Remove it before
you move; the table is written unpartitioned, which costs scan time only.

### A `where:` that reads a given

**Works.** The given-reading term is left out of the build and applied at read
with each caller's value, as a v1 `#@ persist` source does when the term is in its
`extend`. v2 needs no query shape for it.

```malloy
// v1
##! experimental { persistence givens }
given: ORG_ID :: number is 1
#@ persist name="scoped"
source: scoped is orders -> { select: * } extend { where: org_id = $ORG_ID }

// v2
##! experimental { givens }
given: ORG_ID :: number is 1
#(materialize)
source: scoped is orders extend { where: org_id = $ORG_ID }
```

v2 goes further than v1 in one place: a dimension that reads a given is left out of the build and
computed at read. Both need the term or the dimension on the materialized source's own declaration,
which is all the served copy keeps. A given-reading `where:` or dimension the source inherits from a
base, in the same file or another, refuses the source (`materialize-not-built`, or
`inherited_where_with_given` for a v1 `#@ persist`), and it serves live under the term; move it onto
the materialized source itself to serve it from a table
([materialization.md](materialization.md#the-served-copy-materialization-v2)). A
`where:` that reads its given through a dimension (`where: is_mine`) is refused, as in v1.

### A rolling window: a current-time `where:`

**Works**, v2 only. A `where:` that keeps the last stretch of time (`ts >= now - 30 days`, on a timestamp) builds as
of the build and is re-applied at every read at the read's own clock. A window that keeps rows older
than a moving cut-off (`ts < now - 30 days`) is left out of the build, so the table holds every row,
and is re-applied at every read; a two-sided window builds its lower bound and leaves its upper bound
out. Other shapes that read `now` (an `or`, a bound `and`ed with another condition) leave the source
unbuilt, and it serves live. The rules are in
[materialization.md](materialization.md#the-served-copy-materialization-v2).

```malloy
#(materialize) refresh="full"
source: recent_orders is orders extend {
  where: updated_at >= now - 30 days
}
```

### Joins: reference by default, `inline=` to store them

**Works**, v2 only. A `#(materialize)` table holds the source's own rows, and its joins read the
joined source at query time, from that source's table when it is materialized there. A database
table shares its source's connection, so a join to another source on that connection stays one
query.

`inline=["j"]` on a join_one stores what reads through `j` as `j__<field>` columns, after checking
the join key is unique, and the served copy answers `j.<field>` from those columns with no join at
read. On a join_many it stores a pair table, one row per row of live's LEFT JOIN, and the served
copy answers child and mixed queries from it; a query that reads no field of the join skips it
(`COUNT_SEMANTICS`). A path of join_manys (`inline=["items.options"]`) stores one pair table, and
more than one join_many (`inline=["items", "payments"]`) stores one table in blocks.

```malloy
#(materialize) inline=["regions"]
source: orders_wide is orders extend {
  join_one: regions with region
  measure: order_count is count()
}

#(materialize) inline=["lines"] refresh="incremental" watermark=["updated_at", "lines.updated_at"]
source: orders_lines is orders extend {
  join_many: lines on lines.order_id = id
  measure: order_count is count()
}
```

`inline=` may name a `private` or `internal` join; the stored columns behind it stay hidden. A join
through which a given is read (its joined source's `where:`, `on`, fields or own joins read one) is
refused for that source (`materialize-not-built`), since its stored columns would hold one caller's
rows; reference it instead. v1 has no equivalent of `inline=`, so there is nothing to migrate here; the limits are in
[materialization.md](materialization.md#the-served-copy-materialization-v2) and
the [known limitations](#known-limitations-you-may-hit) below.

### A source with a row-level gate

**As v1.** A `#(materialize)` source whose own `#(authorize)` or `#(access_filter)` compiles to a
row filter or a lock is built and served from the served copy with the gate grafted on and proven,
exactly as a v1 `#@ persist` is. The table holds every caller's rows, ungated, readable by anyone
with direct access to it. A row filter the source inherits, a gate it reaches through a join, and a
gate over a source whose build would substitute a given are refused. A gate holds only behind the gateway that sets
the givens from a verified identity
([operating model](security-posture.md#operating-model-a-microservice-behind-your-gateway)).

<a id="persist-on-a-view"></a>

### `#@ persist` on a view or a named query

**Rewrite every line.** A line with a key fails the load; a bare one warns `deprecated-persist`, and
0.28.0 fails the load. `#(materialize)` on a view or a named query
declares exactly what `#@ persist` declares there: the same build, the same table and name, and the
same serving, so moving one rebuilds nothing. A `#@ persist name=` line there fails the load
(`persist-retired-key`). The view's result is built and answers a query only when the query calls
the view exactly (`run: sales -> by_category`) or starts from it; the path report reads
`servedBy.kind: "view"`.

```malloy
source: sales is orders extend {
  measure:
    order_count is count()
    revenue is amount.sum()
  // v1: #@ persist name="sales_by_category"
  #(materialize) name="sales_by_category"
  view: by_category is { group_by: category; aggregate: revenue, order_count }
}
```

A refinement (`run: sales -> by_category + { limit: 2 }`) is answered live and reports the view's
table skipped with `SHAPE_MISMATCH`. The rules are in
[persisted views](materialization.md#persisted-views-materialization-v2).

<a id="persist-opt-out"></a>

### `#@ -persist`

**Supported, with no rewrite.** `#@ -persist` is Malloy core's opt-out: on a reader of a persisted
source, it makes the reader recompute rather than read the table. Keep it when you move the source
it reads to `#(materialize)`: a materialized source serves every reader except one that opts out
this way. The opted-out reader, and any source built on it, recomputes live, and the served copy
declines it (its path report's skip carries the reason `OPTED_OUT`). It is also the
served-versus-live check of [step 8](#the-recipe).

```malloy
// v1
#@ persist name="east_orders"
source: east_orders is orders -> { select: * } extend { where: region = 'east' }

#@ -persist
source: east_fresh is east_orders extend { dimension: region_upper is upper(region) }

// v2: only the persisted source's annotation changes
#(materialize) name="east_orders"
source: east_orders is orders -> { select: * } extend { where: region = 'east' }

#@ -persist
source: east_fresh is east_orders extend { dimension: region_upper is upper(region) }
```

### `storage=`: a copy in a lake

Publisher builds no table in a storage destination except an extract's. A `storage=` on a source,
on `#@ persist` or `#(materialize)`, is rewritten at load into a generated
extract into the managed DuckLake connection over the destination's catalog, with a
`storage-rewritten` warning. It is then read only from its copy, never live, and answers 409
`SOURCE_REFUSED` (`load-table-unbuilt`) until its first generation binds; a package with no managed DuckLake connection
over the destination's catalog fails to load. [Rewritten `storage=` declarations](extracts.md#rewritten-storage-declarations)
has the rules. A `storage=` on a view or a named query fails the load instead
(`materialize-retired-key`, `persist-retired-key`), with the `#(extract) into=` line to write.

Do not write `storage=` in new work. To keep a table in the source's own warehouse, drop `storage=`
and keep `#(materialize)`. For a copy of a query's rows in a lake, read in place of the origin,
write [`#(extract) into=`](extracts.md) on the query instead.

<a id="preaggregate"></a>

### `#@ preaggregate` and `#(preaggregate)`

**Retired: required.** Both spellings fail the publish and the load as `preaggregate-retired`. The
message names the note as written, its file and line, and says to write `#(rollup)` with the same
keys (0.27.0 removed the exact line it used to name), such as

```
orders.malloy line 7: `#@ preaggregate grain="category, region"` is no longer read: `#@ preaggregate` is retired; write `#(rollup)` with the same keys, its grain a list (`grain=["a", "b"]`), or remove a `#@ -preaggregate` line. [preaggregate-retired]
```

Write `#(rollup)` on the measure. The grain is a list, and each line is still one rollup, so a
measure with two grains keeps two lines:

```malloy
// before
source: sales is orders extend {
  #@ preaggregate grain="category"
  #@ preaggregate grain=["category", "region"]
  measure: revenue is amount.sum()
}

// after
source: sales is orders extend {
  #(rollup) grain=["category"]
  #(rollup) grain=["category", "region"]
  measure: revenue is amount.sum()
}
```

The rewrite is exact:

- `#(preaggregate) …` is `#(rollup) …`, its keys as written.
- `#@ preaggregate …` is `#(rollup)` with its keys translated one to one: `grain` (a
  comma-separated string becomes a list: `grain="a, b"` is `grain=["a", "b"]`), `name`,
  and every `freshness.*` key, written beside the directive or inside it
  (`#@ preaggregate { grain="a" }`). `storage=`, which `#(rollup)` drops, and a key `#(rollup)`
  has no equivalent for are named in the message and left out of the rewrite. A key that reads
  the environment (`name=@env.TABLE`) is named, to write on `#(rollup)` by hand.
- The word is read in any case: `#@ Preaggregate` and `#(PREAGGREGATE)` fail the same way.
- `#@ -preaggregate`, which cleared the lines above it on that measure, is removed, with the lines
  it cleared.

A rollup the rewrite declares plans the same rollup and builds under the same readable table name
the retired spelling built under. A rollup builds in its base's warehouse: a `storage=` on it is
dropped, with a `storage-rewritten` warning (a rollup over a base whose own `storage=` is
rewritten into an extract is refused, `rollup-not-built` with reason `extract_reader_stored`).
`namespace="x"` is retired too, on `#(rollup)` and in a retired spelling's rewrite: write
`name="x.by_<grain>"`, whose container places the table where `namespace=` did and whose leaf
starts its name (`x.by_<grain>__p<hash>`). No leaf keeps the readable name `namespace=` gave the
table, which joins its parts with `__`, so the table is renamed and rebuilt once under the new
name, and the auto-run that rebuilds it, or a later one, reclaims the old one under
[the rename rule](materialization.md#the-rename-rule): a host-instructed run never does, and none
does while a run still in progress or a run of another serving line names the old table, or while a
source the package serves may be at its name, or while another of the rule's guards holds. A
`#(rollup)` with no
`name=` takes its base's `name=` container. A query the rollup answers reports
`servedBy.kind: "rollup"`.
[preaggregation.md](preaggregation.md#rollup-materialization-v2) has the full list of rules.

## What is not migrated

- **`#@ -persist`**: Malloy's own opt-out, read as it always was. A bare `#@ persist` is still read
  until 0.28.0, with a `deprecated-persist` warning; rewrite it as `#(materialize)`.
- **`realization=`** is retired: on `#@ persist` it is `persist-retired-key`, and on `#(materialize)`, which never read it, `materialize-unknown-key`. Remove it; every table is built by CREATE TABLE AS SELECT.
- **`partition=`** is retired on both forms, and fails the publish and the load; remove it.
- **An incremental source on a DuckDB origin**: refused alone and answered live
  (`materialize-not-built`, under either spelling). Say `refresh="full"`.

## Known limitations you may hit

Each of these answers live, refuses, costs extra, or loses metadata. The two shapes found serving
wrong rows are fixed and now answer live: a zone-dependent stored table read through a join in
another zone (#1773), and a persisted view's stored result read through caller text that names its
source again (#1763). One case below can still differ from live when the data breaks a declared key
(see after the table). Row numbers are in the plan's
[known limitations](materialization-v2-plan.md#known-limitations-to-revisit).

| What you wrote | What happens | Plan |
| --- | --- | --- |
| A database `#(materialize)` on BigQuery with no dataset-qualified `name=` | Not built: `materialize-not-built` (reason `needs_qualified_name`) | Not built either: `materialize-not-built` for a `#@ persist` source, `persist-view-not-built` or `persist-query-not-built` for a `#@ persist` view or query, or `rollup-not-built` for a rollup, refused at plan with the same reason |
| An extension table whose parent is in another file | Served, but built from the warehouse rather than over the parent's table, so its build scans the warehouse | P10 (same-file only) |
| `inline=` on a path through a join_one | Not built: `materialize-not-built` | Row 9 |
| A pair-table query that reads two blocks, or aggregates a middle level beside the leaf; an incremental refresh of a path or a multi-block table | Answered live; the table rebuilds in full (`materialize-pair-full-refresh`) | Row 9 |
| `inline=` on a join_cross | Not built: `materialize-not-built` | — |
| A dimension, or a `where:` term, that reads a given and is not written on the materialized source itself (a base in this file or another, a materialized parent) | The source is refused and serves live | Row 5 |
| A query with its own `timezone:` over a stored truncation or rolling window | Answered live, unless its `timezone:` is the zone the table was built in: a truncation is then served from the table | Row 7 |
| A hidden stored column beside your own `rename:` of a stored column, or a pair table's renames | Answered live (in the second case, the whole model's served copy) | Row 30 |
| A query on a gated entry point, over a rollup whose base inherits its row filter, or through a gate that reads a field outside the grain or through a join | Answered live (`ROW_LEVEL_GATE`); a rollup no gated query could read is not built (`rollup-not-built`, reason `access_filter`) | Rows 1 and 43 |
| A `count()` through a join_many, against a joined source's rollup | Answered live (`COUNT_SEMANTICS`) until Publisher's Malloy carries the fix | Row 25 |
| A query through a join that fans out across a grain dimension it neither groups nor fixes, against the joined source's rollup | Answered live (`GRAIN_TOO_COARSE`), as for the rollup's own source | — |
| A query through a join read as a join_many that is not keyed on the querying source's primary key, against the joined source's rollup | Answered live (`COUNT_SEMANTICS`) | — |
| A query through a join_one that also aggregates the querying source's own rows, against the joined source's rollup, when no build of the rollup checked the join's key unique (a table a control plane's manifest binds, a check that could not run) or the check found it repeated | Answered live (`COUNT_SEMANTICS`) | Row 29 |
| A stored number column (a `#(materialize)` table) | Answers equal live. A big integer (Malloy's `bigint` subtype) is read through a native cast and served exact, values above 2^53 included; one no cast reads exactly is answered live per query. Other numbers' integer or decimal subtype reads back as `number` | Row 12 |
| An annotated field of an inlined join returned as a column | Answered live, so the result keeps the field's annotations | Row 10 |

One case can differ from live, and it is the data's doing: a query through a `join_one` to a rollup
that also reads another `join_one` whose key no build checked is served as before, so when the data
breaks that declared `join_one`, live's inflated answer and the served one differ (row 29). A key a
build checked and found repeated sends the query live.

## Addresses: what moves once

A table's content address (`sourceEntityId`) is a hash of its connection and the SQL that builds
it. The build plan, the manifest and reuse all key on it.

- **Moving a source to `#(materialize)` gives it a new address.** The build query is now the
  generated one (`src -> { select: … }`), not the v1 source's own SQL, even when the rows are the
  same. The first run after the move misses reuse and builds the table. An incremental source starts
  from a full build. Keep `name=` and the table is replaced in place.

## What a control plane must do

- **Build plan and wire names.** A `#(materialize)` source appears under the author's source name
  and model path, and its `sourceID` is the author's. The generated build source (`<src>__mat`) and
  its companion model never reach the plan, a run's `sourceNames`, the manifest, warnings or the path
  report. Anchors keyed on (version, source name, model path) stay put.
- **Expect one rebuild per migrated source.** Its `sourceEntityId` changes, so reuse misses and an
  incremental source re-seeds. A table at a `name=` is rebuilt in place, and so is a default-named
  table (its readable name in Publisher's own builds). Host-orchestrated builds are not checked or
  renamed: a table the host instructed under a generational name is the host's to reclaim.
- **No `destination` on a stored table's instruction.** A build instruction names `destination`
  only for an extract; on any other source it answers 400 `BUILD_INSTRUCTIONS_INVALID`. Every other
  stored table builds in its source's own connection, a managed DuckLake connection's included.
- **Read warning codes as open strings.** This page names `materialize-not-built`, `materialize-pair-full-refresh`,
  `served-copy-not-served`, `persist-view-not-built`, `rollup-not-built` and `storage-rewritten`,
  beside `materialization-connection-cannot-hold-table`. The
  load-failure codes (`materialize-invalid`, `materialize-unknown-key`, `materialize-unparseable`,
  `materialize-retired-key`, `materialization-table-collision`, `materialization-near-miss`) never
  appear as warnings: they are lines of a load error, in the publish response and `/status`
  `loadErrors` ([the code table](materialization.md#fails-the-load-or-refused-alone)).
- **A rolling window deletes as well as appends.** An incremental refresh of a source with a
  rolling window deletes the rows below the new cut-off in the same transaction.
- **No `name=` view.** A run that names a `#(materialize)` table by generation makes no view at
  `name=`. One an earlier release made carries the comment `malloy-publisher:name-view …`; Publisher no
  longer drops or replaces it, so drop it by hand once nothing reads it
  ([leftover `name=` views](materialization.md#the-name-view-materialization-v2)).
  Generations and promote arrive in phase 5. See
  [the plan's control-plane contract](materialization-v2-plan.md#ownership).
