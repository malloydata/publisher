# Freshness and scheduling

This page has two parts. [§2](#2-as-built) describes what Publisher does as built: 0.25.0, and the
declaration half of freshness design v1 that 0.26.0 adds (resolution, the follow rules, and the
nine checks, each a warning in 0.26.x and 0.27.x and a load failure from 0.28.0). [§3](#3-planned-freshness-design-v1) is the approved
freshness design, version 1, whose run half (schedule semantics, skipping a table whose inputs have
no new data, refreshing an index, and status) is **planned and not built**.
[§4](#4-0250-as-built-vs-v1) lists where 0.25.0, 0.26.0 and v1 differ, so an author can tell which
of today's behaviours will change.

## 1. Scope

Freshness applies to anything that stores data. A plain source that reads the warehouse directly
has none. Every annotation that carries a freshness or a schedule today:

| Annotation                                                              | Carries                                                                                                                                                                                     | Where it is documented                                                                                                                     |
| ----------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| `#(materialize)` on a source, a view or a named query | `freshness.window`, `freshness.max`, `freshness.fallback`                                                                                                                                   | [materialization](materialization.md#freshness-a-window-and-a-fallback)                                                                    |
| `#(rollup)`                                                             | `freshness.window`, `freshness.max`, `freshness.fallback`                                                                                                                                   | [preaggregation](preaggregation.md#freshness)                                                                                              |
| `#(extract)`                                                            | `freshness.window`, `freshness.max` (no fallback: an extract is never live)                                                                                                                 | [extracts](extracts.md#the-build-plan)                                                                                                     |
| `#(index)`                                                              | `freshness.window`; `freshness.fallback` and `refresh` are checked and reported, warn in 0.26.0 and fail the load from 0.28.0 (§2.6)                                                        | [annotation reference](annotation-reference.md#index)                                                                                      |
| A model file's `##` notes                                               | before 0.26.0, `freshness.window`, `freshness.fallback` (as `## freshness.*` or `## materialization.freshness.*`); from 0.26.0 nothing: they are not read, and warn `freshness-key-unknown` | [materialization](materialization.md#freshness-a-window-and-a-fallback)                                                                    |
| `publisher.json` `materialization`                                      | `freshness.window`, `freshness.fallback`; `schedule` (a cron); `scope`                                                                                                                      | [the publish gate](materialization.md#the-persistence-policy-the-publish-gate)                                                             |
| `#(pipeline) dlt=`, `#(pipeline) dbt=` (reserved)                       | nothing yet: the route is read by nothing                                                                                                                                                   | [ingest](ingest-design.md#2-declaring-a-stream), [dbt roadmap](dbt-roadmap.md#who-fills-a-shape), [dbt](dbt.md#8-freshness-and-scheduling) |

## 2. As built

### 2.1 The keys and a table's states

- **`freshness.window`** is how old the table's data may get: a whole number and one unit, `s`, `m`,
  `h`, `d` or `w`, at most 24855 days (a longer one fails the load with the route's `-invalid`
  code). Age counts from the table's `dataAsOf`, the start of the run that built it.
- **`freshness.max`** is the bound. With none, the bound is twice the window, except that a rollup
  over a stored base that writes no `freshness.max` takes that base table's bound. It is read from
  the table's own declaration only (or, for that rollup, its base's), never from the model file or
  `publisher.json`. One shorter than the window the same declaration gives fails the load. One
  shorter than a window the table takes from the package default, or from the stored table it
  follows, fails the load as `freshness-max-below-window` from 0.28.0 (a warning in 0.26.0 and
  0.27.x), as does a rollup's own window longer than the bound it takes from its base.
- **`freshness.fallback`** is what the source answers once no stored table can serve it: `live`
  (the default) or `refuse`. `stale_ok` and `fail` are retired and fail the load, each with the
  rewrite: write `refuse` for `stale_ok`.

A table is **fresh** inside its window and serves. It is **stale** past its window and inside its
bound, and still serves, marked `stale`. It is **expired** past its bound: a warehouse-backed source
answers live under `live`, provided its upstream is bound, and answers `409 SOURCE_REFUSED` with
`load-table-expired` under `refuse`. An extract always refuses, since it has no live answer. A
table with no window and no `freshness.max` never expires. The full rules, including what a
failed stored read does, are in [materialization](materialization.md#freshness-a-window-and-a-fallback).

**`refuse` holds whether or not the table can be built.** Until the table is built, a query on its
source answers `409 SOURCE_REFUSED` with `load-table-unbuilt`. That includes a table whose target
schema does not exist yet (`container_not_found`), since the plan keeps it. From 0.33.0 it also
includes a source, a view or a named query that can never be built as the model is written: for
example, its stored query reads a given (`reads_given`). Before, such a source ran live. The package
still loads, with a warning that names the source and the reason (`materialize-not-built`,
`materialize-view-not-built` or `materialize-query-not-built`) and says `neverLive: true`. The 409
carries the same reason code, and does not clear by itself. Either

- change what the reason names, so that the source can be stored: a filter that reads a given, for
  example, can go in the source's own `extend { where: … }`, outside the stored query, which must
  then output the field the filter reads; or
- go back to `freshness.fallback="live"`, the default, which answers such a source live.

Two reasons clear on a later load with no change to the model: Publisher could not read a table the
source reads (`upstream_unread`), or could not work out the stored table's address
(`address_unresolved`; for some sources, such as one that reads a `virtual()` source, that needs a
change to the model).

Three cases differ:

- **The connection can hold no table** (`connection_cannot_hold_table`; SQL Server): the source
  answers live under `refuse` too, since the declaration means nothing there. Its warning says
  `neverLive: false` from 0.33.0, so that the field and the answer agree.
- **The source reads an extract's copy** (`extract_reader_stored`): its queries run over the copy,
  never the origin.
- **The source refines a stored one** (`source: refined is stored extend { … }`, in the same file or
  another): the stored source's table answers it, with the refinement's own filters, fields and
  access rules on top. It never runs live. A query that this table cannot answer gets the 409, and
  while the table is not built, expired or withdrawn, the 409 has that table's code and a retry can
  clear it. A stored source that is lost, or whose table is gone when the query
  runs, answers `503 STORED_TABLE_UNAVAILABLE`. This holds also where the stored source may answer live: the refinement is the one
  that refuses. Where the file's text does not show what the source refines, no table answers it.

A refused `#(rollup)` over a live source whose fallback is `refuse`, its own or the package's, refuses
the queries it would have answered, from 0.33.0 for every reason but `connection_cannot_hold_table`:
the queries it covers, or, when it was refused before its table was planned, each query that
aggregates its measure by its name, on its source or through a join, a view or another measure (not
through a `rename:` of it, nor from a query-shaped source that stands on the whole of its source). Before, it did so for `upstream_unread` and `address_unresolved` alone. One
over a stored source leaves its queries to that source, whose own fallback decides. The API's
`RefusedSource.reason` lists every reason.

Three rules hold from 0.33.0:

- **It holds through files.** `a.malloy` declares a stored source with `refuse`, `b.malloy` extends
  it, and `c.malloy` imports only `b.malloy`. A query in `c.malloy` on what `b.malloy` declares, or
  on a source written over that, gets the stored source's table or the 409, as in a file that
  imports `a.malloy`. Before, it could run live. The package's `warnings` carry one
  `freshness-refuse-through-files` for each file with such sources, whether or not the table is
  there now: it names up to ten and counts the rest. Neither the warning nor the 409 names the
  refused source or its file, unless the reader can see it. Two kinds are held with no warning: a
  source that `b.malloy` joins as it is (`join_one: s`), since the compiled source shows that to
  every file, and all those of a version whose tables could not be planned. In some files
  nothing leads to the table, so a query answers 409 there even when the table is good, and no build
  changes that: import the stored source into the file too. So it is for a file that imports only a
  named query (`import { q } from "b.malloy"`), or a source that reaches the stored one through a join
  written in place (`join_one: j is s extend { … }`) or through a query in another file
  (`source: rows is s -> { … }`, extended in the file that is imported). Two queries get that 409
  although stored tables could answer them, with the same cure: one whose own text writes a join in
  place over an extension that the file imports by name (`join_one: j is x extend { … }`), in a file
  without the stored source that it extends, where that one is itself made from another source with
  `refuse`; and one on `compose(s, t)`, in a file that reads only the table of `s`.

  Two limits. A query that a good table cannot answer still runs live, as before and in any file: for
  example, one on a source that the query's own text declares (`source: mine is s extend { … }`, then `run: mine`),
  or one that compares text which the table may compare otherwise. And Publisher finds what a source
  is written over from the compiled model and from the source's own text: were a source to show it in
  neither, a query on it would run live, with no warning.

  A **stored view or named query** is held only under its own name on its own source:
  `run: far -> v`, where `far` extends the source that declares the stored view `v`, and a query
  imported under another name run live, since no table can answer them. To hold those too, put
  `refuse` on the source itself.
- **A good table beside it changes nothing.** A query that is answered from another source's table
  answers 409 all the same where it would compute a refused view, stored query or rollup measure on
  the warehouse. A query that no such declaration covers still answers.
- **What a plan left out is held** (`omittedSources` and `omittedFiles`), whatever the reason: each
  source that declares `refuse`, itself or for a view or stored query that was left out, until a
  later plan has it. A rollup that was left out holds its source only where the plan does not have
  that source either. Trying again can help: a check that did not finish
  (`upstream_check_incomplete`) is done again with no reload. What planning left out comes with a
  `build-plan-incomplete` warning in the package's `warnings`. A source with no address when it is
  bound has no such warning: under `refuse` it is refused by name (`address_unresolved`).

### 2.2 Where a window comes from

From 0.26.0 a table's freshness is its own declaration, else the package default
(`materialization.freshness` in `publisher.json`), else none, each key on its own. Nothing else is
consulted. A model file's `## freshness` (and `## materialization.freshness`) is not read, and warns
`freshness-key-unknown`. Before 0.26.0 the model file's `##` notes were a layer between the two
(`## materialization.freshness.*`, then `## freshness.*`).

| Table                              | Over a source with a stored table                             | Over a live source                                                                              |
| ---------------------------------- | ------------------------------------------------------------- | ----------------------------------------------------------------------------------------------- |
| Rollup                             | follows that table: each key it does not write is the table's | its own `window`, `max` and `fallback`, else the package default                                |
| Index                              | follows that table's builds                                   | its own window, else the package default window, else the package schedule, else every 24 hours |
| Extension with no table of its own | follows that table                                            | does not apply                                                                                  |

A rollup, index or extension over a stored table that writes a freshness key of its own fails the
load as `freshness-key-on-follower` from 0.28.0. In 0.26.0 and 0.27.x it warned, and a rollup's and
an extension's own keys were still read: a rollup's over the table it follows, and an extension's
folded into that table, as before (the narrowest window and bound, and the strictest fallback,
each completed by the package default). Before 0.26.0 a rollup put its base's own declaration, and then the
model file's, between its own and the package's ([preaggregation](preaggregation.md#freshness)). An
extract resolves its window from its tag, else the package default, and reads `freshness.max` from
its tag only.

**One table, one freshness.** Sources that build the same SQL into one table must declare the same
freshness, compared after resolution (`24h` equals `1d`). From 0.26.0 nothing folds them together,
and from 0.28.0 the load fails as `freshness-shared-table-mismatch` (in 0.26.0 and 0.27.x each kept
its own declaration on the build plan, the table was held to the declaration of the source whose
`sourceID` sorts first, and the package warned).
Before 0.26.0 their declarations folded: the narrowest window, the narrowest bound, and the
strictest fallback.

**The checks.** Each fails the publish and the load from 0.28.0, naming the finding with its code,
except a structural chain link, which stays a package warning. In 0.26.0 and 0.27.x each was a
package warning:

| #   | Code                                  | Fires on                                                                                                                                                                                    |
| --- | ------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1   | `freshness-schedule-with-window`      | `materialization.schedule` together with any window: the package default, or one on a source, rollup or index                                                                               |
| 2   | `freshness-reader-fresher-than-input` | a stored table with a shorter window than the stored table it is built from, or a window when that table has none (§2.5)                                                                    |
| 3   | `freshness-key-on-follower`           | a freshness key on a rollup, index or extension whose source has a stored table                                                                                                             |
| 4   | `freshness-shared-table-mismatch`     | sources sharing one table with different resolved freshness                                                                                                                                 |
| 5   | `freshness-max-below-window`          | `freshness.max` shorter than the window the table takes from the package default or the table it follows                                                                                    |
| 6   | `freshness-fallback-not-allowed`      | `freshness.fallback` on `#(index)`                                                                                                                                                          |
| 7   | `materialization-key-unknown`         | a key under `materialization` other than `scope`, `schedule`, `freshness` and the deprecated `queryMetadata`; `freshness.max` there has its own message, pointing to the table's annotation |
| 8   | `freshness-key-unknown`               | a key in `materialization.freshness` other than `window` and `fallback` (`check` included), and `refresh=` on `#(index)`; from 0.33.0 a `freshness` at the root of `publisher.json`, and a note on `#(freshness)` or `##(freshness)`; a model file's `## freshness` also reports it, and only warns     |
| 9   | `freshness-max-below-schedule-gap`    | under a schedule, `freshness.max` shorter than the longest gap between firings                                                                                                              |

Some cases already fail the load with an older code, unchanged: `freshness.max` shorter than the
window the same declaration gives (the route's `-invalid` code, and `extract-invalid` for an
extract against its own tag's window; against the package default an extract fails as
`freshness-max-below-window`, as a table does), an unknown key in an annotation's `freshness` group (the
route's unknown-key code), and `freshness.fallback` on `#(extract)` (`extract-unknown-key`).

### 2.3 What refreshes a table

A run refreshes tables. It is started on demand, by the opt-in
[standalone scheduler](materialization.md#the-standalone-scheduler), or by a host. Nothing rebuilds
a table the moment its window passes.

- A run carries forward a table whose definition is unchanged and which is inside its window. It
  rebuilds a table past its window, and a stored table whose entry has no `dataAsOf` (built before
  tables were stamped), window or none. It also rebuilds a carried table when the run rebuilds a
  stored table it was built from.
- An extract is never carried: every standalone run over the package builds a new generation of
  each extract it does not refuse ([extracts](extracts.md#stored-tables-over-an-extract)). A run
  that names `sourceNames` (a non-empty list; an empty one names nothing and builds every extract)
  builds only the extracts it names. The others keep the generation they have while their address
  is still planned; one whose definition changed has a new address, so its old entry is dropped and
  it waits for a run that builds it.
- A table built only from the package's own stored tables is skipped when it is due but none of
  its inputs was rebuilt in that run (`lastSkipReason: inputs_unchanged`, [§3.3](#33-triggers-windows-or-a-schedule-never-both)).
  A run does not otherwise check whether an input has new data: a table that reads a warehouse table
  of its own is rebuilt when due, and a scheduled fire rebuilds every input, so nothing built over
  them is skipped (an incremental table still takes its delta).
- When a host drives builds, the host decides when to build and its manifest supplies each table's
  `dataAsOf`, and nothing else about its freshness. The declaration alone decides the window, the
  fallback and the bound: a window, fallback or max the host still sends on an entry is ignored,
  neither obeyed nor refused. An entry with no `dataAsOf`, or one that does not parse, is aged from
  the epoch: under a window or max it is expired, so its source answers live (`live`) or is
  refused (`refuse`). A host must send `dataAsOf` on every entry it binds.

### 2.4 The package schedule

`materialization.schedule` in `publisher.json` is one 5-field UTC cron for the package. A source
cannot set its own: `schedule=` on a source is a retired key that fails the load. Three rules hold
([the publish gate](materialization.md#the-persistence-policy-the-publish-gate)):

- a schedule requires `"scope": "version"`;
- a schedule cannot sit beside a window: the package's `materialization.freshness.window`, or the
  resolved window of any planned or refused source (from 0.26.0 a fallback with no window is
  allowed; before, any freshness was refused);
- the cron must be valid.

A breach fails a publish with 400. A schedule beside any window, an index's included, also fails
the load as `freshness-schedule-with-window` from 0.28.0, and a `freshness.max` shorter than the
longest gap between firings fails it as `freshness-max-below-schedule-gap` (each a warning in
0.26.0 and 0.27.x).

### 2.5 Chains

A table built from another stored table is anchored at that table's `dataAsOf` when it is older,
so it never looks fresher than what it read. When a run rebuilds a table that declares a window, a
carried input whose age is unknown or past that window is rebuilt in the same run. A rollup reads
its base's table only when the base was built in this run or is inside the rollup's window.

A reader with a shorter window than the stored table it is built from, or with a window when that
table has none, is reported as `freshness-reader-fresher-than-input`, naming both tables and the
two fixes: tighten the input, or loosen the reader. The link comes from the build plan's edges:

- **Certain:** a source built directly on a stored source, through `extend` or a rename. It fails
  the load from 0.28.0 (a warning in 0.26.0 and 0.27.x).
- **Structural:** a link through a persisted view, a named query or a rollup's join. It stays a
  warning, with the same message.
- **None:** a reference join reads the joined source at query time, and an inlined join inlines
  the joined source's warehouse SQL, so neither builds the reader from the joined stored table, and
  neither is checked. A `#(materialize)` source built on a query over a stored source builds from
  the warehouse, so it has no link either.

A source the plan omits or refuses is not checked, and nor is a package whose plan fails.

### 2.6 Indexes

`#(index)` takes `refresh`, `freshness.window` and `freshness.fallback`. The load checks each value
(`index-invalid`), and the API reports them as the dimension's `indexPolicy`. Publisher itself acts
on none of them. From 0.28.0, `freshness.fallback` fails the load as `freshness-fallback-not-allowed`
and `refresh` as `freshness-key-unknown` on an index over a live source, and any of the three fails
it as `freshness-key-on-follower` on an index over a stored table (each a warning in 0.26.0 and
0.27.x).

A value index re-reads a dimension's values when the index is built (at load, reload or restart,
and after a run binds new data for a stored table the dimension reads), and only when the stored
read is more than 24 hours old or what it read changed
([configuration](configuration.md#dimension-value-search), "Reads are stored and reused"). A
dimension over a live source is also re-read on a clock, for a package that is searched
([configuration](configuration.md#dimension-value-search)).

## 3. Planned: freshness design v1

> **Freshness design v1.** Approved. 0.26.0 builds its declaration half: resolution, the follow
> rules, and the checks of §3.6 as warnings, which fail the load from 0.28.0 (§2). Its run half
> (§3.3's triggers, skipping, the index refresh, and status) is planned and not built.

An author states how old each stored table's data may get, and the engine keeps the table inside
that limit. A package whose settings contradict each other fails to load. A source that extends a
stored source without a table of its own uses that table and its freshness. Otherwise no freshness
setting is inherited between tables.

Freshness applies to anything that stores data: a materialized source, view or named query; a
rollup; an extract; an ingestion pipeline; and a value index. A plain source that reads the
warehouse directly has none.

### 3.1 Four settings

| Setting                    | Meaning                                                               | Where                                                                |
| -------------------------- | --------------------------------------------------------------------- | -------------------------------------------------------------------- |
| `freshness.window`         | the ceiling on how old the data may get                               | on the table, or one package default in `publisher.json`             |
| `freshness.fallback`       | what answers once the table expires: `live` (the default) or `refuse` | on the table or the package default; only where a live answer exists |
| `freshness.max`            | when the table expires; default twice the window                      | on the table only                                                    |
| `materialization.schedule` | one UTC cron for the whole package                                    | `publisher.json` only                                                |

A table's freshness is its own declaration, else the package default, else none. Nothing else is
consulted: there is no model-file layer, and no table takes another table's window.

```malloy
#(materialize) freshness.window="1h"
source: orders_fact is duckdb.table('orders') extend { … }
```

```json
{ "materialization": { "freshness": { "window": "24h" } } }
```

### 3.2 A table's life

- **Fresh** (inside its window): the stored table answers.
- **Stale** (past its window, inside its bound): the stored table answers, marked stale.
- **Expired** (past its bound): live, or a refusal under `refuse`. An extract, an ingested table
  or a dbt output always refuses (Decision 13).

Age counts from the original data: a table built from another stored table is as old as that
table's data. A table with no window is built once, at publish, and serves until the package is
published again. To keep a table serving when a live answer costs too much, write
`freshness.fallback="refuse"` with a long `freshness.max`.

### 3.3 Triggers: windows or a schedule, never both

A package uses one of two modes.

- **Windows.** Each table is refreshed before its window passes. A table with no window is built
  once.
- **Schedule.** When the cron fires, everything is rebuilt, inputs first. `freshness.max` is
  optional, with no default; when set it must be at least the longest gap between firings.
  `freshness.fallback` is still allowed.

In either mode, a table built only from the package's own stored tables is skipped when none of
them has new data, and rebuilt when one next advances.

A host keeps each table inside its window. Open-source Publisher refreshes on a run, started on
demand or by the optional scheduler. A daily window refreshes at about the time of day the table
was first built; use a schedule when the time of day matters.

Status explains each table: its window and where it came from (the table or the package default),
its state, when it is next due, and why its last refresh was skipped.

**Built in 0.26.0:** a schedule in either scope, `freshness.fallback` and `freshness.max` beside a
schedule, the skip of a table whose stored inputs have no new data (recorded as
`lastSkipReason: inputs_unchanged` and logged as `materialization.refresh.skipped`), and these status
fields on each serve verdict and materialization summary item: `freshnessWindow`,
`freshnessOrigin` (`table` or `package`), `freshnessState` (`fresh`, `stale` or `expired`),
`nextDueAt` and `lastSkipReason`. Under a schedule, `nextDueAt` is the first fire after the table
was last built, so a missed fire shows as past due, and it is absent when this server does not arm
the schedule (its scheduler is off, a host owns the binding, or the policy disarms it). A
`scope: "package"` schedule fires once, for the package's newest active version, since its versions
share their tables; a `scope: "version"` schedule fires for each version. See
[upgrading to 0.26.0](upgrading-to-0.26.md). Since 0.27.0 a `scope: "package"` schedule fires for the
package's `latest`, the only version a package-scoped auto run may build (the newest active version
only while the package has no `latest`), and a move of `latest` re-arms it. See
[upgrading to 0.27](upgrading-to-0.27.md#3-operators).

**The skip in 0.26.0 is narrow.** A run checks its inputs before anything else. Every stored table
it reads that is past the reader's window is rebuilt first, and then the reader is rebuilt too: a
rebuilt input always counts as new data. So in windows mode a table is skipped only when none of its
inputs is rebuilt in that run, for example the upstreams a run of named sources pulls in and
carries. Under a schedule every input is rebuilt when the cron fires, so nothing built over them is
skipped. A run that names a table and forces it always rebuilds that table; only what it pulls in
can be skipped. Publisher cannot yet tell that an input's source data is unchanged without rebuilding it.
The skip becomes useful with `freshness.check`, planned after v1 (§3.8), which can confirm that an input has
not changed without rebuilding it.

### 3.4 Chains

A stored table that reads another stored table must have a window at least as long as its input's.
Otherwise the load fails, naming both tables and the two fixes: tighten the input, or loosen the
reader.

| Reader | Input | Result                                            |
| ------ | ----- | ------------------------------------------------- |
| `24h`  | `1h`  | loads                                             |
| `1h`   | `1h`  | loads; both are built in one run, the input first |
| `1h`   | `24h` | fails                                             |
| `1h`   | none  | fails                                             |
| none   | `1h`  | loads; the reader is a snapshot, built once       |

The check covers only tables the package builds. For a plain warehouse table or external dbt
output, the window is how often the data is read again.

**How sure the link is.** The load fails only on a certain link: a source built directly on a
stored source. A link that exists only structurally, through a view, a named query or a rollup's
join, is a warning with the same message. A source the plan omits or refuses is not checked, and
nor is a package whose plan fails.

**One table, one freshness.** Sources that share one table within a version must declare the same
freshness, compared after resolution (`24h` equals `1d`). A table shared across versions takes the
newest active version's declaration.

### 3.5 Rollups, indexes and extensions

|                         | Over a source with a stored table                   | Over a live source                                                                                     |
| ----------------------- | --------------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| Rollup                  | follows the table; any freshness key fails the load | its own `window`, `max` and `fallback`, else the package default, else the package schedule            |
| Index                   | follows the table's builds; a window fails the load | its own window, else the package default, else the package schedule, else every 24 hours; no other key |
| Extension with no table | follows the table; any freshness key fails the load | does not apply                                                                                         |

A rollup over a stored table is built from it in the same run, and skipped when the table has not
advanced. A rollup that should refresh more slowly than its base is written as its own
materialized source, with a longer window. An index refresh re-reads the dimension's values, and
embeds only the new ones.

The 24-hour default is the value index's alone: a stored table with no window and no schedule is
built once, but a live-source index that declares nothing, in a package with no default window and no schedule, is
read again every 24 hours. **Built in 0.26.0:** a read comes due on that rule, and the first request
that reaches the index after it is answered from the index it has while the index is rebuilt
behind it, re-reading only the dimensions that are due
([configuration](configuration.md#dimension-value-search)).

### 3.6 Load failures

Each is checked at publish and when a published version loads. Each new one warns for one release
before it fails.

1. A schedule together with any window in the package: the package default, or a window on any
   source, rollup or index.
2. A stored table with a shorter window than the stored table it reads, or with a window when that
   table has none. Only a direct link fails; a link through a view, a named query or a rollup's
   join warns (§3.4).
3. A freshness key on a rollup, index or extension whose source has a stored table.
4. Sources sharing one table with different freshness.
5. `freshness.max` shorter than the table's resolved window, declared or package default.
6. `freshness.fallback` on an extract, an ingested table or an index.
7. Any key under `materialization` in `publisher.json` other than `scope`, `schedule`, `freshness`
   (with `window` and `fallback`) and the deprecated `queryMetadata`, which keeps its deprecation
   warning. `freshness.max` there gets its own message, pointing to the table's annotation.
8. Any other key in the freshness group, `freshness.check` included.
9. Under a schedule, `freshness.max` shorter than the longest gap between cron firings.

**Checks before enforcement** (before the load failures of 0.28.0): scan schedule
packages for per-source, rollup or index windows; scan for tables shared with different freshness;
confirm nothing acts on an index's `fallback` or `refresh`; count packages that index a live source
under a default window or a schedule; run the chain check on real build plans; check whether drafts
refresh on windows; and scan production for unknown keys under `materialization` (such as
`"$comment"`), which check 7 fails from 0.28.0.

### 3.7 Use cases

- **A curated model.** One package default window. Rollups and indexes follow their tables. A
  window on the few sources that need to be fresher.
- **Many source systems.** A window on each extract or pipeline, matching its cadence. Tables built
  on them need a window at least as long, and are skipped when the copy has not changed.
- **An expensive base.** `refresh="incremental"` with a short window.
- **A rebuild at a set time.** A package schedule.
- **Reference data.** No window, in a package with no default.

The incremental keys do not change: `refresh="incremental"`, `watermark`, `merge_key` and
`lookback`. Rows that arrive later than `lookback` are counted and warned about; a manual full
rebuild corrects them.

### 3.8 Not in version 1

In order:

1. **`freshness.check`**, a warehouse change check, to start as soon as v1 ships. Its approved
   shape: a query on the source, never a package default, run on the table's connection when the
   table comes due. The same answer as at the last build skips the rebuild and counts the table as
   verified fresh; a different answer rebuilds; a failure or a timeout rebuilds and warns on the
   package. It runs once at publish and must return one row and one column. It requires an
   explicit `freshness.max`. A passing check resets the window, never the bound.
2. **`freshness.at`**, a time-of-day anchor.
3. **`freshness.window="none"`**, to opt out of the package default.
4. A scheduled full rebuild for incremental tables.
5. Rebuild on new data as an author option, pausing, and a cadence per environment.

### 3.9 What v1 removes

- The model-file `## freshness` layer.
- A cron per source, a cron beside a window, and crons combined across sources. (The earlier
  `refresh.*` draft that proposed them is not adopted.)
- Folding: the narrowest window and strictest fallback across sources that share a table.
- `freshness.fallback` and `refresh` on `#(index)`.
- `stale_ok`, retired in 0.25.0 and refused at load from 0.28.0.

## 4. 0.25.0 as built vs v1

The 0.26.0 column is v1 as built: the declaration half (each new rule warns; from 0.28.0 each
fails the load, as the v1 column says, but a structural chain link) and the refresh and status
half.

| Topic                                                                    | 0.25.0                                                                                                                                      | 0.26.0                                                                                                                                                          | v1 (planned)                                                                                          |
| ------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| Model-file `## freshness`                                                | a resolution layer between the table and the package (§2.2)                                                                                 | not read; warns `freshness-key-unknown`                                                                                                                         | removed                                                                                               |
| Rollup with no freshness of its own                                      | takes its base's own declaration, then the model file's, then the package's                                                                 | over a stored table: follows that table; over a live source: the package default                                                                                | over a stored table: follows that table, and a key of its own fails the load                          |
| Shared table                                                             | folds: narrowest window and bound, strictest fallback (§2.2)                                                                                | no fold: each keeps its own; held to the first `sourceID`'s; warns `freshness-shared-table-mismatch`                                                            | sources must agree, else the load fails                                                               |
| Extension's own `#@ freshness`                                           | folds into its base's table                                                                                                                 | still folds into its base's table, and warns `freshness-key-on-follower`                                                                                        | any freshness key fails the load                                                                      |
| `freshness.max` in `publisher.json`                                      | not read, and not reported                                                                                                                  | warns `materialization-key-unknown`                                                                                                                             | fails the load, with a message pointing to the table's annotation                                     |
| Any other key under `materialization`, or in `materialization.freshness` | not read, and not reported                                                                                                                  | warns `materialization-key-unknown` or `freshness-key-unknown`                                                                                                  | fails the load, after one release of warnings; `queryMetadata` stays allowed, deprecated              |
| Schedule beside a window                                                 | fails a publish; a published version loads with a warning, and the scheduler skips it                                                       | fails a publish; also warns `freshness-schedule-with-window`, an index window included                                                                          | fails the load; an index window counts too                                                            |
| Schedule beside `freshness.fallback` (no window)                         | fails a publish                                                                                                                             | allowed                                                                                                                                                         | allowed                                                                                               |
| `freshness.max` shorter than the window                                  | fails the load only against the window the same declaration gives                                                                           | also warns `freshness-max-below-window` against the package default or a followed table                                                                         | fails the load against the resolved window, the package default included                              |
| Under a schedule, `freshness.max` shorter than the gap between firings   | nothing checks it                                                                                                                           | warns `freshness-max-below-schedule-gap`                                                                                                                        | fails the load                                                                                        |
| Schedule and `scope`                                                     | a schedule requires `"scope": "version"`                                                                                                    | no longer required                                                                                                                                              | no longer required                                                                                    |
| Reader fresher than its input                                            | loads; anchored at the input's age (§2.5)                                                                                                   | warns `freshness-reader-fresher-than-input`                                                                                                                     | fails the load on a direct link; a warning on a link through a view, a named query or a rollup's join |
| Table built only from stored tables, inputs unchanged                    | rebuilt when past its window, when its entry has no `dataAsOf` (window or none), when the run rebuilds an input, or on every scheduled fire | skipped, with the reason on status                                                                                                                              | skipped                                                                                               |
| `#(index)` `freshness.fallback`, `refresh`                               | accepted, checked, reported; Publisher acts on none of them                                                                                 | warns `freshness-fallback-not-allowed`, `freshness-key-unknown`                                                                                                 | `fallback` fails the load; `refresh` removed                                                          |
| `#(index)` window                                                        | reported; Publisher does not act on it                                                                                                      | over a live source: refreshes the index (next row); over a stored table: warns `freshness-key-on-follower`                                                      | over a live source: refreshes the index; over a stored table: fails the load                          |
| Live-source index values                                                 | re-read at an index build once the read is 24 hours old or its definition or bound data changed                                             | its window, else the package default window, else the package schedule, else every 24 hours; the first request after a read is due rebuilds the index behind it | the same                                                                                              |
| Status                                                                   | `stale` on the path report; no next-due or skip reason                                                                                      | `freshnessWindow`, `freshnessOrigin`, `freshnessState`, `nextDueAt` and `lastSkipReason` on each serve verdict and summary item                                 | the same                                                                                              |

## 5. Open decisions

The decisions this page recorded before v1, and where each stands now. v1 is the design of record
where they differ.

| Decision | Topic                                 | Now                                                                                                                    |
| -------- | ------------------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| 1        | one name for the window and the bound | settled by v1: `freshness.window` and `freshness.max` everywhere, `freshness.fallback` only where a live answer exists |
| 2        | a dbt cadence key                     | decided, below; the key it names is Decision 3's                                                                       |
| 3        | ingest cadence                        | settled by v1: a pipeline's `freshness.window` is its cadence (§3.7)                                                   |
| 4        | who computes the next fire time       | settled by v1: status reports when each table is next due (§3.3)                                                       |
| 5        | schedule beside freshness             | settled by v1: never both, and the load fails (§3.6, item 1)                                                           |
| 6        | `live` survives, `refuse` opts out    | decided, below; built in 0.25.0                                                                                        |
| 7        | a reader fresher than its input       | settled by v1: the load fails (§3.4)                                                                                   |
| 8        | a missed occurrence                   | decided, below: coalesce, as the standalone scheduler already does                                                     |
| 9        | crons on one shared table             | settled by v1: one package schedule, no cron per table                                                                 |
| 10       | S6's `asOf`                           | decided, below                                                                                                         |
| 11       | adopt the `refresh.*` keys            | settled by v1: not adopted                                                                                             |
| 12       | a default bound                       | decided, below; built in 0.25.0                                                                                        |
| 13       | a dbt-provided source past its bound  | decided, below: refused, in both dbt modes; planned                                                                    |

A rebuilt table swaps in only if its error-severity `#(test)`s pass: that is the
[testing design](testing-design.md#decided)'s D8, unchanged by v1.

**Decision 2 (decided): a dbt cadence key.** A `#(pipeline) dbt=` provider's cadence is the key
Decision 3 picks for `#(pipeline) dlt=`, written on the `#(pipeline) dbt=` injection point. It is
read by Publisher's standalone scheduler when Publisher runs dbt in its
[dbt child](dbt.md#8-freshness-and-scheduling), and by the host under a control plane. There is no
`dbt.schedule` key. On an external run, the cadence is the external scheduler's, and the
`freshness.*` keys still set the dependents' tolerance.

**Decision 3 (settled by v1, planned): ingest cadence.** A `#(pipeline) dlt=` source's
`freshness.window` is both its tolerance and its cadence: in windows mode a host refreshes it before
its window passes, and open-source Publisher refreshes it on a run. `#(pipeline)` is reserved and
read by nothing as of 0.26.3; dlt ingest, which reads it, is planned for 0.28.0 (#2687).

**Decision 6 (decided, built): `freshness.fallback="live"` survives for warehouse-backed stored
tables, and `refuse` opts out.** Within the window a source answers from its table; past the window
and within the bound, from its table marked stale. When no stored table satisfies the contract (none
built, past its bound, or failing its check), a warehouse-backed source (`#(materialize)`, a
rollup) under `live` answers live
if its upstream is healthy, and is refused if the upstream is broken. An extract or ingest source is
refused, since it has no warehouse to fall back to. A rollup falls to its base source, which follows
the same rule. During a dbt run, past the bound, a warehouse-backed source under `live` answers
live, marked `upstream_rebuilding`; an extract or ingest source is refused
([inputs §5](inputs.md#5-serving-and-refusal), [S6 and S7](dbt-roadmap.md#the-open-source-primitives)).
`refuse` changes only the case past the bound: within it the table still answers. `refuse` is a
new value, its name signed off; the retired `fail` stays retired.

**Decision 8 (decided): a missed occurrence coalesces.** However many occurrences of a package
schedule were missed, because the server was down, the previous fire was still running, or the
stampede guard held it to a later sweep, the scheduler fires once, as soon as it can, never once per
missed occurrence. This is what the standalone scheduler does
(`service/materialization/run/materialization_scheduler.ts`): after a restart it takes the schedule
up again from the newest recorded fire, so a schedule that came due during the downtime fires once;
an occurrence that comes due while a run still holds the package's slot (the previous fire's
build, or a manual run) stays due and fires once when that run settles, unless that run began
after the occurrence came due and committed, which covers it; a schedule the stampede guard holds
stays due and fires once on a later sweep. A host's scheduler is to behave the same, since status reports
`nextDueAt` alike for both (§3.3): a missed fire shows as past due until the one fire that covers
it.

**Decision 10 (decided): S6's `asOf` is the run's start.** `dataAsOf` is the run's start, never a
later time. A run of the [dbt child](dbt.md#4-plan-run-and-manifest) uses the time Publisher started
the child process. The external route uses `metadata.invocation_started_at` from
`run_results.json` ([schema v6](https://schemas.getdbt.com/dbt/run-results/v6.json)), or a run start
the caller sends (`runStartedAt`); with neither, the route refuses the call rather than take a
later time. In the dbt child's generations mode, a relation carried forward by `dbt clone` keeps the
`dataAsOf` of the relation it was cloned from ([dbt §4](dbt.md#4-plan-run-and-manifest)).

**Decision 12 (decided, built): a default bound.** A stored table that declares a
`freshness.window` and no `freshness.max` is bound at twice its window. Past that bound it is treated
exactly as past an explicit one, by Decision 6. The default applies to dbt-provided sources too.

**Decision 13 (decided, planned): a dbt-provided source past its bound is refused, in both dbt
modes.** Its bound comes from the `freshness.*` keys on its `#(pipeline) dbt=` injection point, with
Decision 12's default. A `#(pipeline)` output is like an extract: it is never live. Live means
running a source's own query against its upstream instead of reading a stored table, and a pipeline
output has no Malloy query behind it, only the relation the pipeline wrote. So past its
`freshness.max`, a source over a dbt output is refused, `409 SOURCE_REFUSED` with
`load-table-expired`, as an extract or ingest source is.

- **In generations mode** (opt-in), a source over a dbt relation reads only a bound generation, and
  past its bound it is refused rather than answering from that generation.
- **In place** (the default), a source over a dbt relation reads the relation dbt last wrote. It
  gains bound enforcement: past its bound it is refused, where before this decision it had no
  past-bound question and answered from an old relation indefinitely. dbt in place is not built
  yet; when it is, it refuses past its bound as generations mode does, with no warning release.
- **`freshness.fallback` does not decide it.** `fallback` applies only where a live answer exists
  (Decision 1), and a pipeline output has none, so the option of answering under `live` and
  refusing under `refuse` is rejected. As on `#(pipeline) dlt=`, a pipeline's fallback is `refuse`,
  fixed.
- **Decision 6 is unchanged.** A warehouse-backed stored table built over a dbt output
  (`#(materialize)`, a rollup, a persisted query) can still answer live past its own bound under
  `live`: its own query reading the dbt relation. That is the stored table's fallback, not the
  pipeline source's, and it reads the relation as dbt last wrote it.

None of this is built: `#(pipeline)` is reserved and read by nothing, so no dbt-provided source
exists yet to refuse ([dbt §8](dbt.md#8-freshness-and-scheduling)).
