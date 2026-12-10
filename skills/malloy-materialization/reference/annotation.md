<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# The `#(materialize)` annotation

```malloy
#(materialize) name="my_dataset.my_table"
source: my_rollup is some_source -> { group_by: ...; aggregate: ... }
```

## What can carry it

**Any source.** `#(materialize)` stores the source as written - its rows with its `where:` applied, every dimension it declares or inherits (private and internal ones included) - so a table with an `extend`, a query source and a `conn.sql("...")` all build, and no `##!` flag is needed in the file. What is not stored is what depends on the caller: a dimension that reads a given, the current time or the query's time zone is computed at read from the stored columns it reads. A dimension that reads a given or the current time and is declared on a base refuses the source (`materialize-not-built`, saying to declare it on the materialized source itself), and it answers live.

**A source that inherits v1 `#@ persist`** has no table of its own and reads its base's; `#(materialize)` on it gives it one, built over the base's stored table with its own refinements applied. Only where Publisher cannot tell the source's own notes from inherited ones is it refused alone (`inherited_persist`, a `persist-not-built` warning) and answered live. A source carrying both `#(materialize)` and its own `#@ persist` fails the load (`materialize-invalid`).

**A view or a named query persists its result with `#(materialize)`**, as a source does, keys and all (`name=`, `freshness.*`, `query_metadata.*`; never `inline=` or an incremental key, which fail the load). `#@ persist` with a key fails the load (`persist-retired-key`), with the `#(materialize)` rewrite; a bare `#@ persist` there still reads as Malloy's directive. `#(materialize)` on a `view:` stores the view's result; it answers a call of the view on the source that annotates it (`run: flights -> by_carrier`, and later stages over it), not a refinement or a nest of it. `#(materialize)` on a top-level `query:` builds its result (as `<query>__query`), and the table answers `run: q`, a `queryName` call, a report naming `q`, and `run: q -> { … }`; a refinement (`q + { … }`) and any use of `q` inside another definition are answered live. A view or query that reaches a row-level gate (its source's own, an inherited one, or a joined source's), or reads a given, is not built. To store a gated source, put `#(materialize)` on the source that declares the gate itself (`reference/access-filter.md`). A view or query whose result nests is not built either. Whenever one is not built, the package carries a `warn` with code `materialize-view-not-built` or `materialize-query-not-built` (`persist-view-not-built` or `persist-query-not-built` for a bare `#@ persist`) saying why. A view or query whose result reads the current time (`now`, or a relative time filter string such as `f'last 7 days'`) over an ungated source is built and served **as of its build**, and rebuilt on every run; the package carries a `persist-reads-current-time` warning saying so (its text says `#@ persist` even for `#(materialize)`). The same holds for the query of a query-shaped source (`source: recent is raw -> { where: ts ~ f'last 7 days'; ... }`), warned as `materialize-reads-current-time`; gated or incremental it is refused (`current_time`). Only a source's own `where:` keeps a rolling window (`ts >= now - 30 days`) that is applied again at every read. Tell the user an as-of-build answer is as old as its last build.

**A parameterized source must have its argument bound.** `#(materialize)` on `high_value(min_amount is 500) -> { ... }` builds one fixed relation; on the free template `high_value -> { ... }` it is refused (`free_parameter`). A source with any unbound parameter is never stored, on any mechanism or tier (`#(materialize)`, a `#(rollup)` of it, legacy `#@ persist`), whether or not its rows read the parameter; its queries are answered live. Bind it (`s(x is 1)`), or store a query source over a bound invocation (`source: s1 is s(x is 1) -> { select: * }`). An `extend` straight over a bound invocation of a source that reads the parameter (`source: e is s(x is 50) extend { … }`) cannot be keyed, so `#(materialize)`, `#(rollup)`, a persisted view and a persisted named query refuse it, and anything stored over a source extending it (`bound_invocation_unkeyable`, a `*-not-built` warning), and it is answered live: write it as `s(x is 50) -> { select: * } extend { … }` instead. Any other source a run cannot key is refused alone (`address_unresolved`), and the rest of the package builds. Each of these remedies adds a source or rewrites a definition, so it is a shape change (`reference/estimating.md`): show the diff and get it approved on its own.

**A mistake on the line fails the load.** A `#(materialize)` line that does not parse (`materialize-unparseable`), a key outside the closed set (`materialize-unknown-key`), a retired key (`partition=`; `materialize-retired-key`), and a value that is wrong as written (an `@env.` reference, an `inline=` that is not a list of joins of the source, an unsafe or reserved `name=`, an invalid incremental declaration; `materialize-invalid`) each fail the publish and the load, on every path: publish, reload, restart, watch mode. A misspelled route (`#(materialise)`) fails the same way, code `materialization-near-miss`, naming the spelling it meant. The error has one line per mistake, each ending with its code in brackets, and shows in the publish response and `/status` `loadErrors`; a failed reload keeps serving the previous model (`stale: true`). Fix what it names and reload. A _valid_ annotation Publisher cannot build (an inherited given, a dialect that cannot refresh incrementally, a BigQuery database table with no dataset) is different: that declaration alone is refused with a `warn` under its mechanism's not-built code (`materialize-not-built`, `rollup-not-built`, `persist-view-not-built`, `persist-query-not-built`), answered live, and the package loads. The build plan's `refusedSources` holds one record for it, with the reason.

## The name

- **Optional.** Without `name=`, Publisher's own builds give the table a readable name, `<package>__<file>__<source>__p<8 hex>` (`ecommerce__orders__orders__p3f9c2a1b`), the hex a hash of the environment, package, model and source, so packages sharing a schema never collide. On BigQuery a database table needs a dataset, so give it a dataset-qualified `name=` there (`needs_qualified_name` otherwise).
- **Quote it.** `name="my_table"`, or a path `name="dataset.table"` / `name="project.dataset.table"`.
- **Plain identifier segments only**: dot-separated segments of letters, digits, underscores and hyphens, because the name is inlined into DDL. Publisher quotes each segment for the target warehouse, so case is preserved (`name="OrdersDaily"`) and reserved words work (`name="order"`); never add quotes inside the value (`name="\"Quoted Tbl\""` fails the load, `materialize-invalid`).
- **How `name=` is read depends on `scope` (standalone; a host names tables itself).** An unversioned or `scope: "package"` package writes the table at exactly that name, checked and marked as this package's; under `scope: "version"` it is the start of the table's name, lowercased, and the version and a hash follow it (`summary_t__v1_2_0__p<8 hex>`). No view is made at `name=`.
- **One name per table.** Two sources that resolve to the same `name=` on the same connection fail the publish and the load (`materialization-table-collision`); there is no opt-out. On a standalone server, a `name=` another package holds refuses that source's build (`table_owned_elsewhere` in the run's failures).
- **The target's container must exist.** `name="analytics.daily"` puts the table in `analytics`, which the connection must be able to write and which Publisher does not create. On a managed DuckLake connection the schema must be `main` or one the connection's `readableSchemas` lists.

## Identity and reuse

A materialized source's identity is its **`sourceEntityId`**: a content address of its connection and its build. Not the name, not the file, not the package version. So:

- **A rebuild with unchanged logic reuses the existing table** (skip-if-unchanged); changing the source builds fresh under a new address. `--force-refresh` and every scheduler fire defeat the skip; an incremental source is exempt from it and advances by its boundary instead (`reference/refresh.md`).
- **A republish by itself builds nothing on a standalone server**; reuse is a property of the next *run*.

## Readers of a materialized source

- **An `extend` that declares no `#(materialize)` reads the stored table** through the served copy: its own `extend` block is your text over the table, and is not a build target of its own. An extension that declares its own `#(materialize)` gets its own table, built over its parent's (`reference/chaining.md`).
- **A query, a view, a join or a source in a file that imports it** reads the table too, with the materialized source's own `where:` re-applied per caller.
- **`#@ -persist`** on an extension opts it out: it recomputes from raw on every query and never reads the table. Reach for it when a reader must not see stale rows, and remember it forgoes exactly the work materialization was there to save. It is Malloy core's own opt-out, and it is not deprecated. Declare it in a model file: written in the query text itself it is not opted out.
- Which queries over a reader route to the table is decided per query - a join to a source not stored with it or a nested column serves live for the queries that touch it (`reference/serving.md`).

## Every key

| On the tag | What it does | Where it is explained |
|---|---|---|
| `name="..."` | the target table (optional) | above |
| `refresh="incremental" watermark="col" [merge_key=["a","b"]] [lookback="2d"]` | refresh by bounded delta instead of a full rebuild; `lookback=` re-reads late rows (needs `merge_key=` and a date or timestamp watermark) | `reference/refresh.md` |
| `freshness.window="24h" freshness.fallback="live"` | per-source freshness objective | `reference/refresh.md` |
| `query_metadata.<key>="v"` | per-source cost-attribution properties | `reference/policy.md` |
| `inline=["j"]` | store a join_one as `j__<field>` columns (keyed by one equality, or several joined by `and`), or a join_many as a pair table | the main skill |
| `#@ -persist` (on a reader) | opt a reader out of the table | above |
| `#(rollup) grain=["a", "b"]` (on a measure) | store a derived rollup | `reference/serving.md` |

`name=` places the table the same way on every route (`#(materialize) name="analytics.daily"`, `#(rollup)`, a persisted view or query). Write it on `#(materialize)`: `#@ persist { name="analytics.daily" }` is an old key form that fails the load and names the rewrite, `#(materialize) name="analytics.daily"`. Do not write `storage=`: a copy in a lake is an extract (`#(extract)`), and a `storage=` declaration is rewritten into one at load (`reference/serving.md`).

A rollup takes `name=` too, as a prefix: `name="analytics.orders_rollup"` creates `analytics.orders_rollup__p<hash>`, the container placing it and the leaf starting its name, as `name=` does under `scope: "version"`; the hash, and so the identity, stays Publisher's. Without `name=` the table takes the readable name `<pkg>__<file>__<base>_by_<grain>__p<hash>`, in its base's database `name=` container if it has one. The leaf is lowercased in the name; one the name would otherwise rewrite (a space, punctuation, a leading digit, `__`), an empty one, or one ending in `__p<8 hex>`, fails the load (`rollup-invalid`). Changing the leaf renames the table: it is rebuilt once under the new name, and the auto-run that rebuilds it, or a later one, reclaims the old one under the rename rule (docs/materialization.md#the-rename-rule), a host-instructed run never does, and none does while a run still in progress or a run of another serving line names the old table, while a source the package serves may be at its name, or while another of the rule's guards holds.

Scope and schedule are declared once for the package, never per source (`reference/policy.md`).

**Legacy.** v1 wrote `#@ persist` on a source. A bare one still loads; one with a key (`name=` and the rest) warns `deprecated-persist-keys`, with the `#(materialize)` rewrite, and will fail the load in a future release. `sharing=` and `schedule=` are retired and fail the load now, on a source too (`persist-retired-key`): set them in `publisher.json`. See the main skill's note on legacy v1 chains.
