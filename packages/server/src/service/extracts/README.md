# extracts

## Purpose

The load-time and query-time half of the **extract** mechanism. An extract
(`#(extract) into="<managed>.<name>"`) is a copy of a query-shaped target (a
named query, a view, or a query-shaped source) in a managed DuckLake
catalog. It is read in place of its origin and never answered live. It is
one of materialization's two mechanisms; the other is a stored table. The
contract is [`docs/extracts.md`](../../../../../docs/extracts.md), and the rule
for what a reader is bound to is
[`docs/design/bindings.md`](../../../../../docs/design/bindings.md).

This directory holds the extract's **scan, describe, binding, re-root and
query checks**. It does not:

- plan, build, commit or reclaim an extract. That is `materialization/`
  (`plan/extract_plan.ts`, `run/extract_build.ts`,
  `run/extract_catalog.ts`); see
  [`../materialization/README.md`](../materialization/README.md).
- own the shared extract vocabulary (generations, resolution, snapshots,
  type grammars). That is `materialization/domain/`.
- compute the physical address. That is `address/extract_name.ts`; this
  directory supplies the connection identities it hashes.
- hold the origin sessions or the build's staged origin read. Those are
  `connections/types/` (`snowflake_session.ts`, `trino_session.ts`) and
  `materialization/run/`.

## Interface

**Public files:** `describe_extract.ts`, `extract_binding.ts`, `extract_live_check.ts`,
`extract_places.ts`, `extract_scan.ts`, `extract_types.ts`, `glob_re.ts`, `origin_checks.ts` and `own_query.ts`.

Other outside imports are recorded ratchet entries (`MODULE_PUBLIC_ALLOWLIST`)
or, for materialization, admitted by lint rule R12 (`MZ_MAY_IMPORT_EXTRACTS` in
`eslint.config.mjs`).

- [`extract_scan.ts`](./extract_scan.ts): `scanExtracts`, `ExtractScan`,
  `ExtractDeclaration`. Used by `package/` (including the load pool and
  worker), `compile/` and `retrieval/model/`.
- [`extract_binding.ts`](./extract_binding.ts): `ExtractBinder`,
  `ExtractBoundConnection`, `recordingExtractReads`. Used by
  `package/` (`package.ts`, `model.ts`, `package_load_gates.ts`,
  `load/package_load_pool.ts`), `environment/`, `query/` and `compile/`.
- [`extract_live_check.ts`](./extract_live_check.ts): `mismatchIn`, `KeptVerdicts`. Used by
  `compile/saves/`, which compares in the job, and `package/`.
- [`own_query.ts`](./own_query.ts): an extract's query as plain data, and its compile.
  Used by the job of `compile/saves/` that makes a version's saves, on the load worker.
- [`extract_types.ts`](./extract_types.ts): the conversion of an origin
  type to the DuckDB type an extract stores. Used by materialization's build
  (`host.ts`, `run/extract_build.ts`, `run/*_origin_read.ts`).
- [`describe_extract.ts`](./describe_extract.ts): `describeExtractColumns`, and
  `describeOutputTypes`, the types that a `.sql()` text gives.
  Used by `package/`, `environment/` and `controller/connection.controller.ts`
  (the describe route, with [`describe_request.ts`](./describe_request.ts)
  and [`proxy_route.ts`](./proxy_route.ts)).
- [`extract_query_checks.ts`](./extract_query_checks.ts),
  [`extract_reroot_query.ts`](./extract_reroot_query.ts),
  [`extract_result_metadata.ts`](./extract_result_metadata.ts): query-time
  checks and rewrites. Used by `query/model_serving.ts`,
  `compile/compile_source.ts`, `package/model.ts` and (`extract_query_checks.ts`)
  `package/package.ts`.
- [`extract_route_policy.ts`](./extract_route_policy.ts): used by
  `controller/connection.controller.ts`.
- [`origin_checks.ts`](./origin_checks.ts): `OriginChecks`, when a served version's
  extracts are described at their origins again: on a request, and beside a query once
  the last time is long ago. The findings are kept with the version's last check.
- [`extract_status_cache.ts`](./extract_status_cache.ts):
  `ExtractStatusCache`, used by `package/package.ts` for `/status`.
- [`extract_places.ts`](./extract_places.ts): `ExtractPlaces`, held by
  `environment/version_slot.ts`, answered by `package/package.ts`, and asked
  by a build (`run/extract_catalog.ts`).
- [`extract_pin.ts`](./extract_pin.ts),
  [`extract_rerooter.ts`](./extract_rerooter.ts),
  [`extract_rename.ts`](./extract_rename.ts),
  [`extract_stored_upstreams.ts`](./extract_stored_upstreams.ts): the R12
  modules materialization reads (`binding_lifecycle.ts`,
  `package_materialization.ts`, `plan_lifecycle.ts`,
  `run/extract_build.ts`, `serve/served_copy_*`). `extract_rerooter.ts` is
  also read by `model/model_runtime.ts`, `extract_pin.ts` by
  `query/model_serving.ts`, and `extract_stored_upstreams.ts` by
  `package/package.ts`.
- [`storage_rewrite.ts`](./storage_rewrite.ts): used by
  `model/compile_facts.ts`.

## Domain model

- **Declaration** (`ExtractDeclaration`, [`extract_scan.ts`](./extract_scan.ts)):
  the declaring file, query name, `into=` (connection and target),
  `targetKind` (`query`, `view` or `source`), and the `compare="exact"`
  columns. The scan (`ExtractScan`) also carries the text edits that re-root
  targets on their copies, model-level refinements and findings.
- **Address and generation.** An address is `<target>__x<16 hex>`, a content
  hash computed in `address/extract_name.ts`. It covers the extract query's
  canonical text and its ancestors', `into=`, the environment and package,
  and the identity of each connection read
  ([`extract_connection_identity.ts`](./extract_connection_identity.ts),
  [`extract_url_identity.ts`](./extract_url_identity.ts)): the dataset
  reached, never the credential. Generations are write-once tables
  `<address>__g<N>`; a manifest entry binds one.
  [`extract_name.ts`](./extract_name.ts) here only scrubs physical names
  from text a reader sees.
- **Description** ([`describe_extract.ts`](./describe_extract.ts)): for
  each output column, the origin type, the DuckDB type that holds every value
  exactly, and how each text leaf compares. One `OriginDescriber` per
  dialect (`*_describe.ts`); a `publisher` proxy is described by its remote
  ([`proxy_describe.ts`](./proxy_describe.ts)).
- **Finding** ([`extract_findings.ts`](./extract_findings.ts)): a code, a
  model location, why, and ordered fixes.
- **Outcome rule** ([`extract_origin_state.ts`](./extract_origin_state.ts)):
  each load code's subject is `text` (fails the load) or `origin_state`.
  With no generation bound, an `origin_state` code refuses that extract
  alone (409 `SOURCE_REFUSED`); with one bound, the generation keeps serving
  with a warning. A describe the session broker turned away is never held
  against the origin ([`describe_turned_away.ts`](./describe_turned_away.ts)).
- **Bound connection** (`ExtractBoundConnection`,
  [`extract_binding.ts`](./extract_binding.ts)): a real `Connection` with the
  managed connection's identity. A declared target's `.table()` compiles to
  its address in the storage destination (predicted columns before the
  first build, [`extract_columns.ts`](./extract_columns.ts)), and each
  statement reads the generation the bound manifest names
  ([`extract_rename.ts`](./extract_rename.ts)). A target with nothing bound
  is refused (`load-table-unbuilt`); one past `freshness.max` is refused
  (`load-table-expired`).
- **Place** ([`extract_places.ts`](./extract_places.ts)): where each bound
  build is, kept by the environment for each version from the build's first
  bind on. A statement compares it with the settings its own session was
  opened with, and a build does the same before it extends or copies one. A
  build elsewhere is lost until another build, though the catalog lists it.
  Its commit's id is read right after the bind. A published version's are also
  in its row of `version_bindings`, read before its first bind after a restart. The
  row also holds the tables of its last manifest, and the keys of the saved models
  that its bind uses, which a start then does not delete.
- **Pin** ([`extract_pin.ts`](./extract_pin.ts)): a query pins the binding
  store once. Every statement it runs reads the generations that pin holds,
  and expiry is measured at the query's start.

## Architecture

**Load.** The scan reads every declaration from Malloy's own parse
_before_ the package compiles, because a reader compiled first would
resolve to the catalog's own `main.<name>`. A retired `storage=` fails the
load with its `#(extract)` rewrite as the message
([`storage_rewrite.ts`](./storage_rewrite.ts)). The `ExtractBinder` is
built per package Malloy config (`Package.buildPackageMalloyConfig`) and
registered as that config's rerooter
([`extract_rerooter.ts`](./extract_rerooter.ts), a leaf with no imports, so
the model runtime can ask without loading the binder). At every compile it
hands the compile an `ExtractBoundConnection` in place of the managed
connection. The describe runs at load, before any build, bounded by
[`describe_timeout.ts`](./describe_timeout.ts). The plan's waits that ran out
have a limit together too. An extract that ran into one, and every extract of a
connection that was silent, is waited for out of a share of its own until it
answers
([`extract_plan_waits.ts`](./extract_plan_waits.ts)). A load, and a compile
check, wait for a database that does not answer once, however many of their
compiles read it
([`extract_schema_waits.ts`](./extract_schema_waits.ts)). An extract is built
over the stored tables its query reads, and refused when the build plan refused
that upstream ([`extract_stored_upstreams.ts`](./extract_stored_upstreams.ts)).

**Query time.** A view target's call is re-rooted per query as a text
rewrite ([`extract_reroot_query.ts`](./extract_reroot_query.ts)); named
queries and query-shaped sources are re-rooted in the model text at
compile. [`extract_query_checks.ts`](./extract_query_checks.ts) refuses, on
the compiled query, what a copy answers differently from live: a
refinement `where:` on a non-whereable output
(`EXTRACT_REFINEMENT_REFUSED`) and a `timezone:` that reads a zone-dependent
output (`EXTRACT_TIMEZONE_REFUSED`), using the target's shape from
[`extract_target_shape.ts`](./extract_target_shape.ts).
[`extract_result_metadata.ts`](./extract_result_metadata.ts) restores the
target's result metadata so drills resolve. The connection routes never
show a declared target in `main`
([`extract_route_policy.ts`](./extract_route_policy.ts)).

**Concurrency and state.** No locks are taken here. The binder holds
per-load caches in `WeakMap`s (scans, describes, bound connections,
rerooted texts) and the package's bound entries. `ExtractStatusCache`
answers `/status` from memory and refreshes in the background, with each
read bounded and hung reads capped. The pin uses async-context storage for
the query's lifetime. Binding changes arrive through materialization's bind
path (`materialization/binding_lifecycle.ts`). Nothing here writes
persistent storage; generations live in the managed catalog, written by the
build.

**Dependencies in:** `materialization/domain/` (binding, generations,
resolution, snapshots, freshness, watermark, gate policy, table paths,
native and dialect types), `materialization/plan/declaration.ts` and
`materialization/index.ts`; `model/ir/` (`extract_query_shape.ts`,
`extract_view_reads.ts`, `source_root.ts`, `compiled_model.ts`,
`prepared_query.ts`) and `model/compile_facts.ts`; `inputs/` (binding
check, uncached schema read); `governance/` (`build_statement.ts`,
`authorize_routes.ts`); `connections/` (session types, identity views,
managed catalog scope); `address/`; `core/`; `duckdb/`;
`sessions/scope.ts`; `deprecated/malloynb.ts`.

**Dependencies out:** `package/`, `environment/`, `query/`, `compile/`,
`model/`, `materialization/` (R12 modules only), `controller/`,
`retrieval/model/`, `versions/version_file_hashes.ts` (the leaf
[`glob_re.ts`](./glob_re.ts)), and `connections/types/snowflake_session.ts`
(`describe_timeout.ts`).

## Where to start reading

1. [`extract_scan.ts`](./extract_scan.ts): the header, then
   `ExtractDeclaration` and `ExtractScan`.
2. [`extract_binding.ts`](./extract_binding.ts): the header, then
   `ExtractBinder` and `ExtractBoundConnection`.
3. [`describe_extract.ts`](./describe_extract.ts) and
   [`extract_origin_state.ts`](./extract_origin_state.ts): the describe and
   the outcome rule.
4. [`extract_query_checks.ts`](./extract_query_checks.ts): the query-time
   refusals.
