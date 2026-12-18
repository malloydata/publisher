# Extracts

The **extract** mechanism's load-time and query-time half. An extract
(`#(extract) into="<managed>.<name>"`) is a copy of a query-shaped target (a
named query, a view, or a query-shaped source) in a managed DuckLake catalog.
It is read in place of its origin and never answered live. It is one of
materialization's two mechanisms (the other is a stored table). This
directory holds the extract's **scan, describe, binding, re-root and query
checks**. Its plan join, build, commit and reclaim live in `materialization/`
(`plan/extract_plan.ts`, `run/extract_build.ts`, `run/extract_catalog.ts`), and
the shared vocabulary lives in `materialization/domain/`
(`extract_generation.ts`, `extract_resolution.ts`, `extract_snapshots.ts`). See
[`../materialization/README.md`](../materialization/README.md) for the
two-mechanism model. The contract is
[`docs/extracts.md`](../../../../../docs/extracts.md). In
[server-domain.md](../../../../../docs/design/server-domain.md#15-the-versionslots-runtime-state-and-the-binding)
extract generations are part of a version's Binding (§1.5), and "one extract
build per address wins" is a run guarantee (§1.6).

## The model

**Declaration** (`ExtractDeclaration`, `extract_scan.ts`). Each declaration
holds the declaring file, the query name, `into=` (connection and target),
`targetKind` (`query`, `view` or `source`), the `compare="exact"` columns, and
`generatedFrom` when the load rewrote a retired `storage=` into it
(`storage_rewrite.ts`). The **scan** (`scanExtracts` into an `ExtractScan`)
reads every declaration from Malloy's own parse *before* the package compiles,
because a reader compiled first would resolve to the catalog's own `main.<name>`.
The scan also produces the text edits that re-root targets on their copies,
the model-level refinements, and the findings.

**Address** (`extract_name.ts`). An address is `<target>__x<16 hex>`, a content
hash over the extract query's canonical text and its ancestors' (code tokens
only, so a comment does not move it), `into=`, the environment and package,
and the **identity** of each connection read (`extract_connection_identity.ts`,
which covers the dataset reached and not who reaches it, matching Credible's
fingerprinter, and `extract_url_identity.ts` for a file read by URL). It never
covers emitted SQL. **Generations** are write-once tables `<address>__g<N>`.
A manifest entry binds one.

**Describe** (`describe_extract.ts`). At load, before any build, the describe
reads each output column's origin type, with no rows read, through an
`OriginDescriber` per dialect (`*_describe.ts`, with dedicated sessions for
Snowflake, Trino and Databricks). It judges each type into the DuckDB type that
holds every value exactly, and each text leaf's comparison
(`extract_types.ts`). A `publisher` proxy is described by its remote
(`proxy_describe.ts`, and the route the remote runs, `proxy_route.ts`,
`describe_request.ts`). The describe is bounded (`describe_timeout.ts`). A
broker turn-away says nothing of the origin (`describe_turned_away.ts`).
Findings follow one contract (`extract_findings.ts`): a code, a model location,
why, and ordered fixes.

**The outcome rule** (`extract_origin_state.ts`). Each load code concerns
either `text`, which fails the load, or `origin_state`. With no generation
bound, an `origin_state` code refuses the extract alone. With one bound, the
generation keeps serving with a warning (the origin-state hold, a named
exception to P3).

**Binding** (`extract_binding.ts`). The `ExtractBinder` is built per package
Malloy config (`Package.buildPackageMalloyConfig`) and registered as that
config's rerooter (`extract_rerooter.ts`, a leaf, so the model runtime can
ask without loading the binder). At every compile the load pool runs, it
re-scans and hands the compile an **`ExtractBoundConnection`** in place of the
managed connection. That connection is a real `Connection` with the managed
connection's identity and its own digest. A declared target's `.table()`
compiles to its address in the storage destination (predicted columns before
the first build, from `extract_columns.ts`). Each statement then reads the
generation the bound manifest names (`extract_rename.ts`) and is held to the
managed connection's scope. A target with nothing bound is refused
(`load-table-unbuilt`). A target past `freshness.max` is refused 409
(`load-table-expired`). Never-live is a property of the compiled model, not of
each query.

**The pin** (`extract_pin.ts`). A query pins the binding store once
(`materialization/domain/binding.ts`). Every statement it runs reads the
generations that pin holds, and expiry is measured at the query's start.

**Query time.** A call of a view target is re-rooted per query as a text
rewrite (`extract_reroot_query.ts`). Named queries and query-shaped sources
are re-rooted in the model text at compile. `extract_query_checks.ts` refuses
what a copy answers differently from live, decided on the compiled query
using the target's shape from `extract_target_shape.ts`: a refinement `where:`
on a non-whereable output (`EXTRACT_REFINEMENT_REFUSED`) and a caller's
`timezone:` (P4's named exception). `extract_result_metadata.ts` restores the
target's own result metadata so drills resolve. The connection routes never
show a declared target in `main` (`extract_route_policy.ts`).

**Over stored tables** (`extract_stored_upstreams.ts`). An extract is built over
the stored tables its query reads, never the raw origin under them, and it is
refused when the build plan refused that upstream.

State: the binder holds per-load caches (scans, describes, bound connections
in `WeakMap`s keyed by managed connection) and the package's bound entries.
`ExtractStatusCache` answers `/status` from memory and refreshes in the
background, bounded. No lock is taken here. Binding changes arrive through the
package's bind path in `materialization/binding_lifecycle.ts`.

## Map

**Scan and declaration:** `extract_scan.ts` (the pre-pass: declarations,
re-root edits, refinements, findings, generated names), `storage_rewrite.ts`
(retired `storage=` to a generated `#(extract)`), `extract_origin_state.ts`
(the outcome rule's subjects).

**Identity and naming:** `extract_name.ts` (the content address),
`extract_connection_identity.ts`, `extract_url_identity.ts`,
`databricks_names.ts` (workspace host).

**Describe:** `describe_extract.ts` (entry, describers, judging),
`extract_types.ts` (the conversion rule), `extract_findings.ts`,
`describe_timeout.ts`, `describe_turned_away.ts`, `describe_request.ts`;
`postgres_describe.ts`, `bigquery_describe.ts`, `duckdb_describe.ts`,
`snowflake_describe.ts`, `sqlserver_describe.ts`, `mysql_describe.ts`,
`databricks_describe.ts`, `trino_describe.ts`; `proxy_describe.ts`,
`proxy_route.ts`.

**Origin sessions and types** (shared with the build's origin reads in
`materialization/run/*_origin_read.ts`): `snowflake_session.ts`,
`trino_session.ts`, `trino_row_stream.ts`, `databricks_build_session.ts`,
`duckdb_type.ts`, `trino_type.ts`, `databricks_type.ts`,
`staged_origin_read.ts` (an origin with no passthrough, streamed to NDJSON and
read back typed), `staged_origin_refusal.ts`.

**Binding and serving:** `extract_binding.ts` (`ExtractBinder`,
`ExtractBoundConnection`), `extract_rerooter.ts` (the leaf registry),
`extract_columns.ts` (predicted columns), `extract_rename.ts` (address to
generation in SQL), `extract_pin.ts`, `extract_stored_upstreams.ts`,
`extract_status_cache.ts`.

**Query-time checks:** `extract_reroot_query.ts`, `extract_query_checks.ts`,
`extract_target_shape.ts`, `extract_result_metadata.ts`,
`extract_route_policy.ts`.

## Seams

- **Depends on:** `materialization/domain/` (binding store, generations,
  resolution, snapshots, freshness, watermark, gate policy, table paths, native
  types). `materialization/plan/declaration.ts` is the one non-domain
  materialization import (rule R10 admits `readRoute`, `declares` and
  `storageOf`), and `materialization/index.ts` is used by four describers.
  `governance/ir/` provides every IR read (`extract_query_shape.ts`,
  `extract_view_reads.ts`, `source_root.ts`, `compiled_model.ts`,
  `prepared_query.ts`). Also `inputs/` (binding check, uncached schema read),
  `dialects/` (Trino and MySQL entries), `compile_facts.ts`,
  `build_statement.ts`, `query_metadata.ts`, `annotation_reader.ts`,
  `malloy_text.ts`, `view_call.ts` and `deprecated/malloynb.ts`.
- **Depended on by:** `service/package.ts` (builds the binder, the status
  cache, the describes), `model.ts`, `model_serving.ts`, `compile_source.ts`,
  `compile_facts.ts`, `environment.ts`, `package_load_gates.ts`; the
  package-load pool and worker (`extract_scan.ts`, `extract_binding.ts`) and
  `served_copy_compile.ts`; `controller/connection.controller.ts` (the describe
  route and route policy); `retrieval/model/package_entities.ts`.
  From materialization, rule R12 admits only nine modules: `extract_types`,
  `staged_origin_read`, `duckdb_type`, `databricks_type`, `trino_type`,
  `extract_rename`, `extract_rerooter`, `extract_pin` and
  `extract_stored_upstreams`. Their importers are `host.ts`,
  `binding_lifecycle.ts`, `package_materialization.ts`, `plan_lifecycle.ts`,
  `serve/served_copy_config.ts`, `served_copy_serve.ts`,
  `run/extract_build.ts`, `extract_staged_build.ts` and the
  `run/*_origin_read.ts` modules.
- **Placement:** the origin sessions and type grammars serve materialization's
  build as much as the describe. The extract's half is split across this
  directory and `materialization/{plan,run}`.
