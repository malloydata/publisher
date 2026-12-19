---
"@malloy-publisher/server": minor
---

One name, one casing and one status for each value the API returns

This release settles the values Publisher returns, so a client can branch on them without parsing text. Values that no server sends any more are gone, renamed values follow one convention per family, and a condition answers one HTTP status everywhere. Every change below is breaking for a client that reads the old value. Nothing changes in a model, a package or `publisher.json`, except the warning codes a package load reports.

**The conventions.** Finding, warning and refusal codes are kebab-case. An error `reason` is UPPER_SNAKE. A response enum value is snake_case. A field is camelCase. A log `code` is lower_snake. A retired annotation route fails as `<route>-retired`, a retired key as `<route>-retired-key`, and a deprecated route warns as `deprecated-<route>`. "Refused when the package loaded" answers 409; "awaiting a build" or "stored data missing" answers 409; 503 only means "retry on another server" and always carries a `reason`. One word per concept: `bound`, `live`, `stale_ok`, `refused`, `unreadable`, `report`. Every code family is declared in a TypeScript union and a docs table.

**What to do.** Find each value your client reads in the tables below and read the new one. A generated client regenerates from `api-doc.yaml`.

## Error reasons and statuses

| Old | New |
|---|---|
| `MANIFEST_NOT_FOUND` (400), `MANIFEST_INVALID` (422), `MANIFEST_BIND_FAILED` (500, or 503 when transient) | `MANIFEST_UNAVAILABLE`, same statuses |
| `MANIFEST_VERSION_MISSING`, `MANIFEST_VERSION_INVALID` | `PACKAGE_VERSION_MISSING`, `PACKAGE_VERSION_INVALID` |
| `TABLE_OWNED_ELSEWHERE`, `TABLE_OWNERSHIP_UNVERIFIED` on a build: 400 | 409 (as the drop path already answered) |
| `VERSION_NOT_LATEST`: 400 | 409 |
| 503 with no reason (server busy, package admission, dry-run capacity, live-reload connection limit) | 503 `ADMISSION_REFUSED`, `Retry-After: 5` |
| package load stopped by a busy database (`database_busy`): 503, no reason | 503 `CONNECTION_POOL_EXHAUSTED` when this server's sessions for the connection were all taken, otherwise `DATABASE_BUSY`; `Retry-After: 5` |
| connection pool exhausted: 502, no reason | 503 `CONNECTION_POOL_EXHAUSTED`, `Retry-After: 5`, the connection named in the message |
| version registry unbound: 503, no reason | 409 `VERSION_REGISTRY_UNBOUND` |
| `unbuiltReason: unbuilt` | `unbuiltReason: awaiting_build` |
| `EXTRACT_SQL_REFUSED` | removed (never returned) |
| v0 `Error.details` | removed (never sent) |
| 413 result too large | gains `capType`: `rows`, `bytes` or `unserializable` |
| MCP tool error | gains `details` with the REST body's side fields (`refusalReason`, `unbuiltReason`, `extract`, `extractFindings`, `problems`, `capType`) |

The full reason list, with each status, is the new "Error reasons" table in docs/api-overview.md.

## Materialization, extracts and serving

| Old | New |
|---|---|
| `MaterializationItem.state: built`; `counts.built` | `bound`; `counts.bound` |
| `archiveStatus: archive \| unarchive` (PackageVersion, PackageServingState, `/status` entry, Package; PATCH body) | boolean `archived`; PATCH takes `{"archived": true}` or `false`, and `{"archiveStatus": …}` answers 400 |
| `SourceFailure.code` `table-owned-elsewhere`, `table-ownership-unverified`, `incremental-merge-key-null` | `table_owned_elsewhere`, `table_ownership_unverified`, `incremental_merge_key_null` |
| `SourceFailure.code` `extract-precision-lost`, `extract-merge-key-invalid`, `extract-generation-unconfirmed`, `extract-build-conflict` | `code: extract_finding`, with the old code in `extractFinding.code` |
| extract build failure `extract-merge-key-invalid` (repeated key / null key) | `extract-merge-key-not-unique` / `extract-merge-key-null`; the declaration case keeps `extract-merge-key-invalid` |
| `UpstreamTableSchema.unread` `no_catalog`, `read_failed` | `unparseable`; the failure itself: `connection_failed`, `timed_out`, `catalog_query_failed` or `not_read` (one shared `UnreadReason` set) |
| `manifestBindingStatus: live_fallback` | removed; read `bind_failed` |
| `QueryResult.servedFrom: storage` | removed; values are `database`, `extract`, `live_fallback` |
| `RefusedSource.tier: preaggregate`, `PersistSourcePlan.origin: preaggregate` | removed; read `origin: rollup`. `ManifestEntry.origin: preaggregate` is still accepted on input and never emitted |
| `RefusedSource.reason` `given`, `given_in_persisted_query`, `partition_without_storage`, `partition_column_unknown`, `partition_column_not_public`, `preaggregate_over_dynamic_source`, `not_duckdb_portable`, `public_surface_unknown`, `read_only_dialect`, `rollup_name_collision`, `unreadable_grain` | removed (never produced); `read_only_dialect` is `connection_cannot_hold_table` |
| `SkipReason: CROSS_CONNECTION` | removed |
| `ManifestEntry.upstreamReuse: recomputed`, `upstreamRecomputeReason` | removed |
| `ServeVerdict` `tier: colocated`, `verdict: not_built`, reasons `shadowed`, `destination_missing`, `types_unrecorded`; fact `stringsCompare`; `upstream_contract_*` | removed (never produced) |
| `ServeVerdict.servedCopyPending`, `ServeVerdict.views` (`ViewServeVerdict`), `PersistSourcePlan.partition`, `BuiltFromTable.storageDestinationName`, `SourceFailure.staleUpstreams` | removed (never produced) |
| `POST …/materializations/{id}?action=stop` | `?action=cancel`; `stop` answers 400 |
| `MetadataMethod: sampled \| history` | removed |
| `PackageEmbeddingIndex` `status: cooldown \| too-many-entities`, `reason: too-many-entities`, `stage` | removed |

## Package warning and finding codes

| Old | New |
|---|---|
| `deprecated-filter-annotation` | `deprecated-filter` |
| `database-table-unread` | `database-table-unreadable` |
| `persist-incremental-no-merge-key`, `-shared-address`, `-late-rows`, `-merge-key-not-unique`, `-check-failed` | `incremental-no-merge-key`, `incremental-shared-address`, `incremental-late-rows`, `incremental-merge-key-not-unique`, `incremental-check-failed` |
| `#(index_values)`: `index-invalid` | `index-values-retired` |
| `#(preaggregate)` / `#@ preaggregate`: `rollup-invalid` | `preaggregate-retired` |
| `namespace=` on `#(rollup)`: `rollup-invalid` | `rollup-retired-key` |
| `classification-malformed` | `classification-unread` |
| `skill-sets-unavailable` | `skill-sets-not-served` |
| `row-level-gate-negated-membership` for a gate too deep to check | `row-level-gate-unchecked` |
| `notebook-<x>` (20 report lint codes) | `report-<x>` |
| `tile-does-not-compile` | `report-tile-compile-failed` |
| `dashboard-lint` (uncoded report findings) | a code per finding (`report-givens-*`, `report-drill-*`, `report-tile-*`, `report-dashboard-*`, …); the table is in docs/reports.md |
| 26 former codes kept as "retained" in the spec (`preaggregate-*`, `persist-source-refused`, `storage-column-type-mismatch`, `database-column-type-mismatch`, `stored-native-schema-missing`, …) | removed from the spec and docs; the Console no longer folds them |
| report `kind: dashboard \| notebook` on `POST …/compile` | removed; read `layout` |
| schema `DashboardManifest`; `DashboardTile` | `CompiledReportManifest` (same wire shape); `ReportTile` |

## MCP tools

| Old | New |
|---|---|
| `search_database_schema` output `ranking` | `retrieval` (same values) |
| `reload_package` `status: "reloaded"` | removed |
| `reload_package` `mode: "in-place"` | `recompiled`; REST `?reload=true` reports it as `reloadMode` |
| `get_context` `target_type` | gains `query`; `retrieval_reason` values are declared and documented |

## Metrics (for dashboard owners)

| Metric | Old | New |
|---|---|---|
| `publisher_annotation_findings_total` | label `outcome` (`invalid`, `not_built`) | `severity` (`error`, `warn`) |
| `publisher_extract_refusals_total` | — | `reason="catalog_unreadable"` |
| auto-load, drop-tables, rebind, package reloads and install, LLM calls | `outcome="failure"` | `outcome="failed"` |
| `publisher_served_copy_bind_total` (manifest) | `success`, `failure` | `bound`, `failed` |
| `malloy_package_load_duration` and siblings | `malloy_package_name` | `malloy.package` |
| `publisher_report_writes_total` | `reason="installed_from_location"` | `reason="versioned"` |
| `publisher_report_lint_findings_total` | `code="dashboard-lint"` | the finding's own code |
| `malloy_model_query_duration`, `malloy_model_query_scanned_bytes` | `malloy.model.query.name`, `malloy.model.query.source` | removed (on the `publisher.query` span instead) |
| `publisher_materialization_plan_findings_total` | `rollup_bases_copy_failed`, `extensions_not_over_parents` | `rollup_base_copy_failed`, `extension_not_over_parent` |
| `publisher_query_route_total` | `reason="CROSS_CONNECTION"` | removed |
| `publisher_authorize_row_level_rejected_total` | a gate too deep to check counted as `cause="source_line_gate_negated_membership"` | its own `cause="source_line_gate_unchecked"`; a query on the old label alone now misses those gates |

Log codes: `duckdb_connection_unrecoverable` is `duckdb_instance_unrecoverable`, the store's is `store_unrecoverable`, and the kept-table guards and plan findings are lower_snake.

## Settings

`packageInlineFields` now defaults to `off`. A package response (`GET …/packages/{pkg}` and each entry of `GET …/packages`) no longer carries the deprecated inline fields; read each at its own route, or set `PUBLISHER_PACKAGE_INLINE_FIELDS=on` for this release:

| Field | Read it at |
|---|---|
| `status`, `loaded`, `archived`, `servedRevision`, `sourceContentSha`, `manifestBindingStatus`, `manifestEntryCount`, `boundManifestUri` | `GET …/packages/{pkg}/status` |
| `buildPlan` | `GET …/packages/{pkg}/build-plan` |
| `embeddingIndex` | `GET …/packages/{pkg}/embedding-index` |
| `classification` | `GET …/packages/{pkg}/classification` |
| `secureGivens` | each model's `givens[].secure` at `GET …/packages/{pkg}/entities` |

`warnings` and `exploresWarnings` stay on the package. A `?reload=true` response still carries `servedRevision` and `sourceContentSha`. A `GET /status` package entry becomes slim: only what a reconcile reads (`resource`, `name`, `versionId`, `latestVersion`, `loaded`, `archived`, `status`, `manifestBindingStatus`, `boundManifestUri`, `boundManifestDigest`, `extracts`, `materializationDigest`), not the whole package response.
