<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.23.0

0.23.0 is a breaking minor. Some packages that load on 0.22.x fail the load on 0.23.0, some API
values change, and the store gains a migration. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): annotations that now fail the load, or warn.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, reasons, enum values, fields and codes.
3. [Operators](#3-operators): store migrations, downgrades, metrics, settings and logs.
4. [Check before you upgrade](#4-check-before-you-upgrade): find the failing annotations first.

Each row cites the pull request that made the change. The release notes on the
[GitHub Release](https://github.com/malloydata/publisher/releases) carry the full note for each.

## Status of this guide

Some of 0.23.0's changes are still open pull requests. Their rows are marked **Pending #N**, and
describe the pull request as it stands; they may change before it merges. A row with no marker has
merged to `main`.

| Pull request | What it changes | Status |
| --- | --- | --- |
| #2373, #2377, #2378, #2380, #2381, #2382, #2383, #2384, #2389, #2390, #2392, #2393, #2394, #2399 | Annotation, extract, materialization and API changes below | Merged |
| #2372 | Schema drift: a published version refuses only its broken parts | **Pending** |
| #2400 | One name, one casing and one status per API value: renames and deletions | **Pending** |
| #2401 | One `-key` deletion policy on every route, read as the compiler merges it | **Pending** |
| Branch `agent-hidden-no-effect` | `#(agent-hidden)` has no effect | **Pending**: no pull request yet |

When a pending pull request merges, drop its **Pending** markers here and move its row in the table
above to Merged. Where #2400 renames a code a merged row cites, the row gives both: the code on
`main` today, and the name #2400 gives it.

## 1. Package authors (models)

### Fails the load

Each of these loaded on 0.22.x (most with a warning, some silently) and now fails the publish and
every load. The error names the file, the line and, where there is one, the exact rewrite.

| Written on 0.22.x | Code | Write instead | Example | PR |
| --- | --- | --- | --- | --- |
| `##(text)` or `#(text)`, line or block (`##\|(text) … \|##`) | `text-retired` | The same note spelled `(markdown)`, at the same level, where `#(markdown)` is read (the model, a source, a named query, a given). Anywhere else, such as on a field, remove the note. | `##(text) Revenue by region` → `##(markdown) Revenue by region` | #2380 |
| `#(preaggregate)` (any case, glued, `##`) | `rollup-invalid`; `preaggregate-retired` with #2400 (pending) | `#(rollup)` with the same keys | `#(preaggregate) grain=["a"] name="s.t"` → `#(rollup) grain=["a"] name="s.t"` | #2381 |
| `#@ preaggregate` (any case, nested `#@ preaggregate { … }` too) | `rollup-invalid`; `preaggregate-retired` with #2400 (pending) | `#(rollup)`, a comma grain becoming a list; `grain`, `name` and `freshness.*` carry over; `storage=` and keys `#(rollup)` lacks (`refresh=`) are left out and named | `#@ preaggregate grain="a, b"` → `#(rollup) grain=["a", "b"]` | #2381 |
| `#@ preaggregate … name=@env.X` | `rollup-invalid`; `preaggregate-retired` with #2400 (pending) | `#(rollup)` with `name=` written by hand | `name=@env.TABLE` → `name="schema.table"` | #2381 |
| `#@ -preaggregate` | `rollup-invalid`; `preaggregate-retired` with #2400 (pending) | Nothing: remove it, and the `#@ preaggregate` lines above it that it cleared | | #2381 |
| A retired-spelling note that writes two grains (`#@ preaggregate { grain="a" } grain="b"`) | `rollup-invalid` | One `#(rollup)` line per grain | `#(rollup) grain=["a"]` and `#(rollup) grain=["b"]` | #2381 |
| `namespace=` on `#(rollup)` (any case, beside any key) | `rollup-invalid`; `rollup-retired-key` with #2400 (pending) | `name="<namespace>.by_<grain>"`, as the message prints | `#(rollup) grain=["category"] namespace="analytics"` → `#(rollup) grain=["category"] name="analytics.by_category"` | #2381 |
| An unknown key, or `namespace=`, on `#(rollup)` in a `.malloynb` cell (not read there before) | `rollup-unknown-key`, `rollup-invalid` | As in a `.malloy` file | | #2381 |
| A key written under an `#(extract)` key that takes one value: under `into=`, `refresh=`, `watermark=`, `merge_key=`, `lookback=`, `freshness.window=` or `freshness.max=` | `extract-unknown-key` | Remove the key the message names; it did nothing | `#(extract) into="lake.orders" refresh="incremental" watermark="updated_at" refresh.extra="x"` → drop `refresh.extra="x"` | #2389 |
| A `query_metadata` value that is not a string (a number, `@true`, a date, a list), on any layer: `#(materialize)`, `#(extract)`, `## query_metadata`, `#@ query_metadata`, `publisher.json` `queryMetadata` | `query-metadata-invalid` | Quote the value exactly as written | `query_metadata.cost_center=42` → `query_metadata.cost_center="42"` | #2389 |
| A `query_metadata` property name that is not plain (`cost-center`, `1abc`, nested `a.b`), on any layer | `query-metadata-invalid` | A plain name | `query_metadata.cost-center="x"` → `query_metadata.cost_center="x"` | #2389 |

**The `namespace=` table is renamed.** A `name=` leaf cannot spell the readable name `namespace=`
gave the table, so after the rewrite the table is rebuilt once under its new name, and the old one is
dropped once the new one serves (#2381). The other preaggregate rewrites plan the same rollup at the
same table name, so nothing rebuilds. The full mapping is in
[materialization-migration.md](materialization-migration.md#preaggregate).

**`query_metadata` on `#(extract)` is new in 0.23.0** (#2382). A value it cannot read fails as
`query-metadata-invalid`, the same as on every other layer (#2389).

### Fails the load: annotation routes read as the compiler reads them

| Written on 0.22.x | Code | Write instead | Example | PR |
| --- | --- | --- | --- | --- |
| An `#(extract)`, or a retired `storage=`, built on a source whose field is classified in a bracket, block or near-miss spelling (`#[classification]`, `#\|(classification) … \|#`, `#( classification )`) | `extract-invalid` | Do not extract a classified field (its copy holds columns only, so the class would be lost), as already required for `#(classification)` | | #2392 |
| A block-form `#\|(rollup)` inside a definition that declares `#(extract)` | `extract-and-stored` | Remove one: a definition is extracted or stored, not both, as the line form already required | | #2392 |
| A `#(carries)` or `#(classification)` in a spaced or cased spelling (`#( carries )`, `#(Classification)`) on a source that exposes a field off its `#(carries)` list | The leak check's failure, as for the exact spelling | Fix the leak; spell the note `#(carries)` or `#(classification)` (a near-miss spelling also warns `annotation-near-miss` with the spelling to write) | `#( classification ) phi` → `#(classification) phi` | #2392 |
| A deletion of a key the route does not read: `#(index) -bogus`, `#(extract) -bogus` (loaded silently) | `index-unknown-key`, `extract-unknown-key` | Remove the deletion. On the `#` tags Publisher owns it warns instead: `# drill { -bogus }` (`drill-unknown-key`), a given's `# -bogus` (`given-control-unknown-key`) | `#(index) -bogus` → `#(index)` | **Pending #2401** |

### Changes behaviour without failing

| Written | 0.22.x | 0.23.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `#@ name="t" -persist` or `#\|@ -persist \|#` on a source | Served from its stored table | Opts out of `#@ persist`, served live, as Malloy deletes `persist` wherever it is written on the `@` route | Remove the `-persist` if you want the table served | #2392 |
| `#@-persist` (glued) on a source | Opted out | No longer an opt-out: Malloy routes it nowhere, so the source is served from its stored table; the load keeps warning the prefix is malformed | Write `#@ -persist` | #2392 |
| A key set, deleted with `-key`, then set again with `key=` on the same route of the same object | The later `key=` restored the key | The key stays deleted, as Malloy merges it; the load warns `annotation-deleted-key-reset`, naming the lines. Only a `storage=` source rewritten to an extract builds differently: `#(materialize) storage="lake" freshness.window="1h"`, then `-freshness.window`, then `freshness.window="2h"` writes the extract with no `freshness.window` | Write `key:=…` to set it again (`freshness.window:="2h"`), or remove the `-key` | **Pending #2401** |
| `#(materialize) -storage` (or `-name`, or any key it reads); `-freshness.window`, `-query_metadata.team`; `-storage` or `-sharing` on a view or named query | Failed the load (`materialize-invalid`, `query-metadata-invalid`, `materialize-retired-key`) | Loads: the deletion follows the compiler, and a deleted retired key declares nothing | Nothing | **Pending #2401** |
| `#(rollup) grain=[…]` on a measure, then a `#(rollup) -storage` line | Failed the load, `rollup-invalid` ("needs grain=[…]") | Loads: a line that only deletes keys deletes them from the line above, so the rollup keeps its grain | Nothing | **Pending #2401** |
| `#@ persist` then `#@ -name` on a source | Warned `deprecated-persist-keys` for the deleted key | No warning | Nothing | **Pending #2401** |
| `#(agent-hidden)`, `##(agent-hidden)` | Hid the source from agent retrieval and the agent catalog | **No effect.** The note is parsed and warns `deprecated-agent-hidden`; nothing else reads it, so the source is retrieved and listed like any other | Where a source must stay out of agents' view, leave it out of `index.malloy`'s `export { … }` (it then answers 404 by name). Otherwise remove the note | **Pending** (branch `agent-hidden-no-effect`) |

### Deprecated: still read, warns

These load on 0.23.0 with a warning. Move off them now.

| Written | Warning | Write instead | Failure | PR |
| --- | --- | --- | --- | --- |
| `storage=` on a source | `storage-rewritten` | The `#(extract)` line the warning prints | "This will fail the load in a future release." | #2383 |
| `#@ persist` with a Publisher key on a source (`name=`, `refresh=`, …) | `deprecated-persist-keys` | The `#(materialize)` line the warning prints | "This will fail the load in a future release." | #2383 |
| `#(agent-hidden)`, `##(agent-hidden)` | `deprecated-agent-hidden` (`agent-hidden-invalid` on a field or a query output, where nothing reads it) | Leave the source out of `index.malloy`'s `export { … }`, but only where answering 404 by name is acceptable: `#(agent-hidden)` keeps the source queryable by name, curation does not. Where it must stay queryable, keep the mark for now. **Pending** (branch `agent-hidden-no-effect`): the mark has no effect at all ([above](#changes-behaviour-without-failing)) | Deprecated; no release is named | #2380 |
| `##(filters)` | `deprecated-filters` | Convert the notebook to a report, with a `given:` per filter ([givens.md](givens.md), [reports.md](reports.md)) | Deprecated; no release is named | #2380 |
| `#(filter)` on a source | `deprecated-filter-annotation`, renamed `deprecated-filter` by #2400 (pending) (now also for a source a `.malloynb` declares) | A `given:` read in the source | Deprecated; no release is named | #2380, #2389 |

**New warnings on keys** (#2380), none of which fails a load: a given's `#` tag with a key other than
`label`, `description`, `control`, `range_min`, `range_max` or `suggest` warns
`given-control-unknown-key`; `# drill` with a key other than `to` or `given`, `drill-unknown-key`;
the model's `## dashboard` with a key other than `columns`, `dashboard-unknown-key`.
[annotation-reference.md](annotation-reference.md) lists each tag's keys.

### Already failing since 0.19.1

A reminder, not a 0.23.0 change: `#(index_values)`, in any form, has failed the load as
`index-invalid` since 0.19.1. Write `#(index)` (#2312). #2400 (pending) renames its code
`index-values-retired`.

## 2. API clients and hosts

### HTTP statuses and reasons

| Request | 0.22.x | 0.23.0 | PR |
| --- | --- | --- | --- |
| A query reading a stored table or an extract whose data file was deleted | 400 `Query execution failed`, quoting the file path | 409 `reason: STORED_DATA_MISSING`, naming the source, no path; a retry fails the same way until a rebuild | #2389 |
| A query on an extract whose destination's catalog cannot be read | 503 with `Retry-After: 5` | The same, plus `reason: EXTRACT_CATALOG_UNREADABLE` | #2377 |
| A publish with a `materialization.freshness` mistake in `publisher.json` | 424 | 400, as the same mistake on an annotation | #2373 |
| A publish or dry run of a file declaring an `#(extract)` that has a syntax error | Could answer 500 | 424 with its compile errors; any other unbound extract file is `[extract-invalid]`, 424 | #2377 |
| SQL that BigQuery rejects as `invalidQuery` (connection SQL, schema and table listing routes) | 502 "Upstream connection error" | 400 with BigQuery's message | #2373 |
| A query reaching a model file refused for schema drift | Whole version failed to load | 409 `MODEL_REFUSED`, `finding` in the body | **Pending #2372** |
| A query reaching a source or named query refused for schema drift | Whole version failed to load | 409 `SOURCE_REFUSED`, `finding` in the body | **Pending #2372** |
| A load of a version whose own content cannot serve (its `index.malloy` refused, or a strict load with nothing servable) | Load failed | 422 `VERSION_LOAD_REFUSED`: republish to fix it; retrying on another server will not help. One reason for v0 and v1 | **Pending #2372** |
| A load whose database or environment changed under it (drift, a lost connection) | Load failed | 200, loaded degraded with its findings; it recovers on the next reload or re-check. Never 422 | **Pending #2372** |
| A strict placement whose `columnRecord` disagrees with the accepted one | n/a | 424 `COLUMN_RECORD_REFUSED` (v0 and v1) | **Pending #2372** |
| A `columnRecord` key that is not `<connection>:<table>` | n/a | 400 | **Pending #2372** |

### Materialization: manifest, ledger and serve verdicts

| Where | 0.22.x | 0.23.0 | PR |
| --- | --- | --- | --- |
| v0 `LedgerEntry` (`ManifestEntry.ledger`), v1 `IncrementalBoundary` (`ManifestEntry.incremental`) | No `markRule` | `markRule`: `zoned_clock`, `zoneless_clock_minus_12h`, `newest_value`, or `unknown` for a boundary an earlier release recorded | #2390 |
| v0 and v1 `ExtractManifestFields` (`ManifestEntry.extract`) | No `markRule` | `markRule`: the same values but never `unknown`; absent on a generation an earlier release built | #2390 |
| v0 and v1 `ManifestEntry` | A repeated `merge_key=` only in the `persist-incremental-merge-key-not-unique` warning and the log | `mergeKeyNotUnique: { mergeKeys: [...] }` | #2390 |
| `ServeVerdict.verdict` for a stored source refused as `extract_reader_stored` | `live`, `reason: refused` | `extract`, with no `reason` and no `fixes` | #2390 |
| `MaterializationItem.serves`, the digest's `notServed[].serves` | `not_judged` | `extract` | #2390 |
| A dry run's `ServeVerdict.servePath` | `live` | `extract` | #2390 |
| `SourceFailure.code` when a source's definition changed between plan and run | Built under a new address | `definition_changed`, `retryable: false`, under the dispatched address | #2377 |
| A Snowflake data exception or compilation error that reaches a build as text | Not classified | `retryable: false` | #2377 |

**What to do.** Accept `markRule` on `LedgerEntry`, `IncrementalBoundary` and
`ExtractManifestFields`. A host that stores ledger entries field by field stores `markRule` and
returns it in `BuildInstructions.ledger`; one that drops it loses only the rule, which then reads
`unknown` on a run that applies nothing. Read `mergeKeyNotUnique` from the run's manifest instead of
the warning or the log. Add `extract` to the `serves` values and to `ServeVerdict.verdict`, and read
it as answered from an extract: neither from a table of the source's own nor live. A client that
reads an unknown verdict as `live` keeps working but reports these sources as live. A generated
client with closed enums needs the new values (#2390).

### Extract findings

| Where | 0.22.x | 0.23.0 | PR |
| --- | --- | --- | --- |
| `#(extract) into=` naming a connection the environment does not configure | `extract-into-invalid` | `extract-destination-unconfigured`, naming the connection; `extract-into-invalid` stays for a connection that is not a managed database, or an `into=` that is not two identifiers | #2377 |
| The 400 refusing a publish, dry run or reload for `#(extract)` declarations, and the `/status` `loadErrors` entry | Message only | `extractFindings`: `code`, `modelPath`, 1-based `line`, `message`, `connection` where one is named | #2377 |
| An extract's `/status` entry | One `finding` | Also `findings`: every finding of that kind, `finding` first, each with its `fix` | #2377 |
| `ExtractFinding` (`extract-origin-incompatible`, `extract-origin-unreachable`) | First line of the warehouse error | The whole error on one line, and a new `detail` | #2377 |
| `ExtractFinding.detail`, `ExtractDeclarationFinding.detail` | n/a | **Operator-facing, not for end users.** It may hold the SQL sent to the warehouse, its literals and physical names; only credentials (and, on an `ExtractFinding`, storage URLs) are redacted. The gateway decides who reads `/status` and refusals ([security-posture.md](security-posture.md)) | #2377, #2394 |
| `query_metadata` on `#(extract)` with a value it cannot read | `extract-unknown-key` | `query-metadata-invalid` | #2382, #2389 |
| A `query_metadata` property on `#(materialize)` / `#(extract)` that is not plain | `materialize-invalid` / `extract-invalid` | `query-metadata-invalid` | #2389 |
| `ExtractFinding` | No `scope` or `cause` | `scope` and `cause`; a refused extract's finding is also listed with its package's findings | **Pending #2372** |

### Package warnings and finding codes

| 0.22.x | 0.23.0 | PR |
| --- | --- | --- |
| `deprecated-preaggregate-annotation` (warning) | Not produced: the spelling fails as `rollup-invalid` | #2381 |
| `deprecated-rollup-namespace` (warning) | Not produced: `namespace=` fails as `rollup-invalid` | #2381 |
| `filter-annotation-invalid`, `filter-annotation-not-read` | Not produced: `filter-unknown-key`, `filter-invalid` (error severity for a malformed `required` or `implicit` note, whose source refuses every query), `filter-unparseable`. A block `#\|(filter) … \|#` now warns `filter-invalid` that it is not read | #2380 |
| n/a | New: `text-retired` (fails the load), `deprecated-agent-hidden`, `agent-hidden-invalid`, `deprecated-filters`, `given-control-unknown-key`, `drill-unknown-key`, `dashboard-unknown-key` | #2380 |
| `agentHidden` in responses, from `#(agent-hidden)` | Stays in responses but is always `false` until 0.24.0 or later. A host that stored the flag stops honouring it at the upgrade | **Pending** (branch `agent-hidden-no-effect`) |
| n/a | New warning `annotation-deleted-key-reset` (warn only; never on `#(filter)`): a `key=`, bare `key` or `key { … }` after a `-key` on the same route of the same object. The message for an unknown or retired key on `#(materialize)` reads as on every route; the codes are unchanged | **Pending #2401** |
| `persist-reads-current-time` on a `#(materialize)` view or query | `materialize-reads-current-time` | #2373 |
| A refused persisted view's or query's `*-not-built` `subject`: its build source (`<source>__<view>__view`, `<query>__query`) | `<source> -> <view>`, or the query's name | #2373 |
| n/a | New, glued `#(secure)x` and other near-miss governance spellings: `annotation-near-miss` (a warning; it never refuses) | #2392 |
| n/a | New load-finding codes: `load-compile-failed`, `load-table-missing`, `load-table-unreadable`, `load-connection-unavailable`, `load-import-refused`, `load-dependency-refused`, `load-gate-compare-changed`, `load-type-changed`, `load-refusal-unbounded`, `load-curation-refused`, `load-nothing-servable`; `baseline-from-first-load`, `column-record-conflict`, `column-record-unused` (each a `warn` finding); package warning `column-record-ignored`. The finding codes are as listed. A load-refused source stays in `refusedSources` with `reason: load_refused` (v1 `LOAD_REFUSED`) and the finding's own code in `loadFinding` | **Pending #2372** |

### New fields and routes (pending #2372)

- `findings` on the package resource every load returns; a new `degraded` array on
  `GET /api/v0/status` and in MCP `get_status`; `versionId` and `findings` on `loadErrors` entries.
- A finding carries `id`, `scope`, `cause`, `code`, `message`, `why`, `location`, `phase` and
  `detectedAt`. Its `detail` (physical table, connection, compiler code) is on operator surfaces only.
- `POST …/packages/{pkg}/versions/{version}/checks` (`mode` `refusals` or `gates`).
- A published version's manifest bind refuses a file that stopped compiling, instead of keeping it
  serving as `stale` with `model-recompile-failed`. Watch-mode and registered-directory packages
  keep `stale`.

### Host-only request parameters (pending #2372)

| Parameter | Where | Who may send it |
| --- | --- | --- |
| `columnRecord` | `POST …/packages` body (v0); `Version.columnRecord` (v1). A publish's response carries the record it stored | **The host only**, copied unchanged from that publish's response. The gateway removes it from every other caller's publish ([security-posture.md](security-posture.md)) |
| `strict` | Publish, dry run and reload (`?strict=true\|false`) | **The host only.** The gateway strips it from an author's publish, or forces `strict=true`. `strict=false` loads a version as a placement: text that does not compile is refused in parts and the rest served degraded with a 200 |

### API value renames and deletions (pending #2400)

#2400 gives each value the API returns one name, one casing and one status. Its conventions: finding,
warning and refusal codes are kebab-case; an error `reason` is UPPER_SNAKE; a response enum value is
snake_case; a field is camelCase; a log `code` is lower_snake. Refused at load, awaiting a build and
stored data missing answer 409; a 503 means "retry on another server" and always carries a `reason`
(`/health/readiness`'s bare 503 is the one exception). Every row below is **Pending #2400**. A
generated client regenerates from `api-doc.yaml`. Nothing changes in a model, a package or
`publisher.json`, except the warning codes a load reports.

#### Error reasons and statuses

| 0.22.x | 0.23.0 |
| --- | --- |
| `MANIFEST_NOT_FOUND` (400), `MANIFEST_INVALID` (422), `MANIFEST_BIND_FAILED` (500, or 503 when transient) | `MANIFEST_UNAVAILABLE`, the same statuses |
| `MANIFEST_VERSION_MISSING`, `MANIFEST_VERSION_INVALID` | `PACKAGE_VERSION_MISSING`, `PACKAGE_VERSION_INVALID` |
| `TABLE_OWNED_ELSEWHERE`, `TABLE_OWNERSHIP_UNVERIFIED` on a build: 400 | 409 |
| `VERSION_NOT_LATEST`: 400 | 409 |
| 503 with no reason (server busy, package admission, database busy, dry-run capacity, live-reload limit) | 503 `ADMISSION_REFUSED`, `Retry-After: 5` |
| Connection pool exhausted: 502, no reason | 503 `CONNECTION_POOL_EXHAUSTED`, `Retry-After: 5`, the connection named in the message. Connection-scoped: retry on another server without setting this one aside |
| Version registry unbound: 503, no reason | 409 `VERSION_REGISTRY_UNBOUND`: this server's environment state, so another server would not have it either |
| `unbuiltReason: unbuilt` | `awaiting_build` |
| `EXTRACT_SQL_REFUSED`; v0 `Error.details` | Removed (never returned) |
| 413 result too large | Gains `capType`: `rows`, `bytes` or `unserializable` |
| An MCP tool error | Gains `details`, the REST body's side fields (`refusalReason`, `unbuiltReason`, `extract`, `extractFindings`, `problems`, `capType`) |

`docs/api-overview.md` gains an "Error reasons" table with each reason's status.

#### Materialization, extracts and serving

| 0.22.x | 0.23.0 |
| --- | --- |
| `MaterializationItem.state: built`; `counts.built` | `bound`; `counts.bound` |
| `archiveStatus: archive \| unarchive` (PackageVersion, PackageServingState, `/status` entry, Package; PATCH body) | Boolean `archived`; PATCH takes `{"archived": true}` or `false`, and `{"archiveStatus": …}` answers 400 |
| `SourceFailure.code` `table-owned-elsewhere`, `table-ownership-unverified`, `incremental-merge-key-null` | `table_owned_elsewhere`, `table_ownership_unverified`, `incremental_merge_key_null` |
| `SourceFailure.code` `extract-precision-lost`, `extract-merge-key-invalid`, `extract-generation-unconfirmed`, `extract-build-conflict` | `code: extract_finding`, the old code in `extractFinding.code` (v1 `EXTRACT_FINDING`) |
| Extract build failure `extract-merge-key-invalid` (a repeated key / a null key) | `extract-merge-key-not-unique` / `extract-merge-key-null`; the declaration case keeps `extract-merge-key-invalid` |
| `UpstreamTableSchema.unread` `no_catalog`, `read_failed` | `unparseable`; and `connection_failed`, `timed_out`, `catalog_query_failed` or `not_read` (one shared `UnreadReason` set) |
| `manifestBindingStatus: live_fallback` | Removed; read `bind_failed` |
| `QueryResult.servedFrom: storage` | Removed; the values are `database`, `extract`, `live_fallback` |
| `RefusedSource.tier: preaggregate`, `PersistSourcePlan.origin: preaggregate` | Removed; read `origin: rollup`. `ManifestEntry.origin: preaggregate` is still accepted on input, never emitted |
| `RefusedSource.reason` `given`, `given_in_persisted_query`, `partition_without_storage`, `partition_column_unknown`, `partition_column_not_public`, `preaggregate_over_dynamic_source`, `not_duckdb_portable`, `public_surface_unknown`, `read_only_dialect`, `rollup_name_collision`, `unreadable_grain` | Removed (never produced); `read_only_dialect` is `connection_cannot_hold_table` |
| `SkipReason: CROSS_CONNECTION`; `ManifestEntry.upstreamReuse: recomputed`, `upstreamRecomputeReason` | Removed |
| `ServeVerdict` `tier: colocated`, `verdict: not_built`, reasons `shadowed`, `destination_missing`, `types_unrecorded`; fact `stringsCompare`; `upstream_contract_*` | Removed (never produced) |
| `ServeVerdict.servedCopyPending`, `ServeVerdict.views`, `PersistSourcePlan.partition`, `BuiltFromTable.storageDestinationName`, `SourceFailure.staleUpstreams` | Removed (never produced) |
| `POST …/materializations/{id}?action=stop` | `?action=cancel`; `stop` answers 400 |
| `MetadataMethod: sampled \| history` | Removed |
| `PackageEmbeddingIndex` `status: cooldown \| too-many-entities`, `reason: too-many-entities`, `stage` | Removed |

#### Package warning and finding codes

| 0.22.x | 0.23.0 |
| --- | --- |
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
| `dashboard-lint` (uncoded report findings) | A code per finding (`report-givens-*`, `report-drill-*`, `report-tile-*`, `report-dashboard-*`, …), listed in [reports.md](reports.md) |
| 26 codes the spec kept as "retained" but no server produces (`preaggregate-*`, `persist-source-refused`, `storage-column-type-mismatch`, …) | Removed from the spec and docs |
| Report `kind: dashboard \| notebook` on `POST …/compile` | Removed; read `layout` |
| Schemas `DashboardManifest`; `DashboardTile` | `CompiledReportManifest` (the same wire shape); `ReportTile` |

#### MCP tools

| 0.22.x | 0.23.0 |
| --- | --- |
| `search_database_schema` output `ranking` | `retrieval` (the same values) |
| `reload_package` `status: "reloaded"` | Removed |
| `reload_package` `mode: "in-place"` | `recompiled`; REST `?reload=true` reports it as `reloadMode` |
| `get_context` `target_type` | Gains `query`; `retrieval_reason` values are declared and documented |

#### Package responses: `packageInlineFields` is off

`packageInlineFields` now defaults to `off`, so a package response (`GET …/packages/{pkg}` and each
entry of `GET …/packages`) no longer carries the deprecated inline fields. Read each at its own route,
or set `PUBLISHER_PACKAGE_INLINE_FIELDS=on` for this release:

| Field | Read it at |
| --- | --- |
| `status`, `loaded`, `archived`, `servedRevision`, `sourceContentSha`, `manifestBindingStatus`, `manifestEntryCount`, `boundManifestUri` | `GET …/packages/{pkg}/status` |
| `buildPlan` | `GET …/packages/{pkg}/build-plan` |
| `embeddingIndex` | `GET …/packages/{pkg}/embedding-index` |
| `classification` | `GET …/packages/{pkg}/classification` |
| `secureGivens` | Each model's `givens[].secure` at `GET …/packages/{pkg}/entities` |

`warnings` and `exploresWarnings` stay on the package, and a `?reload=true` response still carries
`servedRevision` and `sourceContentSha`. A `GET /status` package entry carries only what a reconcile
reads (`resource`, `name`, `versionId`, `latestVersion`, `loaded`, `archived`, `status`,
`manifestBindingStatus`, `boundManifestUri`, `boundManifestDigest`, `extracts`,
`materializationDigest`), not the whole package response.

#### What a host changes

A host that drives Publisher (places versions, runs builds, relays results) changes these **the same
day** it runs a 0.23.0 server, or its generated client stops parsing, or its behaviour breaks:

- Stop reading `RefusedSource.tier: preaggregate`; read `origin: rollup`.
- Stop reading `manifestBindingStatus: live_fallback`; a failed bind is `bind_failed`.
- Accept `servedFrom: extract`, and drop `storage`.
- Send `?action=cancel`, not `stop`, to cancel a materialization.
- Read and send `archived`, not `archiveStatus`, on package versions (generated clients that require
  `archiveStatus` fail to parse a 0.23.0 response).
- Treat `database-table-unreadable` as not serving, as `database-table-unread` was.
- Read `CompiledReportManifest` where it read `DashboardManifest`, and `ReportTile` for `DashboardTile`.
- Read `MaterializationItem.state: bound` as built.
- With #2372: do not retry a 422 `VERSION_LOAD_REFUSED` on another server; it is the content.

And these **with the release** (nothing breaks at runtime without them): match `deprecated-filter`
beside `deprecated-filter-annotation`, `incremental-late-rows` beside `persist-incremental-late-rows`,
and read `reload_package`'s `mode`, not `status: "reloaded"`. A host serving both old and new
workers reads both spellings for one release.

## 3. Operators

### Store migrations

| Migration | What it does | Back to 0.22.x | PR |
| --- | --- | --- | --- |
| `0021_incremental_ledger_mark_rule` | Adds the nullable column `incremental_ledger.mark_rule` | `compatibleWithPrior: true`: 0.22.x opens the store | #2390 |
| `0022_versions_column_record` | Adds the nullable column `versions.column_record`, the column types a publish records | `compatibleWithPrior: true` | **Pending #2372** |

Both apply on the first boot of 0.23.0 with no action. [migrations.md](migrations.md) explains the
ledger and the downgrade window.

### Downgrade caveats

- **`mark_rule` after a downgrade and a re-upgrade** (#2390). 0.22.x keeps the column but does not
  write it. A ledger row it advanced while rolled back keeps the `mark_rule` 0.23.0 wrote, which may no
  longer describe its new boundary, so a stored table's `markRule` may be stale until 0.23.0 records
  the next mark. A row 0.22.x inserted reads `unknown`.
- **Incremental marks from before 0.22.0** (#2373, #2390). A mark recorded before 0.22.0 has no
  twelve-hour margin, so the first refresh from it can miss late rows. If that refresh reports
  `lateRows` (the `persist-incremental-late-rows` warning; `incremental-late-rows` with #2400),
  rebuild the source once.
- **A `#(rollup)` that used `namespace=`** rebuilds once under its new name, and the old table is
  dropped once the new one serves (#2381).

### Metrics

| Metric | Change | PR |
| --- | --- | --- |
| `publisher_deprecated_usage_total` | Label `preaggregate_annotation` no longer produced | #2381 |
| `publisher_materialization_plan_findings_total{code}` | New `code` `upstream_unread`: a source refused because a table it reads could not be read from its catalog | #2377 |
| `publisher_materialization_plan_findings_total{code}` | `rollup_bases_copy_failed` → `rollup_base_copy_failed`; `extensions_not_over_parents` → `extension_not_over_parent` | **Pending #2400** |
| `publisher_annotation_findings_total` | Label `outcome` (`invalid`, `not_built`) → `severity` (`error`, `warn`) | **Pending #2400** |
| `publisher_extract_refusals_total` | New `reason="catalog_unreadable"` | **Pending #2400** |
| Auto-load, drop-tables, rebind, package reload and install, LLM-call metrics | `outcome="failure"` → `outcome="failed"` | **Pending #2400** |
| `publisher_served_copy_bind_total` (manifest) | `success`, `failure` → `bound`, `failed` | **Pending #2400** |
| `malloy_package_load_duration` and siblings | Label `malloy_package_name` → `malloy.package` | **Pending #2400** |
| `publisher_report_writes_total` | `reason="installed_from_location"` → `reason="versioned"` | **Pending #2400** |
| `publisher_report_lint_findings_total` | `code="dashboard-lint"` → the finding's own code | **Pending #2400** |
| `malloy_model_query_duration`, `malloy_model_query_scanned_bytes` | Labels `malloy.model.query.name` and `.source` removed (on the `publisher.query` span instead) | **Pending #2400** |
| `publisher_query_route_total` | `reason="CROSS_CONNECTION"` removed | **Pending #2400** |
| `publisher_authorize_row_level_rejected_total` | A gate too deep to check counts as `cause="source_line_gate_unchecked"`, not `source_line_gate_negated_membership`; a query on the old label alone misses those gates | **Pending #2400** |

A dashboard that reads a removed label shows nothing for it after the upgrade.

### Settings

| Setting | Change | PR |
| --- | --- | --- |
| `packageInlineFields` (`PUBLISHER_PACKAGE_INLINE_FIELDS`) | Default `on` → `off`: package responses drop the deprecated inline fields, and a `/status` package entry is slim ([the field map](#package-responses-packageinlinefields-is-off)). Set it `on` to keep them for this release | **Pending #2400** |
| `strictPublish` (`PUBLISHER_STRICT_PUBLISH`, `--strict-publish` / `--no-strict-publish`) | New, default on: a publish loads strictly. Off, an absent `strict` means `false` for every publish | **Pending #2372** |
| `refuseOnDrift` (`PUBLISHER_REFUSE_ON_DRIFT`, `--refuse-on-drift` / `--no-refuse-on-drift`) | New, default on: a published version whose database changed refuses only its broken parts. Off keeps 0.22.x's behaviour | **Pending #2372** |

### Logs and other operator-facing changes

- A plan's `upstream_unread` refusal is logged with the finding code `upstream_unread`, and the read's
  log line carries each table's catalog error (#2377).
- `STORED_DATA_MISSING` is logged naming the source and no path; the path is logged at debug only,
  with signed-URL credentials masked (#2389).
- An extract generation whose confirmation fails logs why: the read's error code, or how many tagged
  snapshots it found and how many changed the table (#2377).
- A connection whose own setup crashed DuckDB (`424` `CONNECTION_SETUP_CRASHED`) is cleared by an
  edit of that connection or by a restart; a restart helps only when the cause was outside the
  configuration. Load and compile errors from a DuckDB crash name only DuckDB's error class, not its
  text (#2219).
- Publisher's own catalog and metadata reads now read their whole result, and fail with an error
  naming the limit past 100,000 rows (#2378).
- Log codes: `duckdb_connection_unrecoverable` → `duckdb_instance_unrecoverable`; the store's
  `duckdb_instance_unrecoverable` → `store_unrecoverable`; the kept-table guards and plan findings are
  lower_snake. The error kind `dashboard_not_found` → `report_not_found` (**Pending #2400**).

## 4. Check before you upgrade

1. **Find the spellings that now fail.** From the package root:
   `grep -rn -i -e 'preaggregate' -e 'namespace=' -e '(text)' -e 'query_metadata' --include='*.malloy' --include='*.malloynb' .`
   and check each `query_metadata` value is quoted.
2. **Run the consistency scan** from a checkout of 0.23.0 over your packages:
   `scripts/consistency-scan/run.sh <publisher-checkout> <packages-dir>`. It imports the server's own
   annotation rules from that checkout, so it reports `rollup-invalid` for the preaggregate spellings
   ([README](../scripts/consistency-scan/README.md)). It does not compile models, so it is a guide,
   not the authority.
3. **Dry-run each package's publish on a 0.23.0 server**, somewhere other than production:
   `POST /api/v0/environments/{env}/packages?dryRun=true` with `{"name": "<package>", "location": "<path>"}`.
   It runs every publish check and discards the result. A 400 or 424 lists what fails, with the
   rewrite; a 200's `warnings` list the deprecations. `compile_model` at `file` scope reports the same
   annotation errors at their line.
4. **Update clients** for the values in [section 2](#2-api-clients-and-hosts), and, if you run a
   gateway, strip `columnRecord` and `strict` from non-host callers (**Pending #2372**).
5. **Plan the rebuild** of each `#(rollup)` that used `namespace=`: it is rebuilt once under its new
   name after the upgrade.
