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
| #2373, #2377, #2378, #2380, #2381, #2382, #2383, #2384, #2389, #2390, #2393, #2394 | Annotation, extract, materialization and API changes below | Merged |
| #2392 | Annotation routes decided as the compiler decides them | **Pending** |
| #2372 | Schema drift: a published version refuses only its broken parts | **Pending** |
| #2395 | `#@ persist` on a source is read as `#(materialize)` | **Pending** |
| API values (branch `api-values-0-23`) | Renames and deletions of API values | **Pending**: no pull request yet |

When a pending pull request merges, drop its **Pending** markers here and move its row in the table
above to Merged.

## 1. Package authors (models)

### Fails the load

Each of these loaded on 0.22.x (most with a warning, some silently) and now fails the publish and
every load. The error names the file, the line and, where there is one, the exact rewrite.

| Written on 0.22.x | Code | Write instead | Example | PR |
| --- | --- | --- | --- | --- |
| `##(text)` or `#(text)`, line or block (`##\|(text) … \|##`) | `text-retired` | The same note spelled `(markdown)`, at the same level, where `#(markdown)` is read (the model, a source, a named query, a given). Anywhere else, such as on a field, remove the note. | `##(text) Revenue by region` → `##(markdown) Revenue by region` | #2380 |
| `#(preaggregate)` (any case, glued, `##`) | `rollup-invalid` | `#(rollup)` with the same keys | `#(preaggregate) grain=["a"] name="s.t"` → `#(rollup) grain=["a"] name="s.t"` | #2381 |
| `#@ preaggregate` (any case, nested `#@ preaggregate { … }` too) | `rollup-invalid` | `#(rollup)`, a comma grain becoming a list; `grain`, `name` and `freshness.*` carry over; `storage=` and keys `#(rollup)` lacks (`refresh=`) are left out and named | `#@ preaggregate grain="a, b"` → `#(rollup) grain=["a", "b"]` | #2381 |
| `#@ preaggregate … name=@env.X` | `rollup-invalid` | `#(rollup)` with `name=` written by hand | `name=@env.TABLE` → `name="schema.table"` | #2381 |
| `#@ -preaggregate` | `rollup-invalid` | Nothing: remove it, and the `#@ preaggregate` lines above it that it cleared | | #2381 |
| A retired-spelling note that writes two grains (`#@ preaggregate { grain="a" } grain="b"`) | `rollup-invalid` | One `#(rollup)` line per grain | `#(rollup) grain=["a"]` and `#(rollup) grain=["b"]` | #2381 |
| `namespace=` on `#(rollup)` (any case, beside any key) | `rollup-invalid` | `name="<namespace>.by_<grain>"`, as the message prints | `#(rollup) grain=["category"] namespace="analytics"` → `#(rollup) grain=["category"] name="analytics.by_category"` | #2381 |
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

### Fails the load, pending

| Written on 0.22.x | Code | Write instead | Example | PR |
| --- | --- | --- | --- | --- |
| An `#(extract)`, or a retired `storage=`, built on a source whose field is classified in a bracket, block or near-miss spelling (`#[classification]`, `#\|(classification) … \|#`, `#( classification )`) | `extract-invalid` | Do not extract a classified field (its copy holds columns only, so the class would be lost), as already required for `#(classification)` | | **Pending #2392** |
| A block-form `#\|(rollup)` or `#\|@ preaggregate` inside a definition that declares `#(extract)` | `extract-and-stored` | Remove one: a definition is extracted or stored, not both, as the line form already required | | **Pending #2392** |
| A `#(carries)` or `#(classification)` in a spaced or cased spelling (`#( carries )`, `#(Classification)`) on a source that exposes a field off its `#(carries)` list | The leak check's failure, as for the exact spelling | Fix the leak; spell the note `#(carries)` or `#(classification)` (a near-miss spelling also warns `annotation-near-miss` with the spelling to write) | `#( classification ) phi` → `#(classification) phi` | **Pending #2392** |

### Changes behaviour without failing

| Written | 0.22.x | 0.23.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `#@ name="t" -persist` or `#\|@ -persist \|#` on a source | Served from its stored table | Opts out of `#@ persist`, served live, as Malloy deletes `persist` wherever it is written on the `@` route | Remove the `-persist` if you want the table served | **Pending #2392** |
| `#@-persist` (glued) on a source | Opted out | No longer an opt-out: Malloy routes it nowhere, so the source is served from its stored table; the load keeps warning the prefix is malformed | Write `#@ -persist` | **Pending #2392** |
| `#@ persist` on a source, bare or keyed | Its own planner, `persist-*` codes | A synonym of `#(materialize)`: every `#(materialize)` rule, code and table name applies. **Every `#@ persist` source rebuilds once** and answers live until the next build writes its table (at the same `name=` when it has one) | Run a build after upgrading | **Pending #2395** |
| A persisted view, named query or rollup over a source that joins two or more stored sources | Built over each upstream's table | Refused `upstream_table_unusable`, answered live | Store the joined result as its own `#(materialize)` source and point the view at it | **Pending #2395** |
| A `#(rollup)` over a stored base declared in another file | Built | Not built; its queries read the base's table through the served copy, as for a `#(materialize)` base | Nothing | **Pending #2395** |
| A stored source whose trailing `extend` writes `rename:` | Served from its table | Answered live (rows unchanged), with its file's other stored sources, as for `#(materialize)` | Nothing; slower until a fix | **Pending #2395** |
| A table-shaped `#@ persist` source (a filtered pass-through, a table with added fields, an inline join) | Failed the load, `persist-not-materializable` | Builds | Nothing | **Pending #2395** |
| A stored source whose query reads another (`monthly is daily -> { … }`) | Built over `daily`'s table | Built from the warehouse: the same rows, recomputed | Expect the build to read the warehouse | **Pending #2395** |
| An extension with its own `#@` line over a `#@ persist` source | Inherited the base's `refresh=`, `watermark=`, `freshness.*` | Does not inherit them | Write the keys on the extension | **Pending #2395** |

`#@ persist` on a view or a named query is unchanged by #2395.

### Deprecated: still read, warns

These load on 0.23.0 with a warning. Move off them now.

| Written | Warning | Write instead | Failure | PR |
| --- | --- | --- | --- | --- |
| `storage=` on a source | `storage-rewritten` | The `#(extract)` line the warning prints | "This will fail the load in a future release." | #2383 |
| `#@ persist` with a Publisher key on a source (`name=`, `refresh=`, …) | `deprecated-persist-keys` | The `#(materialize)` line the warning prints | "This will fail the load in a future release." | #2383 |
| `#(agent-hidden)`, `##(agent-hidden)` | `deprecated-agent-hidden` (`agent-hidden-invalid` on a field or a query output, where nothing reads it) | Leave the source out of `index.malloy`'s `export { … }`, but only where answering 404 by name is acceptable: `#(agent-hidden)` keeps the source queryable by name, curation does not. Where it must stay queryable, keep the mark for now | Deprecated; no release is named | #2380 |
| `##(filters)` | `deprecated-filters` | Convert the notebook to a report, with a `given:` per filter ([givens.md](givens.md), [reports.md](reports.md)) | Deprecated; no release is named | #2380 |
| `#(filter)` on a source | `deprecated-filter-annotation` (now also for a source a `.malloynb` declares) | A `given:` read in the source | Deprecated; no release is named | #2380, #2389 |

**New warnings on keys** (#2380), none of which fails a load: a given's `#` tag with a key other than
`label`, `description`, `control`, `range_min`, `range_max` or `suggest` warns
`given-control-unknown-key`; `# drill` with a key other than `to` or `given`, `drill-unknown-key`;
the model's `## dashboard` with a key other than `columns`, `dashboard-unknown-key`.
[annotation-reference.md](annotation-reference.md) lists each tag's keys.

### Already failing since 0.19.1

A reminder, not a 0.23.0 change: `#(index_values)`, in any form, has failed the load as
`index-invalid` since 0.19.1. Write `#(index)` (#2312).

## 2. API clients and hosts

### HTTP statuses and reasons

| Request | 0.22.x | 0.23.0 | PR |
| --- | --- | --- | --- |
| A query reading a stored table or an extract whose data file was deleted | 400 `Query execution failed`, quoting the file path | 409 `reason: STORED_DATA_MISSING`, naming the source, no path; a retry fails the same way until a rebuild | #2389 |
| A query on an extract whose destination's catalog cannot be read | 503 with `Retry-After: 5` | The same, plus `reason: EXTRACT_CATALOG_UNREADABLE` | #2377 |
| A publish with a `materialization.freshness` mistake in `publisher.json` | 424 | 400, as the same mistake on an annotation | #2373 |
| A publish or dry run of a file declaring an `#(extract)` that has a syntax error | Could answer 500 | 424 with its compile errors; any other unbound extract file is `[extract-invalid]`, 424 | #2377 |
| SQL that BigQuery rejects as `invalidQuery` (connection SQL, schema and table listing routes) | 502 "Upstream connection error" | 400 with BigQuery's message | #2373 |
| A query reaching a model file refused for schema drift | Whole version failed to load | 409 `MODEL_UNAVAILABLE`, `finding` in the body | **Pending #2372** |
| A query reaching a source or named query refused for schema drift | Whole version failed to load | 409 `SOURCE_UNAVAILABLE`, `finding` in the body | **Pending #2372** |
| A load of a version whose `index.malloy` is refused, or a strict load with nothing servable | Load failed | 422 `VERSION_LOAD_REFUSED`; a query answers 404 | **Pending #2372** |
| A strict placement whose `columnRecord` disagrees with the accepted one | n/a | 424; v1 reason `COLUMN_RECORD_REFUSED` | **Pending #2372** |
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
| Plan entry `origin` (v0) / `kind` (v1) for a `#@ persist` source | `persist` | `materialize`; `persist` stays in the enums for earlier records | **Pending #2395** |
| `BuildPlan.omittedSources[].reason` | `persist_companion_failed` | `materialize_companion_failed`; the old value is kept but no longer produced | **Pending #2395** |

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
| `persist-reads-current-time` on a `#(materialize)` view or query | `materialize-reads-current-time` | #2373 |
| A refused persisted view's or query's `*-not-built` `subject`: its build source (`<source>__<view>__view`, `<query>__query`) | `<source> -> <view>`, or the query's name | #2373 |
| `persist-not-built`, `persist-invalid` for a source written with `#@ persist` | `materialize-not-built`, `materialize-invalid` (raw-text name checks may still also report `persist-invalid`) | **Pending #2395** |
| `persist-not-materializable` | Not produced | **Pending #2395** |
| n/a | New, glued `#(secure)x` and other near-miss governance spellings: `annotation-near-miss` (a warning; it never refuses) | **Pending #2392** |
| n/a | New load-finding codes: `load-compile-failed`, `load-table-missing`, `load-table-unreadable`, `load-connection-unavailable`, `load-import-refused`, `load-dependency-refused`, `load-gate-compare-changed`, `load-type-changed`, `load-refusal-unbounded`, `load-curation-refused`, `load-nothing-servable`; `baseline-from-first-load`, `column-record-conflict`, `column-record-unused` (each a `warn` finding); package warning `column-record-ignored`. A load-refused source stays in `refusedSources` with its finding's code as `reason` | **Pending #2372** |

### New fields and routes (pending #2372)

- `findings` on the package resource every load returns; a new `degraded` array on
  `GET /api/v0/status` and in MCP `get_status`; `versionId` and `findings` on `loadErrors` entries.
- A finding carries `id`, `scope`, `cause`, `code`, `message`, `why`, `location`, `phase` and
  `detectedAt`. Its `detail` (physical table, connection, compiler code) is on operator surfaces only.
- `POST …/packages/{pkg}/versions/{version}/checks` (`mode` `refused` or `gates`).
- A published version's manifest bind refuses a file that stopped compiling, instead of keeping it
  serving as `stale` with `model-recompile-failed`. Watch-mode and registered-directory packages
  keep `stale`.

### Host-only request parameters (pending #2372)

| Parameter | Where | Who may send it |
| --- | --- | --- |
| `columnRecord` | `POST …/packages` body (v0); `Version.columnRecord` (v1). A publish's response carries the record it stored | **The host only**, copied unchanged from that publish's response. The gateway removes it from every other caller's publish ([security-posture.md](security-posture.md)) |
| `strict` | Publish, dry run and reload (`?strict=true\|false`) | **The host only.** The gateway strips it from an author's publish, or forces `strict=true`. `strict=false` loads a version as a placement: text that does not compile is refused in parts and the rest served degraded with a 200 |

### API value renames and deletions (pending)

The API-values pull request (branch `api-values-0-23`) is not open yet. Its renames and deletions go
here, one old → new table per family, each row marked **Pending #N** until it merges.

| Family | 0.22.x | 0.23.0 | PR |
| --- | --- | --- | --- |
| | | | **Pending** |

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
  `lateRows` (the `persist-incremental-late-rows` warning), rebuild the source once.
- **Every `#@ persist` source rebuilds once** after the upgrade (**Pending #2395**). Each answers live
  until the next build. Run a build after upgrading.
- **A `#(rollup)` that used `namespace=`** rebuilds once under its new name, and the old table is
  dropped once the new one serves (#2381).

### Metrics

| Metric | Change | PR |
| --- | --- | --- |
| `publisher_deprecated_usage_total` | Label `preaggregate_annotation` no longer produced | #2381 |
| `publisher_materialization_plan_findings_total{code}` | New `code` `upstream_unread`: a source refused because a table it reads could not be read from its catalog | #2377 |
| Scheduler and materialization metrics labelled `kind` / `origin` | A `#@ persist` source counts as `materialize`, not `persist` | **Pending #2395** |
| Materialization refusal labels | `persist-not-materializable` no longer produced | **Pending #2395** |

A dashboard that reads a removed label shows nothing for it after the upgrade.

### Settings

| Setting | Change | PR |
| --- | --- | --- |
| `packageInlineFields` (`PUBLISHER_PACKAGE_INLINE_FIELDS`) | **No change on `main`: the default is still `on`.** Its description says a later release turns it off, so move readers of the deprecated `Package` fields to their own routes now | n/a |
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
5. **Plan the rebuilds**: a `#(rollup)` that used `namespace=`, and (**Pending #2395**) every
   `#@ persist` source. Run a build after upgrading.
