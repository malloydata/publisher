---
"@malloy-publisher/server": minor
---

Stored tables serve within their freshness bound, `freshness.fallback="refuse"` is added and `stale_ok` retired, and an expired extract answers `SOURCE_REFUSED`

**Breaking.** A stored table (`#(materialize)`, `#@ persist`, a rollup, a persisted view or query, an extract) is fresh within its `freshness.window`, stale from the window to its bound, and expired past the bound. The bound is the declaration's new `freshness.max=` (on every kind's own declaration, never inherited; a host may tighten it with `ManifestEntry.freshnessMaxSeconds`, never loosen it), or twice the window. Within the bound the table serves, marked `stale: true` on the path report and in the access record, whatever its fallback, including when its upstream changed, could not be read, or is refused by its binding check; 0.24.x answered such a source live. Past the bound, `freshness.fallback="live"` (the default) answers live only over a bound upstream, and the new `"refuse"` answers `409 SOURCE_REFUSED` with `load-table-expired` ([docs/inputs.md](docs/inputs.md#5-serving-and-refusal)). `"stale_ok"` is retired: it still loads, read as `refuse`, with the load warning `freshness-stale-ok-retired`. A rollup serves within its bound rather than being skipped. **What to do:** replace `stale_ok` with `refuse`; declare `freshness.max=` where twice the window is too long or too short.

**[api] Breaking.** `EXTRACT_EXPIRED`, `EXTRACT_AWAITING_BUILD` and `EXTRACT_REFUSED` are folded into `409 SOURCE_REFUSED`: an extract's reader the extract cannot answer gets `SOURCE_REFUSED` with `finding.code` `load-table-expired` (past its bound: its `freshness.max=`, or now twice its window; not retried on another replica), `load-table-unbuilt` (no table here yet) or the extract's own `extract-*` code (refused at load), and `extract` naming the extract. The old reason stays on the body's `detail.legacyReason` for one minor, so clients can migrate; none is sent as `reason`. `ExtractUnavailableDetails` loses `generation`, `dataAsOf` and `freshnessMaxSeconds`. The `upstream_unread` serve verdict and path-report code, and the `incompatible` verdict's `upstream_altered` code, are no longer produced. `neverLive` is set on every plan entry whose fallback is `refuse`.

**[api] New.** `QueryPathServer.stale`; `ManifestEntry.freshnessMaxSeconds`; `PersistSourcePlan.freshnessMaxSeconds` on every kind; `freshness.fallback` value `refuse`.

**Breaking: the `*_stale` codes mean past the bound.** `rollup_stale`, `view_stale`, `query_stale`, `served_copy_stale`, the serve verdict's `stale` reason and the path report's `STALE` skip reason now mean past the table's bound (its `freshness.max=`, or twice its window), not past its window: a table between the two serves, marked `stale: true`.

**Breaking: an extract with a window and no `freshness.max=` now expires** at twice its window, where it never expired before: past it, its readers answer `409 SOURCE_REFUSED` with `load-table-expired`. Declare `freshness.max=` to choose its bound.

**Metrics (breaking).** `publisher_materialization_pin_excluded_total{reason}` reads `expired` where it read `stale`; `publisher_extract_refusals_total` no longer emits `reason="expired"`. See [docs/upgrading-to-0.25.md](docs/upgrading-to-0.25.md).
