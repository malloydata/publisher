---
"@malloy-publisher/server": minor
---

`freshness.fallback="refuse"` holds for a source, view or named query whose table can never be built

A `#(materialize)` source, persisted view or named query declared `freshness.fallback="refuse"` answers `409 SOURCE_REFUSED` (`load-table-unbuilt`) also when its table can never be built as the model is written: its result reads a given, or a row filter stands on what it reads, say. It used to run live on the warehouse. The finding's `why` gives the reason's code, and the answer advises no retry (`retry: "none"`), since only a changed model clears it. A table that is planned and not built yet is refused as before, and still advises a retry.

Two cases differ. A source on a connection that can hold no table (SQL Server) still answers live, and from this release its warning says `neverLive: false` and its refusal record carries no `neverLive`, where both said `true`. A source that reads an extract's copy is still answered from the copy. A `#(rollup)` is not changed by this.

A source, view or named query that declares `freshness.fallback="live"`, or no fallback, answers as before.

**What to do.** Before you upgrade, look in each package's `warnings` for a `materialize-not-built`, `materialize-view-not-built` or `materialize-query-not-built` code with `neverLive: true`; 0.32 already reports them. For each one, either change what its `reason` names, so that the source can be stored (a filter that reads a given can go in the source's own `extend { where: … }`, outside the stored query), or go back to `freshness.fallback="live"`, the default. A warning whose `reason` is `connection_cannot_hold_table` or `extract_reader_stored` needs nothing.

**Upgrade guide.** Section: authors. Breaking: yes. Situation: a source, persisted view or named query declared `freshness.fallback="refuse"` whose table can never be built as the model is written (it reads a given, say). Before: its queries run live, on the warehouse. After: they answer `409 SOURCE_REFUSED` with `load-table-unbuilt` and the reason's code; on a connection that can hold no table, and over an extract's copy, nothing changes. Action: change what the reason names, or go back to `freshness.fallback="live"`, the default. Check: look for `*-not-built` warnings with `neverLive: true` in each package's `warnings`.
