---
"@malloy-publisher/server": minor
---

`freshness.fallback="refuse"` holds for a source that refines a stored one, and for a refused `#(rollup)`

A `#(materialize)` source that can have no table of its own and refines a stored source (`source: refined is stored extend { … }`, in the same file or another) is answered from the stored source's table, with its own filters, fields and access rules on top. Declared `freshness.fallback="refuse"`, it never runs live: where that table is not built, expired or withdrawn, or cannot answer the query, it answers `409 SOURCE_REFUSED`, also when the stored source itself may answer live.

A `#(rollup)` over a live source that can have no table, and whose fallback is `refuse` (its own, or the package's default), refuses the queries that it would have answered. It used to do so for two reasons alone (`upstream_unread` and `address_unresolved`). A rollup over a stored source leaves its queries to that source.

Under `freshness.fallback="live"`, the default, every query answers as before.

**What to do.** Before you upgrade, look in each package's `warnings` for a `rollup-not-built` code with `neverLive: true`. For each one over a live source, change what its `reason` names, or go back to `freshness.fallback="live"`.

**Upgrade guide.** Section: authors. Breaking: yes. Situation: a `#(rollup)` over a live source whose table can never be built (its measure reads a given, or its source reads the current time, say) and whose fallback is `refuse`, or a `refuse` source that refines a stored one and can have no table of its own. Before: the queries it would have answered run live. After: they answer `409 SOURCE_REFUSED`; a refinement is answered from the stored source's table while that table can answer. Action: change what the reason names, or go back to `freshness.fallback="live"`, the default. Check: look for `*-not-built` warnings with `neverLive: true` in each package's `warnings`.
