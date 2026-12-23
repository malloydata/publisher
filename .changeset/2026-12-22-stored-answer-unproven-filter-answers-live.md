---
"@malloy-publisher/server": patch
"@malloy-publisher/skills": patch
---

A query answered 403 because a stored table's answer could not prove an inherited filter is now answered live

**[fix] Building a rollup no longer turns a query live answers into a 403.** A source can inherit a `where:` from a base whose file the queried `index.malloy` does not import, or from one in the same file as the source itself. Once a `#(rollup)` on that source was built, a query routed to it was refused with `INHERITED_FILTER_UNVERIFIED`, because the access checks could not find where the filter was declared. The query now goes on to the next stored table that can answer it, such as the source's own `#(materialize)` table, and to live when there is none. Each is checked again in full, so the caller gets the right rows or live's own refusal. The same holds for a stored view, a stored query and a materialized source. A gate that refuses the caller, a missing given, a filter found to read another field, a stored answer that sets `freshness.fallback="refuse"` itself, and an index query (`queryClass: index`) whose unproven table is the source's own still refuse as before when no other table answers.

**Additions to the API:** the path report's `SkipReason` gains `ACCESS_UNPROVEN`, with `declineCode` `rollup_access_unproven`, `view_access_unproven`, `query_access_unproven` or `served_copy_access_unproven`. The package gains the warning `materialization-answer-unproven`, naming the source queried. The counter `publisher_query_answer_unproven_total{leg}` counts each query, and a query then answered is no longer counted as a denial in `publisher_authorize_row_level_total` or `publisher_inherited_filter_unverified_total`. A client that forwards only the reason values it knows adds `ACCESS_UNPROVEN`.

**What to do:** nothing to keep queries answering. The table is still not read in this case. It is usually read once the base is a named source in a file of its own that the file you query imports: a bare `import` will do, and the base need not be exported. A `#(rollup)` on a source you do not export can still be answered live.
