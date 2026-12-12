---
"@malloy-publisher/server": patch
---

Warnings and refusals no longer advise `storage=`

**[fix] The messages that still told an author to use, drop or move a `storage=` destination now name what applies today.** Every stored table is built on its source's own connection, and a `storage=` is rewritten into an extract, so that advice no longer led anywhere useful:

- `rollup-unknown-key` lists the keys a `#(rollup)` reads as `grain=`, `name=` and `freshness.window=` / `freshness.fallback=`. A `storage=` on a rollup is still dropped with its `storage-rewritten` warning. An empty `storage=""` on a rollup is refused as `rollup-invalid`, with a message saying to remove it.
- `materialization-table-collision`, and the warning for `#@ persist` sources that share a table, say `on connection "<name>"`, not `in destination "<name>"`.
- The `sql_embed_bare` warning and serve-verdict fix say to embed the source as a query, `%{ <source> -> { select: * } }`, and no longer mention a storage destination.
- The `served-copy-not-served` warning for a hidden column says "its stored table", not "its v1 `storage=` table".

The served copy's `cross_connection_join`, `cross_connection_unbuilt` and `sql_embed_cross_connection` reasons, and the path report's `CROSS_CONNECTION` skip, are no longer produced. They could not happen: Malloy refuses a join or a `%{}` across connections when it compiles the author's file. They stay in the spec, marked retained. `publisher_served_copy_outcome_total` no longer lists them as `reason` values.

**Who is affected:** anyone who matches on these message texts. **What to do:** nothing; the codes are unchanged.
