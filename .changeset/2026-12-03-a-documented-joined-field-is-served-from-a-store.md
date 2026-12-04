---
"@malloy-publisher/server": patch
---

A documented joined field is served from a stored table

**[fix] A query that returns an annotated joined field as its own column is now answered from the stored table.** Before, `group_by: account.region` was answered live whenever `region` carried a `#(doc)`, a `#(classification)` or a render tag such as `# label`. That held for a `#(rollup)` whose grain names the path, and for an `inline=` join's stored columns (a join_one, or a join_many's pair table). The path report said `MISSING_FIELD`, and renaming the field in the query (`group_by: r is account.region`) was the workaround. The stored table answers the join with a record of its columns, and Malloy cannot annotate a record's field. Publisher now gives each such field the joined field's annotations before any query is compiled against the table, so the column comes back exactly as live returns it: the same `#(doc)`, classification, render tags and drill metadata. Still answered live: a view of the source read by name that returns the field (`run: subs -> by_region`, or `nest: by_region`), since the stored table's views are compiled before the record is given the annotations. Writing the same `group_by:` in the query, or in a `nest:` of it, is served.

**Who is affected:** packages with a `#(rollup)` grain through a join, or an `inline=` join, whose joined dimensions carry docs or tags. **What to do:** nothing. More of their queries are answered from the stored tables.

Covers #2141
