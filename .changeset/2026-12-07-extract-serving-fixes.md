---
"@malloy-publisher/server": patch
---

Extracts answer as live does in more cases, and keep a generation that landed

- **A view target's call takes its source's `#(filter)` values.** A call of an extract's view target (`run: s -> v`, or the REST `sourceName`/`queryName` form) answered every row of the copy and dropped the caller's `filterParams`. The values are now applied as a refinement of the call, held to the refinement `where:` rule, as live applies them.
- **A `timezone:` inside a source built on the copy is refused.** A zone set on an inner stage of a source built on an extract's copy, or on a join of one, was missed, and the query answered with build-zone truncations. It is now `EXTRACT_TIMEZONE_REFUSED`, as [docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md) already said.
- **The re-root marker is refused in caller text.** A query that writes the string Publisher uses to mark a re-rooted extract call, however it is escaped, is refused with 400 `EXTRACT_REFINEMENT_REFUSED`.
- **A refused view call answers its gates first.** A call of a view target refused for naming its target (through an extension, from a model that does not import its copy) now answers the boundary's 404 or the `#(authorize)` 403 to a caller they deny, and the refusal only to a caller they admit.
- **A stored table over an extract's reader is refused whatever key its `#@ persist` line writes first** (`#@ name="t" persist` included); before, it escaped the check and served stale rows after a refresh.
- **A generation whose commit landed is kept.** A chained build whose COMMIT reply was lost, or any build cancelled between its COMMIT and its confirmation, no longer reports the generation as failed or unconfirmed: it is confirmed in a session of its own.
- **A cast fix names its column as Malloy reads it.** A finding's offered `set_query_column` fix for a column such as `order date`, or one named by a keyword, is now quoted, so it compiles.
- **A BigQuery NUMERIC watermark is bounded exactly.** An incremental extract's mark past INT64, or one a FLOAT64 does not hold exactly, is written as a `NUMERIC` literal.
