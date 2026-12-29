---
"@malloy-publisher/server": minor
"@malloy-publisher/skills": patch
---

One `reason` says why a stored table did not answer a query

**[breaking] `code`, `declineCode` and the reason `NOT_SERVED` are gone from a skipped table.** Read `reason`, and `detail` for more. This holds for a query's `path.considered`, MCP's `path.firstSkip`, the access record and `publisher_query_route_total{reason}`. In place of `NOT_SERVED` with a `code`, the `reason` is that word in capitals: `REFUSED`, `UNREACHABLE`, `CONNECTION_CANNOT_HOLD_TABLE`, `MATERIALIZATION_OFF`, `INCOMPATIBLE`, `CONTRACT_MISSING`, `ROW_LEVEL_GATE` or `SERVED_COPY`. A table that the served copy declined over a string comparison in the query says `COMPARISON_SEMANTICS`, over the source's own filter or an access rule `ROW_LEVEL_GATE`, and one whose saved model could not be read `READ_FAILED`. The upgrade guide has the whole table. To count the tables that never serve, read `path.warnings`, whose `code` keeps its words. Access records written before the upgrade keep the old form.

**[fix] The evaluation skills no longer take every `ROW_LEVEL_GATE` for a collation problem.** Only a skip that says a string comparison is the cause keeps `simulate.py` from proposing a table and is reported as `GATE-BLOCKED`.
