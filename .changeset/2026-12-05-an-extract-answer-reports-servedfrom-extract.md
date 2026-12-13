---
"@malloy-publisher/server": minor
---

A query answered from an extract reports `servedFrom: "extract"`

**[feature] A query whose run read an extract's generation now reports `servedFrom: "extract"`, never null.** Null means a live answer, and an extract never answers live, so the value said the opposite of what happened. The same value is on the access record's `servedFrom` and the `publisher.query` span's `malloy.model.query.served_from`, and the route counter `publisher_query_route_total` counts the query as `leg="extract"`, `outcome="used"`, in place of `live`. A query that read a database table beside an extract (a mixed answer) also reports `extract`; its path report's `servedBy` is `kind: extract` with each extract listed, and now also names the database table that answered by its `tableId`, `origin`, `tier` and `via` (its `dataAsOf` is left out, since each extract carries its own). MCP `execute_query` describes the value, and no longer lists the retired `storage`.

**Who is affected:** clients that branch on `servedFrom`, and dashboards over `publisher_query_route_total{leg}`. A client generated from the spec gains one enum value. **What to do:** treat `extract` as an answer from a copy, read at its `dataAsOf`. See [the path report](https://github.com/malloydata/publisher/blob/main/docs/extracts.md#the-path-report).
