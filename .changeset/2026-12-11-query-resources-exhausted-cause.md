---
"@malloy-publisher/server": patch
---

A 503 `QUERY_RESOURCES_EXHAUSTED` says why: `cause` is `memory` or `spill_refused`

A query the database engine could not fit answered 503 `QUERY_RESOURCES_EXHAUSTED` whether it ran out of memory or needed to spill to disk in a package sandbox, which may not spill. The body now carries `cause`, a stable set: `memory` when DuckDB ran out of the memory available to the query (the instance's limit, which its queries share), `spill_refused` when the query needed to spill and the package sandbox refused it (the server's warning log for it already said `spillRefused: true`). An MCP tool error carries the same value in its `details`, and its advice names the cause. Nothing else changes: the status, the reason and the message are as before.
