---
"@malloy-publisher/server": patch
---

A 503 `QUERY_RESOURCES_EXHAUSTED` says why: `cause` is `memory` or `spill_refused`

A query the database engine could not fit answered 503 `QUERY_RESOURCES_EXHAUSTED` whether it ran out of memory or would have fit by spilling to disk but ran in a package sandbox, which may not spill. The body now carries `cause`, a stable set: `memory` when the query needed more memory than its limit allows, `spill_refused` when the sandbox refused the spill (the server's warning log for it already said `spillRefused: true`). An MCP tool error carries the same value in its `details`, and its advice names the cause. Nothing else changes: the status, the reason and the message are as before.
