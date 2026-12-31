---
"@malloy-publisher/server": patch
---

Every error says whether to retry it, and where: `retry` and `scope`

Every error body the server's error table answers now carries two more fields beside `reason`. `retry` is `none`, `same_target` or `other_replica`: whether the same request can succeed if sent again, and whether to send it to the same server or to another copy. `scope` is `copy` or `all`: whether the failure is this copy's own (its memory, sessions, disk, or a load only it ran), or one every copy answers the same (the request, the package, or a database every copy shares). A router or a host can decide a retry or a failover on these two fields alone, without knowing each `reason`. The draining 503 (`other_replica`, `copy`) and the rate limiter's 429 (`same_target`, `copy`) carry them too, and so does an MCP tool's error, beside its `reason`. The change only adds fields. `reason`, the other body fields, the `Retry-After` header and every message are unchanged. Both fields are in the `Error` schema of `api-doc.yaml` and `api-doc.v1.yaml`.
