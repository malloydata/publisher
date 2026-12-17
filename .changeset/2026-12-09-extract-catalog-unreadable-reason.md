---
"@malloy-publisher/server": patch
---

The 503 a query gets for an extract whose destination's catalog cannot be read carries `reason: EXTRACT_CATALOG_UNREADABLE`

Beside its `Retry-After: 5`, so a router tells a refusal of one destination's catalog from a failure of the server and retries without setting the server aside.
