---
"@malloy-publisher/server": patch
---

ADMISSION_REFUSED's Retry-After is jittered

A `503 ADMISSION_REFUSED` now asks the caller to wait a whole number of seconds from 5 to 10, drawn at random, rather than exactly 5, so the callers one back-pressure episode refused do not retry in lockstep. See [docs/api-overview.md](docs/api-overview.md).
