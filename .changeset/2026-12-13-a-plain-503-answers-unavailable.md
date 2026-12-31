---
"@malloy-publisher/server": minor
---

A 503 that is not a full server answers `UNAVAILABLE`, not `ADMISSION_REFUSED`

**[breaking] A package-load worker pool failure and the theme store still initializing answer 503 `UNAVAILABLE`, with no `Retry-After`.** They answered `ADMISSION_REFUSED` with `Retry-After: 5`, and over MCP the advice to raise the server's memory or concurrency limit, though neither is a limit: a part of the server is unavailable for now, and the message says which. `ADMISSION_REFUSED` now means only that the server has no room for the request: its memory limit, its query concurrency cap, its dry-run slots, its live-reload streams or the package-load memory governor. **What to do:** a client that retries `ADMISSION_REFUSED` should also retry `UNAVAILABLE`, after a short wait of its own.
