---
"@malloy-publisher/server": patch
---

`/status` and `get_status` name the process's boot (`bootId`)

`GET /api/v0/status` and the MCP `get_status` tool carry `bootId`, one UUID drawn when the server process starts and fixed until it exits: the same id a run lease's owner names. A different value on a later read means the server restarted, even on the same host and pid (a container's is always 1), so a host can tell a restarted worker from a live one. The field is additive; a client that does not read it sees no change. See `docs/host-integration.md`.
