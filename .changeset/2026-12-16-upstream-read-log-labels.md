---
"@malloy-publisher/server": patch
---

A failed upstream read's log lines name the package, connection and table, and never the driver's message

**[fix] "Upstream relation could not be described" says which relation.** It carried only the error's `code`; it now names `packageName`, `connectionName`, `table` and `attempt` (1 to 3) beside it. **"Upstream table's columns could not be read" no longer logs the driver's message.** It logged that message as `detail`, unredacted for a DuckDB describe, where it can echo an attach's credentials; it now logs `packageName`, and the error's `code` for a DuckDB describe, and the message stays only on the reading a check or a response carries, redacted of the connection's credentials. The never-log rule now catches a logged `detail`. **Who is affected:** operators with log queries on those lines. **What to do:** a log query that read `detail` reads `code`. See [docs/upgrading-to-0.27.md](docs/upgrading-to-0.27.md).

## Upgrading

### Operators

| Situation | Before | After | What to do |
| --- | --- | --- | --- |
| "Upstream relation could not be described" (warn), once per attempt of a DuckDB describe | `code` only | `packageName`, `connectionName`, `table` and `attempt` (1 to 3) beside `code` | Nothing; filter on the new fields |
| "Upstream table's columns could not be read; …" (warn), once per table | `connectionName`, `table`, `reason`, and the driver's message as `detail`, not redacted for a DuckDB describe | `packageName`, and the error's `code` for a DuckDB describe, beside `connectionName`, `table` and `reason`; no `detail`. The message stays on the reading a check or a response carries, redacted of the connection's credentials | A log query that read `detail` reads `code` |

### Check before you upgrade

- If a log query or alert reads `detail` from "Upstream table's columns could not be read", read
  `code` instead.
