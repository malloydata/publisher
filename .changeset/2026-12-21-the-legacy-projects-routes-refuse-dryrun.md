---
"@malloy-publisher/server": patch
---

Writes to an environment, its connections, packages and versions that have no dry run refuse `dryRun` with a 400

**[fix] `DELETE /api/v0/environments/{environmentName}`, `PATCH` and `DELETE` on its packages (a `name___version` name included), every write of a package's published versions, every write of its connections, and the legacy `/projects` writes of a project and its packages answer 400 to `?dryRun=true` (or any value but `false`), where they ignored it and did the real write.** A caller that sent it believed it was testing and was writing, or deleting. `dryRun=false` is still accepted. **What to do:** a request that means to write leaves `dryRun` out. To check an environment's connections without storing them, send them to `PATCH /api/v0/environments/{environmentName}?dryRun=true`.
