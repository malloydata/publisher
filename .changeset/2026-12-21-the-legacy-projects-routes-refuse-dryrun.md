---
"@malloy-publisher/server": patch
---

Writes with no dry run refuse `dryRun` with a 400

**[fix] The legacy `/projects` writes of a project and its packages, and `DELETE /api/v0/environments/{environmentName}`, answer 400 to `?dryRun=true` (or any value but `false`), where they ignored it and did the real write.** `POST` and `PATCH` on `/api/v0/environments`, and `POST` on an environment's packages there, take `dryRun`; a caller that sent it elsewhere believed it was testing and was writing, or deleting. `dryRun=false` is still accepted. **What to do:** to check an environment write without making it, send it to `/api/v0/environments` with `?dryRun=true`.
