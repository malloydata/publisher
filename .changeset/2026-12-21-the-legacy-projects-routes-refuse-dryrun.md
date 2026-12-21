---
"@malloy-publisher/server": patch
---

The legacy `/projects` environment writes refuse `dryRun` with a 400

**[fix] `POST /api/v0/projects` and `PATCH /api/v0/projects/{projectName}` answer 400 to `?dryRun=true` (or any value but `false`), where they ignored it and did the real write.** `dryRun` is a feature of `POST` and `PATCH` on `/api/v0/environments`; the `/projects` alias is deprecated and has none, so a caller that sent it believed it was testing and was writing. `dryRun=false` is still accepted. **What to do:** to check an environment write without making it, send it to `/api/v0/environments` with `?dryRun=true`.
