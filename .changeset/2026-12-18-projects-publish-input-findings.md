---
"@malloy-publisher/server": patch
---

A publish through the legacy `/projects` route answers `inputFindings` too

`POST /api/v0/projects/{projectName}/packages` now carries the load's findings in `inputFindings`, as `POST …/environments/{environmentName}/packages` has since 0.27.0, so a host that still publishes through the alias can tell a version with some model files refused from one that serves nothing.
