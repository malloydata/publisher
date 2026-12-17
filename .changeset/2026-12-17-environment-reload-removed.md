---
"@malloy-publisher/server": minor
---

The environment reload is removed: `GET /api/v0/environments/{env}?reload=true` answers 400

**[breaking] `GET /api/v0/environments/{environmentName}?reload=true`, deprecated since 0.12.6, is removed.** It re-read the environment's block of `publisher.config.json`. Any `reload` value but `false` is now refused with 400 before the environment is looked up; `reload=false`, which the SDK sends, is accepted and asks for nothing. The `environment_reload` counter label is gone with it. Its legacy alias, `GET /api/v0/projects/{name}?reload=true`, which reloaded the same way without being counted as one, is refused the same way. **What to do:** to pick up a package's changed files, reload the package (`GET …/environments/{env}/packages/{pkg}?reload=true`, or `reload_package` over MCP); a changed `publisher.config.json` is read when the server starts. See `docs/upgrading-to-0.27.md`.
