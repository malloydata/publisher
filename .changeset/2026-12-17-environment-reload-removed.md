---
"@malloy-publisher/server": minor
---

The environment reload is removed: `GET /api/v0/environments/{env}?reload=true` answers 400

**[breaking] `GET /api/v0/environments/{environmentName}?reload=true`, deprecated since 0.12.6, is removed.** It re-read the environment's block of `publisher.config.json`. Any `reload` value but `false` is now refused with 400 before the environment is looked up; `reload=false`, which the SDK sends, is accepted and asks for nothing. The `environment_reload` counter label is gone with it. Its legacy alias, `GET /api/v0/projects/{name}?reload=true`, which reloaded the same way without being counted as one, is refused the same way. **What to do:** to pick up a package's changed files, reload the package (`GET …/environments/{env}/packages/{pkg}?reload=true`, or `reload_package` over MCP); a changed `publisher.config.json` is read when the server starts. See *Upgrading to 0.27.0*, at the top of these notes.

## Upgrading

### API clients and hosts

| Situation | Before | After | What to do |
| --- | --- | --- | --- |
| `GET /api/v0/environments/{environmentName}?reload=true` (deprecated since 0.12.6) | Re-read the environment's block of `publisher.config.json`, with `Deprecation: true`, counted as `environment_reload` | 400, before the environment is looked up, for any `reload` value but `false`; `reload=false` is accepted and does nothing. Its `/api/v0/projects/{name}` alias is refused the same way | Reload the package instead: `GET …/environments/{env}/packages/{pkg}?reload=true`, or `reload_package` over MCP. A changed `publisher.config.json` is read when the server starts |

### Metrics

| Metric | After | What to do |
| --- | --- | --- |
| `publisher_deprecated_usage_total{feature="environment_reload"}` | Gone: the environment reload is removed, and answers 400 | Drop it from dashboards and alerts; read it on 0.26.x first (section 4) |

### Check before you upgrade

- On 0.26.x, read `publisher_deprecated_usage_total` for each label 0.27.0 removes: `environment_reload`, `storage_destination_routes` and `console_alias`. A label that is not zero names a caller that 0.27.0 breaks.
