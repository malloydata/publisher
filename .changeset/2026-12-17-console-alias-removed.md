---
"@malloy-publisher/server": minor
"@malloy-publisher/app": minor
---

The Console's `dashboards/<name>` and `notebooks/<name>` report aliases are removed

**[breaking] An old Console link `/<env>/<pkg>/dashboards/<name>` or `/<env>/<pkg>/notebooks/<name>`, deprecated since 0.9.8, no longer redirects by basename to a report elsewhere in the package.** It is now a path like any other: a report at `dashboards/<name>.malloy` still opens there, and otherwise the Console says nothing is at that path. The server's app fallback no longer treats the alias as a Console route, and the `console_alias` counter label is gone. The SDK's deprecated `legacy` exports (`locateReportByName`, `legacyAliasOf` and the rest) stay, since hosts still import them. **What to do:** link to the report's own path, `/<env>/<pkg>/<path without .malloy>`, which `GET …/packages/{pkg}/reports` lists. See *Upgrading to 0.27.0*, at the top of these notes.

## Upgrading

### API clients and hosts

| Situation | Before | After | What to do |
| --- | --- | --- | --- |
| Console `/<env>/<pkg>/dashboards/<name>` and `/<env>/<pkg>/notebooks/<name>` (deprecated since 0.9.8) | Redirected by basename to the report of that name wherever it lived, counted as `console_alias` | A path like any other: a report at `dashboards/<name>.malloy` opens, and otherwise the page says nothing is there | Link to the report's own path, `/<env>/<pkg>/<path without .malloy>`; `GET …/packages/{pkg}/reports` lists each report's `path` |

### Metrics

| Metric | After | What to do |
| --- | --- | --- |
| `publisher_deprecated_usage_total{feature="console_alias"}` | Gone: the Console aliases are removed | Drop it from dashboards and alerts; read it on 0.26.x first (section 4) |
