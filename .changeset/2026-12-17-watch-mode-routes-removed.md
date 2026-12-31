---
"@malloy-publisher/server": minor
"@malloy-publisher/sdk": minor
---

BREAKING: the main API's `/watch-mode/status`, `/watch-mode/start` and `/watch-mode/stop` are removed

**The three watch-mode routes on the main API, deprecated since 0.10.1, now answer 404.** They are gone from the API spec with their `WatchStatus` and `StartWatchRequest` schemas, so the SDK's generated `WatchModeApi` no longer has `getWatchStatus`, `startWatching` or `stopWatching` (it keeps `streamPackageEvents`). The `watch_mode_routes` counter label goes too. **What to do:** read the watched environment as `watchedEnvironment` on `GET /api/v0/status`, absent when nothing is watched, which is where the Console reads it; start and stop watching with the admin API's `PUT` and `DELETE /api/v0/watch-mode` (it needs `PUBLISHER_ADMIN_PORT`), or with `--watch-env` at boot. See `docs/upgrading-to-0.27.md`.
