---
"@malloy-publisher/server": patch
---

`GET /api/v0/status` names the watched environment as `watchedEnvironment`, and the Console reads it there

`/status` now carries `watchedEnvironment`, the environment watch mode mounts from its source folders, absent when nothing is watched. The Console's Package and Model pages read it there to decide whether a package is its reader's to edit, instead of polling the deprecated `GET /api/v0/watch-mode/status`. AGENTS.md points agents at the same field.
