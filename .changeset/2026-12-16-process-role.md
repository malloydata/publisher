---
"@malloy-publisher/create-malloy-package": patch
"@malloy-publisher/server": patch
---

One `role` setting says what a process is, and a flag takes `--flag=value`

- **`role: serve | build | admin`** replaces `servingApiEnabled`. `serve`, the default, is the server as it has been. `admin` runs only the admin API. `build` runs a process that only builds: it answers the routes a build host calls, plus `/health*` and `/metrics`, and refuses every other main-API route with `403 ROLE_NOT_SERVING`. It mounts neither MCP nor the Console, and it refuses to start with the admin port set. [Process roles](docs/configuration.md#process-roles) lists its routes.
- **`servingApiEnabled` is deprecated, not removed.** It is still read: `false` runs as `role: admin` and warns, and `true` warns and is ignored. Startup fails when it disagrees with a `role` set beside it. Replace `servingApiEnabled: false` with `role: admin` (`PUBLISHER_ROLE=admin`, `--role admin`), and delete `servingApiEnabled: true`. Roll a build host back only to an image that reads `role`: an older one serves every route. [docs/upgrading-to-0.27.md](docs/upgrading-to-0.27.md) has the row.
- **A flag that takes a value reads `--flag=value`** as well as `--flag value`. Before, `--port=4001` was skipped with a warning. The scaffolder reads the joined form too, for a workspace whose start script pins a server that reads it (0.27.0 or later); for an older pin it still treats `--host=<addr>` as dropped and warns.
