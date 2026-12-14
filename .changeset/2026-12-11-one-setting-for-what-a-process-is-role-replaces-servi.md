---
"@malloy-publisher/server": minor
---

One setting for what a process is: `role` replaces `servingApiEnabled`

**Who is affected:** anyone who sets `servingApiEnabled`: as a config key, `PUBLISHER_SERVING_API_ENABLED`, or `--serving-api-enabled` / `--no-serving-api-enabled`. The name still works, deprecated, with one startup failure: it beside a `role` it disagrees with.

**Before:** `servingApiEnabled: false` ran only the admin API.

**Now:** `servingApiEnabled: false` is read as `role: admin` and warns, naming `role`, when it is the name that wins (a flag over a variable over the file, when several are set). `true` warns and is ignored: it is the default. A `servingApiEnabled` beside a `role` it disagrees with (`false` with `serve` or `build`, or `true` with `admin`) fails startup (`PUBLISHER_INIT_FAILED`), naming both; one beside a `role` it agrees with only warns. A value that is neither true nor false fails startup.

**Where the flag, variable and file disagree**, the setting reads as every other does: a flag over a variable over the file, so `PUBLISHER_SERVING_API_ENABLED=false` with `--serving-api-enabled` starts as `serve`, and `=true` with `--no-serving-api-enabled` as `admin`. Only the winning name is read; the others warn that they are ignored.

**Deploy skew:** an image from before `role` does not read `PUBLISHER_ROLE`, so a `build` host rolled back to one serves every route. Roll a build host back only to an image that reads `role`.

**Migrate:** replace `servingApiEnabled: false` / `PUBLISHER_SERVING_API_ENABLED=false` / `--no-serving-api-enabled` with `role: admin` / `PUBLISHER_ROLE=admin` / `--role admin`. Delete `servingApiEnabled: true`; the default role is `serve`. `adminApiEnabled` is unchanged. A later release stops reading the old name.

**New:** `role: build` runs the main API for a build host that serves no query. It answers only the host-driven routes in the Process roles section of `docs/configuration.md` and refuses every other main-API route with `403` `ROLE_NOT_SERVING`. It mounts neither MCP nor the Console. A route added later is refused until it is listed.
