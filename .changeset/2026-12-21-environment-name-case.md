---
"@malloy-publisher/server": minor
---

BREAKING: an environment name that differs only in letter case from another is refused with 409

**[breaking] Environment names that differ only in letter case are refused, as package names are.** An environment's directory is named after it, so on macOS and Windows `Sales` and `sales` are one directory. Two things change:

- **An environment create** (`POST /api/v0/environments`), or a GET that first loads a configured environment, whose name differs only in case from an environment the server holds answers 409 `ENVIRONMENT_NAME_CASE_CONFLICT`, matching `PACKAGE_NAME_CASE_CONFLICT`, instead of 400. Nothing is created.
- **A `publisher.config.json` declaring such a pair fails the boot** (`PUBLISHER_INIT_FAILED`, naming both spellings) instead of loading both with an `ENVIRONMENT_NAME_CASE_VARIANT` warning. Nothing is changed on disk or in the store. A pair the store already holds from an earlier release stays there after the config is fixed, and each boot logs a `store_environment_name_case_variant` warning naming both. On a case-sensitive disk both still serve; on macOS or Windows, where the two share one directory, the boot can fail with `store_rows_missing`. Starting once with `--init`, which resets the store, clears it. 0.30.0 refuses to start with such a pair.

**Migration:** before upgrading, remove or rename one environment of each pair in `publisher.config.json` (a config that logs `ENVIRONMENT_NAME_CASE_VARIANT` on 0.28.x has one). Clients that create environments: use the existing spelling, or a name that differs in more than case, and expect 409 with `reason` `ENVIRONMENT_NAME_CASE_CONFLICT` rather than 400.
