<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.27.0

This guide lists every change in 0.27.0 by who has to act:

3. [Operators](#3-operators): configuration and startup.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## 3. Operators

### Configuration that is read differently

| Configured | 0.26.x | 0.27.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `servingApiEnabled`, as a config key, `PUBLISHER_SERVING_API_ENABLED` or `--serving-api-enabled` / `--no-serving-api-enabled` | Read: `false` ran only the admin API, `true` was the default | Deprecated, still read. `false` is read as `role: admin` (the name that wins, a flag over a variable over the file, when several are set) and warns naming `role`, so no process quietly starts serving that was meant to be admin-only; `true` warns and is ignored. Beside a `role` it disagrees with (`false` with `serve` or `build`, `true` with `admin`) it fails startup (`PUBLISHER_INIT_FAILED`), naming both. | Move to `role`: replace `servingApiEnabled: false` with `role: admin` (`PUBLISHER_ROLE=admin`, `--role admin`). Delete `servingApiEnabled: true`, which the example `publisher.config.json` carried: the default role is `serve`. A later release stops reading the old name. The others warn as ignored. A build host rolled back to an image older than `role` does not read `PUBLISHER_ROLE` and serves every route: roll back only to an image that reads it. The same holds for an admin process, with a worse result: an older image ignores `role: admin` and defaults `servingApiEnabled` to true, so it starts the main API and MCP beside the admin listener while holding the catalog credential. Keep `servingApiEnabled: false` (or `PUBLISHER_SERVING_API_ENABLED=false`) beside `role: admin` until no rollback target predates 0.27, or roll an admin process back only to an image that reads `role`: an older image ignores `role` and defaults `servingApiEnabled` to true, so it would start the main API and MCP beside the admin listener while holding the catalog credential. Set together, the two start as admin with one deprecation warning. `adminApiEnabled` is unchanged ([configuration.md](configuration.md#process-roles)) | #2583 |

### Store migration

| Migration | What it does | Compatibility | PR |
| --- | --- | --- | --- |
| `0029_syncs` | Adds a `syncs` table: an environment's dlt sources, keyed by environment id and name, with their settings. A sync's secrets are rows of `secrets` (under `syncs/<environment id>/<name>`), named by `secret_ref`. It applies on the first boot of 0.27.0 with no action; nothing is dropped, renamed or retyped. | `compatibleWithPrior: true`: 0.26.x never reads the table. | #2687 |

Rolling back to 0.26.x opens the store as is and serves; its environments' syncs are simply not
read there. An environment deleted on 0.26.x leaves its syncs and their secrets behind (the table has
no foreign key to `environments`, so 0.26.x can delete the row); the next open of 0.27.0 removes
them.

Rolling back to 0.27.x from a later release that encrypts stored secrets would leave a sync's secret
under a key 0.27.x cannot read. Boot reads sync names only and still works. An environment `GET` and
every push's response read each sync's secret values to name its `withheldFields`, and a push that
carries `syncs` (or a reload of a file that declares them) reads them to merge. So until the key is
readable, the `GET` answers 500, a push without `syncs` commits and then answers 500, and a push with
`syncs`, even one sending `secrets: null`, answers 500 having written nothing. 0.27.0 writes no
encrypted secret.

## 4. Check before you upgrade

1. **Find `servingApiEnabled`** in config files (`"servingApiEnabled"`), in the environment
   (`PUBLISHER_SERVING_API_ENABLED`) and in start commands and manifests (`--serving-api-enabled`,
   `--no-serving-api-enabled`). A `false` is read as `role: admin` and warns; move it to `role: admin`
   ([section 3](#configuration-that-is-read-differently), #2583).
