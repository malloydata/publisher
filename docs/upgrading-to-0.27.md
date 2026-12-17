<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.27.0

This guide lists every change in 0.27.0 by who has to act:

2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): configuration and startup.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## 2. API clients and hosts

### HTTP statuses and request shapes

| Request | 0.26.x | 0.27.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| A `404` for an environment or a package the server does not serve, on every route and in the MCP tools' error answers; a `400` from `PUT …/versions/{version}/manifest` for a malformed request | No `reason` on the `404`; `VERSION_NOT_FOUND` on a version route (and `PUT …/latest`) for a package held nowhere | `reason` is `ENVIRONMENT_NOT_FOUND` or `PACKAGE_NOT_FOUND`, and a version route or `PUT …/latest` names a package held nowhere `PACKAGE_NOT_FOUND`, not `VERSION_NOT_FOUND` (that stays for a package that exists without the version); `PACKAGE_NOT_FOUND` means the environment does not hold the package, and an empty `gs://` or `s3://` prefix on a publish, which named the environment, now names the package; `PUT …/versions/{version}/manifest` answers each of the three not-found reasons (the third is `VERSION_NOT_FOUND`) and still answers `MANIFEST_UNAVAILABLE`, never `404`, when the manifest cannot be fetched. The same route's `400` for a malformed body, `manifestLocation` or `contractLocation` now carries `reason: INVALID_REQUEST` (a version id that is not a version keeps `VERSION_ID_INVALID`). Status codes and messages are unchanged | A client that reads `VERSION_NOT_FOUND` from a version route as "the package is held" also handles `PACKAGE_NOT_FOUND`; one that does not branch on `reason` needs no change | #2639 |
| An admin table `PUT` or load into an extract's generation table or its `<address>__head` table, where the server does not know the table is a build's: an admin-only process, an environment that failed to load, or a write that arrives while environments load | Accepted: the write replaced the table, and the package then served what the caller wrote | `409 TABLE_OWNED_ELSEWHERE`: an extract build now marks the generation table it writes, and the head table it claims, with the package's ownership mark. A build also fails, not retryable, when the address's head table no longer holds its one row | Stop writing an extract's tables from outside its build: change the source and run the extract. A table an earlier release built carries no mark until a build of its address writes one (a head table at any build, a generation table at its next incremental generation), so until then the write is still accepted | #2639 |

## 3. Operators

### Configuration that is read differently

| Configured | 0.26.x | 0.27.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `servingApiEnabled`, as a config key, `PUBLISHER_SERVING_API_ENABLED` or `--serving-api-enabled` / `--no-serving-api-enabled` | Read: `false` ran only the admin API, `true` was the default | Deprecated, still read. `false` is read as `role: admin` (the name that wins, a flag over a variable over the file, when several are set) and warns naming `role`, so no process quietly starts serving that was meant to be admin-only; `true` warns and is ignored. Beside a `role` it disagrees with (`false` with `serve` or `build`, `true` with `admin`) it fails startup (`PUBLISHER_INIT_FAILED`), naming both. | Move to `role`: replace `servingApiEnabled: false` with `role: admin` (`PUBLISHER_ROLE=admin`, `--role admin`). Delete `servingApiEnabled: true`, which the example `publisher.config.json` carried: the default role is `serve`. A later release stops reading the old name. The others warn as ignored. A build host rolled back to an image older than `role` does not read `PUBLISHER_ROLE` and serves every route: roll back only to an image that reads it. The same holds for an admin process, with a worse result: an older image ignores `role: admin` and defaults `servingApiEnabled` to true, so it starts the main API and MCP beside the admin listener while holding the catalog credential. Keep `servingApiEnabled: false` (or `PUBLISHER_SERVING_API_ENABLED=false`) beside `role: admin` until no rollback target predates 0.27, or roll an admin process back only to an image that reads `role`: an older image ignores `role` and defaults `servingApiEnabled` to true, so it would start the main API and MCP beside the admin listener while holding the catalog credential. Set together, the two start as admin with one deprecation warning. `adminApiEnabled` is unchanged ([configuration.md](configuration.md#process-roles)) | #2583 |

## 4. Check before you upgrade

1. **Find `servingApiEnabled`** in config files (`"servingApiEnabled"`), in the environment
   (`PUBLISHER_SERVING_API_ENABLED`) and in start commands and manifests (`--serving-api-enabled`,
   `--no-serving-api-enabled`). A `false` is read as `role: admin` and warns; move it to `role: admin`
   ([section 3](#configuration-that-is-read-differently), #2583).
