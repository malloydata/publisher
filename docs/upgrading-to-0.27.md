<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.27

0.27.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): settings, startup, logs and metrics.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## 1. Package authors (models)

| Situation | 0.26.x | 0.27.0 | What to do |
| --------- | ------ | ------ | ---------- |

## 2. API clients and hosts

| Field | 0.26.x | 0.27.0 | What to do |
| ----- | ------ | ------ | ---------- |
| A `404` for an environment or a package the server does not serve, on every route and in the MCP tools' error answers; a `400` from `PUT …/versions/{version}/manifest` for a malformed request | No `reason` on the `404`; `VERSION_NOT_FOUND` on a version route (and `PUT …/latest`) for a package held nowhere | `reason` is `ENVIRONMENT_NOT_FOUND` or `PACKAGE_NOT_FOUND`, and a version route or `PUT …/latest` names a package held nowhere `PACKAGE_NOT_FOUND`, not `VERSION_NOT_FOUND` (that stays for a package that exists without the version); `PACKAGE_NOT_FOUND` means the environment does not hold the package, and an empty `gs://` or `s3://` prefix on a publish, which named the environment, now names the package; `PUT …/versions/{version}/manifest` answers each of the three not-found reasons (the third is `VERSION_NOT_FOUND`) and still answers `MANIFEST_UNAVAILABLE`, never `404`, when the manifest cannot be fetched. The same route's `400` for a malformed body, `manifestLocation` or `contractLocation` now carries `reason: INVALID_REQUEST` (a version id that is not a version keeps `VERSION_ID_INVALID`). Status codes and messages are unchanged | A client that reads `VERSION_NOT_FOUND` from a version route as "the package is held" also handles `PACKAGE_NOT_FOUND`; one that does not branch on `reason` needs no change (#2639) |
| An admin table `PUT` or load into an extract's generation table or its `<address>__head` table, where the server does not know the table is a build's: an admin-only process, an environment that failed to load, or a write that arrives while environments load | Accepted: the write replaced the table, and the package then served what the caller wrote | `409 TABLE_OWNED_ELSEWHERE`: an extract build now marks the generation table it writes, and the head table it claims, with the package's ownership mark. A build also fails, not retryable, when the address's head table no longer holds its one row | Stop writing an extract's tables from outside its build: change the source and run the extract. A table an earlier release built carries no mark until a build of its address writes one (a head table at any build, a generation table at its next incremental generation), so until then the write is still accepted (#2639) |

## 3. Operators

### Behavior

| Configured | 0.26.x | 0.27.0 | What to do |
| ---------- | ------ | ------ | ---------- |

### Metrics

| Metric | 0.27.0 | What to do |
| ------ | ------ | ---------- |

## 4. Check before you upgrade
