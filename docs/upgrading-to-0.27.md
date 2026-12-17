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

| Situation                                                                                                                                      | 0.26.x                                     | 0.27.0                                                                                                     | What to do                                                                                        |
| ---------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------ | ---------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------- |
| A new version's `materialization.scope` in `publisher.json` (`package` when the block is absent) differs from the package's `latest` version's | Published; each version read its own scope | Publish refused with 409 `PACKAGE_SCOPE_CONFLICT`: `scope` is one attribute of the package, its `latest`'s | Publish it with the package's scope; to change the scope, delete the package and publish it again |
| The same, before the first promotion under `versionPromotion: explicit` (no `latest` yet), against any unarchived version                      | Published                                  | Publish refused with 409 `PACKAGE_SCOPE_CONFLICT`                                                          | Publish it with that version's scope                                                              |

## 2. API clients and hosts

| Field                                                                                              | 0.26.x                                          | 0.27.0                                                                                                                              | What to do                                                  |
| -------------------------------------------------------------------------------------------------- | ----------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------- |
| `reason: PACKAGE_SCOPE_CONFLICT` (409), from a publish, an unarchive or `PUT …/latest`             | Absent                                          | New; `packageScope` and `requestedScope` beside `reason` (in `details` over MCP) name the package's scope and the refused version's | Treat it as a scope change the package does not allow       |
| `PATCH …/versions/{v}` with `archived: false`, for a version of the other scope than the package's | Unarchived                                      | 409 `PACKAGE_SCOPE_CONFLICT`; the version stays archived                                                                            | Leave it archived, or delete it                             |
| `PUT …/latest` to a version of the other scope                                                     | Moved `latest`, and the package's scope with it | 409 `PACKAGE_SCOPE_CONFLICT`; `latest` stays                                                                                        | Delete the package and publish it again to change the scope |

## 3. Operators

### Behavior

| Configured | 0.26.x | 0.27.0 | What to do |
| ---------- | ------ | ------ | ---------- |

### Metrics

| Metric | 0.27.0 | What to do |
| ------ | ------ | ---------- |

## 4. Check before you upgrade

| Check                                                                                                                                               | Why                                                                                            | What to do                                                       |
| --------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------- | ---------------------------------------------------------------- |
| A deploy pipeline that changes a published package's `scope` by publishing a new version (for instance to add a `schedule` with `scope: "version"`) | The publish answers 409 `PACKAGE_SCOPE_CONFLICT`                                               | Change the scope by deleting the package and publishing it again |
| A package whose versions already declare different scopes                                                                                           | It keeps serving; a later publish, unarchive or move of `latest` of the other scope is refused | Archive or delete the versions you no longer need                |
