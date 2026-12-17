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

| Field                                                                                                                                       | 0.26.x                                                                                                 | 0.27.0                                                              | What to do                                                                    |
| ------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------- | ----------------------------------------------------------------------------- |
| Publish (`POST …/packages`) a name that differs only in letter case from a package the environment holds, or from a folder in its directory | Accepted: a second package, sharing the first's folder on a case-insensitive disk                      | 409 `PACKAGE_NAME_CASE_CONFLICT`, on every OS; nothing is published | Publish under the existing spelling, or a name that differs in more than case |
| An environment create whose `packages` name two packages that differ only in case                                                           | Accepted                                                                                               | 409 `PACKAGE_NAME_CASE_CONFLICT`                                    | Keep one of them                                                              |
| A package route naming a package in another case than it was registered under (`…/packages/SALES` for `sales`)                              | Could find a loaded copy, or load its folder again under the other spelling on a case-insensitive disk | 404; the message names the registered spelling                      | Send the registered spelling                                                  |

## 3. Operators

### Behavior

| Configured                                                                                                                                                | 0.26.x                                                                                                                                                                                                                                                                             | 0.27.0                                                                                                                                                                                                                                                                                       | What to do                                                                                                                        |
| --------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| Two packages in one environment whose names differ only in letter case, in `publisher.config.json` or in the store                                        | Both served, sharing one folder on a case-insensitive disk                                                                                                                                                                                                                         | Startup refused: `PUBLISHER_INIT_FAILED` names the environment, both spellings and the fix, and changes no package row or file (a store is migrated first, as on every boot)                                                                                                                 | Delete one, or publish it again under a name that differs in more than case and delete the old one; remove one from the config    |
| A version reclaim (an archive, a version or package delete) whose read of a table's ownership mark is refused or fails, or whose drop of a table fails    | The table was dropped as if no other package had marked it; a table whose drop failed was named in one warning and forgotten, its run deleted                                                                                                                                      | The table is left and stays owed: its run stays, naming it, and the reclaim tries it again after the package's next build commits and at startup. A build's mark is not written when the table's location cannot be read, so a mark naming the location is never replaced by one naming none | Nothing. A warning, `Skipping drop: whether another package has marked this table since could not be read`, names each table left |
| A loaded environment whose registry row is replaced under it (deleted and created again under the same name, so the environment is bound to a new row id) | **Behavior change.** A second set of version rules was made for the new row. Its version locks did not exclude the first set's, so a publish, delete or rebind through each could run on one version at once, and the first set's compiled copies stayed in memory until a restart | One set of version rules for the environment's life, rebound to the new row: its version locks, pending rebinds and publishes in flight are kept; what was read from the old row is forgotten, and every compiled copy is released, so the next request reloads from the new row (SD-Q6)     | Nothing. Expect each of that environment's versions to load once more after such a replacement                                    |

### Metrics

| Metric | 0.27.0 | What to do |
| ------ | ------ | ---------- |

## 4. Check before you upgrade

| Check                                                                                                                                                                  | Why                     | What to do                                                                                                                                                                      |
| ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Two packages in one environment whose names differ only in case (`GET /api/v0/environments/{env}/packages` lists both), or two such entries in `publisher.config.json` | 0.27.0 refuses to start | Before the upgrade, delete one (`DELETE …/packages/{name}`), or publish it again under a name that differs in more than case and delete the old one; remove one from the config |
| Clients that address a package in another case than its registered spelling                                                                                            | They answer 404         | Use the spelling `GET …/packages` lists                                                                                                                                         |
