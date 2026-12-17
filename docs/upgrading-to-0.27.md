<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.27

0.27.0 is a breaking minor. This guide lists every change by who has to act:

3. [API clients and hosts](#3-api-clients-and-hosts): statuses and refusals.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## 3. API clients and hosts

### Package names that differ only in letter case (SD-A6)

A package is identified by its name in any letter case, and display keeps the case. A package's
folder is named after it, and on macOS and Windows `Sales` and `sales` are one folder.

| Request                                                                                                                              | 0.26.x                                                                                                 | 0.27.0                                                              | What to do                                                                    |
| ------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------- | ----------------------------------------------------------------------------- |
| Publish (`POST …/packages`) a name that differs only in case from a package the environment holds, or from a folder in its directory | Accepted: a second package, sharing the first's folder on a case-insensitive disk                      | 409 `PACKAGE_NAME_CASE_CONFLICT`, on every OS; nothing is published | Publish under the existing spelling, or a name that differs in more than case |
| An environment create or update whose `packages` name two such packages                                                                        | Accepted                                                                                               | 409 `PACKAGE_NAME_CASE_CONFLICT`                                    | Keep one of them                                                              |
| A package route naming a package in another case than it was registered under (`…/packages/SALES` for `sales`)                       | Could find a loaded copy, or load its folder again under the other spelling on a case-insensitive disk | 404; the message names the registered spelling                      | Send the registered spelling                                                  |

## 4. Check before you upgrade

| Check                                                                                                                                                              | Why                                                                                                                                                                         | What to do                                                                                                                                                                      |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Two packages in one environment whose names differ only in case, in `publisher.config.json` or in the store (`GET /api/v0/environments/{env}/packages` lists both) | 0.27.0 refuses to start: `PUBLISHER_INIT_FAILED` names the environment and both spellings, and changes no package row or file (a store is migrated first, as on every boot) | Before the upgrade, delete one (`DELETE …/packages/{name}`), or publish it again under a name that differs in more than case and delete the old one; remove one from the config |
| Clients that address a package in another case than its registered spelling                                                                                        | They answer 404                                                                                                                                                             | Use the spelling `GET …/packages` lists                                                                                                                                         |
