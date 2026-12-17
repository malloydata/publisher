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

### A package has one materialization scope (SD-K-D5)

`scope` (`materialization.scope` in `publisher.json`, `package` when absent) is one attribute of the
package: its `latest` version's. It is not on the package resource in 0.27.0.

| Request                                                                                                   | 0.26.x                                        | 0.27.0                                                                                                               | What to do                                                                                         |
| --------------------------------------------------------------------------------------------------------- | --------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| Publish a version whose scope differs from the package's `latest`                                         | Accepted; each version read its own scope     | 409 `PACKAGE_SCOPE_CONFLICT`, with `packageScope` and `requestedScope` (in `details` over MCP); nothing is published | Publish it with the latest's scope, or delete the package and publish it again to change the scope |
| Unarchive (`PATCH …/versions/{v}` with `archived: false`) a version whose scope differs from the latest's | Accepted                                      | 409 `PACKAGE_SCOPE_CONFLICT`; the version stays archived                                                             | Leave it archived, or delete it                                                                    |
| Publish to a package with no `latest` yet (`versionPromotion: explicit`, before the first promotion)      | Accepted                                      | 409 `PACKAGE_SCOPE_CONFLICT` when an unarchived version declares the other scope                                     | Publish it with that scope                                                                         |
| Move `latest` (`PUT …/latest`) to a version of the other scope                                            | Accepted; the package's scope changed with it | 409 `PACKAGE_SCOPE_CONFLICT`; `latest` stays                                                                         | Delete the package and publish it again to change the scope                                        |

## 4. Check before you upgrade

| Check                                                                                                                                               | Why                                                                                      | What to do                                                       |
| --------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------- | ---------------------------------------------------------------- |
| A deploy pipeline that changes a published package's `scope` by publishing a new version (for instance to add a `schedule` with `scope: "version"`) | The publish answers 409 `PACKAGE_SCOPE_CONFLICT`                                         | Change the scope by deleting the package and publishing it again |
| A package whose versions already declare different scopes                                                                                           | It keeps serving; a later publish or unarchive that differs from its `latest` is refused | Archive or delete the versions you no longer need                |
