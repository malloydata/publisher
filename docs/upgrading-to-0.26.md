<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.26.0

This guide lists each behaviour change in 0.26.0 by who has to act. It is filled in as the changes
merge.

## 2. API clients and hosts

| Route                                                      | 0.25.x | 0.26.0                                                                                                                                                                                                                                                                                                    | What to do                                                                                                                                                                  |
| ---------------------------------------------------------- | ------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GET …/packages/{pkg}/versions/{versionId}/contract` (new) | None   | Answers the input contract the server holds for the version, in both forms, with `origin` `host` (read from the recorded `contractLocation`) or `captured` (its own stored capture, for a version no host owns); 404 with no `reason` when it holds none. Loads nothing ([inputs](inputs.md#2-contracts)) | Nothing. A host that backfills contracts can read a standalone version's capture here instead of sending the capture load, which compiles the version when it is not loaded |
