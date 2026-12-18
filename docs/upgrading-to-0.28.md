<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.28

0.28.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): settings, startup, logs and metrics.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## 1. Package authors (models)

| Situation | 0.27.x | 0.28.0 | What to do |
| --------- | ------ | ------ | ---------- |

## 2. API clients and hosts

| Situation                                                                                                    | 0.27.x                                 | 0.28.0                                                                                       | What to do                                               |
| ------------------------------------------------------------------------------------------------------------ | -------------------------------------- | -------------------------------------------------------------------------------------------- | -------------------------------------------------------- |
| Publishing a version that is already published, from files that differ from what was published, file by file | Accepted when the content hash matched | `VERSION_CONFLICT`, naming the files that differ                                             | Bump the `version` in `publisher.json` and publish again |
| A version's missing files fetched again from where it was published, and they differ from what was published | Served when the content hash matched   | Refused, recorded as `hash_mismatch`; the version serves nothing until it is published again | Publish the version again from its original content      |

## 3. Operators

| Situation                         | 0.27.x                         | 0.28.0                                                                                                                                                                                                                                | What to do              |
| --------------------------------- | ------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------- |
| The store                         | No record of a version's files | Migration 0030 adds `versions.files`, each published version's file manifest (additive; the release before ignores it)                                                                                                                | Nothing                 |
| A version published before 0.28.0 | No file manifest               | Takes one, unchecked, the first time its files are written to disk again (a second publish, a restore). After the address flip, its stored tables that read a package file rebuild once then, as their files become hashed by content | Expect that one rebuild |

## 4. Check before you upgrade

Nothing yet.
