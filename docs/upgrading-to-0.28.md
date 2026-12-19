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

| Situation                                              | 0.27.x                                                                       | 0.28.0                                                                                                                                                                                                                                                                                                                              | What to do                                                                                      |
| ------------------------------------------------------ | ---------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------- |
| A package published as a version holds a symbolic link | Placed as a link: a reader that followed it read its target, wherever it led | A link inside the package is published as a copy of its target; a link out of it (an absolute link to the package's own source directory included), a dangling link, a link loop and a special file are removed, each a `package-link-dropped` warning; links whose copies pass 100,000 entries or 8 GiB refuse the publish (`413`) | Put the file itself in the package where a warning names one; write an in-package link relative |

## 2. API clients and hosts

| Situation                                                                                                    | 0.27.x                                 | 0.28.0                                                                                       | What to do                                               |
| ------------------------------------------------------------------------------------------------------------ | -------------------------------------- | -------------------------------------------------------------------------------------------- | -------------------------------------------------------- |
| Publishing a version that is already published, from files that differ from what was published, file by file | Accepted when the content hash matched | `VERSION_CONFLICT`, naming the files that differ                                             | Bump the `version` in `publisher.json` and publish again |
| A version's missing files fetched again from where it was published, and they differ from what was published | Served when the content hash matched   | Refused, recorded as `hash_mismatch`; the version serves nothing until it is published again | Publish the version again from its original content      |
| A publish whose package files are removed, replaced or grow while its links are being copied                 | —                                      | `409 PACKAGE_TREE_CHANGED` (a new `reason`, `retry: same_target`); nothing is placed         | Publish again once the files stop changing               |
| A publish whose links copy past 100,000 entries or 8 GiB                                                     | Placed, links as links                 | `413`, no `reason`, as an archive past its limits; nothing is placed                         | Replace links to directories with the files              |

## 3. Operators

| Situation                         | 0.27.x                         | 0.28.0                                                                                                                                                                                                                                                                                                                                                    | What to do              |
| --------------------------------- | ------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------- |
| The store                         | No record of a version's files | Migration 0031 adds `versions.files`, each published version's file manifest (additive; the release before ignores it)                                                                                                                                                                                                                                    | Nothing                 |
| A version published before 0.28.0 | No file manifest               | Takes one, unchecked, the first time its files are written to disk again (a second publish, a restore), read by the package's next load. A folder already placed keeps its links on disk until its files are fetched again. After the address flip, its stored tables that read a package file rebuild once then, as their files become hashed by content | Expect that one rebuild |

## 4. Check before you upgrade

- **Links in published packages.** `find <package> -type l` lists the links a publish will copy or remove, and `find <package> ! -type f ! -type d ! -type l` the special files it will remove. An absolute link is judged where the package is fetched to, so one into the package's own source directory is removed: make it relative.
