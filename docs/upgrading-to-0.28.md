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

| Situation | 0.27.x | 0.28.0 | What to do |
| --------- | ------ | ------ | ---------- |

## 3. Operators

| Situation                                                                        | 0.27.x                                                                                                                                                                                                                                                    | 0.28.0                                                                                                                                                                                                                                                                                                                                                                                                                                           | What to do                                                                                                                                                                                                       |
| -------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `--watch-env <env>` (`PUBLISHER_WATCH_ENVIRONMENTS`) on a local package          | A symlink (a junction on Windows, else a copy without live reload) at `publisher_data/<env>/<pkg>`, made only on the boot that first loaded the environment or with `--init`; a later `--watch-env` boot over published versions kept serving the version | Served from its source directory, where it is: nothing is placed under `publisher_data/` for it. Takes effect on any boot, with no `--init`; versions an unwatched boot published are kept and served again by a boot without the flag, and a package only a watched boot served is published as its version on the next boot without it. A source directory that is missing is that package's load error. An older release's link is still read | Drop `--init` from watch-mode start scripts, and any check that reads the symlink at `publisher_data/<env>/<pkg>`; read `watchedEnvironment` and a package's missing `versionId` in `GET /api/v0/status` instead |
| An install (`POST …/packages` with a location) over a watched package            | Replaced its link                                                                                                                                                                                                                                         | Refused (400): a watched package serves its source                                                                                                                                                                                                                                                                                                                                                                                               | Edit the source directory, or install with the environment unwatched                                                                                                                                             |
| A package only a watched boot ever served, on a later boot without `--watch-env` | Served from its source through its link                                                                                                                                                                                                                   | Published as the version its `publisher.json` declares; one with no `"version"` fails to load. After that, the unwatched boot serves that version, so later watched edits reach it only with a new `version`. A link an older release made is still read on any boot, so this applies only to a package first watched on 0.28.0                                                                                                                  | Give each watched package a `version` in `publisher.json` (a scaffolded package has one); bump it, or use `--init`, to carry watched edits to an unwatched boot                                                  |

## 4. Check before you upgrade

- **Watch-mode scripts.** A script that passes `--init` only to switch a package to watch mode, or
  that looks for the symlink under `publisher_data/`, no longer needs to.
- **Watched packages served without the flag.** A package a server root has only ever served with
  `--watch-env` is published as its `publisher.json` version the first time a boot runs without
  the flag. Check each has a `"version"`.
