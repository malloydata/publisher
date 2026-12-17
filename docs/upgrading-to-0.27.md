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
| `GET /api/v0/status` `loadErrors` entries with the code `store-rows-missing` | One per package whose rows a lost `.wal` took (0.26.2) | Never sent: that boot is refused ([section 3](#behavior)) | Stop matching the code; watch for the refused boot instead |

## 3. Operators

### Behavior

| Configured | 0.26.x | 0.27.0 | What to do |
| ---------- | ------ | ------ | ---------- |
| A `publisher.db` that lost rows its package folders under `publisher_data/` still name: its `.wal` missing or torn, as a copy or restore that took `publisher.db` alone after a crash leaves it (#2345) | Booted ready on the emptied store (0.26.2: logged `store_rows_missing`, listed each package in `/status` `loadErrors` with the code `store-rows-missing`, counted them in `PUBLISHER_READY`, and kept the folders) | Refused: logs `store_rows_missing` at error level, prints `PUBLISHER_INIT_FAILED` naming the folders and the fix, and exits with code 1 without serving, keeping every package folder (it refuses before the crash cleanup and before anything an interrupted write left aside is settled). Also refused: a store that lost everything while a configured package's folder holds versions published through the API, which the config's publish used to take over. Not refused: what a crash in an ordinary write leaves (a first publish before its commit, a create or delete of an environment or package part way), nor a check that could not read the store, which keeps the folders and logs `store_rows_check_failed`. Also refused, logging `recovery_unsettled` with each path and its recovery step: a leftover of an interrupted write that the boot cannot prove uncommitted, named with its kind (committing marker, package delete intent, create record or environment delete folder) and the exact steps that settle it ([local-state.md](local-state.md#the-recovery-contract)), such as a publish cut inside its row's transaction after an open with no `.wal`, a package or environment delete's folder whose rows are gone after an open with no `.wal`, an environment create's stage that reached its row after such an open, or a delete's folder whose `<pkg>/` or environment folder was made again while its rows remain; nothing is settled then. Not detected either: a lost row whose trace is one version folder of one package in an environment whose row survived, the shape a crashed first publish leaves, which the crash cleanup removes; copy such a folder aside before starting if it may be a lost commit. On Windows, where a folder with an open handle cannot be moved aside, those windows stay as before ([local-state.md](local-state.md#the-recovery-contract)) | Restore `publisher.db` with its `.wal` from the same backup; or move the named folders out of `publisher_data/`, start, create each missing environment and publish each package again from the moved copy; or start once with `--initialize-storage` to discard them, which wipes the store and every package copy. An orchestrator that restarts a failed process restarts into the same refusal: alert on `PUBLISHER_INIT_FAILED` or `store_rows_missing`, not only on readiness |

### Metrics

| Metric | 0.27.0 | What to do |
| ------ | ------ | ---------- |

## 4. Check before you upgrade

- A server whose 0.26.2 `/status` `loadErrors` lists an entry with the code `store-rows-missing`, or
  whose log has `store_rows_missing`, will not start on 0.27.0. Recover it first, as
  [the row in section 3](#behavior) says.
