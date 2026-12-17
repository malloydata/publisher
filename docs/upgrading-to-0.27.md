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

## 3. Operators

### Behavior

| Configured | 0.26.x | 0.27.0 | What to do |
| ---------- | ------ | ------ | ---------- |

### Metrics

| Metric | 0.27.0 | What to do |
| ------ | ------ | ---------- |

### Store migration

| Migration | What it does | Compatibility | PR |
| --- | --- | --- | --- |
| `0029_syncs` | Adds a `syncs` table: an environment's dlt sources, keyed by environment id and name, with their settings. A sync's secrets are rows of `secrets` (under `syncs/<environment id>/<name>`), named by `secret_ref`. It applies on the first boot of 0.27.0 with no action; nothing is dropped, renamed or retyped. | `compatibleWithPrior: true`: 0.26.x never reads the table. | #2687 |

Rolling back to 0.26.x opens the store as is and serves; its environments' syncs are simply not
read there. An environment deleted on 0.26.x leaves its syncs and their secrets behind (the table has
no foreign key to `environments`, so 0.26.x can delete the row); the next open of 0.27.0 removes
them.

Rolling back to 0.27.x from a later release that encrypts stored secrets would leave a sync's secret
under a key 0.27.x cannot read. Boot reads sync names only and still works. An environment `GET` and
every push's response read each sync's secret values to name its `withheldFields`, and a push that
carries `syncs` (or a reload of a file that declares them) reads them to merge. So until the key is
readable, the `GET` answers 500, a push without `syncs` commits and then answers 500, and a push with
`syncs`, even one sending `secrets: null`, answers 500 having written nothing. 0.27.0 writes no
encrypted secret.

## 4. Check before you upgrade
