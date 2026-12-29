<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.31

0.31.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): settings, startup, logs and metrics.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

If you skip 0.30, read the [0.30 guide](../../upgrading-to-0.30.md) first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change. A row marked "(additive)" is not a breaking change.

## 1. Package authors (models)

| Situation | 0.30.x | 0.31.0 | What to do |
| --------- | ------ | ------ | ---------- |
<!-- entries: authors -->

## 2. API clients and hosts

| Situation | 0.30.x | 0.31.0 | What to do |
| --------- | ------ | ------ | ---------- |
<!-- entries: clients -->

## 3. Operators

| Situation | 0.30.x | 0.31.0 | What to do |
| --------- | ------ | ------ | ---------- |
<!-- entries: operators -->

### Rolling back

Roll back to the newest 0.30.x. The oldest release that can run on what 0.31.0 wrote is v0.30.1: do not
go back to 0.30.0. 0.30.x opens the store, and versions that were published on 0.30.x go on answering
from the same stored tables. For a version published on 0.31.0, run its materialization again if a
source has no stored table there.

Two settings can keep 0.30.x from starting, so change them first:

- **Settings that are new in 0.31.0.** Remove `inputs.policy`, `inputs.checkIntervalSeconds`,
  `packageLoad.modelCacheMaxBytes` and `packageLoad.rebuildCompiledModels` from the settings file, and
  their flags from the command line. 0.30.x does not start with a key or a flag that it does not know. It
  ignores their variables.
- **An `https://` root in `contractLocationRoots`,** wherever it is set. Remove each one that is not an
  Azure Blob Storage root (`https://<account>.blob.core.windows.net/…`).

What else changes when you go back:

<!-- rollback -->

## 4. Check before you upgrade

Read the rows above that apply to you, then check:

<!-- checks -->
