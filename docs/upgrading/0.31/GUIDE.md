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

The oldest release that can open what 0.31.0 wrote is in
[the 0.31.0 plan](../../plans/0.31.0-plan.md).

<!-- rollback -->

## 4. Check before you upgrade

Read the rows above that apply to you, then check:

<!-- checks -->
