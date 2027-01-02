<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.33

0.33.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): models and annotations.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): settings, startup, the store, logs and metrics.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

If you skip 0.32, read the [0.32 guide](../../upgrading-to-0.32.md) first.

**In this order:**

1. On 0.32.x, run the [checks](#4-check-before-you-upgrade). Correct the models and each `publisher.json` that they
   find, and publish them as new versions: a version that is published never changes.
2. Raise the time that your platform allows for a start. The first start on 0.33.0 compiles every version that is not
   archived, before the server is ready.
3. Upgrade, and wait until `GET /health/readiness` answers 200.
4. Coming from 0.32.7 or earlier, build again each `#(extract)` that reads a stored table which does not give a field
   as live does: the row on it under [API clients and hosts](#2-api-clients-and-hosts) says which. Their old copies are
   served until then.
5. Build each `#(extract)` that reads another extract, in every version that you still serve. Its readers answer 409
   until it is built.
6. Read `loadErrors` and `inputFindings` on `GET /api/v0/status`. They name what no longer loads, and what is refused.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change. A row marked "(additive)" is not a breaking change.

## 1. Package authors (models)

| Situation | 0.32.x | 0.33.0 | What to do |
| --------- | ------ | ------ | ---------- |
<!-- entries: authors -->

## 2. API clients and hosts

| Situation | 0.32.x | 0.33.0 | What to do |
| --------- | ------ | ------ | ---------- |
<!-- entries: clients -->

## 3. Operators

| Situation | 0.32.x | 0.33.0 | What to do |
| --------- | ------ | ------ | ---------- |
<!-- entries: operators -->

### Rolling back

Go back to the newest 0.32.x release. Each 0.32.x opens the store that 0.33.0 used, if the store is in the server root. With `store.directory` set, move the store back first, as below. What else changes:

<!-- rollback -->

## 4. Check before you upgrade

Read the rows above that apply to you, then check:

<!-- checks -->
