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
5. [Known problems](#5-known-problems): faults that this release does not fix.

If you skip 0.32, read the [0.32 guide](../../upgrading-to-0.32.md) first.

**In this order:**

1. On 0.32.x, run the [checks](#4-check-before-you-upgrade). Correct the models and each `publisher.json` that they
   find, and publish them as new versions: a version that is published never changes.
2. Raise the time that your platform allows for a start. The first start on 0.33.0 compiles every version that is not
   archived, before the server is ready. Every later start is ready later than on 0.32.x too, by about 0.2 seconds for each
   medium-sized package, since the search indexes are made first.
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

## 5. Known problems

These are in earlier releases too.

- **A live query can answer null or 0 for a number column that now holds text.** This happens after a column changes from
  a number to text in the database, where the source is still answered. Text that is no number comes back as null, and
  an empty text as 0, with no message. With `refuseOnDrift` on, the default, and `inputs.policy` at
  `standalone`, the default too, the source is refused once the change is seen. With `refuseOnDrift` off, or under `host`
  with no contract that the host named, it is only reported, as `load-type-field-mismatch` on `GET /api/v0/status`, but
  for a source with an access rule, which is refused. Publish a new version after such a change.
  From 0.33.1 such a query answers 502, as its own row says.
  ([#3576](https://github.com/malloydata/publisher/issues/3576))
- **A listing of a large schema can leave tables out.** It reads at most 100,000 columns. The tables past that are missing
  from the answer and from its total, with no sign of it. BigQuery is not affected.
  ([#3601](https://github.com/malloydata/publisher/issues/3601))
- **A stored source can stop answering from its table for a time.** This happens when a version was accepted with an input
  that could not be read, and that input can be read later while the column types of another table cannot. The source is
  then answered live, or refused under `freshness.fallback="refuse"`, until the types can be read.
  ([#3542](https://github.com/malloydata/publisher/issues/3542))
- **A version that is deleted and published again with the same number can be refused.** This happens while work of the
  deleted version still runs. The publish answers 424 `INPUTS_REFUSED`, and says "Cannot access file" of the package's own
  files. Its advice, to restore the table or to correct the login, does not help here. Wait a short time and publish again,
  or publish under a new version number. Rarely, waiting does not help, and a restart of the server does. No wrong data is
  answered. The next release corrects it.
  ([#3629](https://github.com/malloydata/publisher/issues/3629))
