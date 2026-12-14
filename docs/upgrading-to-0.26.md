<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.26.0

0.26.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, values and response fields.
3. [Operators](#3-operators): configuration, metrics and stored state.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## What 0.26.0 includes

Every change below has merged to `main` and ships in 0.26.0. Each row cites the pull request that
made it. Until the release, the [Next release](https://github.com/malloydata/publisher/issues/2227)
issue lists every merged change, including those that need no action.

## 1. Package authors (models)

Nothing in this section yet.

## 2. API clients and hosts

### Input contracts across releases

| Change                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | 0.25.x                                                                                                 | 0.26.0                                                                                                                                                                          | What to do                                                                                                                                                                                                                                                                                                                                                     |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A column of an inferred contract that the new release reads as another spelling of the same type: a native-type synonym on its dialect (`TIMESTAMPTZ` and `TIMESTAMP WITH TIME ZONE`, BigQuery's `INT64` and `INTEGER`, `BOOL` and `BOOLEAN`, BigQuery's `NUMERIC` and `NUMERIC(38,9)`, Snowflake's `TEXT` and `VARCHAR(16777216)`), another case, another number kind or `timestamp`/`timestamptz` reading over one native type, `sql native` on one side and a type of its own on the other over the same native type, in either direction, on a dialect whose catalog gives the whole type (a `HUGEINT` read as a number, or a later rollback reading it back as `sql native`), or a record's or an array's members likewise where the column's native type spells them | `load-type-field-mismatch`: the input's sources answered `409 SOURCE_REFUSED` on every upgraded worker | The warning `load-type-field-remapped`, cause `contract`, naming the columns; nothing is refused. A real change (a column gone, another type family, a narrowing) still refuses | Nothing; republish the version to capture its contract on 0.26.0 and clear the warning. A client that switches over finding codes adds the new one                                                                                                                                                                                                             |
| The machine form of a contract a load captures                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | `formatVersion` 1, `capturedAt`, `inputs`                                                              | Also `capturedBy`: `publisher`, and `malloy` when known. `formatVersion` stays 1                                                                                                | Nothing: a host stores the contract as returned. A contract captured before 0.26.0 has no `capturedBy` and is read as before, and 0.25.x ignores the field, so a rollback reads a 0.26.0 contract. A rollback to 0.25.x has no remapping, and refuses a remapped column as 0.25.x did; between 0.26.0 and later releases, a rollback remaps as an upgrade does |

## 3. Operators

Nothing in this section yet.

## 4. Check before you upgrade

1. **Clients and alerts that match finding codes** add `load-type-field-remapped`, a warning that
   refuses nothing.
