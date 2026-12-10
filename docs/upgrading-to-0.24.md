<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.24.0

0.24.0 is a breaking minor. Some requests that 0.23.x answered now answer 400, some response fields
list less or report a different value, and some configurations that loaded now fail at startup. This
guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now reports differently.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request parameters and response fields.
3. [Operators](#3-operators): configuration that fails at startup, and tables that change name.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

Each row cites the pull request that made the change. The release notes on the
[GitHub Release](https://github.com/malloydata/publisher/releases) carry the full note for each.

## What 0.24.0 includes

Every change below has merged to `main` and ships in 0.24.0. Each row cites the pull request that
made it: #2423.

## 1. Package authors (models)

Nothing that loads on 0.23.x fails the load on 0.24.0.

### Reported differently

| Written | 0.23.x | 0.24.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `rename: y is x` | `y` reported with `kind: dimension` | `kind: column`, as Malloy reads it: the table's column under another name | To have it reported as a defined field, write `dimension: y is x` instead | #2423 |
| A source built from a query: `source: q is s -> { group_by: g is z + 1 }` | `g` reported with `kind: dimension` | `kind: column`, a column of the query's output | Nothing; declare a `dimension:` on `q` if you want a defined field | #2423 |
| A dimension declared on a line after an emoji or another character outside the Basic Multilingual Plane | Could be reported with `kind: column` | `kind: dimension` | Nothing | #2423 |

## 2. API clients and hosts

### Response fields

| Field | 0.23.x | 0.24.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| A model's `sourceInfos` (`GET …/models/{path}`, a notebook's cells) | One entry per source, plus one per named query, with the query's output columns as its fields | One entry per source the model can resolve, the same set as `sources`; named queries are listed in `queries` only | Read a named query from `queries`, or run it and read the result's schema | #2423 |
| A field's `kind` (`get_context` cards, `GET …/packages/{packageName}/entities`, `sourceSchemas`) | `column` or `dimension` decided by reading the model's text for `<name> is` | Decided by the compiled model: a `rename:` and a query's output field are `column`s ([section 1](#reported-differently)) | Treat `column` and `dimension` alike when choosing fields to group or filter by | #2423 |

## 3. Operators

Nothing operators do changes.

## 4. Check before you upgrade

1. **Update clients** for the values in [section 2](#2-api-clients-and-hosts).
