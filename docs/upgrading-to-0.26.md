<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.26.0

0.26.0 is a breaking minor: model text reads only its own package's extracts. This guide lists
every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now refuses.
2. [API clients and hosts](#2-api-clients-and-hosts).
3. [Operators](#3-operators).
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## What 0.26.0 includes

Every change below has merged to `main` and ships in 0.26.0. Each row cites the pull request that
made it: #2517. Until the release, the
[Next release](https://github.com/malloydata/publisher/issues/2227) issue lists every merged
change, including those that need no action.

## 1. Package authors (models)

Nothing that loads on 0.25.x fails the load on 0.26.0, except model text that reads another
package's extract, a stored table in a storage destination's schema, or a table at a version its
package does not bind, by physical name
([below](#model-text-reads-only-its-own-packages-extracts)).

### Model text reads only its own package's extracts

Model text (a `.table()` path, a `.sql()` source, a `sql_*` expression) no longer reads tables
Publisher wrote for other packages, nor any table at a version its package does not bind. Such a
read applied none of the owning package's gates. Model text cannot read another package's extracts:
to share them, read through the owning package's sources, over its API. Raw SQL routes are
unchanged: who may call them is the gateway's to decide. See
[extracts.md](extracts.md#what-model-text-reads-in-a-destinations-schema).

| Written | 0.25.x | 0.26.0 | What to do |
| --- | --- | --- | --- |
| Another package's extract generation read by its physical name (`credible.table('extracts.orders__x…__g3')`, or in a `.sql()` or `sql_*`), on a connection the package extracts into | Read, at any version, with a `physical-table-read-by-name` warning | **Stricter:** refused, `extract-read-out-of-scope`: a `.table()` fails the load, a `.sql()` its compile, a `sql_*` each query (the caller gets the 400, never the rows) | Read the data through the owning package's sources, over its API |
| A table of a storage destination's schema read on a managed connection the package declares no extract into | Read | **Stricter:** fails the load, `extract-read-out-of-scope` | As above |
| A stored table (`#(materialize)`, `#@ persist`, `#(rollup)`) in a storage destination's schema, read by its physical name | Read, with a `physical-table-read-by-name` warning | **Stricter:** refused, `extract-read-out-of-scope` | Read it through the model that declares it |
| Any table read at a version (`AT (VERSION => n)`) in model text, other than the snapshot a binding names, this package's own extract generations included | Read | **Stricter:** refused, `extract-read-out-of-scope` | Read the extract through its target, which reads its bound generation |

## 2. API clients and hosts

No change yet.

## 3. Operators

No change yet.

## 4. Check before you upgrade

1. **Find model text that reads a storage destination's schema by physical name, or reads at a
   version** ([section 1](#model-text-reads-only-its-own-packages-extracts)):
   `grep -rnE "AT \(VERSION|__x[0-9a-f]{16}__g[0-9]+|__p[0-9a-f]{8}|__g[0-9]+__[0-9a-f]{12}" --include='*.malloy' <packages>`.
   A package that loads on 0.25.x with a `physical-table-read-by-name` warning reads one of those
   tables by name: on 0.26.0 that read is refused unless it is the package's own extract read
   through its target.
