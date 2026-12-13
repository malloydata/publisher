<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.26.0

0.26.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now refuses.
2. [API clients and hosts](#2-api-clients-and-hosts).
3. [Operators](#3-operators).
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

Each row cites the pull request that made the change. The release notes on the
[GitHub Release](https://github.com/malloydata/publisher/releases) carry the full note for each.

## What 0.26.0 includes

This guide is filled in as changes merge, so a section with no rows is not yet a statement that
nothing changed there: until the release, the
[Next release](https://github.com/malloydata/publisher/issues/2227) issue's notes are the full list.

## 1. Package authors (models)

### Model text reads only its own extracts, and those of a package it lists in `reads`

Model text (a `.table()` path, a `.sql()` source, a `sql_*` expression) no longer reads tables
Publisher wrote for other packages, nor any table at a version its package does not bind. Such a
read applied none of the owning package's gates. Raw SQL routes are unchanged: who may call them is
the gateway's to decide. See [extracts.md](extracts.md#reading-another-packages-extract).

| Written | 0.25.x | 0.26.0 | What to do |
| --- | --- | --- | --- |
| Another package's extract generation read by its physical name (`credible.table('extracts.orders__x…__g3')`, or in a `.sql()` or `sql_*`), on a connection the package extracts into | Read, at any version, with a `physical-table-read-by-name` warning | **Stricter:** refused, `extract-read-out-of-scope`: a `.table()` fails the load, a `.sql()` its compile, a `sql_*` each query, unless publisher.json lists the owning package in `reads`. A listed read is of the generation that package's binding serves, at its bound snapshot, and still warns | Read the data through the owning package's model, or add `"reads": ["<package>"]` to publisher.json when this package's callers may see every row of that package's extracts |
| A table of a storage destination's schema read on a managed connection the package declares no extract into | Read | **Stricter:** fails the load, `extract-read-out-of-scope` | As above, from a connection the package extracts into, or read it through its owner's model |
| A stored table (`#(materialize)`, `#@ persist`, `#(rollup)`) in a storage destination's schema, read by its physical name | Read, with a `physical-table-read-by-name` warning | **Stricter:** refused, `extract-read-out-of-scope`, `reads` or not | Read it through the model that declares it |
| Any table read at a version (`AT (VERSION => n)`) in model text, other than the snapshot a binding names, this package's own extract generations included | Read | **Stricter:** refused, `extract-read-out-of-scope` | Read the extract through its target, which reads its bound generation |
| `reads` in publisher.json | Ignored, as any unknown key | Read: a list of package names in the same environment; anything else fails the load | Nothing, unless a package already used the key for something else |

## 2. API clients and hosts

No change.

## 3. Operators

No change. A host that lets package authors read one another's extracts by name lists the owning
package in each reader's `reads`.

## 4. Check before you upgrade

Find model text that reads a storage destination's schema, or reads at a version:

```bash
grep -rnE "AT \(VERSION|__x[0-9a-f]{16}__g[0-9]+|__p[0-9a-f]{8}|__g[0-9]+__[0-9a-f]{12}" --include='*.malloy' <packages>
```

A package that loads on 0.25.x with a `physical-table-read-by-name` warning reads one of those
tables by name: on 0.26.0 that read is refused unless it lists the owning package in `reads`.
