<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# preaggregate-to-rollup: `#(rollup)` replaces `#(preaggregate)` and `#@ preaggregate`

| | |
| --- | --- |
| id | `preaggregate-to-rollup` |
| since | 0.15.0 |
| kind | breaking: the old spellings still load and warn (`deprecated-preaggregate-annotation`, `deprecated-rollup-namespace`) until they are removed |
| applies to | `.malloy` files |

## Detect

In every `.malloy` file in scope, on a measure:

- `#(preaggregate)`, the former name of `#(rollup)`;
- `#@ preaggregate`, the v1 annotation, and `#@ -preaggregate`, which clears the `#@ preaggregate` lines above it on that measure;
- `namespace=` on either spelling or on `#(rollup)`.

A measure that carries both `#(preaggregate)` and `#(rollup)` already fails the load (`rollup-invalid`); report it first.

## Fix

Rewrite each line on its measure, keeping its other keys (`storage=`, `freshness.window=`, `freshness.fallback=`) as they are:

| Before | After |
| --- | --- |
| `#(preaggregate) grain=["category"]` | `#(rollup) grain=["category"]` |
| `#@ preaggregate grain="category"` | `#(rollup) grain=["category"]` |
| `#@ preaggregate grain="category, region"` | `#(rollup) grain=["category", "region"]` |
| `#@ -preaggregate` | remove it and the `#@ preaggregate` lines above it on that measure |

A measure with two grains keeps two lines, one rollup each.

**`namespace=` (needs you).** `namespace="analytics"` placed the table in `analytics` under its readable name. Its replacement is `name="analytics.<leaf>"`: the container stays `analytics`, and the leaf starts the table's name (`analytics.<leaf>__p<hash>`). Ask the user for the leaf. Changing the leaf renames the table: it is rebuilt once under the new name, and the old one is dropped once that run commits and is served. On a line with `storage=`, a qualified `name="analytics.<leaf>"` and any `namespace=` fail the publish; there, `name=` may only be a bare leaf (`name="<leaf>"`).

## Verify

No `#(preaggregate)`, `#@ preaggregate`, `#@ -preaggregate` or `namespace=` is left on a measure in scope. With the user's agreement, run the target release's `--check`: no `deprecated-preaggregate-annotation`, `deprecated-rollup-namespace` or `rollup-invalid` warning.

## More

- [Rollups](https://github.com/malloydata/publisher/blob/main/docs/preaggregation.md)
- [Moving from v1 materialization](https://github.com/malloydata/publisher/blob/main/docs/materialization-migration.md), which also covers `#@ persist` and the other v1 forms
