<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# preaggregate-to-rollup: `#(rollup)` replaces `#(preaggregate)` and `#@ preaggregate`

| | |
| --- | --- |
| id | `preaggregate-to-rollup` |
| since | 0.15.0 for `#(preaggregate)`; 0.18.7 for `#@ preaggregate` |
| kind | breaking: the old spellings still load and warn (`deprecated-preaggregate-annotation`, `deprecated-rollup-namespace`) until they are removed; two `#@ preaggregate` line shapes fail the load from 0.18.7 |
| applies to | `.malloy` files |

**Which lines to rewrite depends on the target.**

- `#(preaggregate)` is `#(rollup)` under its former name from 0.15.0: rewrite it on any target of 0.15.0 or later.
- `#@ preaggregate` is read exactly as `#(rollup)` only from 0.18.7. Before that it follows its own v1 rules, and a deployment with `materialize.enabled` set to `false` (`PUBLISHER_MATERIALIZE=false`) reads `#@ preaggregate` and ignores `#(rollup)`. **On a target before 0.18.7, leave `#@ preaggregate` lines as they are**: rewriting them could stop those rollups from building, or change what is built.

**What 0.18.7 itself changes for `#@ preaggregate`** (the upgrade does this, not the rewrite; report it whenever the window crosses 0.18.7 and Detect finds a `#@ preaggregate` line):

- A deployment that set `materialize.enabled` to `false` starts planning, building and serving its rollups.
- The four rules only `#@ preaggregate` applied are dropped: a grain through a join (`grain="customer.region"`), measures at one grain placed in different destinations or containers, and a `storage=` destination with a quote or backslash now load and are planned as `#(rollup)` plans them; a source with a fan-out join (`join_many`, `join_cross`) now builds its rollups, and only a measure that aggregates through the fan-out join is refused.

## Detect

In every `.malloy` file in scope, on a measure:

- `#(preaggregate)`, the former name of `#(rollup)`;
- `#@ preaggregate`, the v1 annotation, and `#@ -preaggregate`, which clears the `#@ preaggregate` lines above it on that measure;
- `namespace=` on either spelling or on `#(rollup)`;
- **fails the load from 0.18.7:** a value on `freshness` itself, such as `freshness=1h`, on any of the three spellings (`rollup-invalid`);
- **fails the load from 0.18.7:** a `#@` line that names `preaggregate` after another key, such as `#@ persist preaggregate grain="c"` (`rollup-unknown-key`). A search for the literal `#@ preaggregate` misses it: search for `preaggregate` on every `#@` line.

A measure that carries both `#(preaggregate)` and `#(rollup)` already fails the load (`rollup-invalid`); report it first.

## Fix

Rewrite each line on its measure (`#@ preaggregate` lines only on a target of 0.18.7 or later), keeping its other keys (`storage=`, `freshness.window=`, `freshness.fallback=`) as they are:

| Before | After |
| --- | --- |
| `#(preaggregate) grain=["category"]` | `#(rollup) grain=["category"]` |
| `#@ preaggregate grain="category"` | `#(rollup) grain=["category"]` |
| `#@ preaggregate grain="category, region"` | `#(rollup) grain=["category", "region"]` |
| `#@ -preaggregate` | remove it and the `#@ preaggregate` lines above it on that measure |
| `freshness=1h` on any spelling | `freshness.window="1h"` (add `freshness.fallback="live"` only if the user wants a stale table answered live) |
| `#@ persist preaggregate grain="c"` | `#(rollup) grain=["c"]`; `#(rollup)` reads no `persist` key, so say that it is dropped |

The last two are fixed on any target of 0.18.7 or later, even when the rest of the line is left: they fail the load there.

A measure with two grains keeps two lines, one rollup each.

**`namespace=` (needs you).** `namespace="analytics"` placed the table in `analytics` under its readable name. Its replacement is `name="analytics.<leaf>"`: the container stays `analytics`, and the leaf starts the table's name (`analytics.<leaf>__p<hash>`). Ask the user for the leaf. Changing the leaf renames the table: it is rebuilt once under the new name, and the old one is dropped once that run commits and is served. On a line with `storage=`, a qualified `name="analytics.<leaf>"` and any `namespace=` fail the publish; there, `name=` may only be a bare leaf (`name="<leaf>"`).

## Verify

No `#(preaggregate)`, `namespace=`, value on `freshness` itself, or `#@` line naming `preaggregate` is left on a measure in scope, and on a target of 0.18.7 or later no `#@ preaggregate` or `#@ -preaggregate` either. With the user's agreement, on a target of 0.18.7 or later, run its `--check`: no `deprecated-preaggregate-annotation`, `deprecated-rollup-namespace`, `rollup-invalid` or `rollup-unknown-key` warning.

## More

- [Rollups](https://github.com/malloydata/publisher/blob/main/docs/preaggregation.md)
- [Moving from v1 materialization](https://github.com/malloydata/publisher/blob/main/docs/materialization-migration.md), which also covers `#@ persist` and the other v1 forms
