---
id: a-stored-view-of-a-source-whose-imported-base-has-a-where-serves
tags: serve-correctness, security
package: svw
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A stored view of a source whose imported base has a `where:` serves from its table

`obs` extends `obs_base`, which another file declares with `where: valid = 1`.
The package publishes only `obs`. A stored view of `obs` must be served from its
table: the server proves the inherited `where:` binds to the source that
declares it, and that source is the model's even though callers cannot name it.
0.26.0 to 0.26.2 refused it with 403 INHERITED_FILTER_UNVERIFIED
(`unresolved_declaration`), because the proof looked for the declaration in the
caller's published surface.

## Publisher

## Data orders_pg.svw_obs

| k:int | valid:int | n:int |
| ----- | --------- | ----- |
| 1     | 1         | 10    |
| 1     | 0         | 99    |
| 2     | 1         | 5     |

## Model index.malloy

```malloy
import "main.malloy"
import "base.malloy"

export { obs }
```

## Model base.malloy

```malloy
##! experimental.access_modifiers

source: obs_base is orders_pg.table('public.svw_obs') include { internal: * } extend {
  where: valid = 1
  dimension: key is k
}
```

## Model main.malloy

```malloy
##! experimental.access_modifiers

import "base.malloy"

source: obs is obs_base extend {
  #(materialize) freshness.window="24h"
  view: by_key is { group_by: key; aggregate: total is n.sum() }
}
```

## Publish

## Query stored view

```malloy
run: obs -> by_key
```

Expect:

| key | total |
| --- | ----- |
| 1   | 10    |
| 2   | 5     |

servedFrom: database

## Query an unexported base stays unknown to callers (refused)

The surface refuses the name before anything compiles, with and without the
fix; this pins the reason, so a server error would not pass as a refusal.

```malloy
run: obs_base -> { group_by: key }
```

cites: Query target is not queryable
