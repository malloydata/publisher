---
"@malloy-publisher/server": patch
---

`#(rollup)` stores a distinct count when its field is in the grain

**[new] `#(rollup)` now stores `count(x)` when `x` is one of its grain entries.** Before, every distinct count failed the publish and the load (`rollup-not-mergeable`), because distinct counts do not add up across groups. With `x` in the grain, the rollup keeps one row per value of `x`, and a query that groups or filters by other grain fields counts the distinct stored values. The answer is exact.

```malloy
#(rollup) grain=["region", "customer_id"]
measure: buyers is count(customer_id)
```

- `x` may be a one-hop join path in the grain (`count(customers.segment)` with `customers.segment` in the grain). The measure may carry its own filter on the source's own fields (`count(customer_id) { where: status = 'shipped' }`), or be combined with other stored aggregates (`amount.sum() / count(customer_id)`). A filter that reads a joined field is a warning, and that measure is answered live.
- `count(x)` with `x` not in the grain still fails the publish and the load, and the message now says to put `x` in the grain. A distinct count of an expression (`count(upper(email))`) fails too: declare it as a dimension and put that in the grain.
- A distinct count is read from its own source's rollup only. A query that reads it through a join from another source is answered live.

**Who is affected:** models whose `#(rollup)` measures use `count(x)`. **What to do:** nothing for existing models, since every such measure failed the load before. To store one, add its field to the grain.

Covers #2140
