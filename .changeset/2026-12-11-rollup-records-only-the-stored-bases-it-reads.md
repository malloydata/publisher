---
"@malloy-publisher/server": minor
---

A rollup records, and needs, only the stored sources its SQL reads

**[breaking] A `#(rollup)` built over stored tables names as its upstreams only the stored sources its build SQL reads.** Before, it named every stored source its base declares, joins included. A rollup over `source: both is orders extend { join_one: r is regions on … }` with `#(rollup) grain=["cat"]` listed `regions` too: it was rebuilt whenever `regions` was, it was not built when `regions`' table was missing or a host's manifest did not carry it, and its plan edges and `builtFrom` named `regions`. It now names `orders` alone. A stored source the build reads only through the base's `where:` is still an upstream.

**Migration.**

- **Nothing rebuilds on upgrade.** The rollup's content address is its rows' SQL, which a join no field reads leaves unchanged, so its table keeps its address and keeps serving.
- **One more rebuild, at most.** A rollup table built on 0.24.x still records the unread source in its `builtFrom`; if that source is rebuilt first, the rollup rebuilds once with it. Its next build records only what it reads.
- **Hosts:** the plan's edges for such a rollup name fewer upstreams, so a rerun's upstream closure and the tables a strict manifest must carry shrink with them.

[upgrading-to-0.25.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.25.md#a-rollup-reads-only-the-stored-sources-its-sql-reads-2480) has the detail.
