---
"@malloy-publisher/server": patch
---

A stored table keyed through a join on a DuckDB HUGEINT against a UHUGEINT no longer answers from wrong rows

**[fix] Wrong answers: an `inline=` join, a join to a `#(rollup)`, or a rollup whose grain reads through a `join_one`, keyed on a DuckDB `HUGEINT` on one side and a `UHUGEINT` on the other, could answer from rows the live join does not meet.** Malloy records both types as a `bigint`, so the key type rule passed them, and DuckDB compares that pair as `DOUBLE`. Two keys that differ past 2^53 (9007199254740992 and 9007199254740993) both equal the other side's 9007199254740992 once converted. The release notes for 0.18.9 listed the `inline=` case as still open.

- **`#(materialize) inline=[…]`:** the uniqueness check grouped the joined key in its own type and passed, and the table stored a source row once per match. Over four orders, `count()` answered 5 from the table and 4 live. On DuckDB, a build now describes the native type of each side of every bigint key, for an inlined join_one and for each join of an inlined path. It fails before writing anything when one side is a `HUGEINT` and the other a `UHUGEINT`, or when it cannot read the types. The failure is `inlined_join_not_unique`, its message names the key and both types, and the source answers live.
- **A join to a rolled-up source** (`run: flights -> { aggregate: segments.seg_miles }`): the rollup's one row per key met source rows the join does not, so a grand total answered 9 miles from the rollup and 18 live. On DuckDB, a join whose key is a bigint on both sides now reads the rollup only when the rollup's build recorded its key column as an integer narrower than 128 bits. Otherwise it answers live (`COUNT_SEMANTICS`), including when the build recorded no column types.
- **A rollup whose grain reads through a `join_one`:** the build's check of the join's key passed, so a query that reads nothing through the join summed partials the join had repeated (3 orders from the rollup, 2 live). On DuckDB, the check now also describes both sides' native types. It records the key as repeated when they are one `HUGEINT` and one `UHUGEINT`, and records no check when it cannot read them. Either way such a query answers live. A query that reads through the join is served as before.

Keys of one 128-bit type, and every other pair of integer types, compare exactly and are served as before. DuckDB is the only supported dialect with an unsigned 128-bit integer.

**Who is affected:** DuckDB packages whose `inline=` join or `#(rollup)` join is keyed `HUGEINT` against `UHUGEINT`. Also DuckDB packages that join to a rollup whose key column is a `HUGEINT` or `UHUGEINT`, which now answer live. **What to do:** nothing is required, since each answers correctly live. To serve from the stored table again, compare the key to a dimension that casts the other side to its type, such as `dimension: k_h is k::"HUGEINT"`.
