---
"@malloy-publisher/server": patch
---

An inlined join keyed on a DuckDB HUGEINT against a UHUGEINT is no longer built

**[fix] Wrong answer: a `#(materialize) inline=[…]` join keyed on a DuckDB `HUGEINT` column on one side and a `UHUGEINT` column on the other could store a source row twice.** Malloy records both types as a `bigint`, so the plan's key type rule passed them, and DuckDB compares that pair as `DOUBLE`. Two joined keys that differ past 2^53 (9007199254740992 and 9007199254740993) both equal the other side's 9007199254740992 once converted. The uniqueness check grouped the joined key in its own type, told the two apart and passed. The table then stored the source row once per match: `count()` over four orders answered 5 from the table and 4 live. The release notes for 0.18.9 listed this as still open.

On DuckDB, a build now describes the native type of each side of every bigint key, for an inlined join_one and for each join of an inlined path. It fails before writing anything when one side is a `HUGEINT` and the other a `UHUGEINT`, or when it cannot read the types. The failure is `inlined_join_not_unique`, its message names the key and both types, and the source answers live. Keys of one 128-bit type, and every other pair of integer types, compare exactly and build as before. DuckDB is the only supported dialect with an unsigned 128-bit integer.

**Who is affected:** DuckDB packages whose `inline=` join compares a `HUGEINT` key with a `UHUGEINT` one. **What to do:** nothing is required, since the source answers correctly live. To build it again, compare the key to a dimension that casts the other side to its type, such as `dimension: k_h is k::"HUGEINT"`.
