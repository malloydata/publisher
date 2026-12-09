<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Estimating: whether to materialize, and what

This file covers the question to answer **before** any annotation is written: is a materialization worth building, and which one? `reference/tuning.md` covers the question after: reading the build history of what is already annotated. Each links to the other.

> **Tool names** are written bare here - `execute_query`, `search_database_schema`, `get_context`. The exact prefixed name depends on the host surface; match each against the tools you actually have.

> **The rule: tune performance and cost with annotations on the model as it is. Change the model's shape only as a last resort, showing the diff and getting explicit approval for each change.** An optimization that renames, splits or moves what the model says has changed the model, not tuned it.

## Four rules for every estimate

1. **Aggregates and metadata only, never rows.** Every query you run to estimate returns counts, sums or catalog facts. Never `select:` rows, sample rows or copy data down to look at it: the data you are sizing may be data you are not allowed to hold. An estimate query that returns more than one row is a smell; reshape it into one row of filtered aggregates.
2. **One scan, many filtered `count()`s.** One query with ten `count() { where: … }` clauses costs about one scan; ten queries cost ten. Put every filter you want measured in one query.
3. **No `count(distinct …)` on a first pass.** On a large fact it is the usual timeout. Count the groups at a grain in one row instead, `run: f -> { group_by: a, b } -> { aggregate: groups is count() }`, or narrow to one entity first. Reach for a distinct count only once a cheaper number says it is worth it.
4. **Apply nothing without approval.** Estimating ends with a table shown to the user. No annotation, model edit or build happens until they approve it (below).

## Where the numbers come from

| Fact | From | Method to label it with |
|---|---|---|
| Row count, bytes, last modified of a base table | `search_database_schema` with `schemaName` and `tableName` (its `stats`), or REST `GET …/connections/{conn}/schemas/{schema}/tables/{table}/stats` | the response's `method` (`catalog`, `counted`, `sampled`, `history` or `host`) with its `asOf`. A `rowCountBand` marks an estimate (Postgres's `reltuples`; DuckLake where its catalog leaves deletes unaccounted; DuckDB's row-group estimate), not a confidence interval. DuckLake reads its catalog and never counts. `search_database_schema` never counts rows: for a DuckDB or MotherDuck table it answers DuckDB's `estimated_size`, banded from 0, an upper bound that a delete does not lower; the REST route counts (exact, `counted`) and writes an `ungated` access record. A view or external table answers `unsupported` |
| A column's native type and collation; the database default collation | `search_database_schema` with `tableName` (its column metadata) | as the response says. A connection that cannot answer returns `unsupported` with a reason: say that, do not guess |
| Rows at a grain, filter selectivity, per-entity rows, fan-out | `execute_query` aggregates over the model's own sources | `counted`, with the filter it ran under |
| Which queries a table would serve, and which it would not | the path reports of the author's own queries, run against the local server with simulation on (`SKILL.md` § Validate before publish) | `simulated`: the router's real decision over placeholder tables |
| A source's fate (refused, would build, would serve) and its facts | the per-source materialization summary the local server returns on reload and status | each fact carries `basis`: `exact`, `predicted` or `not_knowable_locally` |
| Predicted table size | the summary's `rowCount` and `bytes` facts under simulation: the stats of the tables the build reads, summed | `predicted`, an upper bound (`band.high`); `not_knowable_locally` when the build reads nothing Publisher can name (inline SQL) |
| Key uniqueness (behind an inlined `join_many`, a key-dependent rollup) | the summary's `keyUniqueness` fact: simulation runs one aggregate per key check, returning only a count. Run the same yourself only for a key it did not judge, after the first pass | `predicted` (`method: aggregate`); a real build confirms it |
| Build cost | the summary's `buildCost` fact under simulation (the bytes the build reads), or the same sum from table stats yourself | `predicted`, an upper bound, wide band. There is no SQL cost estimate yet, and a proxy connection may not allow `conn.sql()` or table functions (such as a warehouse's job history), so this band is the honest number |
| Query frequency, cost basis (per byte, per slot, per hour) | the author | `stated by the author`. Ask; never invent a workload |


A fact you could not get goes in the table as `not measured`, with the reason ("views report no size", "the proxy cannot run table functions", "collation `unsupported` on this connection", "population count timed out"). The gaps are load-bearing: a reader who does not know them over-trusts the numbers.

## Measure first, in this order

The instinct on a slow model is to materialize the biggest table. Design from measured rows at the grain the queries use instead: models often look expensive where 0.1% of the rows live, and cheap where 90% do.

1. **Read the access pattern off the model, not the data.** For each public source, list what it pins statically (its own `where:`) and what the caller may vary (givens, filter widgets, query filters). A given every query must supply (an entity key: `customer_id`, `tenant_id`) means no query spans entities, so per-entity rows are the number that matters. A static single-value pin is a free, compile-time partition.
2. **Per-entity against population.** When a required entity filter exists, profile one real entity first: it is cheap and it is what a query actually reads. Compare it with the population count from table stats. A ratio like 0.01% means the latency is a pruning problem, not a volume problem, and materializing the whole table is the wrong fix.
3. **Selectivity of every hard-coded filter**, in one query:

   ```malloy
   run: orders -> {
     aggregate:
       all_rows is count()
       after_status is count() { where: status = 'complete' }
       after_status_and_web is count() { where: status = 'complete' and channel = 'web' }
       with_items is count() { where: item_count > 0 }
   }
   ```

   Expect filters that remove nothing (defensive guards: do not count them as scope reduction), filters that look selective and are not (a 50/50 split halves a table, rarely enough), and filters that cut 100× to 1000× (the ones worth a table). Selectivity is not a constant: measure a filter in each combination the model applies it.
4. **Grain census.** Count the groups at the grain a candidate rollup or source would keep, in one row (`run: orders -> { group_by: region, order_month } -> { aggregate: groups is count() }`), once for one entity and once for the population. Annotate each grain with which queries read it. Volume and demand are often inversely related: deep multi-axis grains hold most rows and serve few queries, coarse grains serve most queries and hold a rounding error.
5. **Fan-out census**, for each `join_many` a candidate would inline (`inline=["j"]`): the pair count over the parent's row count. Measure the population rate (what share of parents have any children, per discriminator value) and the distribution separately; they can point in opposite directions.

## The narrow-table rule

A table that holds fewer rows than its source (a selective extension, a pinned subset) can back a source only if **the source statically pins everything the table narrows on**, or a caller-varied filter can only ever ask for rows the table holds. Otherwise a caller who varies a filter toward a value the table lacks gets **empty rows, not slow ones** - a silent wrong answer, and the one failure a served-versus-live parity check on the common case does not catch.

| Source pins statically | Caller varies | The narrow table must contain |
|---|---|---|
| `type_id = 17` | region, period, channel | every region, period and channel at type 17 |
| type 17 and period 1 | region | every region at that exact pin |
| nothing: the caller picks the type | type, and everything else | you cannot narrow on type at all |

Test it, do not reason about it: for each narrow candidate, run one aggregate that varies a caller-controlled filter toward a value you suspect is missing, `count() { where: period_id = 4 }`, and check the count is above 0. `#(materialize)` on a source with its own `where:` follows this rule by construction (the table holds exactly the source's rows); the rule bites when a *new* narrow source is proposed, which is a shape change (tier 2 below).

## Two tiers of candidate

**Tier 1, annotations on the existing shape.** Propose these first, and only these when they are enough:

- `#(materialize)` on an existing source, with its options: `inline=` for a join it should store with it, or reference joins (the default);
- `#(rollup) grain=[…]` on an existing measure;
- `#(materialize)` on an existing view or named query;
- `#(extract)` on an existing view, named query, or a source already written as a query (`reference/serving.md`);
- refresh settings: `freshness.*`, `refresh="incremental"` with `watermark=`, `merge_key=`, `lookback=`.

**Tier 2, shape changes: a last resort.** A child-grain source, a selective extension, a domain rollup source, restructured joins, extracting a named base (`reference/chaining.md`), a moved field, rewriting a source written on a table into query form so it can take `#(extract)`. Each changes what the model says, so each is shown as its own diff and approved on its own, after the tier-1 options have been shown not to suffice. Never bundle a shape change into the annotation set.

## The tradeoff table

Show this before proposing anything, one row per candidate, every number with its method and band:

| Candidate | Changes shape? | Shapes served | Rows | Size | Fan-out | Rollup reduction | Build cost × cadence | Savings × frequency |
|---|---|---|---|---|---|---|---|---|
| `#(materialize)` on `orders` | no | 9 of 11 author queries (`simulated`) | 4.2M (`catalog`, Postgres `reltuples`, ±10%) | ~1.1 GB (rows × width, `predicted`) | n/a | n/a | ≤ 3.4 GB read per build (`predicted`, upper bound) × daily | ~3.1 GB scanned per query avoided (`predicted`) × ~200/day (`stated by the author`) |
| `#(rollup) grain=["region","month"]` on `revenue` | no | 4 of 11 (`simulated`) | 1,850 (`counted`) | < 1 MB | n/a | 2,270× | as above | … |
| `inline=["items"]` on `orders` | no | 3 of 11 (`simulated`) | 31M pairs (`counted`) | ~6 GB (`predicted`) | **7.4** (`counted`) | n/a | … | … |
| new `order_lines_by_sku` source | **yes** | … | … | … | … | … | … | … |

- **Shapes served** comes from the path reports, never from reading the model and guessing.
- **Rows** and **size**: rows from stats or counts; size as rows × average width, labelled `predicted`.
- **Fan-out**: pairs over parent rows, per inlined `join_many`.
- **Rollup reduction**: base rows over rollup rows.
- **Build cost × cadence** and **savings × frequency** are both per day (or per the author's period), so the two columns can be compared.
- **Changes shape?** is `no` for every tier-1 row.

**Flag a candidate when** (starting thresholds, to tune on real packages):

- its fan-out is above **10**;
- a rollup cuts rows by less than **10×**;
- a table is over the size the author sets (ask for one);
- a materialized extension keeps most of its parent's rows (it costs a second copy and saves little).

## Approval

Ask for approval of the **tier-1 annotations as one set**: the user can strike rows, but approves the set. Ask for each **tier-2 shape change on its own**, with its diff, after the set. Apply only what was approved, then re-read the summary and the path reports (`SKILL.md` § Validate before publish).

## Honesty

- **Label each number** with where it came from. A catalog fact (`catalog`, `host`) is not a counted one (`counted`), and a prediction (`predicted`, `simulated`) is neither. Never present a counted number as metadata, or a prediction as a measurement.
- **List what could not be measured**, and why, under the table.
- **Record predicted against actual.** Write the predictions down where they will survive (the package's `modeling-notes.md`, or the PR), and after a real build compare rows, bytes and build time with them, including where you were wrong. Simulation predicts; only a real build measures. In simulation a query's rows come back live (`measuredOn: "live"`), so never quote its latency or cost as the table's.
- **Validate one figure against a number someone already trusts** (a dashboard total, a previous build log). Report a discrepancy rather than rounding past it.
