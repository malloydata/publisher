<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Choosing what to materialize from a workload

Pick tables from the queries people actually ran, predict what each would do,
build only the best few, and check the prediction afterwards. This file is the
order of work and the rules that make each prediction right. `tuning.md` reads
the build history once tables exist; this file decides which tables to build.

> **Recommendations only.** Show the user the table of options (step 6) and
> apply nothing until they choose.

## 1. Get the workload

Every query writes an access record (`docs/access-record.md` in the Publisher
repo). The fields that matter here:

| Field | What it gives you |
|---|---|
| `shape` | The query's source, the dimensions it groups and filters by, and its measures, with literal values left out. `shape.key` is the same for every run of one question, so count by it. |
| `durationMs`, `executionTimeMs` | The time the request took, and the part the database took. |
| `scannedBytes` | The bytes the warehouse read, where it reports them (BigQuery). Absent is not zero. |
| `servedFrom`, `path` | Whether a table answered, which one, and why each other table was skipped. |

The records go to the server log. Set `PUBLISHER_WORKLOAD_LOG_STORE=on` to keep
them in the `workload_log` table of `publisher.db` as well.

Two things the record does not hold:

- **Given values.** It names each given (`givenNames`) but not its value. To
  time a dashboard query again you need values: take them from the request
  log, or from the filter's own options.
- **The query text.** Only the shape. To run a query again, take its text from
  the request log, or write it from the view the shape names.

## 2. Measure the "before" without the result cache

BigQuery keeps each query's result for a day and answers an identical query
from it, reading nothing, in a few hundred milliseconds. Time a query twice and
the second call measures the cache, not the query. A materialization that
"loses" to that number has not been measured against anything.

Run each query so the cache cannot answer it: refine it with a filter that is
always true and new on every call.

```malloy
run: orders -> by_region + { where: 'run-17' = 'run-17' }
```

The filter reads no column, so the rows and the bytes scanned are the query's
own. Use it only on a query answered live: a stored table has no result cache,
and a rollup does not take the filter, so the same refinement sends a query a
rollup answered to a bigger table instead. Time each query at least twice and keep both times: the spread between them
is the noise any change must beat. Record the bytes too. On a warehouse billed
by bytes (BigQuery on demand), bytes are the cost and time is not.

Real users hit the cache too: a dashboard opened twice in a day with the same
filter is answered from it. So the warehouse's true daily cost is somewhere
between "every run scans" and "each distinct query scans once a day". Say which
you used.

## 3. Work out what could answer each query

For each query, in this order:

1. **A rollup** (`#(rollup) grain=[...]`) answers a query on the same source
   when every field the query groups or filters by is in the grain and every
   measure can be added up across the rollup's rows. That means `count()`,
   `x.sum()`, `x.min()`, `x.max()`, a filtered one of those, and arithmetic
   over them. A measure written inline in the query (`aggregate: n is count()`)
   does not route: name it in the model. Rows shrink to the number of grain
   groups, so reads are fast.
2. **A stored copy** (`#(materialize)`) answers any query on its source. It
   keeps every row, so it saves the warehouse's bytes but not much time.
   Whether it is faster depends on the destination's engine and the table's
   size. Measure one before assuming either way.
3. **A persisted view or query** (`#@ persist` on a `view:` or `query:`)
   answers only the exact call, never a refinement, and never one that reads a
   given. A dashboard driven by a filter usually cannot use one.

**A distinct count or an average cannot go in a rollup.** `count(customer_id)`
across rows of a rollup double-counts a customer who appears in two groups, so
the router refuses it, and so does every query that uses it. When most of a
workload's measures are distinct counts, rollups over the source as written
answer almost nothing. Two ways out, both model changes for the user to decide:

- **An average:** write it as `total / nullif(row_count, 0)` over two summable
  measures. It is the same number, and a rollup can hold both parts.
- **A distinct count:** add a source at the grain of the thing being counted,
  where the distinct count becomes `count()`. For distinct orders over order
  lines, that is one row per order:

  ```malloy
  #(materialize) storage="lake"
  source: order_facts is order_items -> {
    group_by: order_id, customer_state, order_month
    aggregate: order_revenue is revenue
  } extend {
    #(rollup) grain=["customer_state", "order_month"] storage="lake"
    measure: order_count is count()
    #(rollup) grain=["customer_state", "order_month"] storage="lake"
    measure: revenue is order_revenue.sum()
  }
  ```

  This is exact only if each order falls in exactly one group of every
  dimension you group or filter by. An order has one state and one month, so
  counts add up across states and months. Check it with a query before you
  rely on it: the number of distinct `(order_id, customer_state)` pairs must
  equal the number of orders. Point the views that count orders at the new
  source, and compare their rows with the old views'.

## 4. Estimate each candidate

For every candidate table, estimate:

| Estimate | How |
|---|---|
| Rows | Count the grain's groups: `run: src -> { group_by: <grain>; aggregate: n is count() } -> { aggregate: table_rows is count() }`. On BigQuery the bytes that query reads are close to what the build reads. |
| Reduction | Source rows divided by table rows. Under 10 times, a rollup rarely pays for its build. |
| Queries answered | Step 3's rule, applied to each query's shape. Weight each query by how often it ran. |
| Read time | Measure one built table of a similar size in the same destination, then scale. Do not guess a constant: a 4-million-row table and a 20,000-row rollup read very differently. |
| Build cost | Bytes or time of one build, times builds a day. A build is an ordinary query on the warehouse: a stored copy reads every column of its source, so use the table's full size, not the largest query on it. A rollup reads only the columns it needs. A table in a storage destination is also written there for the whole build, and stored there. Builds a day come from how fresh the data must be: data that changes weekly needs a weekly build. After a build, the materialization run reports each table's real `queryCostBytes` and `buildDurationMs`; use those from then on. |
| Saved | For each query answered: (time before minus read time) times how often it runs, and its bytes before times how often it runs. |

## 5. Ask Publisher before building

Publish the edited package as a dry run (`POST …/environments/{env}/packages?dryRun=true`).
It builds nothing. Its `buildPlan` lists each table it would build with its
grain and measures, and its `serveVerdicts` say whether each would serve. A
rollup the router cannot use (an unmergeable measure, a time zone, a given in
its rows) is refused here (`rollup-not-built`), for free. Drop refused
candidates before step 6.

## 6. Show the user a table of options

One row per option, fastest first among those within the user's budget. Speed is the goal and cost the limit: ask what a day of the workload may cost, and break ties on cost.

| Option | Queries answered (share of runs) | Table rows | Predicted p50 / p95 | Weighted time a day | Cost a day (queries, builds, storage) | Needs a model change |
|---|---|---|---|---|---|---|

Include "do nothing" as the first row. Flag:

- a rollup that shrinks rows less than 10 times;
- a join_many stored inline that multiplies rows more than 10 times;
- a table larger than the size the user sets;
- an option whose saving is smaller than the noise you measured in step 2.

Offer the cheaper shapes first: a rollup on a measure the model already has,
then a stored copy of a narrow source, then a model change. Say which options
change the model and which only add tags.

## 7. Build, check, and come back later

After the user picks one and it is built:

1. **Every targeted query is answered by the new table.** Its path report reads
   `servedBy.kind` `rollup` or `materialized` with the table's id. A query you
   expected to route and did not names its reason in `path.considered`.
2. **Every answer is unchanged.** Compare each query's rows with the live
   answer, row for row. A faster wrong answer is a bug.
3. **The prediction held.** Compare each query's measured time and bytes with
   step 4's. Fix the estimate that was furthest off (usually read time) before
   the next round.
4. **A week later, it is still read.** Split the workload log at the publish
   and compare: how often each table answered, and what it saved against what
   it cost to build. Recommend removing a table that is not read or did not pay.
