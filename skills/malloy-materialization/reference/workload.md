<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Choosing what to materialize from a workload

Pick tables from the queries people actually ran, predict what each would do,
build only the best few, and check the prediction afterwards. This file is the
order of work and the rules that make each prediction right. `tuning.md` reads
the build history once tables exist; `estimating.md` sizes candidates with
aggregates, metadata and simulation; this file starts from the workload.

> **Recommendations only.** Show the user the table of options (step 6) and
> apply nothing until they choose.

Three rules hold throughout:

- **Measure first.** Count rows, measure filter selectivity and time real
  queries before reasoning about grain or fan-out. A guess you could have
  counted is a mistake.
- **Every estimate says how it was made, and how wide it is.** Write each
  number with its method (`counted`, `measured`, `from the catalog`, `assumed`)
  and, where it is approximate, a range. Keep what the catalog says apart from
  what you counted. List what you did not measure. Record each prediction, so
  step 7 can compare it with what happened.
- **Read aggregates, not rows.** An estimate is a one-row query: a count, a
  sum, a few filtered counts in one scan. An estimating query that returns
  many rows is a smell; it costs more and tells you less.

## 1. Get the workload

Every query writes an access record (`docs/access-record.md` in the Publisher
repo). The fields that matter here:

| Field | What it gives you |
|---|---|
| `shape` | The query's source, the dimensions it groups and filters by, and its measures, with literal values left out. `shape.key` is the same for every run of one question, so count by it. |
| `durationMs`, `executionTimeMs` | The time the request took, and the part the database took. |
| `scannedBytes` | The bytes the warehouse read, where it reports them (BigQuery). Absent is not zero. |
| `servedFrom`, `path` | Whether a table answered, which one, and why each other table was skipped. |

The records go to the server log at `info`, one `Access record` line per
query. Each table a materialization run builds logs a
`materialization.build.finished` line with its rows, build time and the bytes
the build read.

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

Try annotations on the model as it is first. Change the model's shape only
when no annotation can help, and then as a separate proposal.

**Annotations, in this order:**

1. **A rollup** (`#(rollup) grain=[...]`) answers a query on the same source
   when every field the query groups or filters by is in the grain and every
   measure can be added up across the rollup's rows. That means `count()`,
   `x.sum()`, `x.min()`, `x.max()`, a filtered one of those, and arithmetic
   over them. A measure written inline in the query (`aggregate: n is count()`)
   does not route: name it in the model. A joined field returned under its
   own path (`group_by: species.common_name`) does not route either: its
   annotations cannot be stored with the rollup. Under a name of the query's
   own (`group_by: name is species.common_name`) it does. Rows shrink to the
   number of grain groups, so reads are fast.
2. **A stored copy** (`#(materialize)`) answers any query on its source. It
   keeps every row, so it saves the warehouse's bytes but not always time:
   on a large table, a query's speed turns on its work (step 4). Measure one
   before assuming either way. A copy of a source that filters its base (a
   `where:` in an extension) is right only if the filter is fixed in the
   model. One that changes with the caller (a given) needs the unfiltered
   rows. An extract of a source also stops every rollup on a source that
   reads or joins it from building: Publisher warns `rollup-not-built`
   (reason `extract_reader_stored`) at publish and answers those queries
   from the extract's copy. Do not offer an extract of a joined source and rollups on the
   source that joins it as one option.
3. **A persisted view or query** (`#(materialize)` on a `view:` or `query:`)
   answers only the exact call, never a refinement, and never one that reads a
   given. A dashboard driven by a filter usually cannot use one.

Each also has settings to choose: how often it rebuilds, and whether it
rebuilds in full or adds new rows.

**An average cannot go in a rollup, and a distinct count only with its field
in the grain.** `count(customer_id)` across rows of a rollup double-counts a
customer who appears in two groups, so it is stored only when `customer_id`
is in the grain: then the rollup keeps one row per customer and counts them
exactly. Outside the grain the load fails (`rollup-not-mergeable`). A grain
that holds the counted field is often nearly as large as the source, so when
most of a workload's measures are distinct counts, try a stored copy first.

**Last, a change to the model's shape.** Propose it only when no annotation
helps, show the user the diff, and get a yes for each one on its own:

- **An average:** write it as `total / nullif(row_count, 0)` over two summable
  measures. It is the same number, and a rollup can hold both parts.
- **A distinct count:** add a source at the grain of the thing being counted,
  where the distinct count becomes `count()`. For distinct orders over order
  lines, that is one row per order:

  ```malloy
  #(materialize)
  source: order_facts is order_items -> {
    group_by: order_id, customer_state, order_month
    aggregate: order_revenue is revenue
  } extend {
    #(rollup) grain=["customer_state", "order_month"]
    measure: order_count is count()
    #(rollup) grain=["customer_state", "order_month"]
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

For every candidate table, estimate each of these, with its method and range:

| Estimate | How |
|---|---|
| Rows | Count the grain's groups in one row: `run: src -> { group_by: <grain>; aggregate: n is count() } -> { aggregate: table_rows is count() }`. On BigQuery the bytes that query reads are close to what the build reads. |
| Reduction | Source rows divided by table rows. Under 10 times, a rollup rarely pays for its build. |
| Fan-out | For each `join_many` stored inline: joined rows divided by parent rows. Over 10 times, the table grows faster than it helps. |
| Queries answered | Step 3's rule, applied to each query's shape. Weight each query by how often it ran. |
| Read time | See below. |
| Build cost | Bytes or time of one build, times builds a day. A build is an ordinary query on the warehouse: a stored copy reads every column of its source, so use the table's full size, not the largest query on it. A rollup reads only the columns it needs. An extract is also written to its DuckLake database for the whole build, and stored there. Builds a day come from how fresh the data must be: data that changes weekly needs a weekly build. After a build, the materialization run reports each table's real `queryCostBytes` and `buildDurationMs`; use those from then on. |
| Saved | For each query answered: (time before minus read time) times how often it runs, and its bytes before times how often it runs. |

**Read time.** Measured on one deployment, on warm servers:

- **A small table** (up to about a million rows) answered every query in
  tens of milliseconds to about 150 ms. A constant with that range is a fair
  estimate.
- **A large table** did not follow its size. A 45-million-row stored copy
  answered most queries in 0.2 to 0.7 s, but a distinct count over 4 million
  rows or more took 18 to 29 s every time, many times slower than the
  warehouse. Neither bytes read nor rows in the query's scope predicted it.
  Build it once (a draft version, not the one users get) and time the real
  queries before recommending it. Until then, say "no gain assumed".

The first query on a server that has just started is slower again: it loads
the package, connects to the store and reads files into memory. Time the
second call.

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

Include "do nothing" as the first row. Write each predicted number with its
range, and say which were measured. Flag:

- a rollup that shrinks rows less than 10 times;
- a join_many stored inline that multiplies rows more than 10 times;
- a table larger than the size the user sets;
- a stored copy of an extension that keeps most of its parent's rows (store
  the parent instead);
- a large table whose read time was not measured;
- an option whose saving is smaller than the noise you measured in step 2.

If the user has not said what speed is worth, show the fastest option at
today's cost, at 110% and at 150%, and the cheapest option, which can cost less
than today. Offer annotations first: a rollup on a measure the model already
has, then a stored copy. A model change goes last, in its own row, with its
diff. Say which options change the model and which only add annotations.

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
