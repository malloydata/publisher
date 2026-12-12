# Latency: the goal and when a change counts

Read `../workflows/concepts.md` first; this file uses its words.


**The goal is lower latency for every query a person runs, with every answer
unchanged.** Three numbers say it, each query counted as often as the
workload runs it: the typical query (p50), the slowest 5% (p95), and the
share of runs over 1 second (`slow_query_ms`). The simulator lowers the share
over 1 second first, then the p95, then the p50.

**Build time is a limit, not a cost to net against the time saved.** A table
is built once a day and serves every run of every query it answers. A
customer runs a query 50, 100 or 1,000 times a day, so one long daily build
that saves 2 seconds a run is exactly the trade to make. Never reject an
option because its builds take longer than the time it saved in one replay:
a demo's workload ran each query once, and that count says nothing about how
often a customer will. The two limits are:

- **Refresh cadence**: daily unless the instruction says otherwise; hourly is
  allowed (`max_staleness_hours = 24`, or `1`).
- **Build budget**: all the builds of a day take at most one hour of
  warehouse time (`max_build_ms_per_day = 3600000`), unless the instruction
  sets another.

An option is a go when it is forecast to make at least one query faster by
more than the band, changes no answer, and fits the two limits. How
often a query ran only orders what to fix first. Between two options equally
fast, the one with fewer tables wins. An instruction may add a dollar limit
(`max_usd_per_day`, `max_cost_vs_baseline`) or ask for another objective
(`objective = "weighted_ms"` or `"p95_ms"`). All of it is written into the
set's `eval.toml` under `[performance]` before simulating.

**Which table to propose.** Start from `[performance] serving` (`table_storage` is its older name). It is the owner's rule about where a
table may be built. It is not yours to change.

**`warehouse`: tables stay in the source's own warehouse.**

1. The slow queries aggregate, every measure they use can be added up (sum,
   count, min, max, arithmetic over those, and a distinct count whose counted
   field is in the grain), and one grain holds every field they group or
   filter by: write `#(rollup) grain=[…]` on those measures. One grain that
   covers several queries beats one table per query. A distinct count
   `count(x)` is stored only with `x` in the grain; with `x` outside it the
   load fails (`rollup-not-mergeable`), so `simulate` proposes a rollup for a
   distinct count only at a grain that holds `x`.
2. The queries read rows, use an average, use a distinct count whose field
   would make the grain too fine, or group by too many different fields for
   one grain: write `#(materialize)` on the source as it is written. It needs
   no rewrite.
3. One view or named query, called as written, takes most of the time: write
   `#(materialize)` on that view or query (`#@ persist` with a golden fails the
   load). It answers only a call of that view or query as written, not a
   refinement of it. A view or query whose result nests is never built, and
   neither is one that reaches a row-level gate or reads a given: the
   `malloy-materialization` skill's `reference/annotation.md`. `simulate`
   proposes this form by default for each slow query (over `slow_query_ms`)
   that no rollup or stored copy serves fast, on the view or named query the
   query calls as written. An ad hoc query is proposed only with
   `--rewrite-callers` (or `--answers`): as the query made a named query
   with `#(materialize)` and its caller rewritten to `run:` it. That is a
   change to the model's shape (`changes_shape: true`); the report prints
   the lines to add. It skips nested results, givens and gated sources, and
   says which queries it left out. Dry-run the edit like any other
   candidate.
4. Never `#(extract)` here.

All three fall back to a live query when the table cannot answer, so a wrong
pick is slow, not broken. Never stop at "no rollup can answer these queries":
score `#(materialize)` too.

**`lake`: no table may be built in the owner's warehouse.**

The only form is `#(extract) into="<managed connection>.<name>"`.
`#(materialize)` (on a source, a view or a named query) and `#(rollup)` all
build in the warehouse, so write none of them. How to write an extract, and the goldens it takes, is
the `malloy-materialization` skill's `reference/serving.md`. Do not restate it
here. `simulate` prints the line for each extract it proposes.

An extract never answers live. A query it cannot answer fails. So check all of
these before proposing one, and say in the proposal which you checked and how:

- **Freshness.** The owner accepts data as old as one build interval. Set
  `freshness.window` to that interval: on a host, the scheduler rebuilds
  the extract when the window is due. Leave `freshness.max` out unless the
  owner wants queries to fail (409 `EXTRACT_EXPIRED`) rather than read old
  data.
- **What the workload asks.** Every workload query on the target uses only
  columns the extract selects. `simulate` reports the count that would fail
  (`queries_failing`). It must be 0.
- **Joins.** Every source those queries join is extracted too, into the same
  connection. One live source in the join makes the option infeasible.
- **No warehouse table reads it.** No rollup or stored copy sits on the
  source, on a source that extends it, or on a source that joins it. Each
  would be refused (`extract_reader_stored`).
- **Nothing private in the copy.** No selected column has a
  `#(classification)`. No gate and no given sits inside the copied part; keep
  them in the `extend` block.
- **Text columns.** Where the warehouse compares a text column without regard
  to case, the column carries `#(column) compare="exact"`, and no gate or
  filter depends on the old comparison.
- **Cost.** The warehouse scans less in a day than it does now (`scan_ratio`
  under 1), and the lake's compute and stored size are inside the limits.
- **Speed.** A copy of more than a million rows is `predicted` until a confirm
  replay times it. A large copy has measured slower than the warehouse on
  whole-table aggregates.

Put the extract on the first of these that covers the slow queries:

1. **An existing view or named query the workload calls by name.** No model
   change. Only calls of that view read the copy. Every other query on the
   source stays live.
2. **A source already written as a query** (`x -> { select: … } extend { … }`).
   No model change. Every query on it reads the copy.
3. **A source written on a table.** It must be rewritten as a query first.
   That is a change to the model's shape. Propose the rewrite as its own edit,
   with its column list and the count of queries that would fail, and measure
   it. It is never kept unattended: a person approves it on its own.

**`either`: both are allowed.** Prefer the warehouse forms when they meet the
latency goal: they need no rewrite and they fall back to live. Propose an
extract instead only when every check above holds and it is faster, or
equally fast with a lower `scan_ratio`.

**In every mode, never write** `storage=`, `#@ persist` on a source, or
`#@ preaggregate` (retired: it fails the load). `storage=` is retired: Publisher rewrites it into an
extract at load, and a host refuses a version that adds it. Improve mode and
`simulate --candidate` refuse an edit that adds any of the three.

**When nothing passes, propose nothing.** Say which check failed for each
option and what would change it: a looser freshness limit, a wider column
list, a measured read speed.

**Three time limits, each for one thing.** `budget_ms` is a replay's: a
query whose median is over it is marked over budget, and diagnose names its
source `SLOW-QUERY`. `slow_query_ms` (1 s) is the simulation's: the `latency`
objective lowers the share of runs over it first. `tail_ms` (1 s) is a
domain's target under the `targets` objective: its slowest 5% of runs, each
report tile and each report's load must be under it.

**Why a query missed a table.** Each reason has one code, and the reasons are
tested in this order, the first that applies being the one reported
(eval-loop's `scripts/boxes/diagnose_rules.py`, `table_miss`):
`NOT_LISTED` (a table that answers named queries does not name it),
`NO_PATH_REPORT`, `OTHER_SOURCE` (tested before anything about the table's
contents, so a reason never comes from a table on another source), `REFUSED`,
`NOT_MERGEABLE`, `DISTINCT_NOT_IN_GRAIN`, `JOINED_FIELD`, `REFUSED_FIELD`,
`GRAIN_TOO_COARSE`, `MISSING_FIELD`, `JOIN_NOT_STORED`, `COLLATION_PROBE`,
`COLLATION`. An option can also make a query fail before any table is tried
(`EXTRACT_JOIN_LIVE`, `EXTRACT_MISSING_COLUMN`). When every table was passed
over only for another source or for not naming the query, the reason is
`NO_TABLE_ON_SOURCE` or `NOT_LISTED`; an option none of whose tables serves
says `NO_TABLE_SERVES`.

**What every option reports**: each query's predicted time before and after,
the p50 and p95 before and after, the build time of one refresh, the refresh
cadence, the day's build time against the budget, the stored size, and per
surface the workload names, its p95, its share of runs over `slow_query_ms`
and its open time. On a package's own DuckDB, queries run one at a time, so
a dashboard's open time is the sum of its tiles, not its slowest tile; on a
warehouse its tiles load in waves on parallel slots.

**A table earns its place.** `fastest` keeps a table only when, without it,
some run is back over `slow_query_ms`, the objective is worse by more than
the band (`min_table_gain`, else `latency_band`), or the workload loses at
least `min_table_saved_ms_per_day` (10 s) a day. A rollup that shaves 64 ms off queries a copy already serves in
about 100 ms is not worth a build. `pareto` in the options lists the sets that
trade speed against table count and build time; choose the smallest that is
fast enough.

**How a stored copy's time is known.** Publisher cannot simulate a read of a
stored source: its dry run says whether the table would build and serve, and
how large it would be, never how long a query on it takes or how long its
build runs. So the simulator estimates, and a build measures (locally on
a direct connection, or on the host): a copy of at most a million rows answers in `table_read_ms`; a
larger one in its rows over a measured read speed
(`stored_scan_rows_per_second`, and `stored_distinct_rows_per_second` for a
distinct count, which reads far slower), within 4 times either way. The
defaults are what one stored copy measured, on one data set, so until
`simulate --check` and `--calibrate` (or eval.toml) replace them the report
says NOT CALIBRATED; set both from this target's own confirm replay once
there is one. A build is forecast to take about as long as the slowest live
query on its source: a guess, chosen by judgement, until `--calibrate`
measures `build_factor`. Count each source's rows first
(`simulate --count-rows`): a copy whose rows are not known is never chosen.

- **Same answers** is a hard rule: a candidate whose replay changed any rows
  is refused, however fast.
- **Same answers means on the same data.** A stored table holds its source as
  of its last build, so compare the candidate and the baseline on the same
  data: replay both at the same time, right after a refresh, or compare with
  a baseline taken when the table was built. Rows that differ because the
  source's data moved since are not a changed answer: never reject a
  candidate for that. Each replay counts the rows of every source it read;
  when the two replays' counts differ for a source, each query on it is
  **set aside**: not compared and not timed, and the rest are judged
  without it. When the counts are equal and the rows differ, the answer
  changed, and the candidate is dropped. A count that could not be read is
  not assumed to have moved.
- **Noise is measured, not assumed.** Each query is replayed cold: one warm-up,
  then `[performance] repeats` timed calls (3 unless the set's eval.toml says
  otherwise; `scripts/boxes/measure_rules.py`, `repeats`). A query's time is
  the median of its timed calls, and a replay's typical time (p50) and
  slowest 5% (p95) count each query as often as the workload runs it
  (`typical_ms`), the same figures the history app shows.
- **The band.** A query is faster or slower only when its time moved by
  more than the band (`[performance] latency_band`) AND by more than the
  floor (`[performance] min_delta_ms`); a smaller change is noise. Set both
  from the environment: replay the unchanged package twice and look at the
  largest move (`query-performance.md`). The defaults are in
  `../scripts/boxes/decide_rules.py`.
- **Compare like with like.** A confirm run counts only against a baseline
  replayed the same way (cold, same workload, same repeats).
- Every number says how it is known: **exact** (counted), **predicted**
  (estimated by the simulator) or **not knowable** here.

### The keep rule

One rule decides every latency candidate, in R and in the nightly routine
(`decide_rules.latency_keep`). Read in this order; the first that applies
decides:

| Test | Result (reason) |
|---|---|
| Most calls of the replay failed (`measure_rules.run_status`); it ran under simulated materialization; or the host says every query it was aimed at was answered live | undecided (`aborted`, `simulated`, `none_from_storage`) |
| No comparison with the baseline could be read | undecided (`compare_unreadable`) |
| A query returned other rows on data that did not move | dropped (`rows_changed`) |
| A query that answered before now fails | dropped (`query_failed`) |
| A query not set aside got slower beyond the band | dropped (`slower`) |
| An answer could not be checked: missing, cut off by the row limit, hashed at another precision | undecided (`answers_unchecked`) |
| A query it was aimed at was set aside (its data moved) | undecided (`data_moved`) |
| Nothing was left to compare | undecided (`nothing_compared`) |
| The host did not say what answered (no table shown, or an aimed query unknown) | undecided (`answerer_unknown`) |
| Otherwise | kept |

Nothing has to get faster: check that the queries it was made for did
before you propose it. The nightly routine replays twice and keeps a
candidate only when both replays keep it.


