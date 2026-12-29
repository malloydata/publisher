# Latency: the goal and when a change counts

Read `../workflows/concepts.md` first; this file uses its words. This file is
the home of the latency keep rule, its band and its floor.

**The goal is lower latency for every query a person runs, with every answer
unchanged.** Three numbers say it, each query counted as often as the workload
runs it: the typical query (p50), the slowest 5% (p95), and the share of runs
over 1 second (`slow_query_ms`). With `objective = "latency"` the simulator
lowers the share over 1 second first, then the p95, then the p50. The default
objective is `targets` (`query-performance.md`, "2. What counts as slow").

**Build time is a limit, not a cost to net against the time saved.** A table
is built once a day and serves every run of every query it answers. Never
reject an option because its builds take longer than the time it saved in one
replay: a replay runs each query once, which says nothing about how often a
person runs it. The two limits:

- **Refresh cadence**: daily unless the instruction says otherwise; hourly is
  allowed (`max_staleness_hours = 24`, or `1`).
- **Build budget**: all the builds of a day take at most one hour of
  warehouse time (`max_build_ms_per_day = 3600000`), unless the instruction
  sets another.

An option is a go when it is forecast to make at least one query faster by
more than the band, changes no answer, and fits the two limits. Its confirm
replay must then measure that gain on a query it was aimed at ("The keep
rule" below). How often a
query ran only orders what to fix first. Between two options equally fast,
the one with fewer tables wins. An instruction may add a dollar limit
(`max_usd_per_day`, `max_cost_vs_baseline`), a limit in bytes
(`max_bytes_per_day`) or another objective
(`objective = "weighted_ms"` or `"p95_ms"`). Write all of it into the set's
`eval.toml` under `[performance]` before simulating.

## Which table to propose

Start from `[performance] serving` (`table_storage` is its older name). It is
the owner's rule about where a table may be built. It is not yours to change.

**`warehouse`: tables stay in the source's own warehouse.**

1. The slow queries aggregate, every measure they use can be added up (sum,
   count, min, max, arithmetic over those, and a distinct count whose counted
   field is in the grain), and one grain holds every field they group or
   filter by: write `#(rollup) grain=[…]` on those measures. One grain that
   covers several queries beats one table per query. A distinct count
   `count(x)` with `x` outside the grain fails the load
   (`rollup-not-mergeable`), so `simulate` proposes one only at a grain that
   holds `x`.
2. The queries read rows, use an average, use a distinct count whose field
   would make the grain too fine, or group by too many different fields for
   one grain: write `#(materialize)` on the source as it is written.
3. One view or named query, called as written, takes most of the time: write
   `#(materialize)` on that view or query (`#@ persist` is retired and fails
   the load as `persist-retired`). It answers only a call of that view or query as written. A view or
   query whose result nests, reaches a row-level gate or reads a given is
   never built: the `malloy-materialization` skill's
   `reference/annotation.md`. `simulate` proposes this form for each slow
   query that no rollup or stored copy serves fast. An ad hoc query is
   proposed only with `--rewrite-callers` (or `--answers`): it becomes a named
   query with `#(materialize)` and its caller is rewritten to `run:` it. That
   changes the model's shape (`changes_shape: true`), and the report prints
   the lines to add.
4. Never `#(extract)` here.
5. A full copy (2) is not proposed when it would hold over a million rows and
   no query reads a tenth of them: a query that reads a day of a large table
   live would scan the whole copy. `simulate --count-rows` counts what each
   query reads and prints the figures. Store a rollup, or a source holding only
   the rows the queries read.
6. A measure that reads one stored row, or null, is a lookup, not a distinct
   count: improve-latency.md, "Lookup models".

All three fall back to a live query when the table cannot answer, so a wrong
pick is slow, not broken. Never stop at "no rollup can answer these queries":
score `#(materialize)` too.

**`lake`: no table may be built in the owner's warehouse.** The only form is
`#(extract) into="<managed connection>.<name>"`. How to write one is the
`malloy-materialization` skill's `reference/serving.md`. An extract never
answers live: a query it cannot answer fails. Check all of these before
proposing one, and say which you checked and how:

- **Freshness.** Set `freshness.window` to the build interval the owner
  accepts. Past its bound (its `freshness.max`, or twice its window when it
  declares none) an extract's queries fail (409 `SOURCE_REFUSED`,
  `load-table-expired`) rather than read old data. Set `freshness.max` only
  when the owner wants a bound other than twice the window.
- **What the workload asks.** `simulate` reports the queries that would fail
  (`queries_failing`). It must be 0.
- **Joins.** Every source those queries join is extracted too, into the same
  connection. So judge extracts as a set: `simulate` scores them together as
  the option `all-extracts`, and one alone usually fails the queries that
  join. A source that extends an extracted source reads its copy, so it needs
  no extract of its own, and `all-extracts` leaves it out while no more
  queries fail without it.
- **No warehouse table reads it.** No rollup or stored copy sits on the
  source, on a source that extends it, or on one that joins it
  (`extract_reader_stored`).
- **Nothing private in the copy.** No selected column has a
  `#(classification)`. Gates and givens stay in the `extend` block.
- **Text columns.** Where the warehouse compares a text column without regard
  to case, the column carries `#(column) compare="exact"`, and no gate or
  filter depends on the old comparison.
- **Cost.** `scan_ratio` under 1, and the lake's compute and stored size are
  inside the limits.
- **Speed.** A copy of more than a million rows is `predicted` until a confirm
  replay times it. A large copy can be slower than the warehouse on
  whole-table aggregates.

Put the extract on the first of these that covers the slow queries:

1. An existing view or named query the workload calls by name. No model
   change; only calls of that view read the copy.
2. A source already written as a query (`x -> { select: … } extend { … }`).
   No model change.
3. A source written on a table. It must first be rewritten as a query, which
   changes the model's shape. Propose the rewrite as its own edit, with its
   column list and the count of queries that would fail. It is never kept
   unattended: the keep rule leaves it undecided (`needs_approval`), and a
   person approves it.

**`either`: both are allowed.** Prefer the warehouse forms: they need no
rewrite and fall back to live. Propose an extract only when every check above
holds and it is faster, or equally fast with a lower `scan_ratio`.

**In every mode, never write** `storage=` (retired: a host refuses a version
that adds it), `#@ persist` anywhere (retired: `persist-retired`), or `#@ preaggregate` (retired: `preaggregate-retired`).
`simulate --candidate` refuses an edit that adds any of the three.

**When nothing passes, propose nothing.** Say which check failed for each
option and what would change it.

**You write the annotation; the scripts check it.** The simulation picks the
tables. You write the annotation into the model, then load it without
building (`simulate --candidate`, the dry run in
`../workflows/improve-latency.md` step 5) and fix every error it names before
the candidate is recorded.

## Time limits, misses and what an option reports

**Three time limits, each for one thing.** `budget_ms` is a replay's: a query
whose median is over it is over budget, and diagnose names its source
`SLOW-QUERY`. `slow_query_ms` (1 s) is the simulation's. `tail_ms` (1 s) is a
domain's target under the `targets` objective: its slowest 5% of runs, each
report tile and each report's load must be under it.

**Why a query missed a table** is Diagnose's rule (`table_miss` in
`scripts/boxes/diagnose_rules.py`; the first reason that applies is reported):
`NOT_LISTED`, `NO_PATH_REPORT`, `OTHER_SOURCE`, `REFUSED`, `NOT_MERGEABLE`,
`DISTINCT_NOT_IN_GRAIN`, `JOINED_FIELD`, `REFUSED_FIELD`, `GRAIN_TOO_COARSE`,
`MISSING_FIELD`, `JOIN_NOT_STORED`, `COLLATION_PROBE`, `COLLATION`. Before any
table is tried, an option can fail a query with `EXTRACT_JOIN_LIVE` or
`EXTRACT_MISSING_COLUMN`. When no table applied, the reason is
`NO_TABLE_ON_SOURCE`, `NOT_LISTED` or `NO_TABLE_SERVES`.

**What every option reports**: each query's predicted time before and after,
the p50 and p95 before and after, one refresh's build time, the cadence, the
day's build time against the budget, the stored size, and per surface its
p95, its share over `slow_query_ms` and its open time. On a package's own
DuckDB, queries run one at a time, so a dashboard opens in the sum of its
tiles; on a warehouse its tiles load in parallel waves.

**A table earns its place.** `fastest` keeps a table only when, without it,
some run is back over `slow_query_ms`, the objective is worse by more than
`min_table_gain` (0.2, not the keep rule's band), or the workload loses at
least `min_table_saved_ms_per_day` (10 s) a day. `pareto` in the options lists
the sets that trade speed against table count and build time; choose the
smallest that is fast enough.

**A stored copy's time is estimated until a build measures it.** Publisher's
dry run says whether a table would build and how large it would be, never how
long a read or a build takes. A copy of at most a million rows answers in
`table_read_ms`. A larger one answers in its rows over
`stored_scan_rows_per_second` (`stored_distinct_rows_per_second` for a distinct
count), within 4 times either way, once that speed is measured on this target.
Until then the report marks the option `?`: its read time is not known, so
build it and measure. It is not slower, and never "0 faster". A build is forecast to take about as long as the slowest live
query on its source until `--calibrate` measures `build_factor`. Until
`simulate --check` and `--calibrate` (or eval.toml) give the speeds of
this target's own confirm replay, the report says NOT CALIBRATED. Count each
source's rows first (`simulate --count-rows`): a copy whose rows are not known
is never chosen.

## Same answers, noise and the band

- **Same answers** is a hard rule: a candidate whose replay changed any rows
  is dropped, however fast.
- **On the same data.** A stored table holds its source as of its last build,
  so replay the candidate and the baseline at the same time, right after a
  refresh. Each replay counts the rows of every source it read. When the two
  counts differ for a source, each query on it is **set aside**: not compared
  and not timed. When the counts are equal and the rows differ, the answer
  changed. A count that could not be read is not assumed to have moved.
- **Timing** (warm-up, repeats, the median, p50 and p95) is in
  `query-performance.md` section 1.
- **The band, the floor and the noise.** A query is faster or slower only
  when its time moved by more than the band (`[performance] latency_band`,
  default 0.2 of the old time, at most 1), AND by more than the floor
  (`[performance] min_delta_ms`, default 30 ms), AND by more than its noise.
  A smaller move is noise. The noise counts differently each way. A query is
  **slower** past its noise only when it ran live: a stored table gets no
  noise allowance for being slower, because the noise was measured live. A
  query is **faster** only past its noise whatever answered it: a gain is a
  claim about the change, and a query that moves that far with nothing
  changed has not shown one. A query at 0 ms before is slower once it passes
  the floor and its noise. The rules are `decide_rules.speed` and
  `decide_rules.query_move`.
- **A query the change cannot have touched** was answered live before and
  with the change, and compiled to the same SQL on both sides. It is never
  faster or slower, and it is in no number the rule reads (the typical
  query, below): its move is the machine's noise, printed and stored as
  the confirm's control. Each replay row keeps a hash of its query's SQL
  (`sql_sha`, from Publisher's compile route, since a query's answer carries
  no SQL). A query with no SQL recorded on a side counts as any live query.
  The rule is `decide_rules.untouched`.
- **A query's noise** is the largest of three ranges (largest time minus
  smallest), each measured with nothing changed: its typical time over every
  replay of the unchanged model in the workflow run, its timed calls within
  the base replay, and its timed calls within the confirm replay. A range of
  one value adds nothing, so a query timed once a replay has only its
  replays' range. Two or three values a side are too few for a steadier
  statistic. The rule is `decide_rules.query_noise`; each part and the
  allowance used are stored in the confirm's Comparison (`latency-data.md`)
  and printed for each query the rule counted.
- **The base is replayed beside the candidate.** `R candidate` needs two
  replays of the unchanged model in the workflow run (`R measure` twice, no
  candidate open), and the newest is the base. A first replay on a fresh server is often slow from a
  cold start, so it is never a base alone. A kept candidate's confirm replay
  is the first replay of the new base. A confirm counts only against a base
  replayed the same way: Compare refuses a pair replayed with another
  `cold`, `repeats` or `--as-of`, or against a base that did not finish, for
  every caller (`compare_rules.SETTING_RULES`), and the candidate is then
  undecided (`compare_unreadable`). A query whose text changed is not
  compared.
- Every number says how it is known: **exact** (counted), **predicted**
  (estimated by the simulator) or **not knowable** here.
- **The fastest this connection answers.** Every replay times a query that
  reads no rows and prints the faster of it and the fastest repeat, beside the
  target. No table makes a query faster than that. When it is over half the
  target, `query-replay` warns: raise the target or make the connection
  faster, rather than build a table.
- **Too noisy to rank by.** When a query's repeats range over more than half
  its typical time (and more than `min_delta_ms`), the replay names it and
  the `--repeats` to use. Replay with that many before choosing an option.

### The keep rule

One rule decides every latency candidate
(`decide_rules.latency_keep`). Read in this order; the first that applies
decides:

| Test | Result (reason) |
|---|---|
| Most calls of the replay failed (`measure_rules.run_status`), or it ran under simulated materialization | undecided (`aborted`, `simulated`) |
| A query returned other rows on data that did not move, whatever answered it | dropped (`rows_changed`) |
| A query that answered before now fails, whatever its data did | dropped (`query_failed`) |
| The host says every query it was aimed at was answered live | undecided (`none_from_storage`) |
| No comparison with the baseline could be read | undecided (`compare_unreadable`) |
| A query the change could touch, not set aside, got slower by more than the band, the floor and, when it ran live, its noise | dropped (`slower`) |
| An answer could not be checked: missing, not measured, cut off by the row limit, hashed at another precision, or answered by a stored table and never compared (an undeclared rewrite) | undecided (`answers_unchecked`) |
| A query it was aimed at was set aside (its data moved) | undecided (`data_moved`) |
| Nothing was left to compare | undecided (`nothing_compared`) |
| A query it was aimed at was not measured in both replays: a replay narrowed with `--only` or `--slice` left it out, the base did not run it, or its answer was not compared | undecided (`aim_not_measured`) |
| The host did not say what answered (no table shown, or an aimed query unknown) | undecided (`answerer_unknown`) |
| No query it was aimed at got faster by more than the band, the floor and its noise | undecided (`no_measured_gain`) |
| The edit changes the model's code (anything but annotations, comments and an added bare `import`) or an access annotation, or what it changed could not be read, however good its numbers | undecided (`needs_approval`: a person approves it) |
| The confirm compared a rewritten query (`--rewritten`), even when the edit is only annotations: the gain needs callers to change, and the text they send now was not run on the edited model | undecided (`needs_approval`) |
| Otherwise: a query it was aimed at got faster | kept (`latency_rule_held`) |

**A change is kept only with a measured gain where it aimed**
(`decide_rules.measured_gain`). The same answers from a stored table, with
nothing slower and nothing faster, show no harm and no gain: the candidate is
undecided, never kept. A gain on a query it was not aimed at does not count.
A candidate left undecided for no gain keeps its tables out of a pull
request: replay it again on a quiet machine, or drop it.

**The evidence must hold every query it aimed at** (rule version 4,
`decide_rules.aims_not_measured`). Each aimed query ran in both replays and
its answer was compared. One that did not is unknown, and the candidate is
undecided, never kept on the rest: replay every query it aimed at.

**With no query named, the typical query the change could touch decides.**
It is the p50 over the queries timed on both sides that are not the control,
each counted as often as it runs. It must get faster by more than the band,
the floor and its own noise, which is the range of that same p50 over the
replays of the unchanged model. A query the change cannot have touched never
supplies the gain. With every timed query a control there is no gain to
read. `R candidate` refuses a latency candidate that names no query, so this
is the standalone boxes' case.

The simulation's own keep rule is in `boxes.md`,
"The replay and the simulation".
