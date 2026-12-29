<!-- Measuring and improving query speed in the same loop as correctness: the query replay, the latency band, speed findings, and accepting a materialization edit. Read before timing a model or adding a stored table. -->

# Query speed in the loop

Speed is improved in the same loop as correctness, against the same set. Every
passing case holds the query a judge accepted. Re-running those queries gives
a fixed workload whose right answers are known, so a speed edit can be timed
and shown to have changed no answer. The goal, the band and the keep rule are
in `latency-concepts.md`; this file is the commands.

## 1. Time the passing queries

```bash
python3 skills/eval-loop/scripts/eval.py query-replay --set <set> \
  --from baseline-01 --label perf-01
```

`--from` names an answer run. Each case it scored a pass is replayed with the
query its answer rested on (`final_query`, `final_givens`,
`final_model_path`), over REST: one warm-up, then `[performance] repeats`
timed calls (3 unless eval.toml says otherwise; `scripts/boxes/measure_rules.py`,
`repeats`). No agent and no judge run. A query's time is the median of its
timed calls; a replay's p50 and p95 count each query as often as the workload
runs it. Per query it records:

- the median and max of the server's `executionTimeMs`, `servedFrom` and
  `queryCostBytes`;
- from the path report: what answered it (`served_by`: `live`, or the table's
  kind and id), each table passed over and why (`skipped`), and the query's
  `shape` (source, fields grouped and filtered by, measures);
- the source it reads;
- a hash of the rows, which ignores row order and float noise.

The harness's servers return up to 100,000 rows to a query with no `limit:`
(production stops at 1,000), so rows are checked whole and such a query is
timed fetching every row. Compare only replays made by the same harness.

`--from` can also name an earlier query replay, which re-runs exactly its
queries. Use that for every later replay, so two replays time the same work:
fresh answers word their queries differently. `eval.py routine --kind speed`
does this, and `--baseline record` names the record replay. A replay in which
more than half the queries errored is `incomplete` (`measure_rules.py`): it is
never the record and is not shared. Nor is a replay of part of the queries
(`--only`, `--slice`, `--tag`), of a workload file (`--queries`), or one in
which a stored answer changed rows or broke against its `--baseline`. When the
change is meant, replay once with no `--baseline` to start a new record.

`--target-version 1.1.0` pins a published version on every request.

**Stopped part way** (a host that ends a command after ten minutes): each
finished query's time is kept, and the same command with the same `--label`
goes on from there. It asks the queries it had not reached first. One that
failed is asked once more after them. One the command was ended on is asked
again until it has run for eight minutes in all as the first query of a command.
Then it is not measured: it did not fail, and a candidate stays undecided on it.
So the replay always ends. It starts over instead, and says why, when the model,
its tables, the server, the queries or a setting changed, or no
command went on with it for over two hours. A confirm that starts over when its
baseline is over two hours old stops first: run the same command again, and it
times both. A replay whose model changes before it ends records nothing.
Until every query is timed the folder has no `run.json`, so nothing reads it as
a replay. `run.json`'s `continued` says when it went on.

**Tables built again while it runs** (a schedule): every query is timed again,
once. If they are built again after that, the replay is recorded and
`run.json`'s `rebuilt` names the tables: some of its times are of the older
ones. A build that failed changes nothing.

`run.json` records the package's `materialization` state at the start. **A
reload unbinds the tables.** After any edit, `eval.py publish` publishes the
package, runs the build and waits for it; time nothing before that. The
replay warns when a declared table is not built.

The same state carries what each built table cost (`builds`: rows, build time,
bytes scanned). A replay prints the build cost under the query times, with the
baseline's beside it (`summary.json` `build`). Build time is a limit a day's
builds must fit, never netted against the time saved (`latency-concepts.md`). A
number the server did not report is null, never zero. After a replay each
built table's rows and bytes are read once from the package's table stats
route.

Which table answered a query is in its path report, not in `servedFrom`
(which names only the tier: `database`, `extract`, `live_fallback`).
`run.json` also records each table's serve verdict (`serveVerdicts`), and
what the replay was compared by: `baselineRun` (the `--baseline` replay),
`touched` (the sources the edit touched), `rewritten` (the callers named
with `--rewritten`) and `latencyBand` and `minDeltaMs` (the band and floor).

### Time what people ran

`--queries <file>` replays a workload file in place of `--from`, one JSON
object per line:

```json
{"query": "run: order_items -> by_category", "count": 412}
{"query": "run: order_items -> { group_by: status; aggregate: total_sales }", "count": 3, "modelPath": "storefront.malloy"}
```

`query` is the Malloy, `count` how many times it ran a day (default 1);
`modelPath`, `givens`, `qid` and `surface` are optional. The same query on two
lines is one query whose counts add.

- `surface` names what asked the query (`dashboard`, `ai`). When any line has
  one, `weighted_ms` and the summary split by surface (`by_surface`); runs with
  none count under `(not named)`.
- A `.malloynb` `modelPath` is replaced by the one model that notebook
  imports; a notebook importing none or several is left out.
- A `modelPath` the package no longer serves is sent to `index.malloy`, or its
  one served model, when that exports the query's source (`loggedModelPath`
  keeps the old one); otherwise it is left out. The replay prints both counts.
- A query with no `qid` is named by a hash of its text, givens and model, so
  two days' replays compare query by query.

`scripts/workload_from_logs.py` writes the file from a Publisher log at debug
level, from a Publisher's logs store (`--publisher <url>`: named queries and
views only), or from any JSONL of executed queries. It leaves out a query that
names givens without their values, and refused or failed ones, and counts
them. `count` is the window's runs over its days, from the timestamps or
`--days`; with neither the file is refused. A package logged in more than one
environment is refused until `--environment` names one.

Every run counts, however many sessions a question came in: popular is not the
same as scheduled. When the rows name a `session`, a line is marked
`likely_test` (`group`) only on evidence, written as `why_test`: its `caller` is
one `--test-caller` names, or the same `question` (or query, with none given)
came in 5 sessions or more (`--repeated-sessions`) in one of three ways: all
from one caller in a log that names others, with a `question`; from one caller at near-even times, a
few late or missing runs aside (a monitor); or from one caller with the same
other questions each time, as often as they come (a test suite: a dozen questions
or more that keep pace with one another, in sessions of their own). A suite is
looked for only on rows that hold a `question`: the queries of a page come
together too. Name a smaller suite with `--test-question`. A question asked
about once a day may be a person's habit, so its caller and its times mark it only
when it comes within a minute of the same time. This is a guess: the summary names
the questions, with the logged figures with and without them, and the owner
settles it with `--test-question` or `--not-test-question`. A marked line still
counts every run, beside what one session of it would count (`count_once`);
`--likely-tests once` ranks it by that. A `dashboard` or `report` line is
marked only by the owner's word (`--test-caller`, `--test-question`). `--environment` also filters rows that
name theirs, so a test environment can be left out.

**Repeated answers.** `--reuse-windows 600,3600,86400` counts the logged runs that
would not reach the warehouse if an answer were reused for that many seconds: the
same query text, model path, package version and value of every given, started
after the earlier run finished. Each line gets `reuse`, and the summary the
totals. The rows need `durationMs`, and `version` and `decision` when the log has
them.

- It is a count of past runs, never a forecast. Do not say that the p95 falls or
  that the answers were unchanged, put no price on it, and never add it to what
  a table saves on the same query.
- A run is counted only when every given it names has a logged value. The summary
  says how many were not and why. Standard logs keep the values of `#(secure)`
  givens only, and can leave out one whose gate is in another model: compare the
  names with the model's.
- Publisher reuses no answer itself: this belongs in the application that calls
  it. That application must check the caller's access before it reuses an answer,
  and key on every given. A reused answer writes no access record.
- A query that reads `now` or a relative date is flagged (`relative_date`).

A rewritten line may carry `"when_empty": "<the old query>"`, the query its caller
runs when this one returns no rows, for a key newer than the table's last build.
The replay then runs both and adds their times (`fell_back`). Two cases it does
not catch: an aggregate with no `group_by` returns one row of nulls or zeros, so
group by the key too; and a given that holds several values, only some of them
new, still returns rows, without the new ones.

A query that finds no data here has no time: the replay lists it under the
times, leaves it out of all of them, and says the likely cause, most often a
given whose value has no rows on this server. It sees two cases. A query that
returns no rows is always seen. An aggregate over nothing returns one row of
zeros and nulls, which a true answer can be too: it is left out only when the
count of its source, sent with the same givens, is 0; otherwise it is listed
and stays timed. A filter written in the query that matches nothing is that
second case. An aggregate that returns a constant or a label beside its zeros,
and a nest that is empty, are not seen.

Every replay reports `weighted_ms` beside `total_ms`: each query's time by its
count. Rank on it. `eval.py routine --kind speed --queries <file>` runs the
whole speed routine over the file.

**A warehouse's result cache.** BigQuery answers an identical query from a
cached result, reading 0 bytes. When the warm-up read bytes and the repeats
read none, the replay reports the warm-up's time (`result_cache: repeats`).
When the warm-up read none too, no call timed it: the query is listed under
`cached_every_call`. Replay queries the cache has not seen (the same views
with other filter values), or pass `--cold`, which sends each timed call of a
query answered live with a new always-true filter. Compare a candidate only on
queries its tables answer.

## 2. What counts as slow

Set it in `eval.toml`, under `[performance]`. It is not part of the set, so
it does not move `datasetSha`. These are every constraint a set can state.
Three are forms of "slow", and each is read only by what its row names.

| Setting | Default | What it does |
|---|---|---|
| `budget_ms` | unset | A query whose median is over it is marked slow in a replay's findings (`SLOW-QUERY`). Unset, the replay only reports times |
| `slow_query_ms` | 1000 | The simulator's slow run, one a person waits for: `objective = "latency"` lowers the share of runs over it first |
| `tail_ms` | 1000 | A domain's target for its slowest 5% of runs, tiles and reports (below) |
| `freshness_hours` | 24 | How old a domain's stored data may be (`max_staleness_hours` is its older name) |
| `max_build_ms_per_day` | 1 hour | Warehouse time a day may spend building tables. A limit, never netted against time saved |
| `max_usd_per_day` | unset | The most an option may cost a day. Where the warehouse's dollars cannot be predicted it cannot be checked, which is not a pass |
| `max_cost_vs_baseline` | unset | The most as a share of today's cost: `1.0` is no more than today. Needs no price |
| `max_bytes_per_day` | unset | The most bytes the warehouse may be billed for a day, for an owner who does not know the price |
| `serving` | `lake` | Where stored tables live: `lake`, `warehouse` or `either` (below) |
| `objective` | `targets` | What `simulate` picks: the cheapest option that meets every target. `latency`: the lowest share of runs over `slow_query_ms`, then the p95, then the p50. Also `weighted_ms` and `p95_ms` |
| `latency_band`, `min_delta_ms` | 0.2, 30 ms | How far a query's time must move to count as faster or slower: by more than both, and by more than its measured noise when it ran live (`latency-concepts.md`, "The keep rule"). The band is a share of the old time, at most 1. 100 ms suits a warehouse |
| `min_table_gain` | 0.2 | How much worse the objective must be without a table for it to earn its place in `fastest`. Its own number: widening `latency_band` does not change it |
| `repeats` | 3 | Timed calls per query in a replay, after one warm-up |

The prices `simulate` charges (`usd_per_*`, `lake_usd_per_*`) and its read
speeds (`table_read_ms`, `stored_scan_rows_per_second`) are cost-model inputs,
not constraints (`../../eval-answer/scripts/config.py` lists each).

A latency candidate names the queries it is meant to speed up (`R candidate
--targets`, or by default the ones its option is forecast to answer from a
stored table). That is narrower than any setting above: the keep rule asks for a
measured gain on one of those queries (`latency-concepts.md`, "The keep rule").

```toml
[performance]
budget_ms    = 2000
min_delta_ms = 100    # a warehouse
tail_ms      = 1000

[performance.domain.orders]   # one domain's own targets
freshness_hours = 1
tail_ms = 800
```

**Targets, per domain.** A domain is a source the package's `index.malloy`
exposes. A replayed query belongs to the domain of the source it reads.

- `freshness_hours`: each stored table refreshes often enough for the domain
  it serves.
- `tail_ms`, checked three ways: the domain's p95 is under it; every report
  tile is under it on its slowest repeat (`max_ms`); and every report loads
  under it. N tiles on P parallel slots take ceil(N/P) waves, each as long as
  its slowest tile. P is `lake_slots` (4) for tiles a lake table answers and
  `warehouse_slots` (8, not measured) for warehouse tiles. On a package's own
  DuckDB a page's tiles add up. The load time is an estimate, and labelled
  one.

A query is a tile of a report when its workload line names the report
(`"report": "sales.malloy"`) or it ran with a report's path as its model.
Otherwise it is a tile of each surface that asks it, named `dashboard
(surface)`.

`simulate`'s default objective, `targets`, picks the cheapest option that
meets every domain's targets. An option that misses one is infeasible, and
`why_not` (stored as `infeasible_because`) names the domain and the tile,
report or query. When none meets them, `closest` misses by least. Each
option's result per domain is in `domains.csv`, which `R options` stores as
`domain_result` (`latency-data.md`).

`serving` is the owner's rule, not a tuning knob: `lake` (the default) builds
only `#(extract)` copies, in the managed lake; `warehouse` builds only
`#(materialize)` and `#(rollup)` tables, in the owner's warehouse; `either`
allows both. `table_storage` is its older name, and setting the two to
different places is refused. `simulate` prices a table read where it will
live.

Pick `budget_ms` for the warehouse and the people waiting on it. Left unset,
the replay only reports times.

## 3. Compare two replays

```bash
python3 skills/eval-loop/scripts/eval.py query-replay --set <set> \
  --from perf-01 --baseline perf-01 --label perf-02
# or, for any two replays already on disk:
python3 skills/eval-loop/scripts/flip_table.py --a <runs>/perf-01 --b <runs>/perf-02
```

Rows first. This is the home of "same answer":

- A query whose rows changed, or that ran before and now errors, **blocks**:
  exit status 1, and each one goes to the judge against its golden before
  anything is accepted.
- Two floats within Score's tolerance are the same answer, checked on the rows
  each replay kept (`score_rules.rows_close` holds the digits and tolerance).
- A query the baseline ran and this replay did not also blocks, unless
  `--only` or a slice left it out on purpose.
- A query whose rows moved between calls of one replay is `unstable`; a
  changed hash on it is listed and does not block.
- A baseline replayed with another `--cold` or `--as-of` is refused.

Then speed, over queries whose rows held, by the band and floor in
`latency-concepts.md` (`--min-delta-ms` overrides the floor). A query no call
timed (cached on every call, or timed live under simulation) is listed as not
timed. A query whose source's data moved between the two replays is set
aside.

`eval.py versions` shows each version's latest replay under its score: the
median and total query time, and against the previous version how many
queries got faster or slower and how many changed rows.

## 4. Diagnose

`skill:eval-diagnose` reads a query replay too. Its `performance` component
turns slow queries into findings, grouped by source, so one table fixes one
group. With no `budget_ms` there is no `SLOW-QUERY`, but the other findings
are still made. `HOT-SOURCE` names the source with no stored table that takes
at least 30% of the replay's time answered live, with each query's shape and
the skip reasons. Look there first.

## 4b. Simulate, before building

```bash
python3 skills/eval-loop/scripts/eval.py simulate --set <set> --from perf-01 --package
python3 skills/eval-loop/scripts/eval.py simulate --set <set> --from perf-01 --candidate <edited-package-dir>
python3 skills/eval-loop/scripts/eval.py simulate --set <set> --check sim-perf-01 --against perf-02
```

The first form proposes tables from the queries still answered live and
predicts, for each, the queries it answers, the time saved, the build time a
day at `max_staleness_hours`, and the cost when prices are set, ranked by the
`[performance]` objective. `--package` writes the options app: serve it and
show it to the person choosing. A `--candidate` run writes its own folder
(`sim-perf-01-candidate`); `--check` takes whichever simulation forecast the
tables you built. It says how far off each guess was, and the day's bytes and
database time, predicted (low to high) beside measured, for the queries still
live, the reads of the tables and the builds. A part the replay reported no
number for is "not known", and so is the day.

What it proposes, per source:

- **Rollups:** each live query's own grain (with the fields its distinct
  counts need), and the unions of each pair and triple of mergeable grains up
  to 6 fields. A field only a distinct count needs never widens a union. A
  rollup whose grain holds another's and covers the same queries is dropped;
  at most 12 a source are kept, those covering the most live time, and the
  report says when the cap cut any. `--count-rows` then drops a rollup with at
  least half its source's rows.
- **A stored copy** of the source (`#(materialize)`).
- **Exact stored results** (on by default): for each live query over
  `slow_query_ms` that no rollup or copy serves under it, a table of that
  query's own result: `#(materialize)` on the view or named query it calls as
  written. An ad hoc query gets none by default, because a stored result
  serves only a call by name; `--answers` proposes one in the answer form (a
  new named query, its callers rewritten to `run:` it), a model change
  (`changes_shape: true`) whose lines the report prints under `model
  changes`. To make an ad hoc query fast as written, use a stored copy or a
  rollup (write an average as `sum(x) / count()` so a rollup can add it up).
  None is proposed for a nested result, a view that reads a given, or a
  source behind a row-level gate. `--no-answers` or `stored_results = false`
  turns them off; `--answers` proposes one for every live query.

The first option is `fastest`: the set of tables with the lowest objective
(`weighted_ms` or `p95_ms`) within every limit (`max_usd_per_day`,
`max_bytes_per_day`, `max_cost_vs_baseline`, `max_build_ms_per_day`,
`max_query_ms`). `cheapest` stands beside it, and is never the pick under
`latency`. Options with a dollar cost are ordered by it. One with no price is
placed among them by the bytes the warehouse reads, or with none by the time
it works, so a missing price neither wins nor loses. What its known queries
and builds cost (`usd_known_per_day` in `options.json`) is the least it can
cost, so it never goes before an option priced at or below that. The report
says what it compared. When no table fits the limits, `closest_to_limits`
names the nearest option, and the report what stopped each. With no
`max_usd_per_day`, any table that saves time is chosen, so set one. Up to 12
useful candidates every combination is scored; past that a greedy pick says it
is not proven best. Each table in `fastest` earns its place
(`latency-concepts.md`). `pareto` in `options.json` lists the sets no other
beats on the objective, the table count and the build time at once, fewest
tables first.

Each option also carries `surfaces`: per surface its queries and runs, its p95
and share over `slow_query_ms` today and forecast, and its open time.

A query over `max_query_ms` live that no candidate can answer makes `fastest`
infeasible: it needs a change to the query or the model, not a table.

What an option costs a day, low to high (`cost-model.md`, "The range of a
day"):

- **Live queries:** each one's measured bytes (or time) by how often it runs.
- **Builds:** a stored copy reads the whole source, so set
  `source_bytes = { <source> = <bytes> }` from the warehouse (`bq show
  --format=json` numBytes); without it the guess is too low. A rollup reads
  about as much as the largest query on its source. A lake table is also
  written by the lake, at `lake_usd_per_compute_hour`.
- **Reads of a stored table:** `table_read_ms` at the lake's price.
- **Storage:** a copy at about its source's size, at `lake_usd_per_gb_month`
  (or `usd_per_gb_month`). A rollup's size is not priced.

Read-time defaults (`costmodel.py` gives the basis of each):

| Default | Value |
|---|---|
| `table_read_ms` | 40 ms, a warm read (the first read after a build, about 300 ms, is not modelled) |
| `stored_scan_rows_per_second`, `stored_distinct_rows_per_second` | none: a copy over `small_table_rows` has no forecast until this target's speed is measured |

Set them from what this target's own confirm replay measures: Publisher
records each build's bytes (`queryCostBytes`) and time (`buildDurationMs`),
and `--check` then `--calibrate` feeds them back.

The second form (`--candidate`) dry-run publishes an edited package and
predicts from the server's own build plan and serve verdicts. It costs
nothing and catches what the first cannot: a rollup on a measure that cannot
be merged (`rollup-not-mergeable`), or one through a join whose key is not in
the grain (`join_not_in_grain`). Run it on every candidate before building.

The third (`--check ... --against`) sets a simulation against a replay of the
built candidate: which table answered each query, and the time. Correct a
wrong coverage or `table_read_ms` before the next simulation. `--against` and
`--calibrate` refuse a replay made under simulated materialization.

`simulate` cannot propose the tables of a change to the model's shape. It
reports the evidence for one: each key two or more slow queries on a source
share, by counting it distinct or by grouping by it first and then summarizing
(`shared_keys` in options.json, and `beyond_fastest` when one covers more of
the slow runs than `fastest` speeds up); and each source slow queries read where
an access gate blocks every table (`blocked_sources`: the gate's fields and the
source's share of the slow runs). An agent writes the source for a shared key
(`../workflows/improve-latency.md`, "A new source for a shared key"), and only
suggests one in a package with an access gate. It then writes its
tables in a JSON list (`--tables`), each `{name, kind, source, rows}` plus
`answers` (the qids the change rewrote to read this table), `requires` (the
tables it is built on), and `build_ms` and `build_bytes` (one build's cost;
`build_bytes_high` when it is only known to lie between the two). With neither,
the largest query it replaces is the least a build reads.
The simulation's name ends in `-hand-tables`, and `R options` stores it beside
the run's options, never in their place. Such a table is shown as its own option, never picked unless
`allow_model_changes = true`.

### Exact coverage under simulated materialization

Publisher can serve an edited package through the real router over tables it
never builds (`docs/materialization.md`, "Simulated materialization"):

```bash
# a local server over the edited package, with direct warehouse connections
npx @malloy-publisher/server --watch-env <env> --materialize-simulate
python3 skills/eval-loop/scripts/eval.py query-replay --set <set> --from perf-01 --label perf-sim
python3 skills/eval-loop/scripts/eval.py simulate --set <set> --from perf-01 \
  --candidate <edited-package-dir> --served perf-sim
```

Each query routed to a table says `mode: simulated` and `measuredOn: live`:
which table would answer is exact, its time is not the table's
(`table_time: false`), and a comparison leaves those queries out of faster
and slower. `simulate --served` takes coverage from it (`coverage_basis:
exact`). It needs `--watch-env` and `--materialize-simulate` at launch, and
direct connections (not a host's proxy). Without it, say the coverage is
predicted.

**How each number is known.** Every option in `options.json` carries `basis`:
`exact`, `predicted` (with a `band` where there is one) or
`not_knowable_locally`. `options.csv` keeps queries and runs served, rows,
size, build cost a day, time saved a day, and `changes_shape`. Show those,
with their basis, before proposing a table.

### Against a hosted Publisher

Name the server with `--publisher`, `--environment` and `--package` (or
`--target-version`). Set `EVAL_PUBLISHER_TOKEN` to a token for that
environment first (your host's own skill or CLI covers getting one); it is
sent as a bearer token and never printed. It is sent only over `https://`, or
over `http://` to this machine. To any other host over plain `http://` the run
stops, because the token could be read on the way; on a private network you
trust, `EVAL_PUBLISHER_ALLOW_INSECURE_TOKEN=1` sends it anyway. A live hosted
query can move more than the default band between two replays of an unchanged
package: measure the band first (section 2).

## 5. Improve, and accept

The edit is a table that answers a finding's queries, picked as
`latency-concepts.md` says and written with the `malloy-materialization`
skill. An agent writes the annotation into the model, then runs the compile
and the `--candidate` dry run and fixes what they name. Attended, **the user
approves each table before it is made**: storage and rebuild time are their
trade.

For a speed edit:

1. Compile, save, `eval.py publish`,
   and confirm the build made the table and did not refuse it.
2. Query replay, `--from` the stored replay, over **every** stored query that
   reads the changed source. Every row stays the same.
3. The latency keep rule decides it (`latency-concepts.md`, "The keep rule").

A `#(rollup)`, a `#(materialize)` (on a source, a view or a query), and an
`#(extract)` on a view or named query change no name and no doc, so no fresh
answer run is needed. An extract that rewrites a source with a column list
drops fields, so it takes the ordinary acceptance check too
(`acceptance-check.md`). An edit that also renames a field or changes a doc
is two edits.

To read it or hand it on, package the replays, baseline first:
`eval.py package --set <set> --run <runs>/perf-01 --run <runs>/perf-02`. That
builds `speed-perf-02` on the truth server: timings per replay and per source,
and each query's time before and after, changed rows first.

Checkpoint as for any edit: a commit naming the replay's run id. Publishing it
as a new package version puts the speedup in `eval.py versions`.

## What this does not measure

- How long the agent's own queries took inside an answer run (the MCP reply
  carries no timing); the replay times the same queries with less noise.
- Warehouse cost in money. `queryCostBytes` is recorded where the backend
  reports it.
- The agent's turn time (`wall_seconds` on each attempt).
