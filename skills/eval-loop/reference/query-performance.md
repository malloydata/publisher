<!-- Measuring and improving query speed in the same loop as correctness: the query replay, the latency band, speed findings, and accepting a materialization edit. Read before timing a model or adding a stored table. -->

# Query speed in the loop

Speed is improved in the same loop as correctness, against the same set. Every
passing case already holds the query a judge accepted. Re-running those
queries gives a fixed workload whose right answers are known, so a speed edit
can be timed and also proved to have changed no answer.

## 1. Time the passing queries

```bash
python3 skills/eval-loop/scripts/eval.py query-replay --set <set> \
  --from baseline-01 --label perf-01
```

`--from` names an answer run. Each case it scored a pass is replayed with the
query its answer rested on (`final_query`, `final_givens`, `final_model_path`),
over REST, once as a warm-up and then `repeats` times. No agent and no judge
run, so it costs server time only. Per query it records:

- the median and max of the server's `executionTimeMs`;
- `servedFrom` and `queryCostBytes`;
- from the path report: what answered the query (`served_by`: `live`, or the
  table's kind, such as `rollup` or `materialized`, and its id), each table
  passed over and why (`skipped`: `GRAIN_TOO_COARSE`, `MISSING_FIELD` and the
  server's sentence), and the query's `shape` (its source, the fields it
  groups and filters by, its measures);
- the source the query reads, from the path report, or from `run: <source> ->`
  on a server too old to send one;
- a hash of the rows, which ignores row order and float noise past 12
  significant digits.

The servers the harness starts return up to 100,000 rows to a query with no
`limit:`, where a production server stops at 1,000, so the rows can be
checked whole. Such a query is timed fetching every row: its time is not
production's, and a replay made before this limit compares as slower. Compare
replays made by the same harness.

`--from` can also name an earlier query replay, which re-runs exactly that
replay's queries. Use that for every later replay, so two replays time the same
work even after the answer run has been superseded: fresh answers word their
queries differently, and a replay of a new run's queries compared only 5 of 18
with the record it followed. `eval.py routine --kind speed` replays the last
record replay's queries for this reason, and `--baseline record` names that
replay. A replay in which more than half the queries errored is marked `incomplete`
(`scripts/boxes/measure_rules.py`, the same line for every runner): it timed
the harness, not the model, so it is never the record and is not shared. Nor is a replay of part
of the queries (`--only`, `--slice`, `--tag`), one of a workload file
(`--queries`), or one in which a stored answer changed rows or broke against
its `--baseline`: it would become the next replay's baseline, and the change
would read as settled. When the change is meant, replay once with no
`--baseline` to start a new record.

`--target-version 1.1.0` pins a published version on every request. REST can pin
a version, unlike the MCP tools, so nothing has to be promoted to `latest`.
`--slice` and `--tag` work as on every other run.

`run.json` records the package's `materialization` state at the start: the
tables the build plan makes and refuses, whether they are bound, and the
newest build. **A reload unbinds them.** After any edit, `eval.py publish`
publishes the package and runs the build, and waits for it; time nothing
before that, or every source with a declared table computes live. The replay
warns when a declared table is not built.

The same state carries what each built table cost, as `builds`: its rows, the
time that one table took to build, and the warehouse bytes the build scanned.
That is the other side of a speed edit. A stored table makes reads faster
and costs a build on every refresh, so a replay prints the build cost under the
query times, with the baseline's beside it, and `summary.json` holds it as
`build`. Read the two together: 3 seconds saved across the stored queries for
a 40 second build each night is a trade, not a win. A measure the server did
not report is null, never zero: a table that was reused was not built again,
and DuckDB reports no bytes. A build's manifest reports no size on disk, and
a table built beside its source in local DuckDB reports no rows either. So
after a replay, each built table's rows and bytes are read once from the
package's table stats route (`publisher_rest.table_size`). A value it cannot
give stays null.

Which table answered a query is in its path report, not in `servedFrom`:
`servedFrom` names only the tier (`database`, `extract`, `live_fallback`), and
cannot tell a rollup's answer from another table's. `run.json` also records
each table's serve verdict (`serveVerdicts`: `serves`, `awaiting_build`, or
`live` with a reason), which covers v2 tables; the package-wide binding status
does not.

### Time what people ran

The stored queries are what the eval set asks. What costs money is what people
run, and how often. `--queries <file>` replays a workload file in place of
`--from`: one JSON object per line.

```json
{"query": "run: order_items -> by_category", "count": 412}
{"query": "run: order_items -> { group_by: status; aggregate: total_sales }", "count": 3, "modelPath": "storefront.malloy"}
```

`query` is the Malloy. `count` is how many times it ran (default 1), and
`modelPath`, `givens`, `qid` and `surface` are optional. The same query on two
lines is one query whose counts add.

- `surface` is a short free text naming what asked the query, such as
  `dashboard` or `ai`. When any line has one, `weighted_ms` and the replay's
  summary also split by surface (`by_surface`), and runs with no surface are
  counted under `(not named)`. One query asked from two surfaces is still
  timed once.
- A `modelPath` ending `.malloynb` is replaced by the one model that notebook
  imports, since the compile route refuses a notebook path. A notebook that
  imports no model, or several, cannot be resolved: its queries are left out,
  and the replay prints how many.
- A query whose `modelPath` the package no longer serves (renamed or deleted
  since it was logged) is sent to the package's `index.malloy`, or to its one
  served model, when that model exports the query's source: a data app sends
  every query there. The replay prints how many it remapped, and the row
  keeps the logged path as `loggedModelPath`. Any other such query is left
  out, and the replay prints how many. A query with no `qid` is named by a hash of its
text, givens and model, so it has the same name in tomorrow's file and two
days' replays compare query by query. A host's logs are the usual source:
`scripts/workload_from_logs.py` writes the file from a Publisher log at debug
level (the request body holds the query text; the access record never does),
from a Publisher's logs store (`--publisher <url>`: named queries and views
only, since the store keeps no query text, each timed by the server), or
from any JSONL of executed queries, such as a host's request logs. A query
that names givens without their values is left out, not guessed, and a
refused or failed one is left out and counted. `count` is runs a day: the
window's runs over its days, from the rows' timestamps or `--days`, and with
neither the file is refused. A package
name logged in more than one environment is refused until `--environment`
names one.

Every replay reports `weighted_ms` beside `total_ms`: each query's time by its
count, in total and per source. That is the number to rank on. A 90 ms query
that ran once costs less than a 10 ms query that ran forty times.
`eval.py routine --kind speed --queries <file>` runs the whole speed routine
over the file.

**A warehouse's result cache.** BigQuery answers an identical query from a
result it kept for a day, reading 0 bytes. A replay's warm-up then runs the
query and every timed call reads the cache. When the warm-up read bytes and the
repeats read none, the replay reports the warm-up's time and bytes as the
query's (`result_cache: repeats`). When the warm-up read none too, someone ran
that exact query in the last day, production included, and no call timed it:
the query is listed under `cached_every_call`. Replay queries the cache has not
seen, such as the same views with other filter values (a filter given accepts
several values, `"US-NY, US-PA"`), and compare a candidate only on queries its
tables answer, since its live queries hit the baseline's cached results.

## 2. What counts as slow

Set it in `eval.toml`. It is not part of the set, so it does not move
`datasetSha`:

```toml
[performance]
budget_ms    = 2000   # a query slower than this is marked slow; unset, nothing is
repeats      = 3      # timed calls per query, after one warm-up (scripts/boxes/measure_rules.py reads it)
latency_band = 0.2    # a change under 20% is noise
min_delta_ms = 10     # and so is a change under 10 ms
serving      = "lake"       # where stored tables live: "lake" or "warehouse"
freshness_hours = 24  # how old any domain's data may be
tail_ms      = 1000   # how slow any domain's slowest runs, tiles and reports may be

[performance.domain.orders]   # one domain's own targets
freshness_hours = 1
tail_ms = 800
```

**Targets, per domain.** A domain is a published entry point: a source the
package's `index.malloy` exposes (docs/discovery-and-access.md). A replayed
query belongs to the domain of the source it reads. Each domain has two
targets, and nothing is set per query:

- `freshness_hours`: each stored table refreshes often enough for the domain
  it serves. A stricter freshness means more builds a day, and more cost.
- `tail_ms`, checked three ways: the domain's p95 (each query counted as often
  as it runs) is under it; every report tile is under it on its slowest repeat
  (`max_ms`); and every report loads under it. A report's tiles load together:
  N tiles on P parallel slots take ceil(N/P) waves, each as long as its
  slowest tile. P is `lake_slots` (4: a managed-lake worker runs 4 DuckDB
  threads) for tiles a stored table in the lake answers, and
  `warehouse_slots` (8, not measured) for tiles the warehouse runs. On a
  package's own DuckDB (every connection the model reads is `duckdb`) queries
  run one at a time on one session, so a page's warehouse tiles add up: its
  load is their sum. The load time is an estimate, and is labelled one.

A query is a tile of a report when its workload line names the report
(`"report": "sales.malloy"`), or when it ran with a report's path as its
model (a `.malloy` file with `## artifact` in `[model] repo`). A query with
neither is a tile of each surface that asks it (`"surface": "dashboard"` on
its workload line, `surfaces` in the replay), named `dashboard (surface)`:
workload lines carry `surface` and no `report`, so without it the tile and
load checks saw no page. How often a query runs comes from the workload,
never from the settings.

`simulate`'s default objective, `targets`, picks the cheapest option that
meets every domain's targets. An option that misses one is not feasible, and
its `why_not` (stored as `infeasible_because`) names the domain and the tile,
report or query. When no option
meets them, `closest` is the one that misses by least. Each option's result
per domain is in the simulation's `domains.csv`, which `R options` stores as
`domain_result` (reference/latency-data.md). `domains.py` holds the rules.

Set `latency_band` from the environment, not the default: replay the unchanged
package twice (`--baseline` the first). With the same package version on both
sides, the comparison prints the largest move between them, which is that
environment's noise. A hosted environment measured 27%.

`serving` is the owner's rule, not a tuning knob. `lake` (the default)
builds no table in the owner's warehouse: the only form is `#(extract)`, a
copy in the host's managed lake. `warehouse` keeps every table in the
source's own warehouse, for owners who require every answer to come from
there. `table_storage` is its older name, read when set; it also allows
`either`, which allows both. No mode writes `storage=`: it is retired. Setting both to different places is
refused. `simulate` prices a table read
where the table will live, and improve mode refuses an edit that puts one
anywhere else, before anything is built.

Pick `budget_ms` for the warehouse and the people waiting on it. A team that has
not decided leaves it unset, and the replay only reports times.

## 3. Compare two replays

```bash
python3 skills/eval-loop/scripts/eval.py query-replay --set <set> \
  --from perf-01 --baseline perf-01 --label perf-02
# or, for any two replays already on disk:
python3 skills/eval-loop/scripts/flip_table.py --a <runs>/perf-01 --b <runs>/perf-02
```

Rows first. A query whose rows changed, or that ran before and now errors,
**blocks**: the exit status is 1, and each one goes to the judge against its
golden before anything is accepted. Two floats within Score's tolerance are the
same answer, checked on the rows each replay kept (`score_rules.rows_close`; its
digits and tolerance are defined there). A query the baseline ran and
this replay did not also blocks, unless `--only` or a slice left it out on
purpose. A query whose rows already moved between calls of one replay is marked
unstable (a tie under a limit, say), and a changed hash on it is listed but does
not block. A baseline replayed with another `--cold` or `--as-of` is refused:
the difference would be the setting, not the edit.

Then speed, only over queries whose rows held. A query no call timed is listed
as not timed, never faster or slower: one the result cache answered on every
call, on either side, or a table timed on live under simulation. A query is faster or slower when
its median moved by more than the band AND by more than the floor
(`min_delta_ms`, `--min-delta-ms`). Below that floor, a 2 ms query doubling is
jitter. A query whose source's data moved between the two replays is set aside:
not compared and not timed.

**Measure the band before trusting a small speedup.** Two replays of one
version, with nothing changed, show how far timings move on their own. The same
rule as an A/A for verdicts (`measurement.md`). Shared warehouses vary more than
a laptop.

`eval.py versions` shows each version's most recent replay under its score: the
median and total query time, and against the previous version's replay, how many
queries got faster or slower and how many changed rows.

## 4. Diagnose

`skill:eval-diagnose` reads a query replay as well as an answer run. Its
`performance` component turns slow queries into findings, grouped by the source
they read, so one materialization fixes one group.

With no `budget_ms` no query is over a budget, so there is no `SLOW-QUERY`;
the other speed findings are still made. Among them,
`HOT-SOURCE` names the source with no stored table that takes at least 30% of the
replay's time still answered live, counted by how often each query ran. Time a
table already saves does not count. It carries each query's shape and the skip
reasons that kept existing tables from answering. It is read off the replay,
before anything is built, and it is where to look first.

## 4b. Simulate, before building

```bash
python3 skills/eval-loop/scripts/eval.py simulate --set <set> --from perf-01 --package
python3 skills/eval-loop/scripts/eval.py simulate --set <set> --from perf-01 --candidate <edited-package-dir>
python3 skills/eval-loop/scripts/eval.py simulate --set <set> --check sim-perf-01 --against perf-02
```

A `--candidate` run writes its own folder, `sim-perf-01-candidate`, and leaves
the first form's `sim-perf-01` (and its `options.json`) as it was. `--check`
takes whichever simulation forecast the tables you built; use the folder the
run printed.

Step 4 of the optimization loop (`optimization-loop.md`). The first form
proposes tables from the queries still answered live and predicts, for
each, which queries it answers, the time saved, the build time a day at the
refresh `max_staleness_hours` needs, and the cost when prices are set, ranked
against the `[performance]` objective in `eval.toml`. `--package` writes the
options app: serve it and show it to the person choosing.

What it proposes, per source:

- **Rollups:** each live query's own grain (with the fields its distinct
  counts need), and the lattice of grain clusters: the union of each pair and
  triple of grains of mergeable queries (every measure adds up and none needs
  a field in the grain), while it holds at most 6 fields. A field only a
  distinct count needs, such as a checklist id, never widens a union: the old
  union of every query's grain carried it, and most such unions reached row
  grain. A rollup whose grain holds another's and covers the same queries is
  dropped, and at most 12 a source are kept, those covering the most live
  time; the report says when the cap cut any. All of this is before
  `--count-rows`, which spends one query on each candidate left; a rollup with
  at least half its source's rows is then dropped. The report lists each
  rollup candidate with where its grain came from and the queries it covers.
- **A stored copy** of the source (`#(materialize)`).
- **Exact stored results**, on by default: for each live query over
  `slow_query_ms` that no candidate rollup or stored copy serves under it
  (a copy that would leave it slow does not count), a table holding that
  query's own result. A query that calls a named view as written (`run: s
  -> v`) gets `#(materialize)` on that view, which serves only that call;
  one that calls a named query gets it on that query. An ad hoc query gets
  none by default: Publisher serves a stored result only to a call of its
  view or query by name, never to the same query written out, so storing it
  means a new named query and its callers rewritten to `run:` it, which a
  replay of the workload as written can never confirm. `--answers` proposes
  that form. To make an ad hoc query fast as written, use what is matched by
  shape: a stored copy of its source, or a rollup (and write an average as
  `sum(x) / count()` so a rollup can add it up). None is proposed for a result that nests, a view or query that reads
  a given, or a source behind a row-level gate (`#(access_filter)`,
  `#(authorize)`, or one it derives from or joins): Publisher builds none of
  those, and the report says which queries were left out and why. Each is a
  model change (`changes_shape: true`), picked without
  `allow_model_changes`, and the report prints the lines to add under
  `model changes`. It is read in `table_read_ms` when its rows (the replay's
  row count of the answer) are few, and built in the query's own live time.
  `--no-answers` or `stored_results = false` in `[performance]` turns them
  off; `--answers` proposes one for every live query, slow or not.

The first option is `fastest`: the set of candidate tables that gives the
lowest objective (`weighted_ms` or `p95_ms`) while meeting every limit. Cost
is a limit, not the goal: `max_usd_per_day`, `max_build_ms_per_day` and
`max_query_ms`. Between two sets equally fast, the cheaper wins. With no
`max_usd_per_day`, any table that saves any time is chosen, so set one to say
what speed is worth. Choosing which tables to build is materialized view
selection. Up to 12 useful candidates every combination is scored, so it is
the fastest under these estimates; past that a greedy pick says it is not
proven best. Every table in `fastest` earns its place: without it some run is
back over `slow_query_ms`, the objective is worse by more than the noise band
(`min_table_gain`, else `latency_band`), or the workload loses at least
`min_table_saved_ms_per_day` (10 s by default) of query time a day. So a
rollup that saves 64 ms a run on 40 runs a day over a copy that already
serves those queries is left out. `pareto` in `options.json` is the Pareto
front of the sets the fastest search scored: the feasible ones, each table
earning its place, that no other beats on the objective, the table count and
the build time a day all at once. The report prints it as a table, fewest
tables first, so a person can stop at the set that is fast enough.

Each option also carries `surfaces`: per surface the workload names, its
queries and runs, its p95 and share of runs over `slow_query_ms` today and
forecast, and its open time if its queries load together (a sum on the
package's own DuckDB, waves on parallel slots on a warehouse). The report
prints them for `fastest`.

A query that runs over `max_query_ms` live and that no candidate
can answer makes `fastest` infeasible, and the reason names it: that query
needs a change to the query or the model (a slow regular expression, a join
outside every grain), not a table.

What an option costs a day:

- **Live queries:** each one's measured bytes (or time) by how often it runs.
- **Builds:** a build is an ordinary warehouse query. A stored copy reads the
  whole source, so set `source_bytes = { <source> = <bytes> }` from the
  warehouse (`bq show --format=json` numBytes); without it the guess is the
  largest query on the source, which is too low. A rollup reads about as much
  as the largest query on its source. A table the lake stores is also written
  by the lake for the whole build, priced at `lake_usd_per_compute_hour`.
- **Reads of a stored table:** `table_read_ms` at the lake's price.

The read-time defaults, and where each comes from (`costmodel.py` says the
same beside each number):

| Default | Value | Measured on |
|---|---|---|
| `table_read_ms` | 40 ms, a warm read | a hosted stored copy of 302,560 rows (FeederWatch, 2026-12-03): a count 33 to 68 ms, a distinct count 42 to 69 ms, a group-by with an average 35 to 39 ms, all warm; 53 to 78 ms in its confirm replay |
| first read after a build | about 300 ms, not modelled | the same table: 134 ms for a count, 336 to 448 ms for a distinct count, 504 ms for a group-by with an average. A table refreshed daily is read warm by every query but the first, so the forecast is of a warm read |
| `stored_distinct_rows_per_second` | 5,000,000 | the same table's distinct counts; a conservative lower bound |
| `stored_scan_rows_per_second` | 64,000,000 | a 45-million-row stored copy (November 2026): a plain aggregate in 0.2 to 0.7 s. A 302,560-row table is too small to measure it |

Replace any of them with what this target's own confirm replay measures.
- **Storage:** a stored copy at about its source's size, at
  `lake_usd_per_gb_month` (or `usd_per_gb_month` in the warehouse). A
  rollup's size is not known before it is built, so it is not priced.

A built table's own numbers replace the guesses. Publisher records each
build's bytes scanned (`queryCostBytes`) and time (`buildDurationMs`); the
replay keeps them, and `--check` then `--calibrate` feeds them back.

The second form dry-run publishes an edited package and predicts from the
server's own build plan and serve verdicts. It costs nothing and catches what
the first cannot: a rollup on a measure that cannot be merged
(`rollup-not-mergeable`), or one through a join whose key is not in the grain
(`join_not_in_grain`). Run it on every candidate before building one.

The third compares a simulation with a replay of the built candidate: which
table answered each query, and the time. A wrong coverage prediction, or a
`table_read_ms` far from the measured one, is what to correct before the next
simulation. It is the materialization design's `compare` in miniature: a
prediction set against what the build measured.

### Exact coverage under simulated materialization

Publisher can serve an edited package through the real router over tables it
never builds (`docs/materialization.md`, "Simulated materialization"). Use it
to learn exactly which queries a candidate answers before building anything:

```bash
# a local server over the edited package, with direct warehouse connections
npx @malloy-publisher/server --watch-env <env> --materialize-simulate
python3 skills/eval-loop/scripts/eval.py query-replay --set <set> --from perf-01 --label perf-sim
python3 skills/eval-loop/scripts/eval.py simulate --set <set> --from perf-01 \
  --candidate <edited-package-dir> --served perf-sim
```

In that replay each query routed to a table says `mode: simulated` and
`measuredOn: live`: the rows and time came from the warehouse, because the
table does not exist. The replay keeps which table would answer (exact) and
marks its time as not the table's (`table_time: false`); a comparison leaves
those queries out of faster and slower. `simulate --served` takes coverage
from it (`coverage_basis: exact`). Speed and build cost stay predicted until
the table is built.

What it needs: `--watch-env` and `--materialize-simulate` at launch (neither is
read from `publisher.config.json`), and direct connections. A connection
through a host's proxy is not simulated yet, and a hosted server does not
simulate. Without it, use the grain rule and the dry run (`--candidate`), and
say the coverage is predicted.

**How each number is known.** Every option in `options.json` carries `basis`:
each number `exact` (measured in the replay, counted, or read off a simulated
replay), `predicted` (with a `band` where there is one: the objective's low and
high, an upper bound on the bytes a build reads) or `not_knowable_locally`
(freshness, which depends on the host's build times). `options.csv` keeps the
design's tradeoff columns beside them: queries and runs served, rows, size,
build cost a day, time saved a day, and whether the model's shape changes
(`changes_shape`). Show those, with their basis, before proposing a table.

## 5. Improve, and accept

The edit is a table that answers the group's queries: a `#(rollup)` at their
grain, a `#(materialize)` on the source, or a `#@ persist` on a view or query,
made with the `malloy-materialization` skill and picked as `skill:eval-improve`
says. `skill:eval-improve` proposes it and
**the user approves each one before it is made**: a stored table costs
storage and rebuild time, and that trade is theirs.

Acceptance for a speed edit (`acceptance-check.md`):

1. Compile, save, `eval.py publish` (or `eval.py experiment start <name>`), and
   confirm the build it reports made the source and did not refuse it.
2. Query replay, `--from` the stored replay, over **every** stored query that
   reads the changed source, not only the slow ones. Every row stays the same.
3. The latency keep rule decides it (`latency-concepts.md`, "The keep
   rule"): kept only when a stored table answered the queries it was aimed
   at, no answer changed, every answer was checked, and no query got slower
   beyond the band and the floor. Nothing requires a query to get faster:
   check that the queries it was made for did, before you propose it.

A `#(rollup)`, a `#(materialize)`, a `#@ persist` on a view or query, and an
`#(extract)` on a view or named query change no name and no doc, so what the
agent can find is unchanged, and no fresh answer run is needed. An extract that
rewrites a source with a column list is different: the fields the list leaves
out are gone, so it takes the ordinary acceptance check too. An edit that also
renames a field or changes a doc is two edits: make them separately, and the
second takes the ordinary acceptance check.

To read it, or hand it to someone, package the replays, baseline first:
`eval.py package --set <set> --run <runs>/perf-01 --run <runs>/perf-02`. That
builds `speed-perf-02` on the truth server: a report of the timings per replay
and per source, and an app with each query's time before and after, any query
whose rows changed listed first.

### Unattended

`eval.py routine --kind speed --mode improve` does all of section 5 with
nobody watching, for the finding whose source costs most (`--max-edits` of
them). `TABLE-NOT-BUILT` and `LIVE-FALLBACK` are skipped: they need a build
or a look at the server, not an edit.

1. One agent adds the table annotation. It is told nobody
   will answer, so it does not wait for approval.
2. The edit is committed on a new branch, `eval/<label>`, then served and
   built as an experiment beside the main package.
3. The night's own replay is replayed against it twice.
4. The latency keep rule (`latency-concepts.md`, "The keep rule") decides
   each replay, the same rule `R` uses. The edit is kept only when both
   replays keep it, dropped when either drops it, and undecided otherwise.
   Two replays, because one replay's total moves by itself. When the first
   replay shows no targeted query answered by a table, the second is not
   run, the edit is undecided, and the server's reason is recorded: the
   table's serve verdict, or the skip that kept it from the first targeted
   query.
5. A kept edit stays on the branch, with the time saved and the build it
   costs on each refresh in its commit message. A dropped or undecided one is taken off.
   Either way the attempt is a line in `attempts.jsonl` on that branch.

The approval the attended flow asks for up front still happens. It is the
merge: nothing is published, and the commit message puts the two numbers a
person needs side by side.

Checkpoint as for any edit: a commit naming the replay's run id. Publishing it
as a new package version puts the speedup in `eval.py versions`.

## What this does not measure

- How long the agent's own queries took inside an answer run. The MCP
  `execute_query` reply carries no timing. The server's access record does
  (`durationMs`, `executionTimeMs`, `servedFrom`), keyed by the caller header,
  but nothing reads it yet. The replay times the same queries with less noise.
- Warehouse cost in money. `queryCostBytes` is recorded where the backend reports
  it, and null is not zero.
- The agent's turn time. `wall_seconds` on each attempt has it, and it is
  dominated by the model, not the warehouse.
