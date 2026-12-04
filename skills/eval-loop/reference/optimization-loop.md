# The optimization loop

"Optimize my model" means: move some numbers about a package toward a goal,
by changing things the package controls, and prove the change did it. This
file describes the loop every kind of optimization here follows. Two kinds
use it today:

- **Quality**: how often an agent answers the package's questions correctly.
- **Speed**: how fast its queries run, how fresh their data is, and what
  that costs (materialization).

The loop has seven steps. They are not a straight line: any step can find
that an earlier one is not done, and send the work back to it, saying why.

## The steps

| # | Step | What it produces | Done when |
|---|---|---|---|
| 1 | **Objective** | The metric to move, limits on the others, the settings you may change, and the scope (which questions or queries, which time window) | It can be written as one number to improve plus limits, each with a value |
| 2 | **Ingest** | The data that measures each metric, per item (question or query) and per thing you may change | Every metric in step 1 has a source for every item, or the gap is named |
| 3 | **Model** | A Malloy model over that data whose measures are the step-1 metrics | Each metric is a measure you can query |
| 4 | **Simulate** | For each candidate change, a prediction of every metric | Each candidate has a prediction and says how it was made |
| 5 | **Strategy** | The candidates worth choosing between, each with its trade-offs, shown to a person (a data app or report) | A person can pick one without reading code |
| 6 | **Act** | The chosen change, as a draft or a branch a person lands | A person landed it, or rejected it |
| 7 | **Learn** | What happened, compared with what step 4 predicted | The gap is recorded and sent to the step it came from |

## Going back a step

Say why, as a plain question to the person or a plain line in the report:

| Found at | Back to | Example |
|---|---|---|
| Ingest | Objective | "The goal includes storage cost, but these tables report no size. Drop it from the goal, or read the warehouse's metadata?" |
| Model | Objective | "'Fast' is not a number. Which queries, and what p95?" |
| Model | Ingest | "I have the query text but not the given values, so 40% of queries cannot be replayed." |
| Simulate | Ingest or Model | "To predict which queries a rollup answers I need each query's shape, so I will replay to capture path reports." |
| Simulate | Objective | "Every option meets the goal. Tighten it, or take the cheapest?" |
| Strategy | Simulate | "These two options differ by less than run-to-run noise. Running a costlier check on both." |
| Learn | Model, Simulate or Objective | "The rollup saved 30% less than predicted; its read time was underestimated." |

## Simulate cheaply first

A prediction can come from checks that cost very different amounts. Run the
cheap ones on every candidate and the costly ones on the best few:

1. **Estimate from data already ingested.** Free.
2. **Ask the system without changing anything** (a dry run, a compile, a
   retrieval-only check). Free or nearly.
3. **Try it on a small or local copy.** Minutes.
4. **Try it for real.** Real time and money.

Backtest wherever history allows: replay the past against the candidate and
compare the prediction with what is measured. Record every prediction so
step 7 can compare it with the outcome.

## The two kinds, step by step

| Step | Quality | Speed |
|---|---|---|
| 1 Objective | Pass rate on held-out cases (`test` split). Only model docs or package skills may change | Weighted p95 latency (each query weighted by how often it runs), a freshness limit, a monthly cost limit. May change: which sources get a table (`#(materialize)`), rollup grains (`#(rollup)`), persisted views and queries, storage, refresh |
| 2 Ingest | Production turns (`eval.py ingest`) and a judged sample of them (`eval.py judge-sample`); the set (`eval-import`); each run's verdicts, transcripts, tool calls, cost | Production queries and table builds (`eval.py ingest`); a workload from them (`workload_from_logs.py`); a replay recording each query's time and path report (which table answered); prices |
| 3 Model | `history.malloy`: production quality per day and version; `eval-diagnose` clusters failures by cause and owner; `optimization.malloy` holds the eval runs | `history.malloy`: latency percentiles, serving and build cost per day, data age per table |
| 4 Simulate | Weak: an agent's behaviour decides. Cheap checks: rerun only the failing cases plus a sample; check retrieval alone. Otherwise a full run on an experiment | Strong: the router is deterministic. Estimate which queries a table answers from each query's shape (grouped-by, filtered-by, measures) against the table's grain; pick the fastest set within every limit, cost included (`simulate`'s `fastest` option); dry-run publish for serve verdicts; build and replay the best few |
| 5 Strategy | Diagnosed causes as options, each with the cases it would fix and its risk | Options with latency, freshness and cost; which queries each speeds up |
| 6 Act | `accept`: beats the noise band twice, held-out pass rate does not drop; a branch a person merges | The same, plus: the targeted queries are answered by the new table (path report), rows unchanged, cost within the limit; a person publishes |
| 7 Learn | `eval.py predict` before review, `eval.py outcomes` once published: the run's pass rate against production's judged turns on that version. `attempts.jsonl`: each edit tried, its effect, a one-line lesson | The same, with the option's mean query time and share over `max_query_ms` against production's queries on that version |

The two kinds are limits on each other. A speed change must not change
answers (rows unchanged, pass rate holds). A quality change must not make the
workload slower or stop a table from serving.

## The optimization package

Each served package gets one optimization package beside it, never inside it,
served where the answerer cannot reach it because it holds verdicts. It is at
`[optimization] package_dir` (default `<workdir>/packages/optimization-<set>`)
and holds two models, each with an app:

| | Model 1: `history.malloy` | Model 2: `optimization.malloy` |
|---|---|---|
| Answers | How did production do, per day and per model version? | What did the loop try, what did it predict, and was it right? |
| Tables | `prod_turns`, `prod_transcripts`, `prod_queries`, `prod_table_builds`, `model_versions`, `prod_judgments`, `price_card` | `runs`, `versions`, `tag_scores`, `routines`, `attempts`, `flips`, `predictions`, `outcomes`, and the drill-down: `questions`, `answers`, `answer_texts`, `tool_calls`, `issues`, `timings`, `options`, `option_queries`, `touches` |
| Written by | `eval.py ingest` (appends log rows once each, drops the loop's own traffic), `eval.py judge-sample collect` | `eval.py history` (rebuilt from the runs), `eval.py predict`, `eval.py outcomes` |

**The drill-down model.** `eval.py history` also rebuilds the per-question
record of every run, with export_run.py's builders, so every number has the rows
behind it. In `optimization.malloy`:

```
runs.run ──< answers (run_id, qid) >── questions.qid       the eval set and its keys
              ├──< tool_calls   (run_id|qid)                each search and query, in order
              ├──< issues       (run_id|qid)                diagnosed causes, with an owner
              └─── answer_texts (run_id|qid)                answer, judge write-up, transcript (cut)
runs.run ──< timings (run_id, qid) ── replays (one per replay; saved against the first replay of the same queries)
options (simulation|option) ──< option_queries              forecast per query
touches (origin, qid, kind, name)                           what each eval question and workload query reaches
work_done                                                   one row of counts: what the loop did
```

Every number the app shows is a measure or dimension there: `answers.pass_rate`,
`dev_pass_rate` and `holdout_pass_rate`; `replays.seconds_saved` and `usd_saved`
(measured, serving only); `options.seconds_saved` and `usd_saved` (forecast, with
builds and storage), `on_frontier` and `setpoint`; `touches -> overlap`. So the
same answers come from a query with no page: "how much did Credible save" is
`run: replays -> best_change` (measured) and `run: options -> named_setpoints`
(forecast); "which questions does the eval set miss" is `run: touches -> overlap`.

One app, `public/`, is a view on that model and computes nothing. Five tabs, each
addressed by the URL hash so a tab or a drill-down can be linked:

1. Overview: the seven steps, both loops on each; four headline numbers, each a
   link; and "what Credible did for you", counted (`work_done -> totals`).
2. Quality: score by run (dev and holdout apart) -> a run's questions -> one
   answer: the agent's tool calls in order, its answer and final query, the
   judge's reasons, the key and how it was verified, and the diagnosed cause.
3. Questions: how the eval set was made and its holdout; eval set against
   workload, by source and measure; each question across every run.
4. Speed and cost: every replay measured, with time and money saved against the
   first; each simulation's options on one dollars-against-seconds chart with
   the frontier and setpoints; an option -> its per-query forecast; a replay ->
   its queries and what answered each; a query -> every replay of it.
5. Every run: routines and runs, each a link to its detail.

Each tile runs its own queries and shows its own empty or error state.

Model 1 knows nothing about eval sets. Every table is a CSV under `data/` in
the columns `optimization_package.py` defines; a hosted run loads the same
CSVs into a managed database, so local and hosted runs write one format.

**Forecasts live beside what happened.** `prod_queries`, `prod_table_builds`
and `prod_judgments` have a `scenario` column: `actual` for what happened
(an empty value, from rows stored before the column existed, reads the
same), or `<simulation>:<option>` for a forecast.
`eval.py simulate ... --to-history` writes each option's forecast as rows:
one query row per run a day (with `low_ms` and `high_ms`) and one build row
per build a day. Every view reads only `actual` rows, so a forecast never
counts as traffic. One source reads both: `scenarios`, one row per day of a
scenario with the same measures, and its view `forecast_vs_actual` sets the
forecast beside each version's actual days, which is step 7's comparison.

**Where the query and build history comes from.** Each row `ingest` takes is
one access record (a query) or one table a materialization run built:

- **A Publisher on this machine** (`eval.py local-history --log
  <dir>/.credible/publisher.log`): its log's `Access record` lines (one per
  query) and `materialization.build.finished` lines (one per table built),
  the rotated `publisher.log.1` first. A line in the readable format has no
  time of its own, so it takes its session's start. `--builds` adds each run's
  manifest from the running server.
- **A hosted deployment** (`eval.py hosted-history --logs-environment <env>
  --since <date>`): reads a logs package (`--logs-package`, default
  `request_logs`) with a `query_access` source (one row per access record)
  and a `table_builds` source (one row per table built), for the served
  package. A host whose logs lack these fields can give a quality history but
  not a speed one.

`history.malloy` then answers: queries per version and what answered them
(`queries -> by_version`, `by_answer`); a latency histogram per version and per
day (`latency_histogram`, `latency_histogram_by_day`); percentiles per version
(`latency_by_version -> compare`); the workload by question shape, weighted by
runs a day (`workload -> heaviest`, `by_source`); and builds per version with
the bytes they scanned (`builds -> by_version`).

The production quality number comes from judging a sample, because a
production turn has no answer key:

```bash
python3 eval.py ingest --set <set> --turns turns.jsonl --queries queries.jsonl --versions versions.jsonl
python3 eval.py judge-sample pick --set <set> --label prod-20261125    # draw unjudged question groups as a set
# a standalone question the set already keys takes that verified key;
# derive the rest (skill:eval-import), copy each group's key to its other turns,
# then judge the logged answers:
python3 eval.py judge-sample share-keys --set <set> --label prod-20261125
python3 eval.py run --set <workdir>/judging/prod-20261125 --label prod-20261125 --rejudge
python3 eval.py diagnose --set <workdir>/judging/prod-20261125 --label prod-20261125
python3 eval.py judge-sample collect --set <set> --label prod-20261125   # refuses an undiagnosed wrong answer
```

What `pick` draws, and what `collect` records:

- **Question groups, not turns.** Identical questions (case and spacing
  ignored; a follow-up only after the same earlier question) are one group
  with one key, derived on the case marked `sourceFields.keyHere` and copied
  to the rest by `share-keys`. Up to `--per-group` turns (default 3) are
  judged against it, because the same question can be answered right one day
  and wrong the next. `collect` shares the group's other turns out among the
  judged ones, each carrying that verdict (`sampled_because: carried`,
  `judged_turn`). A demo prompt asked 45 times costs one key and three judge
  calls, and weighs 45 in the rate.
- **User signals first.** A group whose next message corrected the answer
  (`correction`) or asked it again (`asked_again`) is drawn before the rest.
  The judge sees that next message as evidence, never as the verdict.
- **Earlier messages.** Each case carries up to three earlier user messages
  of its session, with a short excerpt of each answer, never their tool calls.
  The judge records which the question needs (`depends_on`).
- **Retrieval.** Where the key lists `expectedEntities`, `collect` records the
  recall of what `get_context` returned (`retrieval_recall`).
- **Key kind.** `key_kind` is the key's kind, so the history model can report
  coverage (the share it can answer) and correct refusals (`unanswerable`).

Each verdict records its `basis`. `answer`: the log held the prose the person
saw. `final_query`: an MCP or API client logs only its calls, so the judge read
the last query that succeeded and its re-run rows. The two are different
numbers; model 1 groups every quality view by basis and never averages them.

Model 1 also shows, per week: quality, coverage, correct refusals, retrieval
recall, and the effort a right answer took (tool calls, failed queries, tokens);
questions judged right one day and wrong another (`mixed_verdicts`); the right
answers that took the most calls; and what Credible saved (below).

The improve side then works from production rather than from questions someone
thought to ask (step O1):

```bash
python3 eval.py build-set --set <set> --label prod-20261125   # a new set version
V=<optimization package>/sets/prod-20261125                    # build-set prints it
python3 eval.py routine --kind quality --mode improve --set $V
python3 eval.py routine --kind speed --mode improve --set $V --queries $V/workloads/prod-20261125.jsonl
```

`build-set` writes a new set version each time, in the optimization package
(`sets/<label>/`), never in the model's repository: the set holds the answer
key, and it changes with production, not with each edit. The pull request names
the version it was checked against. Every version shares one attempts file in
the optimization package, so the improve step sees what earlier versions tried.

A version holds only questions judging keyed, one per question group:

- **Failures**, up to half of `--questions` (default 100): groups judged wrong,
  including mixed ones, taken round-robin across failure codes. Tagged
  `failure` and `failure:<code>`.
- **Controls**: groups judged right every time, as many as the failures and at
  least 5, round-robin across the source each answer queried. Tagged
  `control`. Every edit is re-asked on every control, and breaking one blocks
  acceptance.
- **Follow-ups** carry their earlier questions as `context.priorQuestions`. The
  run answers those first in the same session (`claude -p`, then `--resume`)
  and judges only the last. A chain of more than three, or one through a build
  request, is left out and counted.

The workload is every production query that succeeded, counted.

Improve mode stops after `--max-rejected` edits in a row are not accepted
(default 3), and writes the pull request body beside the routine record
(`<workdir>/routines/<label>.pr.md`): the production failures the edit closes
with how often each was asked, the edit, before and after on the targets and the
controls, the run ids, and what a person must settle (unverified keys,
undecided verdicts, doubted keys, failures diagnosed as the eval's own).

**Measuring speed before a change.** Three things make a "before" number wrong
on a warehouse like BigQuery, and the speed side guards against each:

- **The result cache.** BigQuery answers a query it has seen in the last day
  from its cache, in a few hundred milliseconds, reading nothing. A replay of a
  dashboard that was just opened times the cache. `query-replay --cold` sends
  each timed call of a query answered live with a new filter that is always
  true (`+ { where: 'cold-<n>' = 'cold-<n>' }`), so every call runs. The
  filter reads no column, so rows and bytes are unchanged. It is not sent to a
  query a table answers: a stored table has no such cache, and a rollup does
  not take the filter.
- **Time is not the bill.** BigQuery on demand bills bytes scanned. Set
  `usd_per_tib_scanned` (BigQuery's unit, 2^40 bytes) and `simulate` prices each option by the bytes its live
  queries and builds read (`queryCostBytes`). Speed stays the goal; dollars are
  the limit (`max_usd_per_day`) and break ties between equally fast options. `max_staleness_hours` above a day means fewer than one
  build a day: a week is one build every seven days.
- **What a rollup can hold.** A rollup adds rows up, so it can hold a sum,
  `count()`, a min, a max, a filtered one, and arithmetic over them, never a
  distinct count or an average. `simulate` reads each measure's definition from
  the model (`[model] repo`) and leaves out of every rollup a query that uses
  one, saying which measure. When most of the weighted time is such queries,
  it says so. Then try the other annotations first: a stored copy of the
  source answers any query on it, if it reads fast enough (measure it, below).
  A change to the model's shape (a source at the grain of the thing counted,
  where the distinct count becomes `count()`; the materialization skill's
  `reference/workload.md`) comes last, shown to the person with its diff
  and approved on its own.

**Checking the speed guesses.** `simulate` picks tables exactly (every
combination of up to 12 candidates); what it can get wrong is its inputs. After
the pick is built and replayed, check it:

```bash
python3 eval.py simulate --set <set> --check <sim> --against <replay of the built pick>
python3 eval.py simulate --set <set> --from <replay> --candidate <next pick> \
    --calibrate <workdir>/simulations/<sim>/check-<replay>.json
```

The check compares each query's time and each table's build time with what
was measured, prints the router's own reason for every query it routed
differently than predicted, and keeps any field the router refused on a built
table (a stored type that cannot hold the live one) as `refused_fields`, which
`--calibrate` applies to the next simulation. On FeederWatch, one check took
the coverage forecast from 5 of 15 right to all 68 queries right. It ranks the
three guesses (how long a table read takes, which
queries a table answers, how long a build takes) by how far each moved the
predicted warehouse time a day. `--calibrate` uses what it measured in place of
the first and last. On a 10-million-row bench, a calibration from one build cut
the total error on a different candidate from 1,115 to 347 ms a day.

**Forecasting a table's speed.** Which queries a table answers is close to
exact (the router's rule). How fast it answers them is not, and a forecast
says how it was made (`method`) and how wide it is (`low_ms` to `high_ms`):

- **Measured** (`simulate --measured <replay>`): a replay of the table, built
  on a draft version, timed the query. Use the warm (fastest) call: the first
  read on a worker also pays for loading the package, attaching the store and
  reading files into memory, which a busy worker has already done.
- **A small table** (at most `small_table_rows`, a million by default):
  `table_read_ms`, within `table_read_band`. On Credible dev, tables of 2,000
  to 4 million rows answered in 36 to 149 ms whatever the query.
- **A stored copy of a source, larger than that, unmeasured**: its rows over
  a measured read speed, within 4 times either way. A stored copy of a
  45-million-row table answered most queries in 0.2 to 0.7 s warm, but a
  distinct count of checklists or sites over 4 million rows or more took 18
  to 29 s on every call. So the estimate uses two speeds, rounded down from
  those: 64 million rows a second for a plain aggregate
  (`stored_scan_rows_per_second`) and 5,000,000 for a distinct count
  (`stored_distinct_rows_per_second`), a conservative lower bound from a
  302,560-row stored copy whose distinct counts took 42 to 69 ms warm
  (2026-12-03; the 18 to 29 s counts above, over far more rows, gave an
  older 220,000). They come from one table on one
  environment, and a fit on 16 such queries missed by a factor of 4 when
  each was held out, which is the band. Replace both with what this
  target's own confirm replay measures. Publisher cannot make this forecast:
  its dry run says whether a stored source would build and serve and how
  large it would be, not how long a query on it takes.
- **Any other large table, unmeasured** (a large rollup, or a stored copy
  whose rows were not counted): its live time, no gain, with a band up to 30
  times that. The solver does not pick it on a guess.

Count a candidate's rows before trusting "small" (`simulate --count-rows`:
one one-row query per candidate on the live source, which scans about what the
build would; a grain naming a private field is counted as its source's rows).
A rollup whose count failed is never assumed small. A shape change's tables, which `simulate` cannot propose, go in a
JSON list (`--tables`), each `{name, kind, source, rows}` plus:

- `answers`: the qids the change rewrote to read this table. The grain rule
  cannot see them, because the rewritten queries name the new source.
- `requires`: the tables it is built on. A rollup over a new stored source
  needs that source in the same option, and is refused without it.
- `build_ms`, `build_bytes`: one build's cost. No query on a new source exists
  to estimate it from.

To check a forecast before trusting it, backtest: simulate the option from the
baseline replay, build it on a draft, replay that, and compare
(`--check <sim> --against <replay> --option <name>`). The check says how many
table reads landed warm inside their band, and lists the rest.

**What a day costs.** `[performance] warehouse_billing` says how the source
warehouse bills, and `simulate` prices each option to match:

| Billing | Warehouses | What it costs | Set |
|---|---|---|---|
| `bytes` | BigQuery on demand | Bytes scanned, at least 10 MiB a query; a cached run is free; a query that reports no bytes is priced at $0 and counted in the price note | `usd_per_tib_scanned` (6.25), `min_bytes_per_query`. `usd_per_tb_scanned` is per 10^12 bytes; set one, not both |
| `time` | BigQuery editions, MotherDuck Pulse | Seconds each query and build runs | `usd_per_compute_hour` |
| `uptime` | Snowflake, Databricks SQL, a MotherDuck instance | Seconds the warehouse runs: each resume bills at least a minute, and it stays up until it suspends | `usd_per_compute_hour` (credits an hour times the credit price), `auto_suspend_seconds`, `min_resume_seconds`, `active_hours_per_day` |
| `fixed` | Postgres, MySQL, SQL Server, self-hosted Trino | Nothing a query; report the load it takes off, in ms | nothing |

On a warehouse billed by `uptime`, a table saves money only when it lets the
warehouse stay suspended: moving one query out of a busy hour saves nothing,
and moving the only query in an idle hour saves the whole wake-up. An
always-on warehouse saves nothing until someone shrinks it. Credible bills
`credible_usd_per_compute_hour` while it answers from or writes a table it
stores, and `credible_usd_per_gb_month` for storage; a query the warehouse
answers costs nothing on Credible. `cache_hit_rate = { dashboard = 0.2 }`
says what share of a tag's runs the warehouse's result cache answers: free,
in `cache_ms`.

**The goal and its limits.** By default (`objective = "latency"`) the goal is
each query's latency: the share of runs over `slow_query_ms`, then the p95,
then the p50, with every answer unchanged. Build time is a limit and is
never netted against the time saved: tables refresh every
`max_staleness_hours` (24 by default, 1 for hourly) and a day's builds must
fit `max_build_ms_per_day` (one hour by default). A demo workload runs each
query once where a customer runs it a thousand times, so "the build takes
longer than it saved" is not a reason to reject. `simulate` then offers one
pick, `fastest`. Dollars are an optional further limit: a share of today's
cost, `max_cost_vs_baseline = 1.1` (110%), or `max_usd_per_day`. Under
`objective = "weighted_ms"` or `"p95_ms"` with prices set and no dollar
limit, `simulate` also shows the fastest option at 100%, 110% and 150% of
today's cost, and the cheapest, for a person who asked for a cost goal.

**Model changes.** By default `simulate` picks only annotations on the model as
it is (rollups, stored copies): a new source the queries are rewritten to read
can change what the agent finds, and so how well it answers. A table that
changes the model (a `--tables` entry with `answers`, unless marked
`"model_change": false`, and `--answers`, one stored answer per query) is shown as its own option, so
the person sees what it would buy, but never picked unless
`allow_model_changes = true`. On FeederWatch, answer tables showed the floor:
median 29 ms, against 733 ms live.

**Speed on hosted data.** Build a candidate's tables in Credible's storage,
never in the organization's warehouse: on a hosted environment every
environment has a database named `credible` that is also a storage
destination, so `#(rollup) grain=[...] storage="credible"` (or
`#(materialize) storage="credible"`) builds there. Publish the candidate as its
own package or version, wait for its build, and replay against the hosted
Publisher with `--publisher`, `--environment` and `--package` (or
`--target-version`). Set `EVAL_PUBLISHER_TOKEN` to a token for that
environment first (`cred token`); it is sent as a bearer token and never
printed. On dev, a status rollup made four of five queries about ten times
faster with every answer unchanged. A query no table answers stays live, and a
live hosted query moved up to 27% between two replays of an unchanged package,
more than the default 20% band: measure the band with two replays of the
baseline before reading "slower" on a live query.

**Keeping the history in a managed database.** A managed database takes a
whole table at a time, and replacing a table keeps the old one serving until the
new one has loaded. So each export is every table, whole:

```bash
python3 eval.py history-export --set <set> --database history
```

It writes `<optimization package>/export-history/<table>.csv` for every table
of both models (`manifest.json` names each and its rows), and a package to
publish beside them, `<optimization package>-hosted/`: both models reading each
table from the database, cast to the local model's types, and the same app. On
Credible, load and publish in an environment of its own, since the tables hold
verdicts, production answers and the answer key:

```bash
cred add database history
cred add table history <optimization package>/export-history/*.csv --replace
cd <optimization package>-hosted && cred publish
```

**What Credible saved.** `prod_queries.engine` says where a query ran
(`warehouse` or `credible`; empty means live ran on the warehouse and a table
read on Credible). The history model prices each where it ran
(`usd_per_compute_hour` or `usd_per_tib_scanned` with `bytes_scanned` on the
warehouse, `credible_usd_per_compute_hour` on Credible) and estimates what each
table-served query would have cost live, from the same query's live runs or
its source's. Saved is that live cost, less what serving cost, less the
warehouse cost of the builds and the cost of storing the tables
(`credible_usd_per_gb_month`). `simulate` prices an option the same way.

What the host's log skill must write, learned on real logs:

- **One turn per user message.** Fold a continuation into the message before it.
- **`kind`.** `build` for a turn that edited files or published, `question`
  otherwise. Build requests have no answer to judge.
- **`origin: draft`** for traffic against an unpublished edit. A host may log
  it under the published package's name.
- **Transcripts at tier T2** (`log_transcript.build_transcript`): the answer
  was logged, the agent's isolation was not. T3 voids every production turn,
  because the run looks for the start-up event a local answerer writes.
- **Clients with no session** (MCP connectors, API callers): group one user's
  calls to one package into a conversation, broken after 30 minutes of
  silence, and start a turn at each new `user_prompt`. A turn with no prompt
  has no question and is not judged.

Name the environments the loop itself queries in
`[optimization] exclude_environments`, or its eval runs are ingested as
production. Set `[optimization] production_environment` too: a package name is
unique only within an environment, and two environments in one organization
can each serve a package of the same name. Before a change goes to review, `eval.py predict` writes down what
it should do; after it ships, `eval.py outcomes` checks. Compare the total too,
not only whether each outcome fell in its range: when every range is wide or
starts at zero, "inside the range" teaches nothing, and the mean gap in model 2
shows a bias the ranges hide.

## Three things every loop must declare

- **Whether each candidate's effect is exact.** Decide it per change, not
  per kind. A rollup that covers a query's grain answers it, every time: the
  prediction is exact. A docs edit changes what an agent does: it is not, and
  needs a trial. One loop often has both.
- **A stand-in metric, when the real one has too little data.** If the real
  metric cannot beat its noise for weeks, name the stand-in, and the
  condition that switches to the real one. Until then a person accepts on
  judgment, and the loop says so.
- **A control, and a version for the metric.** Other things change while a
  change is measured (data, traffic, other changes). Compare against a
  control, or check only the slice the change targets (the queries a table
  was meant to answer). When the metric's definition changes, give it a new
  version, so history before and after is never compared as one.

## Five more things a loop may need

- **A map from each change to the items it targets.** What you change (a
  table, a doc, a page) and what you measure (a query, a question, a prompt)
  are often different things, many to many. Write the map down at step 1: a
  rollup targets the queries its grain covers; a doc edit targets the cases
  diagnosed to it. Acceptance and Learn read only the targeted items.
- **Trials that cannot be undone.** When every real trial is public or costly
  to reverse, there is no small private copy for step 4's third check. Lean on
  the cheaper checks, keep each change small, and say in step 5 which options
  can be taken back.
- **Learn on a schedule.** When the outcome arrives days or weeks after the
  change, step 7 runs when the outcome is due, not right after step 6. Record
  the date each prediction can be checked.
- **A measuring instrument nobody tunes.** The questions, queries or prompts
  that measure the metric are frozen within a metric version. Rewording one to
  suit a change scores a win that is not one, the same as reading the answer
  key.
- **Limits that are not numbers.** Some limits are pass or fail: a test suite,
  a style rule, a review by a person. Step 6 checks them like any other limit,
  and an option that fails one is not offered.

## Rules that hold for every kind

- **Never land your own change.** The loop proposes; a person lands it.
- **A number without its noise is not a result.** Measure the noise (a run
  against itself) before claiming a change beat it.
- **Keep the answer key away from the thing measured.** A metric the
  optimizer can read the answer to measures nothing.
- **Every assumption is written down and open to question**: prices,
  estimates, which items count.
