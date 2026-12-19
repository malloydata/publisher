# The optimization loop

"Optimize my model" means: move some numbers about a package toward a goal, by
changing things the package controls, and prove the change did it. Two kinds
use this loop: **quality** (how often an agent answers the package's
questions correctly) and **speed** (how fast its queries run, how fresh their
data is, and what that costs). How to run each, step by step, is in the
workflows (`../workflows/*.md`); this file is the frame, the optimization
package and the production history.

## The steps

| # | Step | What it produces | Done when |
|---|---|---|---|
| 1 | **Objective** | The metric to move, limits on the others, the settings you may change, and the scope | It can be written as one number to improve plus limits, each with a value |
| 2 | **Ingest** | The data that measures each metric, per item and per thing you may change | Every metric has a source for every item, or the gap is named |
| 3 | **Model** | A Malloy model over that data whose measures are the step-1 metrics | Each metric is a measure you can query |
| 4 | **Simulate** | For each candidate change, a prediction of every metric | Each candidate has a prediction and says how it was made |
| 5 | **Strategy** | The candidates worth choosing between, with their trade-offs, shown to a person | A person can pick one without reading code |
| 6 | **Act** | The chosen change, as a draft or a branch a person lands | A person landed it, or rejected it |
| 7 | **Learn** | What happened, against what step 4 predicted | The gap is recorded and sent to the step it came from |

Any step can find that an earlier one is not done. Go back, and say why as a
plain question to the person ("'Fast' is not a number. Which queries, and
what p95?").

Run the cheap checks on every candidate and the costly ones on the best few:
estimate from data already ingested (free); ask the system without changing
anything (a dry run, a compile, a retrieval-only check); try it on a small or
local copy (minutes); try it for real. Record every prediction so step 7 can
compare it with the outcome.

| Step | Quality | Speed |
|---|---|---|
| 1 Objective | Pass rate on the holdout and test groups. Only model docs or package skills may change | Weighted p95 latency, a freshness limit, a cost limit. May change: which sources get a table, rollup grains, stored views and queries, storage, refresh |
| 2 Ingest | Production turns (`eval.py ingest`) and a judged sample (`eval.py judge-sample`); the set (`skill:eval-import`); each run's verdicts, transcripts, tool calls, cost | Production queries and table builds (`eval.py ingest`); a workload from them (`workload_from_logs.py`); a replay of each query's time and path report; prices |
| 3 Model | `history.malloy`; `skill:eval-diagnose` groups failures by cause and owner; `optimization.malloy` holds the eval runs | `history.malloy`: latency percentiles, serving and build cost, data age per table |
| 4 Simulate | Weak: an agent's behaviour decides. Cheap checks: rerun the failing cases plus a sample; check retrieval alone | Strong: the router is deterministic (`eval.py simulate`, `latency-concepts.md`) |
| 5 Strategy | Diagnosed causes as options, each with the cases it would fix and its risk | Options with latency, freshness and cost |
| 6 Act | The keep rule (`keep-rule.md`); a branch a person merges | The latency keep rule (`latency-concepts.md`); a person publishes |
| 7 Learn | `eval.py predict` before review, `eval.py outcomes` once published; `attempts.jsonl` | The same, with mean query time and share over `max_query_ms` |

The two kinds limit each other. A speed change must not change answers. A
quality change must not make the workload slower or stop a table serving.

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
record of every run, so every number has the rows behind it:

```
runs.run ──< answers (run_id, qid) >── questions.qid       the eval set and its goldens
              ├──< tool_calls   (run_id|qid)                each search and query, in order
              ├──< issues       (run_id|qid)                diagnosed causes, with an owner
              └─── answer_texts (run_id|qid)                answer, judge write-up, transcript (cut)
runs.run ──< timings (run_id, qid) ── replays (one per replay; saved against the first replay of the same queries)
options (simulation|option) ──< option_queries              forecast per query
touches (origin, qid, kind, name)                           what each eval question and workload query reaches
work_done                                                   one row of counts: what the loop did
```

Every number the app shows is a measure or dimension there
(`answers.pass_rate`, `dev_pass_rate`, `holdout_pass_rate`;
`replays.seconds_saved` and `usd_saved`, measured; `options.seconds_saved`
and `usd_saved`, forecast, `on_frontier`, `setpoint`). So a question can be
answered with no page: `run: replays -> best_change`, `run: options ->
named_setpoints`, `run: touches -> overlap`.

The app in `public/` computes nothing. Five tabs, each addressed by the URL
hash: Overview (the seven steps, four headline numbers, `work_done ->
totals`); Quality (score by run, working and holdout apart, down to one
answer); Questions (how the set was made, set against workload); Speed and
cost (every replay, each simulation's options on one chart, down to one
query); Every run.

Model 1 knows nothing about eval sets. Every table is a CSV under `data/` in
the columns `optimization_package.py` defines; a hosted run loads the same
CSVs into a managed database.

**Forecasts live beside what happened.** `prod_queries`, `prod_table_builds`
and `prod_judgments` have a `scenario` column: `actual` (or empty) for what
happened, or `<simulation>:<option>` for a forecast. `eval.py simulate ...
--to-history` writes each option's forecast as rows. Every view reads only
`actual` rows. The `scenarios` source reads both, and its view
`forecast_vs_actual` is step 7's comparison.

**Where the query and build history comes from.** Each row `ingest` takes is
one access record (a query) or one table a materialization run built:

- **A Publisher on this machine.** With the logs store (`GET
  /api/v0/environments` lists `logs`): `eval.py local-history --set <set>
  --publisher http://localhost:<port> --out <dir>`. A pull that overlaps an
  earlier one adds nothing twice. Without the store (an older release, or a
  server serve.py started, which turns it off), read the log:
  `--log <server root>/publisher.log`. A log line has no time of its own and
  can be lost after two rotations in one session; the store has neither
  problem. `--builds` adds each run's manifest from the running server.
- **A hosted deployment**: your host's own skill or CLI writes the same rows
  as JSONL, and `eval.py ingest --queries <file> --builds <file>` takes them:
  one JSON object a line, in the columns of `prod_queries` and
  `prod_table_builds` in `optimization_package.py`'s `TABLES`, with `engine`
  `warehouse` or `lake`. A host whose logs lack these fields gives a quality
  history but not a speed one.

What the host's log skill must write:

- **One turn per user message.** Fold a continuation into the message before it.
- **`kind`**: `build` for a turn that edited files or published (not judged),
  `question` otherwise.
- **`origin: draft`** for traffic against an unpublished edit.
- **Transcripts at tier T2** (`log_transcript.build_transcript`). T3 voids
  every production turn.
- **Clients with no session** (MCP connectors, API callers): group one user's
  calls to one package into a conversation, broken after 30 minutes of
  silence, and start a turn at each new `user_prompt`. A turn with no prompt
  is not judged.

Name the environments the loop itself queries in
`[optimization] exclude_environments`, or its eval runs are ingested as
production. Set `[optimization] production_environment` too: a package name
is unique only within an environment.

`history.malloy` answers: queries per version and what answered them
(`queries -> by_version`, `by_answer`); latency histograms (`latency_histogram`,
`latency_histogram_by_day`); percentiles per version
(`latency_by_version -> compare`); the workload by shape, weighted by runs a
day (`workload -> heaviest`, `by_source`); builds per version
(`builds -> by_version`).

## Production quality: judging a sample

A production turn has no golden, so the quality number comes from judging a
sample:

```bash
python3 eval.py ingest --set <set> --turns turns.jsonl --queries queries.jsonl --versions versions.jsonl
python3 eval.py judge-sample pick --set <set> --label prod-20261125    # draw unjudged question groups as a set
# a standalone question the set already has a verified golden for takes it;
# derive the rest (skill:eval-import), copy each group's golden to its other turns,
# then judge the logged answers:
python3 eval.py judge-sample share-keys --set <set> --label prod-20261125
python3 eval.py run --set <workdir>/judging/prod-20261125 --label prod-20261125 --rejudge
python3 eval.py diagnose --set <workdir>/judging/prod-20261125 --label prod-20261125
python3 eval.py judge-sample collect --set <set> --label prod-20261125   # refuses an undiagnosed wrong answer
```

- **Question groups, not turns.** Identical questions (case and spacing
  ignored; a follow-up only after the same earlier question) are one group
  with one golden, derived on the case marked `sourceFields.keyHere` and
  copied by `share-keys`. Up to `--per-group` turns (default 3) are judged
  against it. `collect` gives the group's other turns the verdict of a judged
  one (`sampled_because: carried`, `judged_turn`), so a question asked 45
  times weighs 45 in the rate.
- **User signals first.** A group whose next message corrected the answer
  (`correction`) or asked again (`asked_again`) is drawn first. The judge sees
  that next message as evidence, never as the verdict.
- **Earlier messages.** Each case carries up to three earlier user messages of
  its session, with an excerpt of each answer. The judge records which the
  question needs (`depends_on`).
- **Retrieval.** Where the golden lists `expectedEntities`, `collect` records
  the recall of what `get_context` returned (`retrieval_recall`).
- **`key_kind`** is the golden's kind, so the history model can report
  coverage and correct refusals (`unanswerable`).

Each verdict records its `basis`: `answer` (the log held the prose the person
saw) or `final_query` (the judge read the last query that succeeded and its
re-run rows). Model 1 groups every quality view by basis and never averages
the two.

## Improving from production

```bash
python3 eval.py build-set --set <set> --label prod-20261125   # a new set version
V=<optimization package>/sets/prod-20261125                    # build-set prints it
python3 eval.py routine --kind quality --mode improve --set $V
python3 eval.py routine --kind speed --mode improve --set $V --queries $V/workloads/prod-20261125.jsonl
```

`build-set` writes a new set version each time, in the optimization package
(`sets/<label>/`), never in the model's repository, because the set holds the
goldens. Every version shares one attempts file, so the improve step sees what
earlier versions tried. A version holds only questions with a golden, one per
group:

- **Failures**, up to half of `--questions` (default 100): groups judged wrong,
  including mixed ones, round-robin across failure codes. Tagged `failure` and
  `failure:<code>`.
- **Controls**: groups judged right every time, as many as the failures and at
  least `--min-controls`, round-robin across sources. Tagged `control`. Every
  edit is re-asked on every control, and breaking one blocks it.
- **Follow-ups** carry their earlier questions as `context.priorQuestions`,
  answered first in the same session; only the last is judged. A chain of
  more than three, or one through a build request, is left out and counted.

The workload is every production query that succeeded, counted.

Improve mode decides each edit as `R decide` does (`keep-rule.md`) and stops by
the loop's stop rules (`../scripts/boxes/loop_rules.py`): `--max-rejected`
dropped in a row (an undecided edit is not a drop), `--max-cost-usd`, or
`--max-edits`. It writes the pull request body beside the routine record
(`<workdir>/routines/<label>.pr.md`).

## Speed: what makes a "before" number wrong

- **The result cache.** `query-replay --cold` sends each timed call of a query
  answered live with a new always-true filter, so every call runs. Rows and
  bytes are unchanged. It is not sent to a query a table answers.
- **Time is not the bill.** BigQuery on demand bills bytes scanned. Set
  `usd_per_tib_scanned` and `simulate` prices each option by the bytes its
  live queries and builds read. Dollars are a limit (`max_usd_per_day`) and
  break ties. `max_staleness_hours` above a day means fewer than one build a
  day.
- **What a rollup can hold.** A sum, `count()`, a min, a max, a filtered one,
  and arithmetic over them; never an average or a distinct count outside the
  grain. `simulate` reads each measure from the model (`[model] repo`) and
  leaves out a query that uses one. Try a stored copy of the source next. A
  change to the model's shape (the materialization skill's
  `reference/workload.md`) comes last, shown to the person with its diff.

## Checking the speed guesses

`simulate` picks tables exactly; what it can get wrong is its inputs. After the
pick is built and replayed with simulation off:

```bash
python3 eval.py simulate --set <set> --check <sim> --against <replay of the built pick>
python3 eval.py simulate --set <set> --from <replay> --candidate <next pick> \
    --calibrate <workdir>/simulations/<sim>/check-<replay>.json
```

`--against` and `--calibrate` refuse a replay made under simulated
materialization. The check compares each query's time and each build's time
with what was measured, prints the router's reason for every query it routed
differently than predicted, keeps any field the router refused on a built
table as `refused_fields`, and ranks the three guesses (read time, which
queries a table answers, build time) by how far each moved the forecast.
`--calibrate` uses what it measured for the read and build times.

## Forecasting a table's speed

Which queries a table answers is close to exact. How fast is not, and a
forecast says how it was made (`method`) and how wide it is (`low_ms` to
`high_ms`):

- **Measured** (`simulate --measured <replay>`): a replay of the table, built
  on a draft version. Use the warm (fastest) call.
- **A small table** (at most `small_table_rows`, a million by default):
  `table_read_ms`, within `table_read_band`.
- **A larger stored copy, unmeasured**: its rows over
  `stored_scan_rows_per_second` (`stored_distinct_rows_per_second` for a
  distinct count), within 4 times either way. Both defaults come from one
  table on one environment; replace them with this target's own confirm
  replay.
- **Any other large table, unmeasured** (a large rollup, or a copy whose rows
  were not counted): its live time, no gain, with a band up to 30 times that.
  The solver does not pick it on a guess.

Count a candidate's rows before trusting "small" (`simulate --count-rows`). A
rollup whose count failed is never assumed small. A shape change's tables,
which `simulate` cannot propose, go in a JSON list (`--tables`), each
`{name, kind, source, rows}` plus:

- `answers`: the qids the change rewrote to read this table.
- `requires`: the tables it is built on. A rollup over a new stored source
  needs that source in the same option.
- `build_ms`, `build_bytes`: one build's cost.

Backtest a forecast before trusting it: simulate the option from the baseline
replay, build it on a draft, replay that, and run
`--check <sim> --against <replay> --option <name>`. It says how many table
reads landed inside their band.

**What a day costs, and what the tables saved**: `cost-model.md`. **The goal
and its limits**: `latency-concepts.md`. Under `objective = "weighted_ms"` or
`"p95_ms"` with prices set and no dollar limit, `simulate` also shows the
fastest option at 100%, 110% and 150% of today's cost (`max_cost_vs_baseline`),
and the cheapest.

**Model changes.** By default `simulate` picks only annotations on the model
as it is: a new source can change what the agent finds. A table that changes
the model (a `--tables` entry with `answers`, unless marked
`"model_change": false`, and `--answers`) is shown as its own option, never
picked unless `allow_model_changes = true`.

## Speed on hosted data

Which table to propose, and where, is `latency-concepts.md`. Publish the
candidate as its own package or version, wait for its build, and replay
against the hosted Publisher with `--publisher`, `--environment` and
`--package` (or `--target-version`). Set `EVAL_PUBLISHER_TOKEN` to a token for
that environment first (your host's own skill or CLI covers getting one); it
is sent as a bearer token and never printed. It is sent only over `https://`,
or over `http://` to this machine (`localhost`, `127.0.0.0/8`, `::1`): to any
other host over plain `http://` the run stops with an error naming the host,
because the token could be read on the way. Name the server with `https://`;
on a private network you trust, `EVAL_PUBLISHER_ALLOW_INSECURE_TOKEN=1` sends
it anyway. A live hosted query can move more
than the default band between two replays of an unchanged package: measure the
band first (`query-performance.md` section 2).

**Keeping the history in a managed database.** A managed database takes a
whole table at a time, so each export is every table, whole:

```bash
python3 eval.py history-export --set <set> --database history
```

It writes `<optimization package>/export-history/<table>.csv` for every table
(`manifest.json` names each and its rows), and a package to publish beside
them, `<optimization package>-hosted/`. Load each CSV into a database, publish
the package in the served package's environment (your host's own skill or CLI
covers this), and let only modelers read it: the tables hold verdicts,
production answers and the goldens (`sharing-runs.md`, "The store holds the
golden").

Before a change goes to review, `eval.py predict` writes down what it should
do; after it ships, `eval.py outcomes` checks. Compare the total too, not only
whether each outcome fell in its range: a wide range teaches nothing, and the
mean gap in model 2 shows a bias the ranges hide.

## Three things every loop must declare

- **Whether each candidate's effect is exact**, per change. A rollup that
  covers a query's grain answers it every time; a docs edit changes what an
  agent does and needs a trial.
- **A stand-in metric, when the real one has too little data**, and the
  condition that switches to the real one. Until then a person accepts on
  judgement, and the loop says so.
- **A control, and a version for the metric.** Compare against a control, or
  only the slice the change targets. When the metric's definition changes,
  give it a new version.

## Five more things a loop may need

- **A map from each change to the items it targets**, written at step 1.
  Acceptance and Learn read only the targeted items.
- **Trials that cannot be undone.** Lean on the cheaper checks, keep each
  change small, and say in step 5 which options can be taken back.
- **Learn on a schedule.** Record the date each prediction can be checked,
  and run step 7 then.
- **A measuring instrument nobody tunes.** The questions and queries are
  frozen within a metric version.
- **Limits that are not numbers** (a test suite, a review by a person). Step 6
  checks them, and an option that fails one is not offered.

## Rules that hold for every kind

- Never land your own change. The loop proposes; a person lands it.
- Measure the noise (a run against itself) before claiming a change beat it.
- Keep the golden away from the thing measured.
- Write every assumption down: prices, estimates, which items count.
