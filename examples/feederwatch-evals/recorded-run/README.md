<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A recorded optimize run on FeederWatch

One complete optimize run of the eval loop (`skills/eval-loop`) on the FeederWatch reference
model, recorded on 2026-12-09 and kept here so you can read it without running anything. It
covers:

1. traffic on the served model, and the logs it left;
2. quality measured, then an improve loop;
3. latency measured, then an improve loop;
4. the history app over all of it.

**These runs used the earlier 40-question set.** They answered 40 questions in three groups: 26
dev, 7 holdout and 7 test, and they made their keep decisions on that split. The set in
`../quality/` now has 75 questions: 50 working and 25 holdout. The runs were not rescored onto the
35 new questions, which they never answered, and they keep the decisions they recorded. What
changed is in "How the set changed after these runs", below.

Publisher never loads this folder by default. It is a worked example, not part of the runnable
set: the set in `../quality/` is still only questions and keys.

## Open it

`feederwatch-optimization/` is a package: the history app, its model, and the rows the run
recorded. It needs nothing but a running Publisher (0.22.1 or newer). No Python, no data
download, no second server.

```bash
# 1. Any Publisher you already run will do. If you have none:
npx @malloy-publisher/server@latest --port 4000

# 2. Give the recording its own environment, then load the package by its absolute path.
curl -s -X POST http://localhost:4000/api/v0/environments \
  -H 'content-type: application/json' -d '{"name":"recordings"}'
curl -s -X POST http://localhost:4000/api/v0/environments/recordings/packages \
  -H 'content-type: application/json' \
  -d "{\"name\":\"feederwatch-optimization\",\"location\":\"$(pwd)/examples/feederwatch-evals/recorded-run/feederwatch-optimization\"}"
```

Then open
`http://localhost:4000/environments/recordings/packages/feederwatch-optimization/index.html?target=feederwatch`.

The app shows this recording. Nothing in it runs again live, and every page says so at the top.

Each page below is that address plus the part after `#`.

| Label | What it is | Page |
|---|---|---|
| fw-baseline | baseline check: measurements `q-261209072412_6222e8-1a` and `-1b` | `#/run/261209072412_6222e8` |
| fw-improve | candidate check `-2a`, `-2b`, then reruns `-c1r1c1..3` (candidate) and `-c1r1b1..3` (base) | `#/candidate/261209072412_6222e8_c1` |
| fw-latency | live replay `l-261209092146_b6a14e-1`, the improve-latency run that proposed tables, and the confirm replay over the built tables, refused on 0.22.1 | `#/run/261209092146_b6a14e`, `#/candidate/261209092236_adcc6e_c1`, `#/run/261209160521_4cdd25`, `#/latency` |
| fw-latency-confirmed | the same tables plus one import, built and confirmed on released 0.22.2 | `#/run/261209190903_915bf2`, `#/candidate/261209190903_915bf2_c1` |
| avg-feeders | the question the model's README leaves in as a known gap | `#/question/feederwatch-avg-feeders-2023` |
| void run | the first attempt, voided by the key audit (below) | `#/run/261209065848_68f517` |

The app shows answer keys and answers to the person reading it. That is fine here: every key is
already in `../quality/`.

## What it was recorded on

- The model: `examples/feederwatch` at commit 42509b0da. Its tree hash is
  `3c83c24ef4d235bad0b9c8d267a1fd21516d97d2` (`git rev-parse 42509b0da:examples/feederwatch`).
  The model may have gained views since, so later numbers can differ.
- The set: `../quality` at the same commit, sealed for the run. Holdout and test keys were moved
  to a separate folder the conductor never opened.
- Publisher 0.22.1 through npx, on the ports in `../quality/eval.toml`. The confirmed latency run
  (section 3) used released 0.22.2, with the model server on spare ports 4911 and 4912. Data: the May 2024
  files, seasons 2020-21 to 2023-24, as local Parquet in DuckDB.
- Retrieval was semantic: an embedding key was set. Without one, `get_context` ranks lexically
  and some answers may differ.
- The answerer and the judge were both Sonnet, with 5 answers at a time.

## 1. Traffic and logs

`traffic/traffic.py` sent 103 REST queries, like a morning of use:

- a seven-tile dashboard, opened 12 times;
- a drill-down to the top species for five states;
- five one-off questions.

Three short analyst conversations also ran over MCP, at a cost of $0.53. Each asked one
question: which birds became more common in Pennsylvania, how many Ontario sites had cats, and
what share of checklists came from Canada.

`eval.py local-history` read the server's log (`traffic/queries.jsonl`): 109 queries, and 1
refused as a bad request. `workload_from_logs.py` turned the same log into the replay workload
(`traffic/workload.jsonl`): 18 distinct queries, 104 runs a day.

Two limits of a local log showed up here:

- **MCP queries have no text in the log.** The access record keeps their shape, not their
  text, so the agent conversations count as traffic but cannot be replayed. Only the REST
  queries are in the workload.
- **The log holds no question text.** So `sample-logs`, which adds asked questions to the set,
  cannot run locally. It is recorded as skipped (`no_question_text`).

## 2. Quality: measured, then an improve loop

The baseline check, two runs of all 40 questions, was VALID. The app shows each of the 40 as
working, as they were rescored after the run (below):

| | Right |
|---|---|
| Baseline run a | 37/40 (80-97%) |
| Baseline run b | 37/40 (80-97%) |
| Candidate run a | 38/40 (83-99%) |
| Candidate run b | 36/40 (77-96%) |

Ranges are 95% Wilson intervals. Every range overlaps, so the runs show no difference. Forty
questions is a regression check, not a reliability claim: at best, 40 of 40 shows at least
92.8% at 95% confidence.

**The planted gap did not fail.** `feederwatch-avg-feeders-2023` was a holdout question in these
runs; it is a working question in the 75-question set. It
passed every try. With semantic retrieval, a search for "average feeders per site" already
returns `sites.avg_feeders` first, and the joined `observations` path second. A holdout question
is never a target in any case: its key is the check that an edit generalizes.

**Diagnose found two dev failures**, both owned by the model:

- `feederwatch-richness-tx-all` passed some tries and failed others. No doc said which seasons
  the data holds.
- `feederwatch-states-count-2023` failed. `state_count` counts 65 codes, including `XX-`
  (location unknown) and `PM-` (Saint-Pierre and Miquelon). Its doc said only "distinct states
  and provinces", so most answers gave 63.

**One candidate**, `edits/quality-candidate-c1-rejected.diff`: a line saying which seasons the
data holds, and a `state_count` doc that names both codes. After one round of reruns:

- the Texas question went from 4 of 5 tries to 5 of 5;
- the states question went from 1 of 5 to 0 of 5;
- the net was 0, so the keep rule rejected it. The holdout held.

The judge also doubted the states question's key. The repair agent read the answers: 9 of 10
gave 63 and said that every code gives 65. It widened the rubric to accept a labelled 63 that
also states 65. The key's value stays 65, and the repair waits for a person's review.

The loop stopped after one candidate (`budget_reached`). The next try, written in the
candidate's note: the season line alone, then the `state_count` doc as its own small edit.

### A second run, on a flaw planted on purpose

**The flaw in this run was planted, for a demo.** Before run `261209191328_67b9e8`, the
`species_richness` doc in the model repo was rewritten to say that "how many species" means
distinct species codes, which also counts subspecies, hybrids and "sp." entries. That is false
for this model. The app shows the same warning on the run and on its candidates. The plant is
`edits/quality-planted-flaw.diff`.

- **Baseline** (planted model, every question, twice): 35/40 and 33/40.
- **Diagnose** grouped four failures on the species definition and blamed the model.
- **Candidate 1** made the richness doc name itself the answer to "how many species". On its
  focus questions it gained 2 and lost 2, net 0, and the judge doubted a key it lost.
  Rejected.
- **Candidate 2** put back the model's own line from before the plant
  (`edits/quality-candidate-c2-kept.diff`). Checked on every
  question: 37/40 twice. After two rounds of reruns, the
  target questions passed 10 of 10 tries, against 1 of 10 on the planted model. Dev went from
  49 of 61 tries to 62 of 64: gained 4, lost 1, net +3. The holdout held.
  The keep decision was made under the old split, where the 7 holdout questions did hold; the
  app now shows these runs rescored as one group.
- **Kept**, with a written reason. The one loss, `top-species-checklists-2023`, was a
  near_match in 2 of 8 tries, about how to name species in a ranking. The model allowed that
  reading before the plant too.

No confirm check was run. Candidate 2's own check already answered every question.

## 3. Latency: measured, then an improve loop

The live replay timed each of the 18 workload queries 3 times, cold, on local DuckDB. Each query
counts as often as it ran:

- p50 156 ms
- p95 2,116 ms
- 11.5% of runs over 1 second

`simulate` scored 15 options inside the default limits: data at most 24 hours old, and one hour
of builds a day. It picked `fastest`, `edits/latency-candidate-c1-predicted.diff`:

- `#(materialize)` on `checklists`;
- `#(rollup)` of `species_richness` at season, species and state;
- both with `freshness.window="24h"`.

Predicted after: p50 40 ms, p95 853 ms, none over 1 second, about 3 seconds of builds a day. The
dry run on the local server said both tables would serve.

| Query | Live | Predicted |
|---|---|---|
| checklists by country, with average species | 2,116 ms | 40 ms |
| checklists with at least 20 species | 657 ms | 40 ms |
| checklists by state, 2023 | 352 ms | 40 ms |
| species richness by state, 2023 | 219 ms | 40 ms |
| observations by season, four measures | 853 ms | 853 ms (its distinct counts fit no grain) |

Those were forecasts. The option also rolled up `birds_counted`. That measure is declared on
`observations_base`, which is not on the published surface, and the dry run showed that rollup
served no query, so it was dropped. One query (birds by season, 157 ms) stays live.

### Measured: the tables built, and one query broke

The forecast was then checked by building the tables. The data is local DuckDB, a direct
connection, so a local Publisher builds tables for real; only a table behind a proxy to a host
cannot be built here. Workflow run `261209160521_4cdd25` (`#/run/261209160521_4cdd25`):

1. The candidate branch was served on Publisher 0.22.1, simulation off, and built with
   `malloy-pub materialize --wait`. Both tables built and were served from: `checklists`,
   971,180 rows in 1,330 ms; the rollup, 19,756 rows in 245 ms. That is 1.6 s a refresh, inside
   the forecast's 3 s.
2. `R measure --confirm 261209092236_adcc6e_c1` replayed the workload as the baseline was
   replayed: cold, 3 repeats each. Three queries were answered from the `checklists` table.
3. The base model was then replayed on the same server, so the times compare like with like.

| | Baseline (overnight) | Base, replayed beside | Candidate | Forecast |
|---|---|---|---|---|
| p50 | 156 ms | 63 ms | 13 ms | 40 ms |
| p95 | 2,116 ms | 844 ms | 333 ms | 853 ms |
| Over 1 second | 11.5% | 0% | 0% | 0% |
| Each query once | 5,391 ms | 2,292 ms | 1,003 ms (17 of 18) | |

**The candidate was refused.** "Species richness by state, 2023", 12 runs a day, failed with
403 on the candidate. The rollup's served query re-reads the `where: VALID = 1` that
`observations` inherits from `observations_base`. Publisher 0.22.1 could not find where that
`where:` is declared from `index.malloy`, so it denied the query instead of answering it live.
This is a Publisher bug, not a fault in the edit. Its fix is in review as Publisher PR #2388.
Same answers is a hard rule, so the record says `answers_changed`. The other 17 queries
returned the same rows. The next run, below, avoids the 403 on a released Publisher.

**Against the forecast:**

- A query on the stored `checklists` copy took 4 to 7 ms. The simulator assumed 40 ms, its
  default read time for a table of under a million rows.
- The by-season query, which no table serves, took 333 ms against a forecast of 853 ms. The
  forecast reused the overnight live time. Replayed beside it, that query took 341 ms live.
- The same base model was 2.5 times faster in the afternoon than overnight (p95 2,116 ms and
  844 ms). So most of the gap between the overnight baseline and the candidate is the machine,
  not the tables. Against the base replayed beside it, the candidate cut p50 from 63 to 13 ms,
  p95 from 844 to 333 ms, and each query once from 2,206 to 1,003 ms over the 17 that answered.
- The dry run said both tables would serve. It does not run the workload over a built table,
  so it could not see the 403.

### Confirmed on released 0.22.2, with the base file imported

Workflow run `261209190903_915bf2` (`#/run/261209190903_915bf2`), no model spend. The candidate
is the same two tables plus one line in the model's `index.malloy`
(`edits/latency-candidate-c1-confirmed.diff` has the whole change):

```malloy
import "observations_base.malloy"
```

The import is what avoids the 403. With it, Publisher can find where `observations_base`
declares the `where:` that `observations` inherits, so the rollup's query is answered from the
rollup. The import is not exported: the package still lists only `observations`, `checklists`,
`species` and `sites`, in one model file. No Publisher fix is needed for it.

1. The simulator ran again from the overnight replay, now with the read times measured last
   time. It chose the same tables. The dry run said both would serve.
2. Publisher 0.22.2 built both: 2,476 ms.
3. The confirm replay: 18 queries, 0 errors, every query's rows unchanged. The `checklists`
   copy answered 3 queries and the rollup 1, including "species richness by state, 2023"
   (219 ms overnight, 7 ms here).
4. The base model was replayed right after, on the same server, all 18 live.

Each query counted as often as it ran:

| | Base, replayed beside | Candidate |
|---|---|---|
| p50 | 98 ms | 11 ms |
| p95 | 1,849 ms | 400 ms |
| Over 1 second | 11.5% | 0% |
| Each query once | 3,781 ms | 1,344 ms |

The app compares this change with that base replay, so its numbers are like for like. The
change is `confirmed`: a person can now publish it.

Two notes on the first confirm's record. The app's latency chart shows each candidate as a pair:
the base replayed beside it, then the candidate, on the same server. The overnight baseline ran in
another server session, so the chart shows it as a separate note and compares it with nothing.
The run's last step reads
stopped, `key_audit_failed`: `R end` ran before the conducting agent's transcript held its mark.
The audit, run on that transcript afterwards, found 0 reads of a held-out key.

## 4. The history app

`history_model.py` wrote the app into the history package, and wrote it again after the confirm replay. That rebuild counts an answer Publisher reports as `database` or `extract` as one from a stored table. Before it, the app counted only `storage`, so it showed no confirm from a current server. Every view the workflow lists
ran on the working copy. It was rebuilt again after the confirmed latency run, and again after
the 88-question improve run, which it now opens on.
Every view the workflow lists then ran on this committed copy, loaded into a plain 0.22.1
server as above, and all answered. The page itself was not opened in a browser for
this recording.

## How the set changed after these runs

The set was split on 2026-11-30 into 26 dev, 7 holdout and 7 test questions, and these runs used
that split. It then changed twice.

**First, one group (2026-12-09).** Groups of 7 cannot measure anything, so each question was
tagged with the patterns it exercises and a family (the template it was written from), and all
40 became working questions. The recorded runs were rescored to match, from the answers and
verdicts they stored; no question was asked again.

- **Changed:** each stored answer's split, each check's pass rate per split, the set's members
  and sizes, and a new revision of every question with its tags.
- **Not changed:** the answers, verdicts and judges' reasons, and every keep decision. Those
  decisions used the old split, and their stored evidence still names it: the "Dev went from
  49 of 61 tries" above and the decision rows count the 26 dev questions, and "holdout held"
  checked the 7 holdout questions.

**Then, 75 questions in two groups (2026-12-09).** The set audit found `max` and `place-count`
on one question each, and other patterns thin. 35 questions were added, aimed at those patterns
and at three new ones: a season filter through the site join, subspecies, and the dates the
data covers. The 75 were split by family into 50 working and 25 holdout, so a demo can show
that an edit the loop learned on working questions carries over to holdout questions it never
read (`../quality/README.md`).

The recorded runs were not changed for this. Their answers, splits and decisions stay as the
first change left them, because they never answered the new questions. The app's "What it is
measured on" shows the newest set audit: "75 questions: 50 working, 25 holdout", and says the
recorded runs answered the earlier 40-question set. Its questions table lists the 40 the runs
answered.

**A baseline on the 75 questions (2026-12-10).** Workflow run `261210015512_ab8149`
(measure-quality) answered all 75 twice, with semantic search: 70 of 75 right on each run
(working 46 and 47 of 50, holdout 24 and 23 of 25). Four questions changed result between the
runs. A judge check then judged every answer of run b three times: none of the 73 verdicts the
judge was sure of changed, and 2 answers got split verdicts (`mallard-2022` and
`top-species-checklists-2023`). Three keys were repaired after it (`../quality/README.md`,
"Keys revised"), and 13 working questions were added for the next run, which makes 88. The
step ended `stopped`, `key_read`: the key audit read the conducting agent's transcript and
found five commands that named the `held-out/` folder. Four were text that only mentions it (a
folder listing and three script edits); one opened the folder's case file to compare two
copies, printing only which fields differed. All five came after both runs were answered and
judged. The audit voids the run anyway, by design, and that stands.

**An improve run on the 88 questions, stopped after its baseline (2026-12-10).** Workflow run
`261210031227_f3f821` (improve-quality) answered all 88 twice on the unedited model, with
semantic search. The app opens on this run.

- Run a: 80 of 88 right (working 56 of 63, holdout 24 of 25).
- Run b: 77 of 88 right (working 55 of 63, holdout 22 of 25).
- Seven questions changed result between the runs. The flip classifier marked one of them, a
  holdout question, as a failed run. That makes the check INVALID: it measures the harness,
  not the model.
- The workflow says to measure an INVALID check again. A second check, plus the judge check
  the workflow needs before any candidate, would have passed the run's spending cap. So the run
  stopped there (`budget_reached`). No judge check, diagnosis or candidate ran, and the model
  was not edited.
- The key audit found no read of a held-out key.

**The same run, continued: the check recovered, then one candidate, void (2026-12-10).** The
failed run was not a failed run. Both runs of `places-1000-2021` had finished and been judged;
the flip classifier's agent had called it a failed run on its own. The harness now reads a
failed run only from the run's record. `R check --recover` found no answer to answer again and
took the same two runs again as check 2, which was VALID: 80 and 77 of 88 (working 56 and 55 of
63, holdout 24 and 22 of 25). No answer was answered a second time, so none is marked recovered.

- Judge check of run b: 0 of 86 sure verdicts changed; 1 split (`top-species-birds-2023`).
- The seven flips, sorted: no wrong key; one rubric the judge grades inconsistently
  (`top-species-birds-2023`, left for the repair agent); three readings the model leaves open
  (`foxspa-top-places-2022`, `top-species-checklists-2023`, `yerwar-by-season`); one slip
  (`species-10k-checklists-2023`, a count read off by eye); two holdout questions, not
  diagnosed.
- Diagnose: the largest model cluster was six species questions answered by filtering on the
  species name or code, which misses a species' subspecies groups and domestic types (Mallard
  has a "Mallard (Domestic type)" code; Yellow-rumped Warbler has four codes).
- Candidate 1 (`edits/quality-88-c1-void.diff`): three docs in `species.malloy` that point a
  species total at `species_level_code`. Targets `mallard-2022`, `top-species-checklists-2023`
  and `yerwar-by-season` passed 2 of 6 tries before and 6 of 6 with the edit. Its focus check
  (47 questions) was VALID: 44 and 45 of 47, holdout 21 and 22 of 22.
- `R decide` refused it. The key audit found the conductor had read run `events.jsonl` files in
  the same session, first while finding why the holdout flip was called a failed run. Those
  files hold the judge's notes on each answer, which can quote its key. The audit voids the run's
  candidates by design, and that stands: the edit is recorded as void, not kept, and the model
  was not changed. Rerun it from a fresh session that never opens a run's events.

## What it cost

About $226 of model spend:

| Part | Cost |
|---|---|
| Traffic conversations | $0.53 |
| The voided first attempt: four runs, judge check, diagnose | about $36 (the judge check prints no cost: about $8, estimated) |
| The run recorded above: four runs, diagnose, six reruns | $29.38 |
| The repair agent | not measured, about $1 |
| The planted-flaw run: six full runs, two diagnoses, judge check, twelve reruns | $39.91 (plus the judge check: about $8, estimated) |
| The 75-question baseline: two runs, diagnose, judge check, three repairs | $43.25 (runs $25.18, diagnose $3.01, judge check $14.92, repair rejudging $0.14) |
| The 88-question improve run: two runs, then stopped | $29.40 |
| The same run, continued: judge check, diagnose, candidate 1's two runs | $37.92 (judge check $17.51, diagnose $4.80, runs $15.61; flip triage not printed, about $1.50) |

The conducting agents' own model use is not in these figures.

## The voided first attempt

The first improve-quality run (`261209065848_68f517`) measured the same baseline, 37/40 twice,
and tried a `state_count` doc edit. Then `R decide` refused: the key audit found reads of
held-out keys in the conductor's own transcript, which voids every candidate of that run.

- Two hits were false positives. Text the conductor wrote named the places, once in a note
  appended with a heredoc and once in a commit message. Neither read anything.
- One hit was real by the rules: a script that summed cost opened the stored answer rows, which
  hold every split's keys.

So the loop was run again from a fresh agent session. That second run is the one in the tables
above. The voided run stays in the record, shown as void.

## Left out, and why

- **Rows and size of the built tables.** The app's "What was built" table says "not recorded" for
  both. Neither build's manifest reported them, and the recorder did not yet read the table
  afterwards. It does now: after a replay, it reads each built table's rows and bytes from
  Publisher's table stats route. The two recorded builds could not be filled in later: no
  DuckDB file under the run's folder holds either table (the model server's `publisher.db` has
  none, and the package folder has no database file), so they did not outlive the servers.

- **Transcripts** (the `message` table, 14 MB). The app's per-answer transcript block is empty
  here. Verdicts, final queries, answers, judges' reasons and search results are all kept.
- **The truth model and the data.** They need about 100 MB of Parquet, which is never
  committed (`../../feederwatch/scripts/fetch.sh`).
- **Per-question transcripts and server roots** in the run folders. `runs/<workflow id>/` keeps
  each workflow run's own record, one folder per run named in this README, the 75-question
  baseline `261210015512_ab8149` included. Before 2026-12-10 this line said so while only the
  newest run's folder was in git; `../.gitignore` now lets `recorded-run/runs/` in. Each keeps
  `run.json`, `summary.json`, `events.jsonl`, the diagnoses, latency results and rows, notes, key audits, acceptance files, and the loop's final state
  (`R-state.json`). Home paths are written as `~`. The `artifacts/` folders (one transcript per
  question, about 4 MB a run) and the server roots (134 MB) are left out.

The package is about 13 MB and `runs/` about 11 MB, mostly search results per answer
(`rows/search_hit`) and each answer's events.
