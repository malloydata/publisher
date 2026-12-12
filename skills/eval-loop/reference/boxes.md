# The seven boxes

Both loops (quality and latency) are one chain of seven steps, called boxes.
Each box takes stored values in and gives one stored value out. The code is
in `scripts/boxes/`, one small module per box, and `scripts/box.py` runs them
one at a time. This page is for whoever adds the next instrument.

## The four instruments

An instrument is one way to Measure and Score. Each loop has a quick one and
a full one. Pin, Compare, Decide and the record are the same for all four.

| Instrument | Loop | Measure | Score | Keep rule | Reuses |
| --- | --- | --- | --- | --- | --- |
| search check | quality, quick | one `get_context` per item (`measure_search.py`) | needs found, by rule (`score_search.py`) | `decide.SEARCH_RULE` | `retrieval_replay.py`'s request and scoring |
| answer run | quality, full | reads a run `run_baseline.py` finished (`measure_answer.py`) | the judge's saved replies (`score_answer.py`) | `decide.answer_rule()`, accept.py's | `run_baseline`'s rebuild and judge code, `accept.py`'s rule |
| simulation | latency, quick | none: reads the base replay's Measurement | `simulate.score` over a Candidate's tables (`score_simulation.py`) | `decide.simulation_rule()` | `simulate.py`'s forecast |
| replay | latency, full | times each query (`measure_replay.py`) | each answer against the base's rows (`score_replay.py`) | `decide.replay_rule()`, `confirm_outcome`'s | `query_replay.py`'s timing and answer check |

Each instrument is declared once, as `SPEC` in its Score module (see
"Adding an instrument"). Every instrument's verdicts go to one `verdict`
table: the status, the score, the flags (`doubted`), the item's two hashes,
and the rest of the verdict as JSON.

## The chain

| Box | In | Out | Module |
| --- | --- | --- | --- |
| Pin | the set folder, the served model | a Workload and a Subject (and the model's fields) | `pin.py` |
| Measure | the Workload's items (no goldens), a Subject | a Measurement | `measure_<instrument>.py` |
| Score | a Measurement and the Goldens | a Scorecard | `score_<instrument>.py` |
| Diagnose | a Scorecard (its Measurement, its Subject's fields) | Findings | `diagnose_<instrument>.py` |
| Propose | Findings, the model | a Candidate | not built |
| Compare | two Scorecards | a Comparison | `compare.py` |
| Decide | a Comparison and a keep rule | a Decision | `decide.py` |

Under them is the record (`store.py`): every value is written as rows in
`record.py`'s format, with its id and the ids of what it came from, and read
back by id.

## The words

`values.py` is the one definition of each.

- **Workload**: what is measured. The set's items with every golden field left
  out. Each item has two hashes: `item_sha`, over what Measure reads (the
  item as it is), and `golden_sha`, over everything else on the case, which only
  Score reads. `items_version` hashes every item_sha and `goldens_version` every
  golden_sha. Its id is made from the items alone, so a golden repair keeps the
  Workload and every Measurement of it. `version` is still the set's content
  hash (`ledger.dataset_sha`). An item may carry `context.priorQuestions`, the
  earlier questions a follow-up depends on; it is not a golden.
- **Golden**: the answer for each item. For the search check, each target's
  `expectedEntities`, the case's own, and its `coverage`.
- **Subject**: what it is measured on. The served package's content hash
  (`sourceContentSha`), the server, and how the server searches (`semantic`
  or `lexical`). Pin also records what it takes to serve it again: the model
  repository, its commit, and when the tree was dirty the uncommitted change
  and the names of untracked files. These are not part of its id. Pin also stores the served model's fields beside it
  (`subject_field`): each field's source, name and kind, whether it has its
  own `#(doc)`, and whether it is tagged `#(index)`.
- **Measurement**: what came back when one instrument ran the workload on a
  subject, per item, with how long it took. No verdicts. Its `settings` say
  how it was run: the search check's timeout and scope; the answer run's
  answerer, turns, effort and run; the replay's repeats, cold, timeout, rows
  kept and row-hash digits. A Measurement that finishes an unfinished one
  names it in `finishes`.
- **Scorer**: how a Scorecard's verdicts were made. The search check's status
  rule and the delivery routes it credits (`exact`, `alias` for a sibling
  source, `in_docs` for a name in a description). The answer run's judge
  model, version and prompt hashes as the run pinned them, its votes, how
  saved votes are tallied (`majority` or `first`), whether the `mustNotUse`
  veto applies, and that a saved code-scorer verdict is read. The replay's
  float tolerance and touched sources. The simulation's method, whether it
  was calibrated, and the objective's constants whole. Each Score module's
  `scorer()` reads these from where its engine holds them.
- **Scorecard**: a verdict per item and the totals. It also carries its
  statuses in order, best first, so Compare can rank them without knowing
  the instrument. It names its Scorer, which is part of its id, so one
  Measurement scored two ways gives two Scorecards. It records the
  workload's items and goldens versions as Score read them, and each verdict
  carries its item's two hashes. A Scorecard with no Measurement of its own (the
  simulation's) names the Candidate it scores in `candidate_id`.
- **Finding**: items that miss or are shaky on one needed field for one
  cause, with eval-diagnose's code and owner, what each search returned
  instead, and what the record can tell about the field.
- **Candidate**: one change to the model: its diff, the items it aims at,
  and the subject it applies to. A latency Candidate holds the stored tables
  it adds in `tables`.
- **Comparison**: two scorecards paired item by item: each item gained,
  lost, the same, undecided, or set aside (its item or golden changed between
  the sides), and the totals side by side. A pooled one
  (several scorecards a side) lists them in `base_scorecard_ids` and
  `candidate_scorecard_ids`.
- **Decision**: kept, dropped or undecided, the rule, and the reason.
- **Agreement**: how far two Scorecards of the same items agree, where the
  scorer or the instrument differs. It decides nothing.

A value's id is a hash of its content and of its parents' ids. Equal content
from equal parents gets the same id: pinning an unchanged model twice gives
the same Subject.

## The four rules

1. One value in, one value out. A box reads its input and nothing else.
2. One job. Measure never scores. Score never changes a golden. Compare never
   decides. Decide reads only the comparison.
3. Goldens are read only in Score. The model is changed only in Propose. No box
   changes the workload.
4. Only Measure and Score have code per instrument. Pin, Compare, Decide and
   the record are the same for every instrument.

## Who does each step: an agent or a script

An agent does a step that needs judgement: what a question means, whether an answer is right, why it
failed, what edit fixes it. A script does a step whose answer follows from stored data by a rule. When a
step changes the model's code, an agent makes the change and a script checks it. This is what runs today.

| Step | What it does | Done by | Why |
| --- | --- | --- | --- |
| Collect | Sort logged texts into questions and the rest (labels, instructions, discovery, follow-ups) | Script, by regular expressions (`collect_rules.kind_of`) | A first pass. A person or the conductor reviews what was set aside in `set_aside.jsonl` and adds one back with `sample_logs.py add-back`. |
| Collect | Merge near-duplicates; drop a question the set already covers | Script, by word overlap (`collect_rules.near_duplicate`) | A first pass. A false match drops a real question without a trace. |
| Collect | Sample size, window, draw, group (working, holdout, test), set audit | Script (`collect_rules`, `set_audit.py`) | Rules over stored data. |
| Golden | Derive a golden: query, value, second query | Agent (`derive_keys.py`, or the importer by hand) | What a question means is judgement. |
| Golden | Promote a golden to verified when its two queries return the same rows | Script (`verify_goldens.py --promote`, `golden_rules.rows_agree`) | Row comparison. Both queries come from one agent, so they agree with each other, not with an independent reading. |
| Golden | What search must find (`expectedEntities`) | Agent writes it; script checks it against the compiled model (`check_findable`, `run_baseline.expected_entity_lint`) | The agent types what the golden query already names. |
| Golden | Search targets (`searchTargets`) | Agent (the importer); or a script copies one blind run's searches (`targets_from_run.py`) | How a question splits into searches is judgement. The copy is a replay fixture only. |
| Golden | Re-derive values, find drift, check rubric numbers and names | Script (`verify_goldens.py`) | Row and text checks. |
| Golden | Check a figure quoted in a prose golden | Agent, when asked (`eval.py verify --verify-figures`, the figure model) | The figure carries no query, so something must read the prose. |
| Golden | Can the model express the answer (coverage) | Agent (`check_coverage.py`) | Judgement over the model text. |
| Golden | Repair a doubted golden | Agent (the repair agent); script checks the derivations agree (`R repair`) | Judgement, then a row comparison. |
| Pin | Pins, readiness, staleness, hashes | Script (`pin.py`, `pin_rules`) | Facts. |
| Measure | Answer each question | Agent (the blind answerer, `run_baseline.py`) | It is what is under test. |
| Measure | Voids, contamination, re-running the final query, retries, timing | Script (`measure_rules`, `check_contamination.py`, `measure_replay.py`) | Facts about the attempt. |
| Score | A golden of a few plain numbers | Script (`run_baseline.code_score`): it can only pass; a miss goes to the judge | Number comparison. |
| Score | Every other answer | Agent (the judge, with votes) | Judgement. |
| Score | Ask two more judges when a fail's reason reads as agreement | Script, by six fixed phrases (`score_answer.contradicts`, `score_rules.rejudge_reason`); the majority decides | The phrases only choose who is asked again. |
| Score | Pass, fail or neither; pass rate; what search delivered; the mustNotUse veto; replay rows; simulation | Script (`score_rules`, `check_must_not_use.py`, `score_replay`, `score_simulation`) | Rules over stored verdicts and rows. |
| Score | Check the judge | Script runs the fixtures and re-judging (`check_judge.py`); the judge is an agent | |
| Diagnose | Why one answer failed | Agent per failure (`diagnose.py`); script checks its codes and owner (`diagnose_rules`) | Judgement. |
| Diagnose | Group failures by cause | Agent (the cluster agent); script checks each failure is in one group (`diagnose_rules.check_groups`). `cluster_failures.py` also groups by rule, when run by hand. | Judgement. |
| Diagnose | Search-check and latency findings | Script (`diagnose_search.py`, `perf_findings.py`) | Causes read off stored data. |
| Diagnose | Why an answer flipped between two runs | Script for "the run failed" (`diagnose_rules.failed_run`); agent for the rest (`flip_triage.py`) | Which reading an answer took is judgement; a failed run is a fact. |
| Propose | Edit the model or a package skill for quality | Agent (the conductor, or `eval.py improve`); script checks the candidate (`propose_rules.check_candidate`) | An edit is judgement. |
| Propose | Choose which stored tables to try | Script (`simulate.py`) | A forecast from timings and sizes. |
| Propose | Write the stored-table annotation into the model | Agent, which then loads the package without building (`eval.py simulate --candidate`) and fixes what it names; `R candidate --option` checks only that the option exists. `propose_rules.option_mismatch` compares the tables the edit declares with the option's kind, source and grain; R does not call it yet | An edit to model code. |
| Compare | Pair, pool, set aside, stable pass, regression | Script (`compare.py`, `compare_rules`) | Rules. |
| Decide | Keep, drop or undecided | Script (`keep_answer.py`, `decide_rules`) | Rules. |
| Decide | The written reason the keep rule sometimes asks for | Agent or person (`R decide --explain`); script checks only its length | A judgement on a trade. |
| The loop | Which finding to act on next | Agent (the conductor) | Judgement. |
| The loop | When to stop | Script (`loop_rules`, the budget in `optimize.py`); the conductor may also stop | Rules. |
| The report | Tables, case matrix, recall numbers, history app | Script (`eval.py package`, `eval.py history`) | Computed. |
| The report | The written summary and "What to do next" | Agent (skill:eval-report) | Writing; the next-step table is a fixed list the writer applies by hand. |

## The search check, the first instrument

Measure sends one `get_context` per item, as `retrieval_replay.py` does: the
request, the call and its event were moved into `boxes/measure_search.py`,
and that script now calls them there. It refuses an item that carries a golden.

Score uses the skill's own scoring (`retrieval_replay.score`,
`search_rows.needs`) and gives each item a status: `ready` (every needed
field returned under its exact id, and every target's first hit is needed),
`shaky` (all returned, but some only under a sibling source or in a
description, or a first hit was wrong), `miss` (a needed field did not come
back), or `undecided` (the request failed, or there is no golden). An
undecided item still counts in `items`. The total `recall_exact` is the
search-only run's own number.

The keep rule is `decide.SEARCH_RULE`, written as data: every item is judged on
both sides or neither (else the decision is undecided); no aimed item got
worse and at least one improved, as Compare moved them (with none named,
exact recall rises); no `ready` or `shaky` item becomes a `miss`; and exact
recall does not fall. An aimed item that stays the same, because it needs a
second field the candidate did not address, does not block a real gain.

```
python3 box.py pin       --set <set> --record <dir>
python3 box.py measure   --instrument search --record <dir> --workload <id> --subject <id>
python3 box.py score     --set <set> --record <dir> --measurement <id>
python3 box.py candidate --record <dir> --subject <base subject> --diff <file> --aim <qid>
python3 box.py compare   --record <dir> --base <scorecard> --candidate <scorecard>
python3 box.py decide    --record <dir> --comparison <id> --candidate <id>
python3 box.py pin       --set <set> --record <dir> --check <workload id>
python3 box.py diagnose  --record <dir> --scorecard <id>
python3 box.py loop      --record <dir> --base <scorecard>
python3 box.py report    --record <dir> --base <scorecard> --json recommendations.json
python3 box.py score     --set <set> --record <dir> --measurement <id> --credits exact
python3 box.py agree     --record <dir> --a <scorecard> --b <scorecard>
python3 box.py redo      --record <dir> --scorecard <id> --credits exact
python3 box.py subject   --record <dir> --subject <id> --diff-out change.diff
python3 box.py measure   --instrument search --record <dir> --workload <id> --subject <id> --finish <id>
```

## The search loop

`boxes/diagnose_search.py` reads a Scorecard and its stored Measurement, and
makes no call. For each `miss` or `shaky` item it names each cause in Score's
words, one cause per needed field, and groups the items that share a needed
field and a cause into one Finding:

| Cause | Code | Owner |
| --- | --- | --- |
| not returned | NOT-RETURNED | model |
| never asked (the workload sends no search of its kind) | NEVER-ASKED | agent-skill when the searches are an answer run's; dataset when the set's |
| only under a sibling source | AMBIGUOUS | model |
| only named in a description | NOT-RETURNED | model |
| first hit not needed (the field came back, with no other cause) | LOW-RANK | model |
| a not-found target returned something | none fits | model |

Per item it gives the searches that could return the field, the first three
hits of each, and the same field on another source. About the field itself:
whether it is published, known only as yes (some search in the Measurement
returned it); and from the fields Pin stored for the Subject, whether it has
its own `#(doc)` and whether it is tagged `#(index)`. A doc it inherits from
a field it aliases, or a column description from the database, is not in
those annotations, so "no" means no description of its own. A Subject pinned
before Pin kept the fields says "unknown".

`boxes/search_loop.py` is the loop's accounting, as the owner decided it:

- up to 10 candidates tried, stopping early at three dropped in a row;
- `ready` or `shaky` is found;
- the paid answer check comes only after a real gain: the found share of
  working items (not held out) rose by at least 5 points and 2 items, with
  none lost. It comes as soon as the gain is reached;
- what is still missed is reported for a person.

It reads the Decisions made on one base in order and follows each kept
candidate. It decides nothing about a candidate. The four numbers are
settings (`box.py loop --max-candidates --dropped-in-a-row --gain-points
--gain-items`). `box.py report` prints what the loop tried and the Findings
still open, and `--json` writes the same as `recommendations.json`.

**In the standard loop.** An improve-quality run runs this loop with `R
measure --search` (`workflows/improve-quality.md`, step 2). With no open
candidate it measures the base: each question sends the searches the blind
answerer sent in the base check's runs (`chain.searched_workload`), or the
set's own `searchTargets` when those runs hold none for it. With one open, it
measures the served edit with the same searches, compares it with the loop's
current Scorecard and decides it by `decide.SEARCH_RULE`. A candidate dropped
there gets no answer run. One kept is screened, as by `focus`: the confirm
check of the kept edits is its answer check, and after that check the
searches are taken again from its runs. R stores each value with its run's
id, and a search decision's `candidate_id` is R's candidate.

Box rows are not quality or latency numbers: the history pages read only R's measurements, and a box
candidate shows there only once R has measured it. The boxes' own sources are `search_scorecards`,
`search_comparisons`, `findings`, `search_needs`, `verdicts`, `scorers`, `agreements`, `agreement_items`
and `subject_fields`.

## The answer run, the quality loop's full instrument

A blind agent answers each question and a judge compares the answer with the
golden. Each question is tried several times a side, because its verdict varies
from try to try.

Measure (`boxes/measure_answer.py`) reads a run `run_baseline.py` finished:
each item's saved transcript, through that script's own `--rebuild` path
(`capture_answerer`, `derive_attempt`), so it calls no model. Per item it
records the question and the answerer's settings, and what the agent did: its
answer text, its queries and final query, the rows that query returned, its
tool calls, time, cost and any error. It refuses a run whose recorded model
is not the subject's. It does not run the answerer: that is still
`run_baseline.py`, whose answering is tied to its run folder, its server
checks, its recovery of voided cases and its cost cap.

Score (`boxes/score_answer.py`) settles each verdict with the answer run's
own code: `run_judge` (its gates, the rule-based scorer, the saved judge
replies) and `settle_verdict` (the `mustNotUse` veto, the golden status the case
declares, the void of a contaminated attempt). It reads saved replies only.
The status is `record.answer_outcome`'s: `pass`, `near`, `fail`, or
`undecided` when there is no verdict. A doubted golden is flagged on the verdict
(`doubted`) and still counted. Totals: the pass rate over the judged working
items and over the judged held-out items.

Compare pools the tries (`compare.pool`): several scorecards a side, each
side of one subject. Each item carries, per side, how many tries were judged,
how many passed, how many scorecards held it, and whether any doubted its
golden. The search check still uses `compare.compare`, unchanged.

The keep rule is accept.py's (`boxes/keep_answer.py`, called by both). It is stated in
`reference/keep-rule.md`. `decide.answer_rule()` adds two conditions: a doubted golden must not decide it,
and when the rule asks for a written reason, Decide is undecided until `--explanation` gives one. Pass
`--final` when no more reruns are allowed.

```
python3 box.py measure --instrument answer --record <dir> --workload <id> --subject <id> --run <run>
python3 box.py score   --set <set> --record <dir> --measurement <id>
python3 box.py compare --record <dir> --base <sc> --base <sc> ... --candidate <sc> --candidate <sc> ...
python3 box.py decide  --record <dir> --comparison <id> --candidate <id> [--final] [--explanation "..."]
```

Decide's lost items include held-out ones, where accept's `lost` counts working questions only.
`boxes/referee_answer_test.py` runs both paths over one fixture and names each difference.

## The replay and the simulation, the latency instruments

The query set is a `workload.jsonl`. `box.py pin --queries` reads it with the
replay's own reader (`query_replay.workload`) into a Workload whose version is
the file's hash (`workloadSha`), and pins a Subject with no search mode: a
replay does not search (`boxes/pin_replay.py`).

**The replay, the full instrument.** Measure (`boxes/measure_replay.py`) times
each query: a warm-up, then `--repeats` timed calls, and counts each source
it read. The timing is `query_replay.py`'s own: it was moved into this
module, and that script now imports it. Each item keeps the replay's row
whole: times, the median, a hash of the rows, the first 500 rows, and what
answered it.

The Golden for a query is the rows it returned on the base model, and its
source is the base replay's own Measurement (`score --goldens-from <base
measurement>`). Score (`boxes/score_replay.py`) checks each answer against
its golden row with the replay's own comparison (`answer`, moved out of
`query_replay.compare`, which now calls it). Statuses, best first: `same`,
`unstable`, `data_moved`, `unverifiable`, `changed`, `failed`, `missing`, and
`undecided` when there is no golden (the base query failed, or the text is not
the golden's). A verdict's score is minus its median time in ms, for a query
whose answer held and whose time is its own. The total `weighted_ms` is the
replay's own (`query_replay.summarize`).

The keep rule is `decide.replay_rule(band, min_delta_ms)`. It is stated, with the band and the floor, in
`reference/latency-concepts.md` "The keep rule". `decide --latency-band` and `--min-delta-ms` set them.

**The simulation, the quick instrument.** It builds nothing and runs no query,
so it has no Measure of its own: Score (`boxes/score_simulation.py`) reads the
base replay's Measurement and asks `simulate.score` what a Candidate's stored
tables would do. A Candidate is a simulate option (`candidate --options
<options.json> --option <name>`), its tables in `tables`; With no candidate,
the same forecast with no table is the baseline. Statuses: `stored`, `live`,
`fails`, and `undecided` for a query the base replay did not time. The score
is minus the predicted time. The keep rule is `decide.simulation_rule(band, min_delta_ms)`: the aimed queries would be stored, none is
predicted slower than today beyond the band and floor, and the builds and cost fit the set's
`[performance]` budget. `decide --latency-band` and `--min-delta-ms` set the band and floor.

```
python3 box.py pin       --queries <workload.jsonl> --record <dir> --publisher <url> --environment <env> --package <pkg>
python3 box.py measure   --instrument replay --record <dir> --workload <id> --subject <id>
python3 box.py score     --record <dir> --measurement <base> --goldens-from <base>
python3 box.py score     --record <dir> --measurement <after> --goldens-from <base>
python3 box.py score     --instrument simulation --record <dir> --measurement <base> [--candidate <id>]
```

## How each box was run

A Measurement carries its `settings`, and a Scorecard names its Scorer
(both in "The words"). Scorers are stored in the `scorer` table. Two
settings can be chosen at score time: `--credits` for the search check (a
route left out reads as not returned, so a need delivered only that way is
a miss), and `--tally` and `--no-veto` for the answer run, which only re-read
the saved judge replies. The defaults score as before.

## Items and goldens

Pin hashes each item twice (see Workload). A Measurement depends on the
items only; a Scorecard on both. So:

- `box.py score` scores a stored Measurement with the goldens as they are now
  when only goldens changed since it was pinned, says which, and stores the
  Workload pinned again beside the first. It refuses when an item changed:
  that needs measuring again.
- Compare sets aside an item whose item or golden changed between the two
  sides, as accept.py sets aside a question whose question or golden changed
  since the baseline. A set-aside item is not a gain or a loss. Each side's
  totals are then the instrument's own totals over the rest
  (`totals_over: "the rest"`, with `set_aside`). The replay's and the
  simulation's totals cannot be made from verdicts alone, so they stay whole
  and say `totals_over: "every item"`. Decide reads no set-aside item, and an
  aimed item set aside is not aimed.
- Compare still refuses a pair whose instrument, search mode or status
  order differ, and a pair pinned before the hashes existed whose workload
  versions differ.

## Agreement

`boxes/agree.py` reads two Scorecards of the same items and reduces each
side to pass, fail or undecided by a reading its instrument declares:

| Instrument | Reading | Pass | Fail |
| --- | --- | --- | --- |
| search | `found` (default) | ready, shaky | miss |
| answer | `passed` (default) | pass | near, fail |
| replay | `answer_held` (default) | same | changed, failed, missing |
| replay | `stored` | a stored table answered it | it ran live |
| simulation | `stored` (default) | stored | live, fails |

Anything else is undecided on that side. It counts both pass, both fail,
pass only on A, pass only on B, and undecided on each side, and gives the
share that agree over the items decided on both sides. It decides nothing.
`box.py agree` stores it in `agreement` and `agreement_item`. It refuses two
Scorecards of different items.

## Redo

The store's `lineage(id)` lists every value made from a value, read from the
columns each row names its parents in.

`box.py redo --scorecard <id>` takes a changed Scorer setting (`--credits`,
`--tally`, `--no-veto`, or any `--scorer-setting key=<json>`) or a changed
keep rule (the decide flags), and:

1. scores again, from the stored Measurements, every Scorecard of each
   Comparison that used this one, so both sides are scored the same way;
2. makes a new Comparison of them;
3. makes a new Decision for each Decision on the old Comparison, under the
   new keep rule or the one the old Decision stored.

Nothing is measured again and nothing is overwritten. The new values have
new ids, and a new Decision is the candidate's next round. A change that
needs a paid call is refused before anything is written: for the answer
run, any Scorer setting but `tally` and `veto` needs new judge votes, and
redo says "needs a judge run". `--measurement <id>` redoes from that
Measurement's latest Scorecard.

## Serving a Subject again, and finishing a Measurement

`box.py subject --subject <id>` prints the steps to serve a Subject's model
again (`pin.rebuild_steps`): check out the commit, apply the stored change,
add the untracked files it names, serve the package, and check the content
hash. `--candidate <id>` adds the Candidate's diff on top. `--diff-out`
writes the change to apply. A Subject pinned with no model commit says it
cannot be rebuilt from the record.

`box.py measure ... --finish <id>` measures only the items that Measurement
has no result for (an error, or not measured) and adds them. A
Measurement's id is made from its results, so the finished one is a new
Measurement that names the old one in `finishes` and reuses its stored
items. It refuses items measured with another instrument, subject, workload
or settings. For the answer run it reads the transcripts saved since.

## Swapping a judge prompt or a simulation method

Both are a new Scorer on a Measurement you already have.

**A simulation method.** Say you want to know what another stored-read
speed does to the forecast for candidate `<cd>`:

1. Score the base replay's Measurement as the simulation, on the set's
   constants: `python3 box.py score --instrument simulation --record <dir>
   --measurement <base replay> --candidate <cd>`. This prints Scorecard A.
2. Change the constant in the set's `eval.toml` (`[performance]
   table_read_ms = 40`, say) and run the same command. The Scorer now names
   other constants, so this prints Scorecard B, of the same Measurement.
3. See where the two forecasts differ: `python3 box.py agree --record <dir>
   --a <A> --b <B>`.
4. Once the candidate's tables are built and replayed, check the forecast
   against what happened: `python3 box.py score --record <dir> --measurement
   <after replay> --goldens-from <base replay>` prints Scorecard C, then
   `python3 box.py agree --record <dir> --a <B> --b <C> --b-reading stored`.

**A judge prompt.** The answer run's Score reads the judge replies saved
beside each transcript, so a new prompt needs new replies, and those are
paid:

1. What is free comes first: `python3 box.py redo --record <dir> --scorecard
   <sc> --tally first` (or `--no-veto`) re-reads the saved replies and makes
   the Scorecards, the Comparison and the Decisions again.
2. For a new prompt, copy the run folder and judge the copy again with
   `run_baseline.py --rebuild --rejudge` under the new prompt. This is a paid
   run. `box.py redo --scorer-setting 'judgePromptSha="..."'` refuses it with
   "needs a judge run".
3. Measure and score the copy as usual (`box.py measure --instrument answer
   --run <copy>`, then `box.py score`). It is a second Measurement of the
   same transcripts, so of the same items.
4. Set the two judges side by side: `python3 box.py agree --record <dir> --a
   <old scorecard> --b <new scorecard>`.

## Adding an instrument

An instrument is declared once, as `SPEC` at the end of its Score module.
`boxes/instruments.py` reads it from there (`instruments.get(name)`).
`box.py`, the store, Compare and Decide look the instrument up and branch on
nothing else. It takes:

1. `boxes/measure_<name>.py` with a `measure(items, subject, ...)` that
   returns a Measurement with its `settings`. Call the existing engine; do
   not copy it. An instrument with no Measure of its own leaves `measure`
   out, as the simulation does.
2. `boxes/score_<name>.py` with `goldens(...)`, `scorer(...)`, `score(...)` and
   its `STATUSES`, best first. Every verdict has a `status` and a `score`
   (higher is better, or None). `score` takes the Scorer, stamps each
   verdict with its item's hashes (`values.stamp`) and names the Scorer and
   the two versions on the Scorecard.
3. A keep rule in `boxes/decide.py`, using the checks Decide has
   (`all_judged`, `aimed_gained`, `aimed_scores`, `no_move`, `total`,
   `total_above`, `no_status`, `no_slower`, `answer_keep`). Add a check only
   when no rule can be written without one.
4. `SPEC = instruments.Instrument(...)` in the Score module: its name, its
   loop (`quality` or `latency`), its statuses, `measure` and whether it
   asks the server (`live`), `workload_now` (Pin's check of the set or query
   file), `scorer`, `context` and `context_of` (what Score needs beyond the
   Measurement, from the command or from a stored Scorecard), `score`,
   `line` and `headline` (what `box.py` prints), `keep_rule`, and where it
   applies: `pooled`, `rest_totals`, `extra_rows`, `diagnose`, and
   `detail_out` and `detail_in` (how a verdict is written to
   `verdict.detail_json` and read back; the verdict whole by default).
5. Its name in `instruments.NAMES` and in `record.BOX_INSTRUMENTS`. Its
   verdicts go to the one `verdict` table. Give the history model a source
   for any other table it adds; record_test fails until every stored column
   reaches the model. Leave its rows out of the quality and latency pages
   until it replaces R's rows for its loop.

## What is not built yet

- Propose is a stub: it records a diff a person or agent made, or a simulate option.
- The answer run's Measure reads a run `run_baseline.py` finished, and its Score reads the judge replies that
  run saved. Starting the answerer and the judge, the server checks, recovering voided cases and the cost cap
  stay in `run_baseline.py`.
- `R measure` (an answer run, a replay, `--search`) and `R decide` run on the boxes; `R check` and the latency
  confirm do not yet. `query_replay.py` and `simulate.py` call the boxes' code for their timing and forecast.
- Diagnose exists for the search check only.
