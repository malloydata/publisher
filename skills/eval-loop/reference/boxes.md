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

Each instrument keeps its verdicts in a table of its own: `search_verdict`,
`answer_verdict`, and `box_verdict` for the replay and the simulation. The
store picks the table by the Scorecard's instrument.

## The chain

| Box | In | Out | Module |
| --- | --- | --- | --- |
| Pin | the set folder, the served model | a Workload and a Subject (and the model's fields) | `pin.py` |
| Measure | the Workload's items (no keys), a Subject | a Measurement | `measure_<instrument>.py` |
| Score | a Measurement and the Keys | a Scorecard | `score_<instrument>.py` |
| Diagnose | a Scorecard (its Measurement, its Subject's fields) | Findings | `diagnose_<instrument>.py` |
| Propose | Findings, the model | a Candidate | not built |
| Compare | two Scorecards | a Comparison | `compare.py` |
| Decide | a Comparison and a keep rule | a Decision | `decide.py` |

Under them is the record (`store.py`): every value is written as rows in
`record.py`'s format, with its id and the ids of what it came from, and read
back by id.

## The nine words

`values.py` is the one definition of each.

- **Workload**: what is measured. The set's items with every key field left
  out, and a version: the set's content hash (`ledger.dataset_sha`). An item
  may carry `context.priorQuestions`, the earlier questions a follow-up
  depends on; it is not a key.
- **Key**: the answer for each item. For the search check, each target's
  `expectedEntities`, the case's own, and its `coverage`.
- **Subject**: what it is measured on. The served package's content hash
  (`sourceContentSha`), the server, and how the server searches (`semantic`
  or `lexical`). Pin also stores the served model's fields beside it
  (`subject_field`): each field's source, name and kind, whether it has its
  own `#(doc)`, and whether it is tagged `#(index)`.
- **Measurement**: what came back when one instrument ran the workload on a
  subject, per item, with how long it took. No verdicts.
- **Scorecard**: a verdict per item and the totals. It also carries its
  statuses in order, best first, so Compare can rank them without knowing
  the instrument. A Scorecard with no Measurement of its own (the
  simulation's) names the Candidate it scores in `candidate_id`.
- **Finding**: items that miss or are shaky on one needed field for one
  cause, with eval-diagnose's code and owner, what each search returned
  instead, and what the record can tell about the field.
- **Candidate**: one change to the model: its diff, the items it aims at,
  and the subject it applies to. A latency Candidate holds the stored tables
  it adds in `tables`.
- **Comparison**: two scorecards paired item by item: each item gained,
  lost, the same, or undecided, and the totals side by side. A pooled one
  (several scorecards a side) lists them in `base_scorecard_ids` and
  `candidate_scorecard_ids`.
- **Decision**: kept, dropped or undecided, the rule, and the reason.

A value's id is a hash of its content and of its parents' ids. Equal content
from equal parents gets the same id: pinning an unchanged model twice gives
the same Subject.

## The four rules

1. One value in, one value out. A box reads its input and nothing else.
2. One job. Measure never scores. Score never changes a key. Compare never
   decides. Decide reads only the comparison.
3. Keys are read only in Score. The model is changed only in Propose. No box
   changes the workload.
4. Only Measure and Score have code per instrument. Pin, Compare, Decide and
   the record are the same for every instrument.

## The search check, the first instrument

Measure sends one `get_context` per item, as `retrieval_replay.py` does: the
request, the call and its event were moved into `boxes/measure_search.py`,
and that script now calls them there. It refuses an item that carries a key.

Score uses the skill's own scoring (`retrieval_replay.score`,
`search_rows.needs`) and gives each item a status: `ready` (every needed
field returned under its exact id, and every target's first hit is needed),
`shaky` (all returned, but some only under a sibling source or in a
description, or a first hit was wrong), `miss` (a needed field did not come
back), or `undecided` (the request failed, or there is no key). An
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
```

## The search loop

`boxes/diagnose_search.py` reads a Scorecard and its stored Measurement, and
makes no call. For each `miss` or `shaky` item it names each cause in Score's
words and groups the items that share a needed field and a cause into one
Finding:

| Cause | Code | Owner |
| --- | --- | --- |
| not returned | NOT-RETURNED | model |
| never asked (the workload sends no search of its kind) | NEVER-ASKED | dataset |
| only under a sibling source | AMBIGUOUS | model |
| only named in a description | NOT-RETURNED | model |
| first hit not needed (and the field came back) | LOW-RANK | model |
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
  none lost. It comes when the loop ends (the budget, or three dropped in a
  row) with the gain reached; a gain reached early says so and goes on;
- what is still missed is reported for a person.

It reads the Decisions made on one base in order and follows each kept
candidate. It decides nothing about a candidate. The four numbers are
settings (`box.py loop --max-candidates --dropped-in-a-row --gain-points
--gain-items`). `box.py report` prints what the loop tried and the Findings
still open, and `--json` writes the same as `recommendations.json`.

No box row is a quality or latency number. The history model's quality and
latency pages read only R's measurements (an empty instrument). The boxes'
answer run reads a run R already recorded, so counting it would count the
run twice; the boxes' replay keeps its times in `box_verdict`, not `timing`.
A box measurement's tool calls and searches, and a box candidate's edit, are
left out of the pages too, and a box candidate is a candidate there only
once it has a full measurement of R's. The boxes' own sources are
`search_scorecards`, `search_comparisons`, `findings`, `search_needs`,
`answer_verdicts`, `box_verdicts` and `subject_fields`.

## The answer run, the quality loop's full instrument

A blind agent answers each question and a judge compares the answer with the
key. Each question is tried several times a side, because its verdict varies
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
replies) and `settle_verdict` (the `mustNotUse` veto, the key status the case
declares, the void of a contaminated attempt). It reads saved replies only.
The status is `record.answer_outcome`'s: `pass`, `near`, `fail`, or
`undecided` when there is no verdict. A doubted key is flagged on the verdict
(`doubted`) and still counted. Totals: the pass rate over the judged working
items and over the judged held-out items.

Compare pools the tries (`compare.pool`): several scorecards a side, each
side of one subject. Each item carries, per side, how many tries were judged,
how many passed, how many scorecards held it, and whether any doubted its
key. The search check still uses `compare.compare`, unchanged.

The keep rule is accept.py's, unchanged: its body moved to
`boxes/keep_answer.py`, and accept.py and Decide both call it.
`decide.answer_rule()` lists one condition per rule it checks, then two more:
a doubted key must not decide it, and a trigger (much movement, a working
question lost, a critical question lost) needs a written reason
(`--explanation`) before it is kept. Pass `--final` when no more reruns are
allowed.

```
python3 box.py measure --instrument answer --record <dir> --workload <id> --subject <id> --run <run>
python3 box.py score   --set <set> --record <dir> --measurement <id>
python3 box.py compare --record <dir> --base <sc> --base <sc> ... --candidate <sc> --candidate <sc> ...
python3 box.py decide  --record <dir> --comparison <id> --candidate <id> [--final] [--explanation "..."]
```

Where it differs from `accept.py`: a trigger makes Decide undecided until a
reason is written, where accept says kept and `R decide` refuses to record it;
a Comparison never sets a question aside, because Compare refuses two workload
versions; and the Decision's lost items include held-out ones, where accept's
`lost` counts working questions only. `boxes/referee_answer_test.py` runs both
paths over one fixture and names each difference.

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

The Key for a query is the rows it returned on the base model, and its
source is the base replay's own Measurement (`score --keys-from <base
measurement>`). Score (`boxes/score_replay.py`) checks each answer against
its key row with the replay's own comparison (`answer`, moved out of
`query_replay.compare`, which now calls it). Statuses, best first: `same`,
`unstable`, `data_moved`, `unverifiable`, `changed`, `failed`, `missing`, and
`undecided` when there is no key (the base query failed, or the text is not
the key's). A verdict's score is minus its median time in ms, for a query
whose answer held and whose time is its own. The total `weighted_ms` is the
replay's own (`query_replay.summarize`).

The keep rule is `decide.replay_rule(band, min_delta_ms)`, today's
`confirm_outcome`: read in order, the first condition that fails decides.
Nothing compared refuses; a changed, failed, missing or unverifiable answer
refuses; moved data makes it undecided; a query slower by more than the band
and the floor refuses. A comparison with no key read is undecided. The band
and floor come from `decide --latency-band` and `--min-delta-ms`.

**The simulation, the quick instrument.** It builds nothing and runs no query,
so it has no Measure of its own: Score (`boxes/score_simulation.py`) reads the
base replay's Measurement and asks `simulate.score` what a Candidate's stored
tables would do. A Candidate is a simulate option (`candidate --options
<options.json> --option <name>`), its tables in `tables`; one stored before
that field kept them as JSON in `diff`, and still reads. With no candidate,
the same forecast with no table is the baseline. Statuses: `stored`, `live`,
`fails`, and `undecided` for a query the base replay did not time. The score
is minus the predicted time. The keep rule (`decide.simulation_rule(band,
min_delta_ms)`): the aimed queries would be stored, none of them is
predicted slower than it runs today by more than the band and the floor (a
rollup read can be slower than a quick live query), and the builds and cost
fit the set's `[performance]` budget. `decide --latency-band` and
`--min-delta-ms` set the band and floor, as for the replay.

```
python3 box.py pin       --queries <workload.jsonl> --record <dir> --publisher <url> --environment <env> --package <pkg>
python3 box.py measure   --instrument replay --record <dir> --workload <id> --subject <id>
python3 box.py score     --record <dir> --measurement <base> --keys-from <base>
python3 box.py score     --record <dir> --measurement <after> --keys-from <base>
python3 box.py score     --instrument simulation --record <dir> --measurement <base> [--candidate <id>]
```

## Adding an instrument

An instrument is declared once, as `SPEC` at the end of its Score module.
`boxes/instruments.py` reads it from there (`instruments.get(name)`).
`box.py`, the store, Compare and Decide look the instrument up and branch on
nothing else. It takes:

1. `boxes/measure_<name>.py` with a `measure(items, subject, ...)` that
   returns a Measurement with its `settings`. Call the existing engine; do
   not copy it. An instrument with no Measure of its own leaves `measure`
   out, as the simulation does.
2. `boxes/score_<name>.py` with `keys(...)`, `scorer(...)`, `score(...)` and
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

## What is built, and what is still the old code

Built: the values, the record, Pin (with the model's fields), all four
instruments' Measure and Score (the simulation has no Measure of its own),
the search check's Diagnose, Compare (pairs, and pooled tries), Decide with
a rule per instrument, the search loop's accounting and report, and
`box.py`. Propose is a stub that records a diff a person made, or a simulate
option.

Still the old code:

- **The answerer and the judge are not lifted.** The answer run's Measure
  reads a run `run_baseline.py` already finished, and its Score reads the
  judge replies that run saved. Starting the agent, its server checks, its
  recovery of voided cases and its cost cap all stay in `run_baseline.py`.
- Every `R` and `eval.py` command, which do not use the boxes.
- `accept.py` calls its keep rule from the boxes, `query_replay.py` imports
  its timing and its answer check from the replay's boxes, and `simulate.py`
  is called by the simulation's Score; each prints what it printed before.
- Diagnose exists for the search check only.
