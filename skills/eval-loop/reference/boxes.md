# The seven boxes

Both loops (quality and latency) are one chain of seven steps, called boxes.
Each box takes stored values in and gives one stored value out. The code is
in `scripts/boxes/`, one small module per box, and `scripts/box.py` runs them
one at a time. This page is for whoever adds the next instrument.
What each box decides about a golden, a try and a failure is in `reference/framework.md`.

## The four instruments

An instrument is one way to Measure and Score. Each loop has a quick one and
a full one. Pin, Compare, Decide and the record are the same for all four.

| Instrument | Loop | Measure | Score | Keep rule | Reuses |
| --- | --- | --- | --- | --- | --- |
| search check | quality, quick | each stored try's `get_context` calls, sent again as they were (`measure_search.py`) | how each try got the fields of one route, by rule (`score_search.py`) | `decide.SEARCH_RULE` | `retrieval_replay.py`'s request |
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
- **Golden**: the answer for each item. The search check reads no golden field: its needs are the
  Routes'.
- **Routes**: Golden's routes and needs for the Workload's questions on one Subject's model version
  (`scripts/golden_routes.py`; `reference/framework.md`, "A golden's two parts"). Pin builds it from the
  set's routes files; the record keeps it in `route` rows.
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
  rule, and that its needs are the routes'. The answer run's judge
  model, version and prompt hashes as the run pinned them, its votes, how
  saved votes are tallied (`majority` or `first`), whether the `mustNotUse`
  veto applies, and that a saved code-scorer verdict is read. The replay's
  float tolerance and touched sources. The simulation's method, whether it
  was calibrated, and the objective's constants whole. Each Score module's
  `scorer()` reads these from where its engine holds them.
- **Scorecard**: a verdict per item and the totals. It also carries its
  statuses in order, best first, so Compare can rank them without knowing
  the instrument. It names its Scorer, which is part of its id, so one
  Measurement scored two ways gives two Scorecards. It names the Routes it read (`routes_id`), also a
  parent. It records the
  workload's items and goldens versions as Score read them, and each verdict
  carries its item's two hashes. A Scorecard with no Measurement of its own (the
  simulation's) names the Candidate it scores in `candidate_id`.
- **Finding**: items whose first search fell short on one needed field for one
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
- **Decision**: kept, dropped or undecided, the rule, and the reason. Every Decision is made in one
  place (`decide.decide`) and stored by one function (`store.write_decision`), whoever asked: see "One
  path, one writer". A candidate with no Comparison to read gets an undecided Decision that names no
  Comparison (`decide.without_comparison`).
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

The table is in `reference/roles.md`, with what each agent role reads.

## The search check, the first instrument

One measure of search is read by the search check and by the answer run alike
(`score_rules.search_ladder`; `reference/framework.md`, "What search did for one try"). `get_context` returns
sources, each with the fields that matched, and a query reads one source. So a try has what it needs when
one source holds every field of one route.

Measure sends each stored try's calls again, each as it was sent: a search under its own scope, a listing
as a listing (`chain.searched_workload`, `boxes/measure_search.py`). Nothing is merged. It refuses an item
that carries a golden. An item no run searched for keeps the set's own `searchTargets`, as one try of one call.

Score reads each try against the item's routes for the Subject's model version (`pin.routes_for`), and says
how the try got its fields: `first_search`, `later_search` (a later search, or the searches together),
`listing` (only a listing or an enumeration returned a field), or `never`. A question whose routes name
something lacking has `no_route`, with what it lacks: a definition (a gap in the model) or data. A try that
cannot be read is `undecided`: a request failed, a response was not recorded, there are no routes for this
model version, or a field came back only on a source where the route's query could not be run. An item's
status is the lowest rung of its tries, and its score the mean height of them. Each try keeps the source
that held everything and its rank among the sources that call returned, the fields still missing, and how
the searches were ranked. An undecided item still counts in `items`.

A route is a source and the fields read on it, and a question has several (`golden_routes.py`): the golden
agent's, each published source built on a route's source where the route's query gives the golden's value
(a copy is just another route), and the source and fields a right answer's final query read, once a script
found the golden's value in that query's rows. The same name on another source, or a name only in a
description, is not the field.

The number is said in one sentence, in questions, per stored try (`score_rules.search_sentence`). The
answer run's Score reads the same measure off the calls its own agent made (`score_search.reading`), so on
one model the check's try and the answer run's own reading agree.

The keep rule is `decide.SEARCH_RULE`, written as data, version 3: every item is judged on both sides or
neither (else the decision is undecided); no aimed item moved down the ladder and at least one moved up
(with none named, the `ladder` total rises); and no item moved down. An item moved when its status did, or
its score on the same status. An item with no route on one side and `never` on the other is neither better
nor worse: what there is to find changed with the model. Compare refuses two Scorecards whose searches were
ranked differently (lexical against embeddings).

The same Measure and Score also run on an answer candidate's edit before its
answer run is paid for, when the edit changed the model's fields (`R
measure`), or when the conductor asks (`R measure --search` once the search
phase is over). That check is stored under the candidate's id with no
Comparison and no Decision. Propose's rule reads it: each stored try's
calls must return every field of a route written for the edit, or a
description that comes back must name it (`propose_rules.unreached`).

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
python3 box.py agree     --record <dir> --a <scorecard> --b <scorecard>
python3 box.py redo      --record <dir> --scorecard <id> --tally first
python3 box.py subject   --record <dir> --subject <id> --diff-out change.diff
python3 box.py measure   --instrument search --record <dir> --workload <id> --subject <id> --finish <id>
```

`box.py diagnose` is a command `R show` gives the conductor, so it counts a held-out question on a
finding and never names it, its searches or what came back.


## The search loop

`boxes/diagnose_search.py` reads a Scorecard and its stored Measurement, and
makes no call. A Finding is about a first search that fell short. For each try that needed a later search
or a listing, or never got its fields, it names the cause of each field the first search lacked, and groups
the items that share a field and a cause into one Finding:

| Cause | Code | Owner |
| --- | --- | --- |
| not returned | NOT-RETURNED | model |
| never asked (the first search sent no target of its kind) | NEVER-ASKED | agent-skill when the searches are an answer run's; dataset when the set's |
| only under a sibling source | SCOPE | model |
| only on a copy that gives another answer | SCOPE | model |

Per item it gives the searches of the first call that could return the field, the first three
hits of each, the same field on another source, and how the try got the field in the end. About the field itself:
whether it is published, known only as yes (some search in the Measurement
returned it); and from the fields Pin stored for the Subject, whether it has
its own `#(doc)` and whether it is tagged `#(index)`. A doc it inherits from
a field it aliases, or a column description from the database, is not in
those annotations, so "no" means no description of its own. A Subject pinned
before Pin kept the fields says "unknown".

`boxes/search_loop.py` is the loop's accounting, as the owner decided it:

- up to 10 candidates tried, stopping early at three dropped in a row;
- an item is found when the first search of every stored try found it
  (`score_rules.SEARCH_FOUND`);
- the bar: the found share of the working items that have a route rose by at
  least 5 points and 2 items, with none lost. It is reported; the search
  phase runs on while a finding search can test is open;
- what is still missed is reported for a person.

It reads the Decisions made on one base in order and follows each kept
candidate. It decides nothing about a candidate. The four numbers are
settings (`box.py loop --max-candidates --dropped-in-a-row --gain-points
--gain-items`). `box.py report` prints what the loop tried and the Findings
still open, and `--json` writes the same as `recommendations.json`.

**In the standard loop.** An improve-quality run runs this loop with `R
measure --search` (`workflows/improve-quality.md`, step 2). With no open
candidate it measures the base: each question sends every call each blind answerer made
in the base check's runs, each under the scope it was sent with
(`chain.searched_workload`), or the
set's own `searchTargets` when those runs hold none for it. With one open, it
measures the served edit with the same searches, compares it with the loop's
current Scorecard and decides it by `decide.SEARCH_RULE`. A candidate dropped
there gets no answer run. One kept is screened, as by `focus`: the next
answer-phase candidate stands on it, and that candidate's answer check is
its answer check too (`loop_rules.search_phase`). R stores each value with its run's
id, and a search decision's `candidate_id` is R's candidate.

Box rows are not quality or latency numbers: the history pages read only R's measurements, and a box
candidate shows there only once R has measured it. The search measure, try by try, is `search_tries`, `search_try_pairs`, `try_fields`, `search_cards`, `search_calls`
and `question_routes` (`reference/querying-the-record.md`). The boxes' own sources are `search_scorecards`,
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
Each verdict also carries the try's outcome (`score_rules.try_outcome`: the judge's value and policy reply,
a script's route check against the Routes) and a wrong one's tag. The status is `pass` (any right outcome),
`unsure` (left for a person), `fail`, or `undecided` when there is no verdict. A doubted golden is flagged on the verdict
(`doubted`) and still counted. Totals: the pass rate over the judged working
items and over the judged held-out items. There is one pass rate (`score_rules.rate`): passes over
passes plus fails. An unsure try is in neither number and is counted beside the rate.

Compare pools the tries (`compare.pool`): several scorecards a side, each
side of one subject. Each item carries, per side, how many tries were judged,
how many passed and failed, how many scorecards held it, and whether any doubted its
golden. Each side's totals give the same rate, with the unsure tries beside it.
The search check still uses `compare.compare`, unchanged.

The keep rule is accept.py's (`boxes/keep_answer.py`, called by both). It is stated in
`reference/keep-rule.md`. `decide.answer_rule()` adds two conditions: a doubted golden must not decide it,
and when the rule asks for a written reason, Decide is undecided until `--explanation` gives one. Pass
`--final` when no more reruns are allowed.

```
python3 box.py measure --instrument answer --record <dir> --workload <id> --subject <id> --run <run>
python3 box.py score   --set <set> --record <dir> --measurement <id>
python3 box.py compare --record <dir> --base <sc> --base <sc> ... --candidate <sc> --candidate <sc> ...
python3 box.py decide  --record <dir> --comparison <id> --candidate <id> [--final] [--explanation "..."]
python3 box.py decide  --record <dir> --comparison <id> --candidate <id> --confirm [--search-kept]
```

`--confirm` decides by the confirm check's rule (`decide.confirm_rule`): the kept edits together, on every
question, against the baseline check. The workflow carries what only it knows as data in the rule:
the earlier kept edits the flip trigger reads (`earlier`), and the edits kept at search that a
candidate's answer check also measured (`covers`, one more condition: those edits lost no question).

accept.py reads the Comparison and nothing else, so its reading is the one Decide makes of the same
Comparison (`keep_answer.read`). Decide's lost items include held-out ones, where the score's own `lost`
counts working questions only. `boxes/referee_answer_test.py` runs one fixture both ways (accept's
Comparison and reading, and Measure, Score and Compare through the boxes) and holds every condition equal.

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
its golden row (`answer`). The replay's printed lines, accept and the
latency confirm compare through it (`boxes/chain.py`). Statuses, best first: `same`,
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
python3 box.py compare   --record <dir> --base <base sc> --candidate <after sc> [--noise <sc> ...]
```

A replay Comparison carries each query's noise: what it moved with nothing changed, across the timed
calls of the two replays and across the other replays of the base's unchanged model (`--noise`, each
scored against its own rows). The instrument declares it (`SPEC`'s `noise`), `box.py compare` and
`R measure --confirm` attach it the same way, and the keep rule holds a move to it. `box.py score` keys a
base replay as R does, each query by its id (`chain.replay_keys`), so a confirm R recorded can be scored
again from the record.

## How each box was run

A Measurement carries its `settings`, and a Scorecard names its Scorer
(both in "The words"). Scorers are stored in the `scorer` table. Two
settings can be chosen at score time, both for the answer run: `--tally` and
`--no-veto`, which only re-read the judge replies stored with each verdict.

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
- Compare refuses a replay pair unless the candidate was scored against the baseline's rows
  (`--goldens-from <base measurement>`) and the baseline against its own. A candidate scored against
  its own rows agrees with itself, so a changed answer would not show
  (`compare_rules.goldens_refusal`). It refuses two simulation forecasts read off different base
  replays (`compare_rules.forecast_refusal`).

## Agreement

`boxes/agree.py` reads two Scorecards of the same items and reduces each
side to pass, fail or undecided by a reading its instrument declares:

| Instrument | Reading | Pass | Fail |
| --- | --- | --- | --- |
| search | `found` (default) | first_search | later_search, listing, never |
| answer | `passed` (default) | pass | unsure, fail |
| replay | `answer_held` (default) | same | changed, failed, missing |
| replay | `stored` | a stored table answered it | it ran live |
| simulation | `stored` (default) | stored | live, fails |

Anything else is undecided on that side. It counts both pass, both fail,
pass only on A, pass only on B, and undecided on each side, and gives the
share that agree over the items decided on both sides. It decides nothing.
`box.py agree` stores it in `agreement` and `agreement_item`. It refuses two
Scorecards of different items.

## One path, one writer

A decision is asked for four ways: `box.py decide`, `R` (`R decide`, `R measure --confirm`,
`R measure --search`), `eval.py optimize` (which drives R) and the scheduled routine
(`improve_mode.py`). All four go one way:

| Loop | Compare | Decide | Store |
| --- | --- | --- | --- |
| quality, full | `compare.pool` (accept.py's `check` for R and the routine) | `decide.decide` with `answer_rule` or `confirm_rule` | `store.write_decision` |
| quality, quick | `compare.compare` | `decide.decide` with `SEARCH_RULE` | `store.write_decision` |
| latency, full | `chain.replay_comparison` | `decide.decide` with `replay_rule` | `store.write_decision` |

`chain.confirm_replay` is the whole latency path in one function: `R measure --confirm` and the routine
both call it. No caller reads a rule's result its own way: the reason code is `decide.reason_code`, and
the routine's rule over its two replays (`decide_rules.replays_agree`) reads their stored Decisions.
`scripts/entry_points_test.py` sends the same evidence through all four and holds the decision, the
reason code and the stored row equal. An entry point that cannot express a case is named there with why.

`store.write_decision` is the only writer of a `decision` row. Every row holds what it takes to make the
decision again: the Decision's id, its Comparison (which names both lists of Scorecards) and its
Candidate, the rule whole with its version, the aims, every condition and its outcome, the reason code,
the rule's own words, and the reason a person wrote when the rule asked. What an instrument adds comes
from its `SPEC` (`decision_columns`: the answer run's score and each question's role). What only a
workflow knows (the round of reruns a decision asks for, a flip's title) is written beside it by the
same call.

## Redo

The store's `lineage(id)` lists every value made from a value, read from the
columns each row names its parents in. A Decision's parents are its Comparison
and its Candidate, so the lineage of a candidate reaches every decision made
on it.

`box.py redo --scorecard <id>` takes a changed Scorer setting (`--tally`, `--no-veto`, or any
`--scorer-setting key=<json>`) or a changed
keep rule (the decide flags), and:

1. scores again, from the stored Measurements, every Scorecard of each
   Comparison that used this one, so both sides are scored the same way;
2. makes a new Comparison of them;
3. makes a new Decision for each Decision on the old Comparison, under the
   new keep rule or the one the old Decision stored. That includes the
   decisions R recorded: every one has an id and its rule. A replay
   Comparison is made again with the noise the old one was decided with.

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
beside each transcript and stores them, with what judging cost, on each
verdict. A new prompt needs new replies, and those are paid:

1. What is free comes first: `python3 box.py redo --record <dir> --scorecard
   <sc> --tally first` (or `--no-veto`) re-reads the stored replies and makes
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
   applies: `pooled`, `rest_totals`, `extra_rows`, `diagnose`, `noise` (what
   each item moved with nothing changed, attached to a Comparison),
   `decision_columns` (what its decisions store beside the Decision), and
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
- `R measure` (an answer run, a replay, `--search`, `--confirm`) and `R decide` run on the boxes, and so does
  the scheduled routine's improve mode; `R check` does not yet. `query_replay.py` and `simulate.py` call the
  boxes' code for their timing and forecast.
- The routine's decisions are stored in its own record (`<workdir>/routines/<label>.record`), which nothing
  pushes to the history store yet.
- Diagnose: the search check's, and the answer run's stale routes (`diagnose_answer.py`); an answer's
  causes are eval-diagnose's agent. The model reader is `read_model.py`.
