# Concepts for the optimize workflows

Read this file whole before any workflow in this folder. Each workflow uses
these words and rules without defining them again.

The workflows say "your host's setup" where the answer depends on where they
run: how the set is pulled, where rows are loaded, how the logs are read,
where the editable copy is and whether a pull request is opened. On a laptop
with a local Publisher, `../reference/optimizing-locally.md` is that setup.

## What is optimized

The **target** is a Malloy semantic model: one **package**, a folder of Malloy
models named by its `publisher.json`. A published package is a numbered
version that never changes. You edit an editable copy of it (a branch, or
your host's draft), and a person publishes.

Two things about a target can be optimized:

- **Quality**: the share of the set's questions that an answerer which has
  never seen the model answers right, using only the model. You raise it by
  editing the model: docs, names, defaults, measures.
- **Latency**: how long each of the target's queries takes, in
  milliseconds. You lower it with materialization annotations: tables
  Publisher builds on a schedule, so that a query reads a stored table
  instead of the warehouse, live. The trade is a few expensive builds (one a
  day, or one an hour) for fast answers to the many queries people run in
  between. The model's shape does not change.

## The words

- **history package**: one package per environment, named `optimization`,
  that holds every target's history: the history model over the stored
  tables (`history.malloy`, one model for every target), its data app (which
  shows one target at a time), and each quality target's frozen truth model
  in `truth/<target>/`. It holds every golden, so only modelers can read
  it, it is never a target, and it is never served to an answerer. A run
  never publishes it: a run only adds rows to the stored tables. A person
  publishes it when the harness changes or a quality target is added. An
  older set may use its own (`<target>-opt`): read the name from set.json's
  `truthPackage`, never assume it.
- **target list**: the packages the loops optimize in an environment, and
  which loops are on for each (`R target`, the `target` table). A run that is
  told no target takes the listed one whose loop ran longest ago
  (`targets -> next_quality` or `next_latency` in the history model).
- **set**: the target's questions and their goldens. They are stored as
  rows (`case`, `golden`, `review`, `case_ask`, `set_meta`; Recording,
  below) and read through the history package's model. A run works on a copy,
  `<set>`, which `pull_set.py` writes as `cases.jsonl`, `gold/`, `set.json`
  and `slices.json`, with the holdout and test goldens in `held-out/` (Who
  reads which golden, below). Only a question whose state is `selected` is measured
  (Set states, below). Each question is in one **group** (its `split`),
  given once when it enters the set:
  - **working** (`split: dev`): the failures you read, goldens included, to
    choose an edit;
  - **holdout**: scored, its golden never read; it guards the keep rule;
  - **test**: measured and reported on every run, its golden never read, never
    used to choose or keep an edit.
  A question moves one way only: from holdout or test to working, as a new
  revision of the set; never back. Under about 100 questions, every question
  is usually working, and the holdout checks skipped
  (`../reference/sizing-a-set.md`; the rules are in
  `scripts/boxes/collect_rules.py`).
- **golden**: what a question is scored against, the case's `golden` field. It is scored
  when its status is `verified` or `repaired` (`scripts/boxes/golden_rules.py`,
  `scorable`; Set states, below); a golden with no status reads as
  `provisional`. You read the working goldens and never a holdout or test golden
  (Who reads which golden, below). A question whose golden is not scorable, or
  that has none, is **not scorable**: a run does not answer it (`eval.py
  run` skips it and says how many it skipped; `--include-unscorable`
  answers them anyway).
- **stored table**: a table `R` writes in storage. Its name is
  `opt_<table>__<batch>` (one batch) or `opt.<table>` (the keyed table
  every batch is merged into by key). Only the history package's model may name one.
- **set version**: the set as one run measured it, named by a hash of
  `cases.jsonl` and `set.json` (`set_sha`). `R` stores each version a run
  measured, with every question in it, so two runs measured the same set when
  their `set_sha` match, and a score that moved with the set is not a model change.
- **workload**: the target's queries for a latency measurement, one per line
  with how often it ran (`workload.jsonl`).
- **question**: one thing a person might ask the model. Storage calls it a
  `case`; both words mean the same thing.
- **workflow run**: one request, start to finish, across turns and machines.
  Its id is the second it began (UTC) and six random characters
  (`261204070312_3fa9c1`); `R` makes it.
  `R begin` opens it. It can hold several workflows, one after another
  (`sample-logs`, then `measure-quality`, then `improve-quality`).
- **step**: one thing a workflow run did, in order: a workflow starting
  (`R begin`), or a command inside it (a measurement, a diagnosis). Each is
  stored with a label that says what it did in plain words. A step you
  cannot finish is ended with why, as one code (Ending a step early, below).
  A command that failed and then passed when you ran it again reads as
  **retried** in the app, never as a stop: a run reads as stopped only when
  its workflow step ended stopped or never recorded an end.
- **measurement**: one eval run (each question of its selection answered
  once and judged) or one replay (every workload query timed). `R measure`
  makes one. This file
  and `R` also say **run** for it, as in "run a" and "run b" of a check. The
  history app always says measurement, so that "run" there means a workflow
  run.
- **answer**: one question answered once in one measurement, with its
  **verdict**: `match` (right), `no_match` (wrong), `near_match` or
  `needs_human` (neither: in no pass rate, each counted on its own), or none
  (cut off, errored, set aside, or no usable golden). The pass rate is passes
  over passes plus fails, over the answers that count: one whose golden the
  judge says is wrong counts in no total (`scripts/boxes/score_rules.py`).
  The judge gives the verdict, once or three times (skill:eval-judge,
  "Confidence, and being asked again", says when); where a script can be
  sure, code or the `mustNotUse` veto gives it instead. Split votes are the
  judge's noise, not the answer's (`answer.judge_votes`).
- **check**: two quality measurements of the same model, compared. A quality
  number counts only from a check (below).
- **flip**: a question that passed in one run of a check and failed in the
  other. A `near_match` is neither a pass nor a fail, so a move to or from it
  is not a flip; a missing verdict is counted as no verdict, not as a flip.
- **stable pass**: a question that passed every try of the base, with at
  least three tries (`compare_rules.stable_pass`). A near match or an unsure
  judge on a try is not a pass. A **regression** is a stable pass that FAILS
  two or more of the candidate's tries (`compare_rules.regression`); a near
  match is not a fail, so it is no regression.
- **candidate**: one attempt in an improve loop: a set of edits to the target,
  in an editable copy. An **option** is one table set the latency simulator
  scored; you write one option, or a mix, as a candidate.
- **stored copy** of a source: the source kept as a table in its own
  warehouse (`#(materialize)` on the source). The model is unchanged: the same source, dimensions
  and measures, and only where the data is read from differs. It answers any
  query on the source, distinct counts included. A **rollup** (`#(rollup)` on
  a measure) keeps a measure added up at a grain, and answers only queries
  at that grain or coarser whose measures can be added up.
- **build budget**: the most warehouse time a day's table builds may take
  (`max_build_ms_per_day`, one hour unless set).
- **base**: the model a candidate starts from. It is the published model, or
  the last kept candidate of this workflow run: kept edits stack, others do
  not.
- the **targets** of a candidate (`--targets`): the dev questions it is meant
  to fix, named before it is measured. Not the same word as the target
  package.
- **rerun**: a run of only some questions, on one model, that `R decide` asked
  for (the keep rule below). It is the selection `rerun`.
- **slice**: part of a selection measured in one sitting (`--slice`), when
  one turn cannot answer it all. The slices of one run add up to it.
- **selection**: which questions one measurement answers, and the rule that
  picked them (Selection, below): `all`, `focus` or `rerun`.
- **role** of a run: **baseline** (of the base), **candidate** (of the open
  candidate, or of the kept edits in a confirm check), **confirm** (the
  published version, after a candidate was merged). `R` sets it; you never
  type it.
- **recently asked**: the stored questions people asked in the 7 days before
  a check (Recently asked, below).
- **confirm check**: one check of every question, with every kept edit,
  before the pull request, when any candidate was screened on `focus`
  (Selection, below).

## Who reads which golden

You, the conductor, act as the person supervising the loop. You read the
working set; you never read a held-out golden.

**What you may read: the dev questions.** Their goldens, rubrics and
derivation records (the set's `cases.jsonl` and `gold/`), the truth model
the goldens were derived from, the verdicts `R` prints, what diagnose writes
for you, and the dropped candidates. Read a dev golden whenever it helps you
see why an answer failed: a wrong golden, a rubric that accepts one reading
only, or a model gap. A golden or rubric that looks wrong goes to the repair
agent (`../reference/repair-agent.md`), which changes it with `R repair`
and stores the reason with it.

**What you may not read: the holdout and test goldens.** You may read their
questions: the working `cases.jsonl` holds every question's text, split and
tags, with `"keySealed": true` in place of a held-out golden. You never read
the golden itself. `python3 <eval-loop>/scripts/topic_map.py --set <set>` is the
coverage map: for each tag, how many dev, holdout and test questions carry
it, and each held-out question with its tags, marked `NOT COVERED` when no
dev question shares one.

Why: holdout is the honest check that an edit generalizes beyond the
questions you tuned it on, and test is the number people read. If you saw
their goldens, the easiest edit would be one that fits those answers, and the
check would stop meaning anything.

**Where the held-out goldens are.** Not in the working copy. `pull_set.py`
writes the set, and it and `R begin` move every holdout and test golden, with
its derivation record, into `<set>/held-out/`. A question moved to dev gets
its golden back on the next seal, and sealing never moves `datasetSha`. The scripts that score,
judge, check or store a golden read them from there; their output is
statuses, counts and question ids. On a laptop you and the scripts run as
the same user, so the seal is a separate folder plus the golden audit below,
not a file permission.

You never open `<set>/held-out/`, nor the places that hold every split's
goldens together: `as-received/`, `new_cases.jsonl`,
`judge-regressions.jsonl`, a run's `artifacts/` and `events.jsonl` (the
judge's prompts and reasons), the stored `golden` and `answer` tables, and
the history package's `goldens`, `golden_history` and `answers` sources. Never
open the history app's page of a holdout or test question: it shows the
golden. Never pass `--show-values`. The judge's reason and the answers for a
question come to you through diagnose and the repair agent, which read the
run's files for you.

**What you write.** Never write a golden's value, rows or query into the
model, a dev golden included: describe how to compute the answer. An edit
made through `eval-improve`'s `improve.py` is checked by `golden_leak.py`
against every golden, held-out included, and stopped when it states one
(`--leak-ok <qid> --why "business constant: ..."` goes on, for a figure that
is not the answer). A held-out hit names nothing, and `--leak-ok` cannot pass it. An
edit you write yourself is not checked by a script, so the rule is yours to
keep.

**The answerer is blind.** The answering agent never sees any golden, dev
included. The scripts start it, and the agents that hold every golden: the
judge, the flip classifier, the golden deriver and diagnose's agents. You start
the repair agent, which holds every golden too.

**The rule is checked.** `R end` and `R decide` read your own transcript
since the run began (`scripts/golden_audit.py`). They find it by the mark `R
begin` prints as its last line, so let `R begin` print in full: never send
its output to `/dev/null`. Your caller's transcript and the repair agent's
are not yours and are not read. A tool call that opens a place a held-out
golden lives (the list above) voids every candidate of the run: `R decide`
refuses, and the app shows the candidate as void, naming the agent and the
call. `R end` refuses too and ends the step as stopped, `golden_read`, whether
or not the run has a candidate. Reading the working copy, the truth model or
the model is not a hit, and neither is any text you receive: only where a
tool call reads counts. The read stays in your transcript, so a new run in
the same session is void too: start again from a fresh session that has
never read a held-out golden. Your own `R` and `eval.py` commands are not
counted, but another command on their line is. When the audit cannot tell
which transcript is yours, it says how to fix it (`R begin --mark`); with no
transcript at all, it records `golden_audit_skipped`. `../reference/recording.md`, "The
golden audit", says what it catches and what it cannot.

## When a quality number counts

A **check** is two runs of one model. **INVALID** means the harness failed,
not the model. A check is VALID unless one of these holds; `R check` tests
them and records the result:

- cases with no verdict are more than 5% of the cases that have a golden
  (`score_rules.MAX_UNSCORED_SHARE`). A `near_match` or `needs_human` is a
  verdict here.
  A case with no established golden is skipped and counted; one a run did
  answer (`--include-unscorable`, or before 0.0.33) is counted apart as **no
  golden**, a gap in the set for a person to fill;
- the judge doubted more than 2 goldens (`score_rules.MAX_DOUBTED`). A doubt counts only when no run of
  the check matched that golden. A golden doubted in one run and matched in
  the other was reachable, so the doubt is the model's ambiguity: it is
  reported as "doubted, but matched in run X" and goes with the flip;
- a flip is classed `run_failed`, or an answer is still voided
  (`../reference/measurement.md`, "Voided answers").

Otherwise it is VALID; if not, **INVALID**, naming the test that failed.
The share of questions that flipped is reported with its 95% range, and is
never a test: flips are often the model's gaps, which is what an improve
loop fixes. One run alone
(`R measure --quick`) is recorded as **unverified** and is never a baseline.
Always report the cases with no verdict next to the number.

Each flip has one class, set by the flip classifier. It reads the question,
the golden, both answers, both final queries and the model's text. If the
two queries differ in a field, filter, period, population, grain or measure,
and the model does not say which is right, the flip is `model_ambiguous`. An
`answerer_slip` needs a quoted model line that the wrong answer ignored; with
no quote it is not a slip.

| Class | What happened | Owner |
| --- | --- | --- |
| `model_ambiguous` | The model allows two readings (period, population, measure, grain) and the two answers took different ones | model |
| `question_or_rubric` | The question itself is open, or the rubric is too strict or vague | dataset: a person, in the set |
| `key_wrong` | The golden is wrong | dataset: a person, in the set |
| `run_failed` | Timeout, error, turn limit or contamination | none: the measurement failed, so it is not a finding |
| `answerer_slip` | The model says which reading is right, and one answer ignored that line | agent-skill |

The owner is from eval-diagnose's one list. It is where to look first: a
flipped question is diagnosed like any other, and the owner the diagnosis
finds decides whether an improve loop acts on it.

## What counts as scored

Each answer has one **outcome** (`answer.outcome`): `pass` (match), `fail`
(no match), `near` (near match), `unsure` (the judges were not sure, so a
person must decide; a row stored before 2026-12-11 says `near`),
`not_counted` (the judge says the golden is wrong) or `none` (no verdict). An
answer is **scored** when its outcome is `pass` or `fail`. A pass rate is
passes of scored answers, and near and unsure answers are counted beside it,
in the run summary, `R check`, the flip table, the history app and every view
of the history package. The rule is `scripts/boxes/score_rules.py`.

## Which questions are stable

A pass rate hides which questions move. Over every run of the model people
use now, against the set it runs now, each question is one of four things:

- **always pass**: it passed every scored try;
- **always fail**: it failed every scored try;
- **unstable**: it passed some tries and failed others, so one run says
  little about it;
- **held**: it has no scored try, or its golden is in doubt.

The history app leads with these counts ("15 questions: 11 always pass, 2
always fail, 2 unstable"); the `question_stability` source has them per
question. One run makes every question stable, so the count of unstable
questions means something only after two or more runs of one model.

Stability is a goal: `improve-quality` makes unstable questions stable before
it tries a question that failed every try, and a candidate that makes one
pass every try counts as a fix.

A baseline check (two runs of one model, nothing changed) is the set's
**measured noise**: how many questions changed verdict between the runs. The
`set_noise` source keeps every one, per set version.

## How sure a pass rate is

`R check` reports each run's pass rate, per split and for the whole set,
with a **95% range** (a Wilson score interval): "6 of 7, 49% to 97%" means
the true pass rate plausibly lies anywhere from 49% to 97%. Fewer questions
give a wider range. When two ranges overlap (two splits, or two checks), the
runs have not shown that the rates differ, so do not report a difference.
The keep rule below does not change.

## Selection

Every measurement answers a **selection** of the set's questions. You
choose it for a check with `R measure --select all|focus`; run b answers
exactly the questions run a answered (R keeps run a's list), and naming
another selection for it is refused. `R` stores the selection with each
measurement, with how it was chosen. A row stored before selections existed
has none, and means `all`.

- **`all`** (the default): every question in the set. Every baseline check,
  every check `measure-quality` makes, and every confirm check is `all`.
- **`focus`**, for a candidate's check only: its targets, every holdout
  question that passed both runs of the baseline check, and as many dev
  questions that passed both, drawn by a hash seeded with the workflow run.
  Every candidate of a workflow run gets the same guard; only its targets
  differ. The keep rule's score is then over the targets and that dev
  sample, and the holdout guard over those holdout questions. It saves the
  questions that pass every time.
- **`rerun`**: the questions `R decide` asked to rerun.

`focus` **falls back to `all`** for that candidate, and the measurement
stores what was asked for and why, when it would be too thin to guard the
keep rule: the set has fewer than 30 questions (`small_set`); the candidate
names fewer than 3 targets (`few_targets`); no holdout question passed both
runs of the baseline check (`no_holdout_stable_pass`), which is always so
for a set with only dev questions; or the candidate it
builds on was measured on `all` (`base_kept_on_all`), whose runs are then
its base. `R measure` prints the fallback: say it in your reply.

`R` refuses, with what to do instead: `--select focus` with no baseline
check of every question in this workflow run; `--select focus` outside a
candidate's check; `--select` with `--quick` or `--rerun`; another
selection for run b than run a's; and `focus` built from a base that is a
candidate screened on `focus` when this state does not hold the baseline
check of every question.

**A check is judged on its selection's size.** Its `cases` is the number of
questions the selection names, so "more than 5% with no verdict" counts
against that number.

**Stacking.** A candidate screened on `focus` and kept is the next
candidate's base model, and every later candidate's keep rule compares with
the **baseline check of every question** (and its own reruns on the base),
not with the kept candidate's focus runs. So a rerun "on the base" serves
the published model, without any edit of this workflow run (`R measure
--rerun` says which model to serve).

**Confirm check.** When any candidate of the run was screened on `focus` and
one was kept, measure every question once more before the pull request:
`R measure` (it is `all`), `R measure`, `R check`, then `R decide`. It
measures the editable copy with every kept edit, and applies the keep rule's
guards on every question against the baseline check: net above 0, and no
holdout question that passed both baseline runs failing both confirm runs.
A failure rejects every kept candidate, since their edits stack, and there
is no pull request. `R decide` lists what the kept edits lost together. `R pr` refuses until the confirm check passed. Its
test split is the improve result the pull request reports. No confirm check
is needed when no candidate was screened on `focus`.

## Recently asked

`sample-logs` stores how often each stored question was asked in its
window (`case_ask`), for new questions and for the ones the set already
held. A question is **recently asked** at a check when it was asked in the 7
days before the check. The history app's `recently_asked` view reads every
check that way; nothing is measured again:

- **The headline:** "k of N recently asked questions passed", over the
  holdout and test questions only, the ones no edit was chosen from. A
  question passes when every run of the check that scored it passed. It has
  the 95% range above.
- **Beside it:** the share of the window's asks those N questions hold; the
  same count over every split, and over test alone, each with its range;
  and a pass rate weighted by how many people asked each question, a point
  estimate with no range.
- **Never a rate over fewer than 10 questions.** One question right out of
  one is not "100%". The recently asked figure is the headline only when
  the check scored 10 or more of those questions. Else it is the test split
  of the check, when that has 10 or more; else every split together, with
  the count and the range. With fewer than 10 scored in all, say the count
  and no rate. Always say which number it is and why.

Each window holds different questions, so compare two checks' recently
asked figures only by whether their ranges overlap.

## The keep rule (quality)

> Look at gains and losses, and typically pick the best net result, but if
> there is a ton of movement, or bad failures or losses on easy or critical
> questions, then use judgement.

`R decide` applies it, and the nightly routine applies the same rule:
net above 0, no holdout drop, and your explanation when it asks for
judgement (with nobody there to write one, the candidate is undecided). Read `../reference/keep-rule.md` before your first
`R decide`.

**Before the first candidate, check the judge.** `R judge-check` judges every
baseline answer 3 times with the run's own judge; a failed judgement is an
error, not a mixed verdict. Mixed verdicts on one answer (repeats that land on
different outcomes) are a rubric problem.
While more than 10% of answers get them (`score_rules.JUDGE_MIXED_MAX`;
`../reference/checking-the-judge.md` has the detail), `R candidate` refuses: usually fix
those rubrics, then `R judge-check --again`. When repairs cannot get it under,
`R candidate --why "..."` goes ahead and leaves those questions out of its
targets. Every gate `R` lets you past with `--why` stores the reason on the
row: the candidate's, or the repaired golden's.

## Latency

The latency goal, its two limits and the same-answers rule are in
`../reference/latency-concepts.md`. Read it before a latency workflow.

## Candidate states

Every candidate ends **kept**, **dropped** (tried, not kept) or
**undecided**, with a reason (`../scripts/boxes/decide_rules.py`, `REASONS`).
Undecided is the one word for "no decision yet": more tries are needed, a
measurement could not be trusted, or a person must act first (a doubted
golden, a written reason). It is never a drop, and it can be decided again.

Quality: `open` → kept, dropped or undecided (`../reference/keep-rule.md`);
kept → `pr_opened` → `merged` → `published`.

Latency: `open` → `predicted` (proposed: its annotations are written, with
its prediction, and a person decides) or dropped. Then `pr_opened` →
`merged` → `published`, or straight to `published` where a person publishes
the draft. Then a confirm replay over the built tables decides it by the
one latency keep rule (`../reference/latency-concepts.md`, "The keep
rule"): kept, dropped (an answer changed, a query that answered before now
fails, or a query got slower beyond the band) or undecided (an answer could
not be checked, a query it was aimed at had its data move, nothing was left
to compare, no stored table answered, or the host did not say what
answered). The latest confirm replay's result is the candidate's status. On
a direct connection a local server builds the candidate's tables, so its
confirm replay can run before anyone publishes it (`improve-latency.md`,
step 3.7); over a proxy to a host it is measured only after it is
published.

An improve loop stops trying candidates by the loop's stop rules
(`../scripts/boxes/loop_rules.py`): the most candidates it may try (3 in an
attended run; a fourth needs `--max-tries` and `--why`), drops in a row,
the budget, or no open finding the model owns. An undecided candidate counts
as tried, never as a drop. A kept candidate is the base of the next one.
Before each, read the dropped candidates for this target in the history, and
do not repeat one unless you can say what is different. An undecided one is
no reason to avoid an edit.

## Set states

A question and its golden each move through states, and each move has one
writer: a command, never a hand edit, and never a revision you number
yourself. (The golden side door's hand patch is for a set kept only as
files, with no `R`: `../reference/golden-side-door.md`.) The states, the commands and what each number counts meanwhile are
in `reference/set-states.md`. Read it when a set changes: a review, a repair,
a new or a retired question.

## When something is stuck

You are expected to clear blockers yourself, as a person would: look at the
evidence, fix what you may, and carry on. Stop only when the table says to.
Never clear a blocker by changing what is measured: you never edit a
question, never retire one, and never read a held-out golden. The repair agent may
reword a question that is wrong, never one that only reads two ways, and a
person (or an agent a person asks) retires one.

| Stuck on | How you know | What you do | Give up when |
| --- | --- | --- | --- |
| The judge doubts a golden | `R check` lists a doubted golden; `R decide` says "held for repair", or leaves the candidate undecided (`doubted_key`) | Start the repair agent (`../reference/repair-agent.md`) with the question id, the check and runs it was in, and the verdicts `R` printed. It reads the judge's reason and the answers itself, from the run's files, which hold every split's keys, so you do not open them. A held question no longer stops the loop: carry on with the others. Turn each model finding it replies with into a candidate | the repair agent holds it for a person (`R end` then says "Incomplete: needs a person"): list it, with its evidence, in your reply |
| A question passes on one run and fails on the next, with the model unchanged | `R check` lists it as a flip in the baseline | Try a model fix first (`improve-quality.md`, step 2.1): an unstable question usually has two fair readings, or a doc the data contradicts, and a doc that picks the default or corrects the line makes it stable. A question that reads two ways stays as it is: the model names a default, or, with no default, a right answer gives each version labelled and asks which was meant. Start the repair agent when the golden or rubric may be wrong, such as a rubric that accepts only one of the model's versions. Not when diagnose names `agent-skill` as its owner: the answering agent's shared skill is at fault, which the repair agent never fixes and a model edit rarely does. Target it only if you can say how the model misled the agent; otherwise list it in your reply with diagnose's evidence and confidence | as above; for `agent-skill`, usually never: report it |
| A question fails on every candidate, whatever the edit | the same target is dropped twice, and diagnose's owner is not the model | Ask diagnose whether the question can be answered from the model at all. If the golden or rubric may be wrong, start the repair agent. If the question reads two ways, that is a model fix | the repair agent holds it |
| The model does not define a term the answers depend on | diagnose writes an `UNDEFINED-TERM` issue from the judge's `model_gap`, whatever the verdict | A model fix: a candidate that defines the term (a dimension, a filter, or a doc that names the default). Once the model defines it, the question has one reading | never: it is ordinary improve work |
| A model doc says something the data contradicts | diagnose quotes the doc line, and a query you run shows otherwise | This is a model fix: a candidate whose edit corrects the line | never: it is ordinary improve work |
| A rule lives only in views, so a measure used on its own counts the wrong rows | the wrong answer used the measure directly; the view filters | A model fix: state the rule on the measure, or put it in the measure | never |
| The harness failed, but it looks like a result: a package on 0 workers, a refused replay, every query erroring, a cutoff no stored table answered | a check is INVALID, a replay is aborted or undecided, or nearly every answer failed the same way | Find the cause (the host's status, the server's log), fix what is yours to fix (wait for workers, reload, start the server again) and measure again. Never record it as the model's number | usually the same failure twice in a row: stop, `R end --status stopped --reason blocked`, and report the cause. Go on when you know the cause and have fixed it |
| The budget runs out | `R` or the host says so | Finish the step in hand, `R end --status stopped --reason budget_reached` | always: say how far you got |

**Give up with evidence.** A blocker you cannot clear is a finding, not a
stop. Name the question or the step, what you saw, what you tried, and who
can fix it. Then carry on with everything it does not block.

**Write down what you fixed by hand.** When you clear something by a step no
workflow names, add a line to `<out>/notes/hand-fixes.md` before `R end`:
what was stuck, how you knew, what fixed it. Name it in your reply. The next
edit to these skills turns it into a row of this table.

## Recording

How a run is recorded (`R`, its tables, and loading them) is in `../reference/recording.md`.
Read it whole before your first `R` command.

## What you reply

At the end of a workflow, reply with only what the history cannot show: the
headline number, each decision you made and why, and what blocked you. The
history app shows the rest; do not restate it. Every workflow ends with
"Rebuild the app" (`build-history-app.md`), which says if it needs one. Every
reply starts with the link to the app, whose Overview opens with a link to
this run's page.
