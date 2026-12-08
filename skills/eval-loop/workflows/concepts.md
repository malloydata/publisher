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
  in `truth/<target>/`. It holds every answer key, so only modelers can read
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
  and `slices.json`, with the holdout and test keys in `held-out/` (Who
  reads which key, below). Only a question whose state is `selected` is measured
  (Set states, below). Each question has a **split**, chosen once and never
  moved:
  - **dev**: the working set: the failures you read, keys included, to
    choose an edit;
  - **holdout**: scored, its key never read; it guards the keep rule;
  - **test**: reported on every run, its key never read, never used to
    choose or keep an edit.
- **golden**: a question's answer key; the history app calls it a **key**.
  It is scored only once it is verified (Set states, below). You read the
  dev keys and never a holdout or test key (Who reads which key, below). A
  question whose golden is not verified is
  **not scorable**: a run does not answer it (`eval.py run` skips it and
  says how many it skipped; `--include-unscorable` answers them anyway).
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
  **verdict**: `match` (right), `no_match` (wrong), `near_match` (neither;
  never counted as right), or none (cut off, errored, set aside, or no usable
  golden). The judge gives it, once, or three times when it was unsure or the
  verdict changed since the previous run (the majority counts); where a
  script can be sure of a match, code gives it instead. Split votes are the
  judge's noise, not the answer's (`answer.judge_votes`).
- **check**: two quality measurements of the same model, compared. A quality
  number counts only from a check (below).
- **flip**: a question that passed in one run of a check and failed in the
  other. A `near_match` is neither a pass nor a fail, so a move to or from it
  is not a flip; a missing verdict is counted as no verdict, not as a flip.
- **stable pass**: a question that passed in both runs of a check.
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

## Who reads which key

You, the conductor, act as the person supervising the loop. You read the
working set; you never read a held-out key.

**What you may read: the dev questions.** Their keys, rubrics and
derivation records (the set's `cases.jsonl` and `gold/`), the truth model
the keys were derived from, the verdicts `R` prints, what diagnose writes
for you, and the rejected candidates. Read a dev key whenever it helps you
see why an answer failed: a wrong key, a rubric that accepts one reading
only, or a model gap. A key or rubric that looks wrong goes to the repair
agent (`../reference/repair-agent.md`), which changes it with `R repair`
and stores the reason with it.

**What you may not read: the holdout and test keys.** You may read their
questions: the working `cases.jsonl` holds every question's text, split and
tags, with `"keySealed": true` in place of a held-out key. You never read
the key itself. `python3 <eval-loop>/scripts/topic_map.py --set <set>` is the
coverage map: for each tag, how many dev, holdout and test questions carry
it, and each held-out question with its tags, marked `NOT COVERED` when no
dev question shares one.

Why: holdout is the honest check that an edit generalizes beyond the
questions you tuned it on, and test is the number people read. If you saw
their keys, the easiest edit would be one that fits those answers, and the
check would stop meaning anything.

**Where the held-out keys are.** Not in the working copy. `pull_set.py`
writes the set, and it and `R begin` move every holdout and test key, with
its derivation record, into `<set>/held-out/`. The scripts that score,
judge, check or store a key read them from there; their output is
statuses, counts and question ids. On a laptop you and the scripts run as
the same user, so the seal is a separate folder plus the key audit below,
not a file permission.

You never open `<set>/held-out/`, nor the places that hold every split's
keys together: `as-received/`, `new_cases.jsonl`,
`judge-regressions.jsonl`, a run's `artifacts/` and `events.jsonl` (the
judge's prompts and reasons), the stored `golden` and `answer` tables, and
the history package's `goldens`, `key_history` and `answers` sources. Never
open the history app's page of a holdout or test question: it shows the
key. Never pass `--show-values`. The judge's reason and the answers for a
question come to you through diagnose and the repair agent, which read the
run's files for you.

**What you write.** Never write a key's value, rows or query into the
model, a dev key included: describe how to compute the answer. An edit
made through `eval-improve`'s `improve.py` is checked by `golden_leak.py`
against every key, held-out included, and refused when it pastes one. An
edit you write yourself is not checked by a script, so the rule is yours to
keep.

**The answerer is blind.** The answering agent never sees any key, dev
included. The scripts start it, and the agents that hold every key: the
judge, the flip classifier, the key deriver and diagnose's agents. You start
the repair agent, which holds every key too.

**The rule is checked.** `R end` and `R decide` read your own transcript
since the run began (`scripts/key_audit.py`). They find it by the mark `R
begin` prints as its last line, so let `R begin` print in full: never send
its output to `/dev/null`. Your caller's transcript and the repair agent's
are not yours and are not read. A tool call that opens a place a held-out
key lives (the list above) voids every candidate of the run: `R decide`
refuses, and the app shows the candidate as void, naming the agent and the
call. `R end` refuses too and ends the step as stopped, `key_read`, whether
or not the run has a candidate. Reading the working copy, the truth model or
the model is not a hit, and neither is any text you receive: only where a
tool call reads counts. The read stays in your transcript, so a new run in
the same session is void too: start again from a fresh session that has
never read a held-out key. Your own `R` and `eval.py` commands are not
counted. When the audit cannot find your transcript, it decides nothing and
says how to fix it (`R begin --mark`). `../reference/recording.md`, "The
key audit", says what it catches and what it cannot.

## When a quality number counts

A **check** is two runs of one model. **INVALID** means the harness failed,
not the model. A check is VALID unless one of these holds; `R check` tests
them and records the result:

- cases with no verdict (cut off, contaminated, errored) are more than 5% of
  the cases that have a golden. A case with no established golden is not
  answered at all (a run skips it and counts it); one a run did answer, with
  `--include-unscorable` or before 0.0.33, is counted apart as **no
  golden**: that is a gap in the set for a person to fill, not a fault of
  the run;
- the judge doubted more than 2 goldens. A doubt counts only when no run of
  the check matched that golden. A golden doubted in one run and matched in
  the other was reachable, so the doubt is the model's ambiguity: it is
  reported as "doubted, but matched in run X" and goes with the flip;
- a flip is classed `run_failed`.

Otherwise it is VALID. If not, it is **INVALID**, with the test that failed.
The share of questions that flipped is reported with its 95% range, and is
never a test: flips are often the model's gaps, which is what an improve
loop fixes. One run alone
(`R measure --quick`) is recorded as **unverified** and is never a baseline.
Always report the cases with no verdict next to the number, never leave them
out of it silently.

Each flip has one class, set by the flip classifier. It reads the question,
the golden, both answers, both final queries and the model's text. If the
two queries differ in a field, filter, period, population, grain or measure,
and the model does not say which is right, the flip is `model_ambiguous`. An
`answerer_slip` needs a quoted model line that the wrong answer ignored; with
no quote it is not a slip.

| Class | What happened | Who fixes it |
| --- | --- | --- |
| `model_ambiguous` | The model allows two readings (period, population, measure, grain) and the two answers took different ones | the model: a doc line or a default. The only class an improve loop acts on |
| `question_or_rubric` | The question itself is open, or the rubric is too strict or vague | a person, in the set |
| `key_wrong` | The golden is wrong | a person, in the set |
| `run_failed` | Timeout, error, turn limit or contamination | the harness |
| `answerer_slip` | The model says which reading is right, and one answer ignored that line | nobody: noise |

## What counts as scored

Each answer has one **outcome** (`answer.outcome`): `pass` (match), `fail`
(no match), `near` (near match, or a person must decide) or `none` (no
verdict). An answer is **scored** when its outcome is not `none`, so a near
match is scored and is not a pass. A pass rate is passes of scored answers,
in `R check`, the history app and every view of the history package.

## Which questions are stable

A pass rate hides which questions move. Over every run of the model people
use now, against the set it runs now, each question is one of four things:

- **always pass**: it passed every scored try;
- **always fail**: it failed every scored try;
- **unstable**: it passed some tries and failed others, so one run says
  little about it;
- **held**: it has no scored try, or its key is in doubt.

The history app leads with these counts ("15 questions: 11 always pass, 2
always fail, 2 unstable"); the `question_stability` source has them per
question. One run makes every question stable, so the count of unstable
questions means something only after two or more runs of one model.

Stability is a goal: `improve-quality` makes unstable questions stable before
it tries a stable failure, and a candidate that turns one into a stable pass
counts as a fix.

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
  differ. That is all the keep rule reads: the targets, no regression on
  questions that passed before, and both dev and holdout answered (a set
  with no holdout passes that rule). It saves the questions that pass every
  time.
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
measures the editable copy with every kept edit, and applies the
regression rule on every question against the baseline check: a question
that passed both baseline runs and fails both confirm runs is a regression.
A regression rejects every kept candidate, since their edits stack, and
there is no pull request. `R pr` refuses until the confirm check passed. Its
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

`R decide` applies it, by running `eval.py accept`; you never decide it
yourself. The evidence is **pooled**: every run of the base (its check, and
its reruns) is one side, every run of the candidate the other. For each side
it counts passes out of tries. A near_match is a failure for a target,
which must pass outright.

**Before the first candidate, check the judge.** `R judge-check` judges every
baseline answer 3 times. Mixed verdicts on one answer are a rubric problem.
While more than 10% of answers get them, `R candidate` refuses: fix those
rubrics, then `R judge-check --again`.

A candidate is **kept** only if:

- both its check and the base's check are VALID;
- its targets pass more often with it: their pass rate, pooled over every
  target and every try, is higher on the candidate than on the base. Each
  target needs 3 tries on each side first, or 5 when the candidate has one
  target; until then `R decide` asks for reruns. A target that passed every
  try with it is **solved**. One that passed some (2 of 3) stays **open**:
  the edit is kept, and the question is not marked solved;
- there is no regression. A **stable pass** is a question that passed every
  one of 3 or more base tries. It regresses when it fails 2 or more tries
  with the candidate, so it passes 1 of 3 or fewer. One that fails 1 of 3
  is rerun 3 more times on the candidate, and failing once in 6 is noise.
  A question that fails on both models is unstable, not a regression. This
  is what "the holdout does not drop" means;
- nothing but the model changed (same judge, answerer, turn limit);
- no golden the judge doubted is involved, unless a candidate run matched
  it. A base run's match does not clear it, since an edit can change what a
  golden means. A doubt the judge also raised on a base run came before the
  edit, so the edit did not cause it: that question is **held for repair**,
  left out of every rule, and blocks only itself (a held target does not
  count as fixed). A doubt raised only on the candidate still rejects it.

The test split is never used to decide. The base's side is the runs the
candidate's base was measured with (Selection, "Stacking", for a base
screened on `focus`).

When the evidence cannot decide yet, `R decide` answers **more runs needed**,
and says what to rerun on each model: a target short of its tries, and a
question that passed before and failed with the candidate. Each round reruns
those questions 3 times on each model it names, with `R measure --rerun`.
Then `R decide` again. After 2 rounds it decides on what is there: a pass
rate that rose on too few tries makes the candidate **inconclusive**, and a
question that failed once stays noise.

Otherwise it is **rejected**, with the rules that failed.

**Rerunning is measurement, never the fix.** Say why a target fails before
changing anything, and fix that cause (`improve-quality.md`, step 2.1).

## Latency

The latency goal, its two limits and the same-answers rule are in
`../reference/latency-concepts.md`. Read it before a latency workflow.

## Candidate states

Quality: `open` → `kept`, `rejected` or `inconclusive`; `kept` → `pr_opened`
→ `merged` → `published`. Inconclusive is not a rejection: it says the runs
were too few, not that the edit was wrong.

Latency: `open` → `predicted` or `rejected`. A `predicted` candidate is
**proposed**: its annotations are written, with its prediction, and a person
decides. Then `pr_opened` → `merged` → `published`, or straight to
`published` where a person publishes the draft; then `confirmed` (a confirm
replay on the published version returned the same rows) or
`answers_changed` (it did not, on the same data: refused), or `undecided`
(the replay failed, no stored table answered it, or its data moved). Each
confirm replay records one of these three, and the latest is the
candidate's status. A candidate is
not measured before it is published: an editable copy cannot build tables.

An improve loop tries at most 3 candidates. A kept candidate is the base of
the next one. Before each, read the rejected candidates for this target in
the history, and do not repeat one unless you can say what is different. An
inconclusive one is no reason to avoid an edit.

## Set states

Each move from one state to another has one writer. Every change is a new
row with a higher revision, never an edit. `R set-rows` keeps to that when a
set is stored again: a case or golden the same as its latest stored row is
not written, and a changed one (a status edited by hand keeps its
`goldenRevision`) is stored as the next revision. It knows the rows in
`<out>` and, with local storage, in the store; with a loader command it
cannot read the host's storage back, so bump `goldenRevision` (or
`caseRevision`) by hand there.

Each `case` and `golden` row also carries `content_sha`, a hash of its
content, and the hash is part of its `key`. So two different contents at one
revision (two runs that each wrote revision 2) are both kept, and the one
written later (`at`) is read, whatever order they were loaded in. A review
records the `golden_sha` it decided, and settles that content only: an
accept never carries over to a key nobody reviewed. An answer records the
`golden_revision` and `golden_sha` it was scored against.

A batch is loaded once, by its name. When a step writes a batch again after
it was loaded or flushed, and its rows changed (a confirm replay decided a
second time, diagnose run again), `R` writes it under the next name,
`<batch>_w2`, so the new rows reach storage. Never edit a batch file by
hand.

A question (`case.state`):

- `selected`: measured. `R sample-logs keys` and `R set-rows` store a new
  question as `selected`.
- `retired`: kept and not measured, and not sampled from the logs again.
  `R review --retire` moves a question there and `R review --select` brings
  it back. A person decides both; you run the verb. A person may instead let
  an agent decide a held question: the repair agent then retires it, or
  rewords it when it is wrong (never because it reads two ways), with
  `R repair --decide`, which records that the agent chose.

A golden (`golden.status`):

- `verified`: scored. `R sample-logs keys` stores a golden as verified only
  when its two derivations returned the same rows on the truth model, or it
  is a refusal that two different queries confirmed.
- `needs_review`: not scored. Every other golden `R sample-logs keys` stores,
  and the repair agent's `R repair --hold`: a question it could not settle,
  which ends the workflow run "Incomplete: needs a person".
  A person leaves this state with `R review`: `--accept` makes it read as
  verified, `--reject` as `invalid`, which is not scored. A later review of
  the same revision wins, so a rejection can be reversed.
- `provisional`: not scored. Only a set stored with `R set-rows` carries it,
  for a golden nobody has checked.
- `repaired`: scored, and waiting for a person. The repair agent stores it
  with `R repair` during a workflow run (`../reference/repair-agent.md`), as the
  golden's next revision, when it repairs the key or the rubric, or rewords the
  question (a new case revision too). `R review --accept` makes it read as verified,
  `--reject` as `invalid`. Until then every number that counts it is also
  reported without it.

A provisional or invalid golden becomes scored only by a new revision of the
golden. No verb writes one for a question already in the set yet: say so
when a person asks for a golden to be derived again.

## When something is stuck

You are expected to clear blockers yourself, as a person would: look at the
evidence, fix what you may, and carry on. Stop only when the table says to.
Never clear a blocker by changing what is measured: you never edit a
question, never retire one, and never read a held-out key. The repair agent may
reword a question that is wrong, never one that only reads two ways, and a
person (or an agent a person asks) retires one.

| Stuck on | How you know | What you do | Give up when |
| --- | --- | --- | --- |
| The judge doubts a key | `R check` lists a doubted golden; `R decide` says "held for repair" or HALT | Start the repair agent (`../reference/repair-agent.md`) with the question id, the check and runs it was in, and the verdicts `R` printed. It reads the judge's reason and the answers itself, from the run's files, which hold every split's keys, so you do not open them. A held question no longer stops the loop: carry on with the others. Turn each model finding it replies with into a candidate | the repair agent holds it for a person (`R end` then says "Incomplete: needs a person"): list it, with its evidence, in your reply |
| A question passes on one run and fails on the next, with the model unchanged | `R check` lists it as a flip in the baseline | Try a model fix first (`improve-quality.md`, step 2.1): an unstable question usually has two fair readings, or a doc the data contradicts, and a doc that picks the default or corrects the line makes it stable. A question that reads two ways stays as it is: the model names a default, or, with no default, a right answer gives each version labelled and asks which was meant. Start the repair agent when the key or rubric may be wrong, such as a rubric that accepts only one of the model's versions. Not when diagnose names `agent-skill` as its owner: the answering agent's shared skill is at fault, which neither the repair agent nor a model edit fixes. List it in your reply with diagnose's evidence and confidence, and do not target it | as above; for `agent-skill`, never: report it |
| A question fails on every candidate, whatever the edit | the same target is rejected twice, and diagnose's owner is not the model | Ask diagnose whether the question can be answered from the model at all. If the key or rubric may be wrong, start the repair agent. If the question reads two ways, that is a model fix | the repair agent holds it |
| The model does not define a term the answers depend on | diagnose writes an `UNDEFINED-TERM` issue from the judge's `model_gap`, whatever the verdict | A model fix: a candidate that defines the term (a dimension, a filter, or a doc that names the default). Once the model defines it, the question has one reading | never: it is ordinary improve work |
| A model doc says something the data contradicts | diagnose quotes the doc line, and a query you run shows otherwise | This is a model fix: a candidate whose edit corrects the line | never: it is ordinary improve work |
| A rule lives only in views, so a measure used on its own counts the wrong rows | the wrong answer used the measure directly; the view filters | A model fix: state the rule on the measure, or put it in the measure | never |
| The harness failed, but it looks like a result: a package on 0 workers, a refused replay, every query erroring, a cutoff no stored table answered | a check is INVALID, a replay is aborted or undecided, or nearly every answer failed the same way | Find the cause (the host's status, the server's log), fix what is yours to fix (wait for workers, reload, start the server again) and measure again. Never record it as the model's number | the same failure twice in a row: stop, `R end --status stopped --reason blocked`, and report the cause |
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
