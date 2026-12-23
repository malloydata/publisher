# Concepts for the optimize workflows

Read this file whole before any workflow in this folder. The workflows use
these words and rules without defining them again.

"Your host's setup" means the parts that depend on where a workflow runs: how
the set is pulled, where rows are loaded, how logs are read, where the
editable copy is, and whether a pull request is opened. On a laptop with a
local Publisher, that setup is `../reference/optimizing-locally.md`.

## What is optimized

The **target** is one Malloy **package** (a folder of models named by its
`publisher.json`). A published package is a numbered version that never
changes. You edit an editable copy (a branch, or your host's draft), and a
person publishes.

- **Quality**: the share of the set's questions that a blind answerer gets
  right using only the model. You raise it by editing the model.
- **Latency**: how long each of the target's queries takes, in ms. You lower
  it with materialization annotations, so a query reads a stored table built
  on a schedule instead of the warehouse. The model's shape does not change.

## The words

- **history package**: one package per environment, named `optimization`.
  It holds the history model over the stored tables (`history.malloy` and the
  files beside it), `index.malloy`, which publishes the sources to query, its
  data app, and each quality target's frozen truth model in
  `truth/<target>/`. It holds every golden, so only modelers read it; it is
  never a target and never served to an answerer. A run only adds rows; a
  person publishes it. An older set may use its own (`<target>-opt`): read
  the name from set.json's `truthPackage`.
- **target list**: the packages the loops optimize and which loops are on
  for each (`R target`, the `target` table). With no target named, a run
  takes the listed one whose loop ran longest ago (`targets -> next_quality`
  or `next_latency`).
- **set**: the target's questions and goldens, stored as rows (`case`,
  `golden`, `review`, `case_ask`, `set_meta`) and read through the history
  package. A run works on a copy, `<set>`, that `pull_set.py` writes as
  `cases.jsonl`, `gold/`, `set.json` and `slices.json`, with holdout and test
  goldens in `held-out/`. Only a question in state `selected` is measured
  (`../reference/set-states.md`).
- **group** (a question's `split`, fixed when it enters the set): **working**
  (`split: dev`, the failures you read to choose an edit), **holdout** (scored,
  golden never read, guards the keep rule) and **test** (reported every run,
  never used to choose or keep an edit). A question moves only from holdout or
  test to working, never back. Sizes and shares: `../reference/sizing-a-set.md`.
- **golden**: what a question is scored against. Which statuses are scored:
  `../reference/set-states.md`. A question with no scorable golden is
  **not scorable**: `eval.py run` skips it and says how many
  (`--include-unscorable` answers them anyway).
- **stored table**: a table `R` stores, every batch merged into it by key:
  `rows/<table>.parquet` in the history package locally, `opt.<table>` in the
  hosted record database. Only the history package's `record.malloy` names
  one.
- **set version**: the set as one run measured it, a hash of `cases.jsonl`
  and `set.json` (`set_sha`). Two runs measured the same set when their
  `set_sha` match.
- **workload**: the target's queries for a latency measurement, one per line
  with how often it ran (`workload.jsonl`).
- **question**: one thing a person might ask. Storage calls it a `case`.
- **workflow run**: one request, start to finish, across turns and machines.
  `R begin` opens it and makes its id (`261204070312_3fa9c1`). It can hold
  several workflows in turn (`sample-logs`, then `measure-quality`, then
  `improve-quality`).
- **step**: one thing a workflow run did: a workflow starting, or a command
  inside it. A step you cannot finish is ended with a reason code. A command
  that failed and then passed reads as **retried**, never as a stop.
- **measurement**: one eval run (each selected question answered once and
  judged) or one replay (every workload query timed). `R measure` makes one.
  `R` also says **run** for it ("run a", "run b"); the history app always says
  measurement.
- **answer**: one question answered once in one measurement, with its
  verdict (`skill:eval-judge`). Its outcome: below, "What counts as scored".
- **check**: two quality measurements of one model, compared. A quality
  number counts only from a check.
- **flip**: a question that passed in one run of a check and failed in the
  other. A move to or from neither, or a missing verdict, is not a flip.
- **stable pass** and **regression**: `../reference/keep-rule.md`.
- **candidate**: one attempt in an improve loop, a set of edits in an
  editable copy. An **option** is one table set the latency simulator
  scored; you write one option, or a mix, as a candidate.
- **stored copy** of a source (`#(materialize)`): the source kept as a table
  in its own warehouse; it answers any query on the source. A **rollup**
  (`#(rollup)` on a measure) keeps a measure added up at a grain and answers
  only queries at that grain or coarser whose measures add up.
- **build budget**: the most warehouse time a day's builds may take
  (`max_build_ms_per_day`, one hour unless set).
- **base**: the model a candidate starts from: the published model, or the
  last kept candidate of this workflow run. Kept edits stack.
- **targets** of a candidate (`--targets`): the working questions it is meant
  to fix, named before it is measured. Not the target package.
- **rerun**: a run of only the questions `R decide` asked for, on one model.
- **slice**: part of a selection measured in one sitting (`--slice`).
- **selection**: which questions one measurement answers: `all`, `focus` or
  `rerun` (below).
- **role** of a run: **baseline**, **candidate** or **confirm**. `R` sets it.
- **recently asked**: asked in the 7 days before a check (below).
- **confirm check**: one check of every question with every kept edit,
  when any candidate was screened (on `focus`, or by the search check).

## Who reads which golden

This section is the rule for the conductor and for the repair agent.

**The conductor may read the working questions**: their goldens, rubrics and
derivation records (`cases.jsonl`, `gold/`), the truth model, the verdicts
`R` prints, what diagnose writes, and the dropped candidates. Read a working
golden whenever it helps you see why an answer failed. A golden or rubric
that looks wrong goes to the repair agent (`../reference/repair-agent.md`).

**The conductor never reads a holdout or test golden.** Their questions are
readable: `cases.jsonl` holds every question's text, split and tags, with
`"keySealed": true` in place of a held-out golden.
`python3 <eval-loop>/scripts/topic_map.py --set <set>` maps coverage: per tag,
how many questions of each group carry it, with each held-out question marked
`NOT COVERED` when no working question shares a tag. Why: holdout checks that
an edit generalizes, and test is the number people read. An edit chosen with
their goldens in view would fit those answers.

**Where held-out goldens are.** `pull_set.py` and `R begin` move every
holdout and test golden, with its derivation record, into `<set>/held-out/`.
A question moved to working gets its golden back on the next seal; sealing
never moves `datasetSha`. On a laptop the seal is a separate folder plus the
golden audit below, not a file permission.

**Places the conductor never opens**: `<set>/held-out/`, `as-received/`,
`new_cases.jsonl`, `judge-regressions.jsonl`, a run's `artifacts/` and
`events.jsonl`, the stored `golden` and `answer` tables, the history
package's `goldens`, `golden_history`, `answers`, `stored_golden` and
`stored_verdict` sources, and the history
app's page of a holdout or test question. Never pass `--show-values`. The
judge's reasons reach you through diagnose and the repair agent.

The app's other pages hold to the same rule, so you can read a run's page
and a change's as text, with the command below. The app names a held-out
question "Held-out question <qid>", with no text, for a person; the command
leaves the id out, so never open those pages another way. They count the held-out questions of a finding and of the
routes written for a change, and list none of their routes, the reasons a
route is stale, or the query of an answer. A finding stores none of that
for a held-out question either.

**To read a page as text**, run `python3 <eval-loop>/scripts/read_pages.py --app
"<the app's address>" --page run/<workflow run id> --page candidate/<candidate
id>`. The app draws its pages in the browser, so fetching its address returns
no words. The command opens each page in a headless browser, opens every
folded section and prints the text; `--out <folder>` keeps one file a page,
and `--all` reads every page that needs no id (Quality, Search, Runs,
Changes). It refuses a question's page and an answer's: those show a held-out
question's text and the query of its right answer, and a person reads them
in a browser. It needs node and Playwright's headless browser, and says how
to get them when they are missing.

**Agents that hold every golden**: the judge, the flip classifier, the golden
deriver, diagnose's agents, the improver `improve.py` starts (it is pointed at
the set's `cases.jsonl`, which holds held-out goldens unless the set is sealed,
and opens it only after its edit is final; eval-improve Step 4) (all started
by scripts), and the repair agent (started by you). The answerer sees no golden, working ones included.

**What anyone writes into the model**: never a golden's value, rows or
query, a working golden included; describe how to compute the answer. Every
quality candidate's edit, whoever wrote it, is checked against every golden
when `R candidate` opens it and again at `R decide`
(`propose_rules.check_candidate`, `leaked_golden`). A held-out golden in the
edit refuses and cannot be passed. A working golden needs `--why "business
constant: ..."` when the figure is not the answer. `improve.py` runs the same
check on its own edits (`--leak-ok <qid> --why "..."`).

**The golden audit.** It reads the conductor's own transcript since `R
begin` (`scripts/golden_audit.py`), found by the mark `R begin` prints last,
so never send its output to `/dev/null`. It is free and runs at `R begin`,
before every step that costs money, at `R show`, and at `R candidate`, `R
decide` and `R end`; a latency run that judged no answer is not audited. A shell command, a file read or a search that names one
of the places above voids the run, whether or not it opened the place: the
audit cannot tell, so it counts the call as a read. Write your notes with a
file tool, never with a shell command, and never type the sealed folder's
name in one. Text you receive is not counted, and neither are your own `R`
and `eval.py` commands, but another command on their line is.
A void run measures and decides nothing more: every command gives the same
refusal, and `R show` says the one thing to do. The call stays in the
session, so start again from a fresh session; there `R begin --take-over`
keeps a paid base check when the run stopped before its first candidate.
When the audit cannot find your transcript it says how to fix it (`R begin
--mark`); with none, it records `golden_audit_skipped`. What it can and
cannot catch: `../reference/recording.md`, "The golden audit".

## When a quality number counts

`R check` tests two runs of one model and records VALID or INVALID (the
harness failed, not the model). It is INVALID, naming the test, when:

- answers with no verdict are more than 5% of the answers with a golden
  (`score_rules.MAX_UNSCORED_SHARE`; neither is a verdict here). A question
  with no established golden is skipped and counted; one a run answered
  anyway is counted apart as **no golden**, a gap for a person;
- the judge doubted more than 2 goldens (`score_rules.MAX_DOUBTED`), counting
  only a golden no run of the check matched; a doubted golden matched in the
  other run is reported as "doubted, but matched in run X" and goes with the
  flip;
- a flip is classed `run_failed`, or an answer is still voided
  (`../reference/measurement.md`, "Voided answers").

The share of questions that flipped is reported with its 95% range and is
never a test. One run alone (`R measure --quick`) is recorded as
**unverified** and is never a baseline. Always report the answers with no
verdict next to the number.

Each flip gets one class from the flip classifier, which reads the question,
the golden, both answers, both final queries and the model's text. The owner
comes from eval-diagnose's list and only says where to look first: the flipped
question is then diagnosed like any other, and Diagnose's owner decides, not
this column. It is one agent call per flip no run's own record settled. `R check` prints what the calls cost, and `R show` counts it in the run's spend.

| Class | What happened | Owner |
| --- | --- | --- |
| `model_ambiguous` | The model allows two readings and the answers took different ones | model |
| `question_or_rubric` | The question is open, or the rubric too strict or vague | dataset |
| `golden_wrong` | The golden is wrong | dataset |
| `run_failed` | Timeout, error, turn limit or contamination, read from the record | none: not a finding |
| `answerer_slip` | The model says which reading is right (a quoted line) and one answer ignored it | model: the answer changed between tries |

## What counts as scored

Each try has one **outcome** of the framework's (`reference/framework.md`,
"What is scored"): right, right by another route, followed the set's policy
for an unclear question, or wrong, with a tag for how. Close is wrong: there
is no near match. In the record (`verdict.outcome`) any right outcome is
`pass` and wrong is `fail`; `unsure` (the judges were not sure; a person
decides) is **neither**, `not_counted` (the judge says the golden is wrong)
and `none` (no verdict) are in no total. The pass rate is passes over passes
plus fails; unsure is counted beside it everywhere a rate is shown. The rule
is `scripts/boxes/score_rules.py`.

## Which questions are stable

Over every run of the model people use now, against the set it runs now,
each question is **always pass**, **always fail**, **unstable** (passed some
tries, failed others) or **held** (no scored try, or its golden in doubt).
The history app leads with these counts; `question_stability` has them per
question. They mean something only after two or more runs of one model.
An unstable question is a failure with a finding (eval-diagnose, "A question
unstable across tries"). A question is **right** only when every try of the
newest check of the current model was right: `R show`, `R end` and the loop's
stop count it so, and say an unstable one apart.
`improve-quality` makes unstable questions stable before it tries one that
failed every try. A baseline check (two runs, nothing changed) measures how
many questions flip with nothing changed (`set_noise`); each one is still a
failure to fix.

## How sure a pass rate is

`R check` gives each pass rate, per group and whole, with a **95% range**
(Wilson): "6 of 7, 49% to 97%". When two ranges overlap, do not report a
difference.

## Selection

You choose a check's selection with `R measure --select all|focus`; run b
answers exactly run a's questions.

- **`all`** (default): every question. Every baseline, `measure-quality` and
  confirm check is `all`.
- **`focus`**, for a candidate's check only: its targets, every holdout
  question that passed both baseline runs, and as many working questions that
  passed both, drawn by a hash seeded with the workflow run. The keep rule's
  score is then over the targets and that working sample, the holdout guard
  over those holdout questions.
- **`rerun`**: the questions `R decide` asked to rerun.

`focus` falls back to `all`, and says why, when the set has fewer than 30
questions (`small_set`), the candidate names fewer than 3 targets
(`few_targets`), no holdout question passed both baseline runs
(`no_holdout_stable_pass`), or the candidate it builds on was measured on
`all` (`base_kept_on_all`). Say the fallback in your reply.

`R` refuses, saying what to do instead: `--select focus` with no baseline
check of every question in this workflow run, or outside a candidate's check;
`--select` with `--quick` or `--rerun`; a different selection for run b. A
check's "5% with no verdict" counts against its selection's size.

**Stacking.** A candidate kept on `focus` or by the search check is the next
one's base model, but every later keep rule compares with the baseline check
of every question, not with the kept candidate's screen.

**Confirm check.** An edit kept on `focus` or by the search check has not
been measured on every question. The next answer-phase candidate stands on
it, and that candidate's check of every question is its answer check too;
with no such candidate, measure the kept edits alone before the pull
request: `R measure`, `R measure`, `R check`, `R decide`. Against the
baseline check, no holdout question that passed both baseline runs may fail
both runs. Edits kept at search showed their gain there, so here they must
lose no question. Any other edit needs net above 0. The rule is
`confirm_quality` in `scripts/boxes/decide_rules.py`. A condition it could
not read leaves the check undecided, never kept
(`../reference/keep-rule.md`, "When it cannot decide yet"). A loss drops every edit
the check measured: their edits stack, and nothing tells which one lost. To
find it, reopen them and confirm them again in parts
(`../reference/keep-rule.md`, "Reopening a decided candidate"). A candidate
kept on a check of every question needs none: that check is its confirm
check. `R pr` refuses until it passes. Its test group is the result the pull
request reports.

## Recently asked

`sample-logs` stores how often each stored question was asked in its window
(`case_ask`). The history app's `recently_asked` view reads every check that
way:

- **Headline**: "k of N recently asked questions passed", over holdout and
  test only, with the 95% range. A question passes when every run of the
  check that scored it passed.
- **Beside it**: the share of the window's asks those N hold; the same count
  over every group and over test alone; and a pass rate weighted by asks (no
  range).
- **Never a rate over fewer than 10 questions.** With fewer, use the check's
  test group if it has 10 or more, else every group together; with fewer than
  10 scored in all, give the count and no rate. Say which number it is.

Compare two checks' recently asked figures only by whether their ranges
overlap.

## The keep rule (quality)

> Look at gains and losses, and typically pick the best net result, but if
> there is a ton of movement, or bad failures or losses on easy or critical
> questions, then use judgement.

`R decide` applies it. The rule, its numbers and when it asks for your
judgement: `../reference/keep-rule.md`. Read it before your first `R decide`.

Before the first candidate that costs an answer check, run `R judge-check`;
`R candidate` refuses while it is missing or too many answers get mixed
verdicts. A candidate the search check screens is not asked, and a
reason given once holds for the rest of the workflow run. The limit and what to do:
`../reference/checking-the-judge.md`. Every gate `R` lets you past with
`--why` stores the reason on the row.

## Latency

The latency goal, its limits and its keep rule: `../reference/latency-concepts.md`.
Read it before a latency workflow.

## Candidate states

Every candidate ends **kept**, **dropped** or **undecided**, with a reason
(`../scripts/boxes/decide_rules.py`, `REASONS`). Undecided means no decision
yet (more tries, a measurement that cannot be trusted, or a person must act).
It is never a drop and can be decided again.

- Quality: `open` -> kept, dropped or undecided; kept -> `pr_opened` ->
  `merged` -> `published`.
- Latency: `open` -> `predicted` (annotations written with a prediction; a
  person decides) or dropped; then `pr_opened` -> `merged` -> `published`,
  or straight to `published` where a person publishes the draft. A confirm
  replay over the built tables then decides it by the latency keep rule
  (`../reference/latency-concepts.md`, "The keep rule"): kept only with a
  measured gain on a query it was aimed at. On a direct
  connection a local server builds the tables, so the confirm replay can run
  before publishing (`improve-latency.md`, step 3.7).

**When the loop stops** is a script's rule (`../scripts/boxes/loop_rules.py`):
an attended improve run stops at `MAX_CANDIDATES` candidates that cost an
answer check (`R candidate` refuses one more without `--max-tries` and
`--why`); edits decided at the search check count only against the
search loop's own limits (`SEARCH`). It also stops when the money spent reaches its
cap (`eval.py optimize --budget-usd`), when every working question is right
on every try (with the objective `first_search`, only once the search phase
has ended: `improve-quality.md`, "The objective"), or when no open finding owned by
`model` or `package-skill` is left. The nightly routine tries 1 edit and
stops after 3 dropped in a row. A kept candidate resets the count of drops in
a row; an undecided one counts as tried, never as a drop. Stopping for any
other reason (a check INVALID twice, a blocker you cannot clear) is your
judgement: end with `R end --status stopped --reason <code>` and say why. Before each candidate, read the
dropped candidates for this target, and do not repeat one unless you can say
what is different.

## Set states

Each move of a question or golden has one writer, a command, never a hand
edit. The states and commands: `../reference/set-states.md`. A set kept only
as files, with no `R`: `../reference/golden-side-door.md`.

## When something is stuck

Clear blockers yourself, as a person would. Never clear one by changing what
is measured: never edit or retire a question, never read a held-out golden.
The repair agent may reword a wrong question, never one that only reads two
ways; a person retires one.

| Stuck on | How you know | What you do | Give up when |
| --- | --- | --- | --- |
| The judge doubts a golden | `R check` lists it; `R decide` says "held for repair" or leaves the candidate undecided (`doubted_golden`) | Start the repair agent (`../reference/repair-agent.md`) with the question id, the check and runs, and the verdicts `R` printed. It reads the run's files itself. Carry on with the other questions; turn each model finding it replies with into a candidate | it holds the question for a person (`R end` says "Incomplete: needs a person"): list it with its evidence |
| A question flips with the model unchanged | `R check` lists a flip in the baseline | Try a model fix first (`improve-quality.md`, step 2.1). A question that reads two ways stays as it is: the model names a default, or a right answer labels each version. Start the repair agent when the golden or rubric may be wrong. When diagnose names `agent-skill`, target it when you can say what a model doc would change for the agent; otherwise report it | as above |
| A question fails on every candidate | the same target dropped twice, and diagnose's owner is not the model | Ask diagnose whether the model can answer it at all. A wrong golden or rubric: the repair agent. Two readings: a model fix | the repair agent holds it |
| The model does not define a term answers depend on | an `UNDEFINED-TERM` issue from the judge's `model_gap` | A candidate that defines it (a dimension, a filter, or a doc naming the default) | never |
| A model doc says something the data contradicts | diagnose quotes the line; a query shows otherwise | A candidate that corrects the line | never |
| A rule lives only in views, so a measure used alone counts the wrong rows | the wrong answer used the measure directly | State the rule on the measure, or put it in the measure | never |
| The harness failed but looks like a result (0 workers, a refused replay, every query erroring) | a check is INVALID, a replay aborted or undecided, or nearly every answer failed alike | Find the cause (host status, server log), fix what is yours, measure again. Never record it as the model's number | the same failure twice in a row: `R end --status stopped --reason blocked --why "<the cause>"`, and report it |
| An `R` command fails with an error of its own | it ends with a Python error, not a refusal that says what to fix. `R` stored a row for it, and the app shows the run as blocked until the command works or the run goes on | Run it once more. If it fails again, look for the cause (`python3 --version` is 3.11 or newer; the folder and files the error names are there). Never edit the script to get past it | it fails the same way: `R end --status stopped --reason blocked --why "<the error and what you tried>"`, then load the rows (`R flush`) so the app shows it, and report it |
| The budget runs out | `R` or the host says so | Finish the step in hand, `R end --status stopped --reason budget_reached` | always: say how far you got |

A blocker you cannot clear is a finding, not a stop: name it, what you saw,
what you tried, and who can fix it, then carry on. When you clear something
by a step no workflow names, add a line to `<out>/notes/hand-fixes.md` before
`R end` (what was stuck, how you knew, what fixed it) and name it in your
reply.

## Recording

`R`, its tables and loading them: `../reference/recording.md`. Read it whole
before your first `R` command.

## What you reply

At the end of a workflow, reply with only what the history cannot show: the
headline number, each decision you made and why, and what blocked you. Every
workflow ends with "Rebuild the app" (`build-history-app.md`). Every reply
starts with the link to the app.
