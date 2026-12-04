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

- **set**: the target's questions and their goldens. They are stored as
  rows (`case`, `golden`, `review`, `case_ask`, `set_meta`; Recording,
  below) and read through `<target>-opt`'s model. A run works on a copy,
  `<set>`, which `pull_set.py` writes as `cases.jsonl`, `gold/`, `set.json`
  and `slices.json`. Only a question whose state is `selected` is measured
  (Set states, below). Each question has a **split**, chosen once and never
  moved:
  - **dev**: the failures you read to choose an edit;
  - **holdout**: scored, never read; it guards the keep rule;
  - **test**: reported on every run, never used to choose or keep an edit.
- **golden**: a question's answer key; the history app calls it a **key**.
  It is scored only once it is verified (Set states, below). You never read
  one (the blind rule below). A question whose golden is not verified is
  **not scorable**: a run does not answer it (`eval.py run` skips it and
  says how many it skipped; `--include-unscorable` answers them anyway).
- **stored table**: a table `R` writes in storage. Its name is
  `opt_<table>__<batch>` (one batch) or `opt.<table>` (the keyed table
  every batch is merged into by key). Only `<target>-opt`'s model may name one.
- **workload**: the target's queries for a latency measurement, one per line
  with how often it ran (`workload.jsonl`).
- **question**: one thing a person might ask the model. Storage calls it a
  `case`; both words mean the same thing.
- **workflow run**: one request, start to finish, across turns and machines.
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
  golden).
- **check**: two quality measurements of the same model, compared. A quality
  number counts only from a check (below).
- **flip**: a question that passed in one run of a check and failed in the
  other. A `near_match` is neither a pass nor a fail, so a move to or from it
  is not a flip; a missing verdict is counted as no verdict, not as a flip.
- **stable pass**: a question that passed in both runs of a check.
- **candidate**: one attempt in an improve loop: a set of edits to the target,
  in an editable copy. An **option** is one table set the latency simulator
  scored; you write one option, or a mix, as a candidate.
- **stored copy** of a source: the source kept as a table in storage
  (`#(materialize)` on the source, with `storage=` where the host has a
  storage destination). The model is unchanged: the same source, dimensions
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

## The blind rule

You never read a golden: not `cases.jsonl`, `gold/`, `as-received/`,
`judge-regressions.jsonl` or `new_cases.jsonl`, and never a query of
`<target>-opt`'s `goldens`, `key_history` or `answers` source. You never
open the history app's page of a question or an answer: it shows the key to
the person. You never answer a question yourself. The scripts start separate agents that hold the goldens: the
answerer (never sees them), the judge, the flip classifier and the key
deriver. You see verdicts only.

Why: you edit the model. If you saw goldens, the easiest edit would be to
write answers into the model. The number would rise and the model would not
get better.

The scripts keep to the same rule. Nothing a script you run prints holds a
golden's value, its rows or a figure from its rubric: `verify_goldens.py`,
`derive_keys.py`, `import_cases.py`, `pull_set.py` and `R` print statuses,
counts and question ids. Never pass `--show-values`: it is for a person at a
terminal. If a script prints a golden anyway, say so in your reply; it is a
bug.

The repair agent holds goldens too (`../reference/repair-agent.md`). You start it
and hand it what you found; it never sees the model edits of the workflow
run, and what it tells you has the same `[golden]` redaction. You never
repair a key yourself.

Diagnosis agents do hold goldens. What diagnose writes for you (what it
prints, `clusters.jsonl`, `diagnoses.jsonl`, `clustering.md`, the issues) has
every golden value of the questions it names replaced with `[golden]`. Read
only those. Never open a run's `artifacts/` folder: it holds the agents'
transcripts, goldens included.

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
  questions that passed before, and both dev and holdout answered. It saves
  the questions that pass every time.
- **`rerun`**: the questions `R decide` asked to rerun.

`focus` **falls back to `all`** for that candidate, and the measurement
stores what was asked for and why, when it would be too thin to guard the
keep rule: the set has fewer than 30 questions (`small_set`); the candidate
names fewer than 3 targets (`few_targets`); no holdout question passed both
runs of the baseline check (`no_holdout_stable_pass`); or the candidate it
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
it counts failures out of attempts. A near_match is a failure for a target,
which must pass outright.

A candidate is **kept** only if:

- both its check and the base's check are VALID;
- the targets never failed on the candidate, over its attempts on every
  target, AND a one-sided Fisher exact test on (base failures of attempts)
  against (candidate failures of attempts) gives p <= 0.05. A target may be
  unstable (it failed in one base run and passed in another): that is weaker
  evidence, and the test weighs it;
- there is no regression. A dev or holdout question that passed in every base
  run is a regression only if it fails 2 or more of its candidate attempts.
  This is what "the holdout does not drop" means;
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
and says what to rerun: the targets, when they never failed on the
candidate but p > 0.05; a question that failed once on the candidate. Each
round reruns those questions 3 times on each model it names, with
`R measure --rerun`. Then `R decide` again. After 2 rounds it decides on what
is there: targets that never failed but still lack the evidence make the
candidate **inconclusive**, and a question that failed once stays noise.

Otherwise it is **rejected**, with the rules that failed.

## Latency: the goal and when a change counts

**The goal is lower latency for every query a person runs, with every answer
unchanged.** Three numbers say it, each query counted as often as the
workload runs it: the typical query (p50), the slowest 5% (p95), and the
share of runs over 1 second (`slow_query_ms`). The simulator lowers the share
over 1 second first, then the p95, then the p50.

**Build time is a limit, not a cost to net against the time saved.** A table
is built once a day and serves every run of every query it answers. A
customer runs a query 50, 100 or 1,000 times a day, so one long daily build
that saves 2 seconds a run is exactly the trade to make. Never reject an
option because its builds take longer than the time it saved in one replay:
a demo's workload ran each query once, and that count says nothing about how
often a customer will. The two limits are:

- **Refresh cadence**: daily unless the instruction says otherwise; hourly is
  allowed (`max_staleness_hours = 24`, or `1`).
- **Build budget**: all the builds of a day take at most one hour of
  warehouse time (`max_build_ms_per_day = 3600000`), unless the instruction
  sets another.

An option is a go when it is forecast to make at least one query faster by
more than its noise band, changes no answer, and fits the two limits. How
often a query ran only orders what to fix first. Between two options equally
fast, the one with fewer tables wins. An instruction may add a dollar limit
(`max_usd_per_day`, `max_cost_vs_baseline`) or ask for another objective
(`objective = "weighted_ms"` or `"p95_ms"`). All of it is written into the
set's `eval.toml` under `[performance]` before simulating.

**What may be built.** Annotations only; the model's shape stays as it is:

- **A stored copy of a source** (the preferred candidate): the same source,
  read from storage. Serving from storage instead of the warehouse is the
  point of the loop, and a stored copy is the only table that answers a
  distinct count. Prefer the smallest set of stored sources that moves the
  slow queries. A query that reads another source through a join is answered
  from storage only when that source is stored too.
- **A rollup**, where the queries' measures can be added up.

Never stop at "no rollup can answer these queries": score the stored copies.

**What every option reports**: each query's predicted time before and after,
the p50 and p95 before and after, the build time of one refresh, the refresh
cadence, the day's build time against the budget, and the stored size.

**How a stored copy's time is known.** Publisher cannot simulate a read of a
stored source: its dry run says whether the table would build and serve, and
how large it would be, never how long a query on it takes or how long its
build runs. An editable copy cannot build one either. So the simulator
estimates: a copy of at most a million rows answers in `table_read_ms`; a
larger one in its rows over a measured read speed
(`stored_scan_rows_per_second`, and `stored_distinct_rows_per_second` for a
distinct count, which reads far slower), within 4 times either way. The
defaults are what one stored copy measured; set both from this target's own
confirm replay once there is one. Count each source's rows first
(`simulate --count-rows`): a copy whose rows are not known is never chosen.

- **Same answers** is a hard rule: a candidate whose replay changed any rows
  is refused, however fast.
- **Same answers means on the same data.** A stored table holds its source as
  of its last build, so compare the candidate and the baseline on the same
  data: replay both at the same time, right after a refresh, or compare with
  a baseline taken when the table was built. Rows that differ because the
  source's data moved since are not a changed answer: never reject a
  candidate for that. Each replay counts the rows of every source it read;
  when the two replays' counts differ for a source, a query on it with
  different rows is reported as **data moved**: undecided, neither refused
  nor confirmed, until both are replayed on the same data. When the counts
  are equal and the rows differ, the answer changed, and the candidate is
  refused. A count that could not be read is not assumed to have moved.
- **Noise is measured, not assumed.** Each query is replayed 3 times cold; the
  spread is its band. A change smaller than the band is "within noise".
- **Compare like with like.** A confirm run counts only against a baseline
  replayed the same way (cold, same workload, same repeats).
- Every number says how it is known: **exact** (counted), **predicted**
  (estimated by the simulator) or **not knowable** here.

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
  it back. A person decides both; you run the verb.

A golden (`golden.status`):

- `verified`: scored. `R sample-logs keys` stores a golden as verified only
  when its two derivations returned the same rows on the truth model, or it
  is a refusal that two different queries confirmed.
- `needs_review`: not scored. Every other golden `R sample-logs keys` stores.
  A person leaves this state with `R review`: `--accept` makes it read as
  verified, `--reject` as `invalid`, which is not scored. A later review of
  the same revision wins, so a rejection can be reversed.
- `provisional`: not scored. Only a set stored with `R set-rows` carries it,
  for a golden nobody has checked.
- `repaired`: scored, and waiting for a person. The repair agent stores it
  with `R repair` during a workflow run (`../reference/repair-agent.md`), as the
  golden's next revision. `R review --accept` makes it read as verified,
  `--reject` as `invalid`. Until then every number that counts it is also
  reported without it.

A provisional or invalid golden becomes scored only by a new revision of the
golden. No verb writes one for a question already in the set yet: say so
when a person asks for a golden to be derived again.

## When something is stuck

You are expected to clear blockers yourself, as a person would: look at the
evidence, fix what you may, and carry on. Stop only when the table says to.
Never clear a blocker by changing what is measured: you never edit a
question, never retire one (a person does, with `R review --retire`), and
never read a key.

| Stuck on | How you know | What you do | Give up when |
| --- | --- | --- | --- |
| The judge doubts a key | `R check` lists a doubted golden; `R decide` says "held for repair" or HALT | Gather what you may see: the judge's reason, both answers' queries, the model, the data. Start the repair agent (`../reference/repair-agent.md`) with it. A held question no longer stops the loop: carry on with the others | the repair agent finds nothing wrong, or this run already repaired 2 keys: list the question, with its evidence, in your reply |
| A question fails on every candidate, whatever the edit | the same target is rejected twice, and diagnose's owner is not the model | Ask diagnose whether the question can be answered from the model at all. If the question itself reads two ways, report it as a set problem for a person. If the key may be wrong, start the repair agent | the repair agent finds the key right and the model cannot carry it: report it |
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

`R` is `python3 <eval-loop>/scripts/record.py`. Every workflow step is an `R`
verb. `R` holds the workflow run, step numbers, roles and links in
`<out>/state.json`, refuses a step out of order, and writes each batch of rows
as a small CSV named for what it holds. It prints one line per CSV: load each
into storage with `R push` (Where the rows go, below). Where loading is slow
(`R begin --origin hosted`), it prints nothing until `R flush`, once a turn,
which merges the batches into few tables and loads them. `R begin` of the
next task in a workflow run ends the step left open.

**Where the rows go.** The set's `eval.toml` says, under `[storage]`, and
once it is set nobody is asked again. When it has no `[storage]` (`R begin`
says so, and `R push` refuses), stop before the first measurement and ask
the person which they want, with one line on each:

- **Local files** (`kind = "local"`): the rows stay on this machine, in the
  `rows/` folder of the `<target>-opt` package, and a local Publisher serves
  the history app from them. Nothing to set up; nobody else sees them.
- **A loader command** (`kind = "command"`): the rows go to your host's
  storage, where the team's hosted `<target>-opt` reads them. The person
  gives the `append` and `create` commands their host provides.

Write the answer into `eval.toml` and go on:

    [storage]
    kind = "local"            # dir defaults to <[truth] package_dir>/rows

    [storage]
    kind     = "command"
    database = "<name>"
    append   = "<loader> {database} {table} {parquet} --key {key}"
    create   = "<loader> {database} {name} {csv}"

A host that sets `[storage]` itself (`kind = "manual"` when its own tool
loads what `R flush` prints) is never asked. `python3 record.py --help` and
the comment above `storage()` in `record.py` list every placeholder.

Storage holds two kinds of rows:

- **The set.** Questions (`case`), their goldens with both derivation queries
  (`golden`), a person's review of a golden (`review`), how often each was
  asked in a log sample (`case_ask`), and the set's description (`set_meta`).
  A row is never changed: a change is a new row with a higher revision, and
  readers take the highest revision per question.
- **What each run did:** ids, verdicts, timings, classes, numbers and
  versions, and the text below, which a person needs to see why an answer
  got its verdict or why a pull request holds what it does. `record.py`'s
  `STORED_TEXT` is the whole list, with each column's length limit; a longer
  value is cut and ends with `[…]`.
  - Per answer: the answerer's final query (4,000 characters), its answer
    (2,000), and the judge's reason as one line (300). Also seconds, turns,
    tool calls, cost, and the entities the golden depends on with the ones
    retrieval delivered.
  - Per measurement: the answerer and judge models, the turn limit, when it
    ended and what it cost.
  - Per replayed query: its text (4,000), its fastest repeat (with the
    slowest, its noise band) and how often the workload says it ran.
  - Per candidate: `R candidate`'s `--title` (200) and `--what` (2,000).
    Write `--what` for the person who reviews the pull request: what the
    edit is and why, with no golden value in it.
  - Per step: a label R writes ("Baseline, run a of check 1"). A command's
    label is its name, never its arguments or output.

  Nothing else an agent wrote is stored: no transcript, no diagnosis prose,
  no rejection note. An answer that passed states its golden, and a judge's
  reason can quote one, so these rows are as private as the goldens. You do
  not read them: not the `answer` CSVs in `<out>`, and not `-opt`'s
  `answers` source (the blind rule).

**Who sees a golden.** The history app shows goldens to the person: a
question's page and an answer's page show the key's value (or, for a
question the data cannot answer, the refusal that is right), its canonical
and verify queries and each revision. The app is for the people optimizing,
and only modelers can read `<target>-opt`. You are not one of its readers:
the scripts never print a golden to you, and you never query the sources
that hold one.

**Ending a step early.** When a step cannot go on, end it with why:
`R end --status stopped --reason <code>` (or `--status skipped`). The code
is one short lowercase word group, stored in the step's `reason` column and
shown in the app in words ("stopped: the logs could not be read"). Use one
of these when it fits: `logs_unreadable`, `no_questions`, `budget_reached`,
`turn_limit`, `refused`, `check_invalid`, `nothing_to_do`, `blocked`. Any
other `lowercase_code` of at most 40 characters is stored too. A sentence is
refused: put it in your reply. A command `R` runs stores its own exit
(`exit N`). A step that is never ended shows in the app as "no end
recorded", which tells the person nothing: always end it.

Only `<target>-opt`'s model may read these tables, and only modelers can read
`<target>-opt`. The target's own model never names a stored table, and is
the only model package served to an answerer: `R measure` refuses otherwise.
Your notes on a candidate (why it was rejected, what you learned) go in
`<out>/notes/`, and into the pull request.

A check whose run folders are on a machine that is gone is compared from the
stored answer rows (`R begin --resume ... --rows`). Resume also rebuilds
each check's selection: a run's name marks a focus run or a confirm check,
and the questions run a answered come back from its folder or its stored
answer rows, so run b answers the same ones. One that cannot be finished is
dropped with `R check --abandon`.

`python3 record.py --help` lists every verb and flag.

## What you reply

At the end of a workflow, reply with only what the history cannot show: the
headline number, each decision you made and why, and what blocked you. The
history app shows the rest; do not restate it. Every workflow ends by
rebuilding that app (`build-history-app.md`, "Rebuild the app"), and every
reply starts with the link to the app, whose Overview opens with a link to
this run's page.
