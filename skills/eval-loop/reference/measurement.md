<!-- Sampling, the flip-count bar, the A/A band, reading the disagreement set, sorting a question that changes result between tries, and targeted fixes. Read this before quoting any number. -->

# Measurement

## Measurement

**Sample each case once. Spend the budget on more and more varied cases
instead.** Repeats past the first buy very little: variance decompositions of
LLM evaluation put the reduction from extra repeats at a small fraction of
what extra items buy, and a set of five cases run three times cannot support
a claim that fifteen distinct cases can. If a case is genuinely borderline,
re-run that case, not the whole set.

Because a single sample cannot carry a mean, do not report before/after as a
score delta. **Count the cases whose verdict changed** between the baseline
and the post-edit run, discard the unchanged ones, and read the result off
this table:

| Cases that got worse | Cases that must get better to accept |
|---|---|
| 0 | 5 |
| 1 | 7 |
| 2 | 9 |
| 3 | 10 |

Below that bar the change is **unresolved**, not an improvement, and saying
so is the honest report. Note the consequence before you scope a run: a set
of six cases can essentially never clear this bar, so a set that small can
measure a baseline and diagnose failures but cannot defend an edit.

## Calibrate the bar before you trust it

This table was asserted, not measured, and the number it needs is a property of
your harness and your set -- not of this skill. Measure it with an **A/A run**:
the same model, same config, same set, twice, compared with
`scripts/flip_table.py`. Record the result with the set, in `CALIBRATION.md`,
and cite that file when you quote a band.

An A/A flip is unattributable to a CHANGE, because there was no change. That
is not the same as saying it carries no information, and reading it as "noise
by construction" throws away the most useful evidence in the run. See below.

## Read the disagreement set before you average it

**First move on a flip set: read the flipping cases. Second move: establish
the band.** Both, in that order. The band alone is half the information.

A case that flips is a case where the agent found two paths and the model did
not make one of them obviously right. That is a MODEL-quality signal, and
often a cheaper one than a stable failure, because two runs hand you a matched
pair: same question, same model, one right answer and one wrong one, with the
diff between them isolating the cause.

Measured, on a real set. Two arms of one model over 28 cases disagreed on
five. Read as a floor, that is "this set has 18% churn, plan around it". Read
as evidence, it was a single named model defect:

- all five were the same question -- does a blank field on a fee rule match
  every value?
- the two arms produced two discrete query idioms, not scattered answers
- the wrong idiom returned 2 fee IDs where the answer has 443, and 1 where it
  has 390
- the two runs swapped: run 1 was right on one case and wrong on the other,
  run 2 the reverse

A model that documents a rule in prose while leaving an inviting wrong path
reachable produces exactly this: a bimodal coin flip that averages to "noise".
The variance WAS the finding. Averaging the five would have hidden it, and
reading them took a day of manual transcript work that the table now does --
`flip_table.py` prints the two final queries side by side for every flipped
case, and `diagnose.py --compare-run <other arm>` hands the pair to the
diagnosing agent. Add `--both-arms` when the two runs are of the same model
(the two runs of a baseline): it also diagnoses the dev cases that failed only
in the other run, from that run's evidence, and the dev cases that were
`near_match` in both runs. A `near_match` in both is a finding; in one run
only, it is the judge hedging.

Some flips really are noise, and a set with no band cannot tell an improvement
from a wobble, so keep the band. What changes is which you do first, and what
you call the thing before you have looked at it. Prefer **disagreement set**
or **unstable cases** to "churn": the first two name a question, the last
names an answer you have not earned yet.

Re-measure whenever the model, judge, or set changes. This is not a formality:
observed bands have moved by a factor of three across a fortnight of ordinary
work, so a band carried over from a previous configuration is a number with no
claim on the present one.

One A/A is one sample of the flip count, not a distribution. It can show a bar
is too low; it cannot show one is high enough. Treat any measured band as a
floor.

Two consequences worth separating:

- **For acceptance**, the band is the threshold untargeted flips must sit under.
- **For diagnosis**, it is a warning that a single run's failure list is partly
  luck. Pick what to fix from the failures that fail in **both** A/A runs.
  Ranking a backlog by one run's clusters partly ranks which cases were unlucky
  that afternoon.

When you inspect the flips, attribute them before you accept them as
irreducible. A band dominated by the **judge** re-reading an ambiguous rubric is
not answerer noise, and it is not a floor you have to live under: sharpening
those rubrics buys more measurement power than any change to the answerer.

An A/A is not a repeat in the sense the sampling rule forbids. It is a one-off
calibration of the instrument, and the loop's whole acceptance rule rests on
the constant it produces.

## A question that changes result between tries

An unstable question passes on one run and fails on the next, with the model
unchanged. It is never noise until you have sorted it. Each one is one of
three cases, and each case has its own owner:

| Case | How you know | What to do |
|---|---|---|
| The golden is wrong | flip triage says `key_wrong`, or the judge doubts the golden | start the repair agent (`repair-agent.md`) |
| The judge grades it inconsistently | the judge check split on it: the same answer got different verdicts across its 3 judgements | fix the rubric with evidence (`repair-agent.md`, "The rubric") |
| The model is ambiguous | the two answers took different readings: two measures both fit, an undocumented convention, an open period or population | a quality problem: diagnose it and make it a target |

The third case is the common one, and the one most often written off. Two
runs that disagree hand you a matched pair: the same question, one answer
right, one wrong. The difference between their queries usually names the
reading the model left open ("Read the disagreement set", above).

### Who sorts it

You, the conductor. `R` does the first pass for you:

1. `R check` runs flip triage on the two runs of the baseline. Each changed
   question gets a class (`key_wrong`, `model_ambiguous`,
   `question_or_rubric`, `run_failed`, `answerer_slip`) and the reading it
   turned on (period, population, measure, grain, and others).
2. `R judge-check` judges every answer 3 times. After it, `R` prints one line
   per unstable question, naming its case and the next step.

The order `R` applies, first match wins:

1. A holdout or test question: never diagnosed. Go to "Held-out questions"
   below.
2. `key_wrong`: the golden is wrong. Repair it.
3. The judge check split on it: the rubric is graded inconsistently. Fix the
   rubric, then `R judge-check --again`.
4. `run_failed`: a timeout or an error. It says nothing about the model;
   "Voided answers" below says how it is answered again.
5. Any other class: diagnose both runs (`eval.py diagnose --both-arms`). The
   class says where to look first, and names an owner from diagnose's one
   list (`model_ambiguous`: model; `question_or_rubric`: dataset;
   `answerer_slip`: agent-skill). The owner the diagnosis finds decides
   whether the question is a target, not the class and not its reading.

Triage often says `answerer_slip` when the two answers took different
populations or measures. The FeederWatch baseline of 2026-12-10 had two:
a site count that could use either of two measures, and a species count that
counted an empty species level as a species. Both were the model's to settle,
and diagnose, reading both answers and the model, found that: a doc line would
have prevented the wrong query, so the owner is `model`.

### The judge grades it inconsistently

A split judge check means the rubric, not the answer, is the problem: the
judge read one answer three times and could not agree with itself. Fix the
rubric the way `repair-agent.md` says, with evidence:

- read the answer the judge split on, the rubric and the golden;
- name the clause the judge read two ways;
- rewrite that clause so one reading is plainly right, keeping the golden's
  value;
- name the wrong answers the new rubric must still fail (`--still-wrong`).

Never fix it by rewording the question.

### The model is ambiguous

Do not drop the question, reword it or lower its weight. Two readings that
both look right to an agent will look right to a user too. Diagnose it like
any failure. The usual fixes are a model change: a doc that names the default
("site count means sites that counted, not sites that described themselves"),
or a measure that settles the convention.

### Held-out questions

A holdout or test question that changes result is never diagnosed: the loop
must not read its answer, its golden or why it failed. Its coverage is still
checked, from tags only. After every check, `R check` prints, for each
holdout or test question that failed on either run:

- the working questions that share its patterns, most shared first;
- each pair of its patterns that no working question has, with the fix "add
  a working question on A + B".

A pair with no working question is a combination the loop could not learn.
Add working questions on it, in new families (`sizing-a-set.md`, "Growing a
set from the model's surface"). The set audit refuses a set with such a pair
before the next run (`sizing-a-set.md`, "The set audit").

## Voided answers

A voided answer has no verdict because the harness, not the model, stopped
it. There are three kinds:

- **failed**: the answering agent errored, found the server down, or its
  MCP server did not connect. A dead server is never called contaminated
  (`scripts/boxes/measure_rules.py`, `void_kind`, reads the error first);
- **out of turns**: it hit the turn limit in the middle of its answer;
- **contaminated**: it had something it should not have, such as an extra
  tool or a path into the golden.

An answer that finished and was judged is never voided, however wrong it
is. Flip triage reads `run_failed` from the run's own record, never from its
agent: on 2026-12-10 the agent called a holdout flip `run_failed` when both
runs had finished, and that one reply made the check INVALID.

Voided answers are answered again, never written off:

1. `R measure` asks the harness to answer each voided answer once more, in
   the same run. One out of turns gets double the turn limit. The first
   attempt is kept in the run's `voided/` folder and the answer is marked
   recovered. Once run b is measured, `R measure` also answers again any
   voided answer either run still holds, before you run `R check`: you do
   not run `R check --recover` yourself for those.
2. A check whose runs still hold a voided answer is INVALID (test
   `voided`). When that is its only problem, `R check --recover` answers
   each one again in place, then checks the same two runs again. A finished
   check is taken again as the next check number; the earlier one stays
   INVALID.
3. Each answer gets one second attempt, ever. If it is voided again, the
   check stays INVALID: find the cause in the harness.
4. A run with more than half its answers voided is refused. That is a broken
   harness, not a measurement.

**What a run may spend.** `R measure` caps each run at its number of
questions times the measured cost of one answer (the mean over the set's
earlier runs, or a default before any), times a margin, with a floor; the
three numbers and their reasons are in `scripts/boxes/measure_rules.py`
(`cost_cap`). A flag
after `--` (`R measure -- --max-cost-usd 30`) still sets it by hand. When
`R begin` or `eval.py optimize` set a budget for the whole run, `R measure`
refuses a run whose estimate would pass what is left, and says to end the
run as stopped, `budget_reached`. Answering voided answers again (`R
measure` does it itself, and `R check --recover`) is not checked against
the cap or the budget first. It is bounded: each voided answer is answered
once more, and a run with more than half its answers voided is not
recovered. Its cost counts toward the run's spend afterwards.

`R judge-check` and `eval.py diagnose` take `--max-cost-usd` too. With none
given, each caps itself at `measure_rules.calls_cap`: each judgement, or each
diagnosing agent and the grouping agent, priced as one answer. At the cap
neither starts new work: it names what it did not judge or diagnose, stores
no judge check and no findings, and exits 1. What it spent counts toward the
run.

`R check --recover` reads nothing in the set. The harness scores each answer
it gives again, a holdout answer included, the same way it scored the first.

## The check does this part

`eval.py accept` applies the per-case half of all this by itself. It looks for
a second run of the baseline: another complete run with the baseline's exact
pins, the model's included. Two nights with no edit between them are one, so a
set that runs every night usually has it for nothing. `--aa <run>` names one,
and `--aa none` uses none.

A case whose verdict differs between those two runs is **unstable**. Both
runs are the baseline side, and the check counts failures out of attempts on
each side (acceptance-check.md has the rule).

- An unstable failure stays a target: the pass rate pools it with the
  others, and it needs 3 tries on each side like any target.
- A case that passed in every baseline run and fails once on the candidate is
  rerun, not counted. Failing twice, it is a regression.

With no second run the check says so: a fix on a case that fails now and then
needs more runs than one baseline gives. This is why the first thing to do on
a new set, or after any change to the judge or the answerer, is to run the
baseline twice.

The flip-count table above is still yours to read for a broad change. The
check does not apply it.

## What CALIBRATION.md holds

The file lives with the set, beside `cases.jsonl`, and holds one block per
configuration measured. `flip_table.py --calibration` writes the block from the
two runs, so nothing is transcribed by hand:

```
python3 scripts/flip_table.py --a runs/aa-1 --b runs/aa-2 --calibration   >> <set>/CALIBRATION.md
```

Each block names the flip count and the pins the number is a property of:
`datasetVersion`, `datasetSha`, `judgeVersion`, `rubricSha`, `answererModel`,
`judgeModel`, `answererManifest`, `retrievalMode`, `retrievalModel`,
`retrievalJudgeModel`, `target`. A band is quotable only for a
run whose pins all match a block. That is not bookkeeping. A band measured with
a bare-model answerer says nothing about a skills-loaded one, and a band
measured under semantic retrieval says nothing about a lexical run, so a block
that cannot be matched to the run being defended is not evidence about it.

A set with no `CALIBRATION.md` has no band. Say "unresolved" and measure one; do
not carry a number over from another configuration or from another set.

## Which retriever answered

Retrieval is part of the configuration, and locally it changes without being
asked to: with no embedding key the server is lexical, **silently**, and with a
golden a provider that fails partway leaves some calls returning `error` or
`indexing` (no sources) while others rank semantically. Compared across that,
the flips read as a model change.

So every run records `retrievalMode` (`semantic`, `lexical`, `mixed`,
`unavailable` or `unreported`) and `retrievalCalls` from the `retrieval` field of the responses
that answered it. Only a ranking call carries that field: an enumeration or a
targeted lookup comes back without one on a fully semantic server, so those
land in `unreported`, the mode is decided on the ranking calls alone, and a
run is `unreported` only when nothing ranked at all. A run with any search answered
`indexing` or `error` is `unavailable`: those searches returned nothing to score and read as
misses, so `flip_table.py` refuses a pair with such an arm. Wait for the index to be ready and
re-run the arm.

`flip_table.py` refuses a pair whose arms disagree, or where either is
`mixed`, unless `--allow-retrieval-mismatch` says to report anyway. It also
refuses a pair that differs in `retrievalModel` (the embedding model and width
`get_context` reported), `retrievalJudgeModel` (its judge) or `target`
(`local`, `local-proxied` or `platform`): the same mode with another model is
another retriever.
Two lexical arms are a valid pair; the band they produce is a band for lexical
retrieval and for nothing else, and the block records that.

`unreported` on both sides is reported and allowed, because refusing every run
written before the harness recorded this would make the gate unusable rather
than safe. It is not evidence that the arms matched.

## Timings have a band too

A query replay (`query-performance.md`) times queries rather than scoring
answers, and timings move with nothing changed: a warm cache, a busy warehouse,
another tenant. Two replays of one version, back to back, measure how far. Set
`[performance] latency_band` in `eval.toml` from that, not from the default
(`latency-concepts.md`), before you call a 25% speedup real. The floor
(`[performance] min_delta_ms`) keeps a 2 ms
query that took 4 ms out of the count. Changed rows are never noise: they block,
whatever the band.

## A band belongs to the cases it was measured on

A noise band measured on the whole set says nothing about a 15-case slice, and
one measured on one slice says nothing about another. So:

- A targeted run is judged by the per-case rules below: name the cases first,
  then they flip, in two post-edit arms.
- Quote an aggregate band for a slice only when it was measured on that same
  slice (`flip_table.py --set <set> --slice <name> --calibration` records the
  slice in the `CALIBRATION.md` block).

**Comparison is per case.** `flip_table.py` sets a case aside, and lists it,
when its `question_sha` or `golden_revision` differs between the two runs: that
case was not the same case, and a flip across the edit is the edit. Every other
case stays comparable, so a stored full run survives one case's key being
fixed. This loosens nothing about the judge: the run-level pins (judge model,
`rubricSha`, `judgePromptSha`, answerer model, retrieval mode) must still match
for a band to be quoted.

## A targeted fix needs a targeted test

The flip-count table is the right instrument for a broad change and the wrong
one for a narrow fix. A fix that repairs three cases on a 49-case set moves the
total by three -- inside the noise band an A/A already produces -- so a
mechanically-verified repair reports as no effect and gets abandoned.

This is not a hypothetical failure mode: a mechanically verified repair, where
each fixed case now matches its golden exactly, can read as "no effect" on both
of two set-total comparisons. Worked examples are in the set's `CALIBRATION.md`.

So for a narrow fix use `scripts/flip_table.py --targets --noise-band`:

1. **Name the cases before the run.** Pick them from the stable failures of the
   A/A, never from a single run. Choosing them afterwards is choosing the answer.
2. Accept on the targeted cases: they were failing, they now pass, and none of
   them broke.
3. Separately require the untargeted flips to sit **at or below the A/A band**.
   That is what rules out a fix that trades one set of cases for another --
   above the band, investigate before accepting, however good the targets look.
4. **Run the post-edit arm twice and pass both** (`--b --b2`). The band counts
   flips; it never asks which cases flipped, and that is the hole. Noise
   scatters, so an untargeted case that breaks in *both* post arms is a real
   regression however small the count is.

Report both. A targeted win with untargeted flips above the band is not a win,
and a set-total that moved by less than the band is not evidence of anything
either way.

Step 4 exists because the band alone has accepted a real regression: an edit
whose untargeted flip count sat inside the band, but where the same untargeted
case broke in every post arm. One arm cannot tell that from a coin toss.

The reason to expect this, rather than treat it as bad luck: **a correct new
entity is not a safe one.** Adding a measure changes what agents reach for on
questions nobody was thinking about, so a well-named addition can pull a
neighbouring question onto the wrong denominator. That makes the untargeted
half of the acceptance check the half that matters, and it needs two arms to be
readable at all.

The one retrieval number this loop reports is **per-question entity recall**:
of the entities each golden answer depends on, how many did the agent's own
`get_context` calls deliver (`skill:eval-answer`, `scripts/score_retrieval.py`;
delivered means returned as a ranked entity, under a sibling source, or named
in a returned source's documentation). It is measured on the agent's real
search text against real questions, so it needs no hand-written terms. Read
it within an arm, to attribute a failure; it moves with the answerer, so a
cross-arm comparison of retrieval *itself* is not what an answer run is for.
To compare retrieval on fixed requests, with no answerer, replay them:
`retrieval-replay.md`, beside this file.
Coverage (can the model answer this at all) is a property of the model and its
data and is never reported under a retrieval heading.

If the contaminated fraction of attempts exceeds 0.1 (or any contamination,
on a run smaller than 10), the run is a harness failure. Do not publish a
model score.
