<!-- Sampling, the A/A band, reading the disagreement set, sorting a question that changes result between tries, voided answers and the cost cap, when a check counts, and targeted fixes. Read this before quoting any number. -->

# Measurement

## Sample widely, not repeatedly

Spend the budget on more and more varied cases, not on repeats of the same
case. A borderline case can be rerun on its own; the whole set should not be.
Do not report before and after as a score delta from single runs. Whether an
edit is kept is decided by `keep-rule.md`.

## The A/A band

How much a set moves with nothing changed is a property of your harness and
your set. Measure it with an **A/A run**: the same model, config and set,
twice, compared with `scripts/flip_table.py`. Record it with the set in
`CALIBRATION.md` (below) and cite that file when you quote a band.

- Measure it again whenever the model, the judge or the set changes. A band
  from another configuration has no claim on this one.
- One A/A is one sample. It can show a band is too low, never that it is high
  enough: treat it as a floor.
- The band never decides whether an edit is kept: that is `keep-rule.md`, and
  its code reads no band. It tells you how far to trust a difference between
  two runs. For diagnosis, a question that fails in one A/A run and not the
  other is unstable: a failure with a finding of its own (below), never luck.
- A band driven by the judge rereading an ambiguous rubric is the rubric's to
  fix. Sharpen those rubrics.

`eval.py accept` looks for a second run of the baseline by itself: another
complete run with the baseline's exact pins, the model's included. Two nights
with no edit between them are one. `--aa <run>` names one, `--aa none` uses
none. With no second run the check says so. So on a new set, or after any
change to the judge or the answerer, run the baseline twice first.

## Read the disagreement set before you average it

Read the flipping cases first, then establish the band. Two runs that disagree
hand you a matched pair, one answer right and one wrong, and the difference
between their queries often names what went wrong: a reading the model left
open, a golden, a rubric, or a slip. Which it is, and who owns it, is decided
by sorting and diagnosing the flip (below), not by the flip itself.

`flip_table.py` prints the two final queries side by side for every flipped
case, and `diagnose.py --compare-run <other run>` hands the pair to the
diagnosing agent. Add `--both-arms` when both runs are of the same model: it
also diagnoses the working cases that did not pass in only one run.
Each is a finding: these are the **unstable cases**.

## A question that changes result between tries

An unstable question passes on one run and does not on the next with the
model unchanged. It is a failure: `R check` writes its finding, naming the
flaky half (eval-diagnose, "A question unstable across tries"). Sort each one:

| Case | How you know | What to do |
|---|---|---|
| The golden is wrong | flip triage says `golden_wrong`, or the judge doubts the golden | start the repair agent (`repair-agent.md`) |
| The judge grades it inconsistently | the judge check split on it: one answer got different verdicts when it was judged again | fix the rubric with evidence (below) |
| The model is ambiguous | the two answers took different readings: two measures both fit, an undocumented convention, an open period or population | diagnose it and make it a target |

The third case is the common one. Do not drop the question, reword it or lower
its weight: two readings that look right to an agent look right to a user too.
The usual fix is a doc that names the default, or a measure that settles the
convention.

### Who sorts it

You, the conductor. `R` does the first pass:

1. `R check` runs flip triage on the two runs of the baseline. Each changed
   question gets a class (`golden_wrong`, `model_ambiguous`, `question_or_rubric`,
   `run_failed`, `answerer_slip`) and the reading it turned on (period,
   population, measure, grain and others). `run_failed` is read from the run's
   own record, never from the triage agent.
2. `R judge-check` judges a sample of the answers again
   (`checking-the-judge.md` has how many), then prints one line per unstable
   working question, naming its case and the next step, and one line that
   counts the held-out ones.

The order `R` applies, first match wins:

1. A holdout or test question: never diagnosed (below).
2. `golden_wrong`: repair the golden.
3. The judge check split on it: fix the rubric, then `R judge-check --again`.
4. `run_failed`: a timeout or an error. It says nothing about the model; see
   "Voided answers".
5. Any other class: diagnose both runs (`eval.py diagnose --both-arms`). The
   class says where to look first. The owner the diagnosis finds
   (`skill:eval-diagnose`) decides whether the question is a target, not the
   class.

An `answerer_slip` is evidence the answer is flaky: its owner is `model`, as
for any unstable question.

### Fixing a rubric the judge split on

The judge read one answer more than once and could not agree with itself, so
the rubric is the problem. Read the answer, the rubric and the golden; name
the clause the judge read two ways; rewrite it so one reading is plainly
right, keeping the golden's value; name the wrong answers the new rubric must
still fail (`R repair --still-wrong`, `repair-agent.md`). Never reword the
question.

### Held-out questions

A holdout or test question that changes result is never diagnosed: the loop
must not read its answer, golden or failure. Its coverage is checked from tags
only, before a run and whatever passed: the set audit lists each held-out
pattern and pair of patterns no working question has, with the fix "add a
working question on A + B" (`sizing-a-set.md`, "Growing a set from the model's
surface"), and refuses the set until it is fixed. After every check, `R check`
prints how many held-out questions failed on either run and nothing else: a
failed question's patterns can say which it is. Flip triage, `flip_table.py`,
`R judge-check`, `R decide` and diagnose count them too, and name none. Which
held-out question failed, passed or changed is for a person to look up.

## Voided answers

A voided answer has no verdict because the harness, not the model, stopped it
(`scripts/boxes/measure_rules.py`, `VOID_KINDS`):

- **failed**: the answering agent errored, found the server down, or its MCP
  server did not connect. A dead server is never called contaminated;
- **out of turns**: it hit the turn limit mid-answer;
- **contaminated**: it had something it should not have, such as an extra
  tool or a path into the golden.

An answer that finished and was judged is never voided, however wrong. Voided
answers are answered again, never written off:

1. `R measure` answers each voided answer once more, in the same run
   (`run_baseline.py --recover`). One out
   of turns gets double the turn limit (`RECOVERY_TURN_FACTOR`). The first
   attempt is kept in the run's `voided/` folder and the answer is marked
   recovered. Once run b is measured, `R measure` also answers again any
   voided answer either run still holds, before `R check`.
2. A check whose runs still hold a voided answer is invalid (test `voided`).
   When that is its only problem, `R check --recover` answers each one again
   in place and checks the same two runs again as the next check number.
3. Each answer gets one second attempt, ever. Voided again, the check stays
   invalid: find the cause in the harness.
4. A run with more than `VOID_SHARE_LIMIT` of its answers voided is refused,
   and not recovered. That is a broken harness, not a measurement.

An **unfinished** answer is not voided. The agent wrote nothing but promises to
answer, with nothing outside it to blame. An answer with any other sentence in
it, before the promise too, goes to the judge. It gets the same one
second attempt, on every run, and unfinished again it counts as not right, under
its own tag and apart from the model's failures.

**The run's status** (`measure_rules.run_status`, written to `run.json`):

- `aborted`: the runner stopped before trying every answer: four answers in a
  row failed, ran out of turns or found the server dead
  (`ABORT_AFTER_IN_A_ROW`, reason `four_strikes`), the cost cap was reached
  (`max_cost`), the served model changed (`model_moved`), or a sign-in was
  refused.
- `incomplete`: every answer was tried and the result still cannot be used:
  the package version moved during the run, more than `VOID_SHARE_LIMIT` (half)
  of the answers are void (an answer the judge could not judge counts as void
  here), or a void answer has not had its second attempt.
- `complete`: otherwise. A run whose void answers each had their second
  attempt is complete: its rate is over the answers with a verdict, and the
  answers still void are left out and named, so a comparison sets them aside.

A golden that cannot be scored (`set-states.md`) does not stop the pass rate
being printed: the question is left out of it and named.

`R check --recover` reads nothing in the set. The harness scores each answer
it gives again the same way it scored the first, a holdout answer included.

**What a run may spend.** `R measure` caps each run at its number of questions
times the measured cost of one answer (the mean over the set's earlier runs,
or `DEFAULT_ANSWER_USD` before any), times `CAP_MARGIN`, with a floor of
`CAP_FLOOR_USD` (`measure_rules.cost_cap`). A flag after `--` sets it by hand:
`R measure -- --max-cost-usd 30`. When `R begin` or `eval.py optimize` set a
budget for the whole run, `R measure` refuses a run whose estimate would pass
what is left; end the run as stopped, `budget_reached`. Answering voided
answers again is bounded by the rules above, not by a run's cap, but it is
held to that budget: when what is left cannot pay to answer them again,
`R measure` leaves them voided and says so, and `R check --recover` refuses.
Its cost counts toward the run's spend afterwards.

`R judge-check` and `eval.py diagnose` take `--max-cost-usd` too. With none
given, each caps itself at `measure_rules.calls_cap`: each judgement, or each
diagnosing agent and the grouping agent, priced as one answer. Each refuses to
start when its estimate passes the cap (`measure_rules.over_cap`). At the cap
neither starts new work: it names what it did not do, stores no judge check
and no findings, and exits 1.

## The check does this part

When `R check` calls a measurement invalid is stated once, in
`../workflows/concepts.md`, "When a quality number counts". An invalid check
decides nothing (`keep-rule.md`, row 2).

A case whose verdict differs between the two baseline runs is **unstable**.
Both runs are the baseline side, and the keep rule counts failures out of
attempts on each side. An unstable failure stays a target and needs its tries
like any target.

## What CALIBRATION.md holds

The file lives with the set, beside `cases.jsonl`, one block per configuration
measured. `flip_table.py --calibration` writes the block from the two runs:

```
python3 scripts/flip_table.py --a runs/aa-1 --b runs/aa-2 --calibration   >> <set>/CALIBRATION.md
```

Each block names the flip count and the pins it belongs to: `datasetVersion`,
`datasetSha`, `judgeVersion`, `rubricSha`, `answererModel`, `judgeModel`,
`answererManifest`, `retrievalMode`, `retrievalModel`, `retrievalJudgeModel`,
`serverRelease`, `target`. A band is quotable only for a run whose pins all match a block. A
set with no `CALIBRATION.md` has no band: say "unresolved" and measure one.

## Which retriever answered

Retrieval is part of the configuration, and locally it can change without
being asked: with no embedding key the server is lexical, silently. Every run
records `retrievalMode` (`semantic`, `lexical`, `mixed`, `unavailable` or
`unreported`) and `retrievalCalls`, from the ranking calls that answered it.
A run with any search answered `indexing` or `error` is `unavailable`, and
`flip_table.py` refuses a pair with such a run: wait for the index
(`pinning-a-run.md`) and run it again.

`flip_table.py` also refuses a pair whose modes differ, or where either is
`mixed`, unless `--allow-retrieval-mismatch`, and a pair that differs in
`retrievalModel`, `retrievalJudgeModel` or `target` (`local`,
`local-proxied` or `platform`). Two lexical runs are a valid pair; their band
is a band for lexical retrieval only. `unreported` on both sides is allowed
on one `target`, with a note, and is not evidence that they matched. Across two
targets, a run that does not report its mode or its retriever's models is
refused: the difference could be the engine's. The record's Compare refuses the
same pair of search Scorecards across two servers
(`compare_rules.provenance_refusal`).

Every run and search check also records `serverRelease`, the release the
server says it runs (`version` in its status), read before and after. Search
and ranking change between releases, so two results made on different
releases are refused as a pair and nothing is kept or dropped on them. `R
measure` refuses before it spends when the server's release is no longer the
one the run began on, and names the ways out: serve that release again, or
end the run and begin another. When the release changes during a check, that
check cannot be compared: `R check --abandon`. A server that does not say is recorded as unknown and
refuses nothing. A server built from source says one constant version, so a
change to its code does not show here.

## Timings

A query replay's band and floor are part of the latency keep rule:
`latency-concepts.md`, "The keep rule".

## A band belongs to the cases it was measured on

A band measured on the whole set says nothing about a 15-case slice. Quote an
aggregate band for a slice only when it was measured on that slice
(`flip_table.py --set <set> --slice <name> --calibration` records the slice in
its block).

Comparison is per case. `flip_table.py` sets a case aside, and lists it, when
its `question_sha` or `golden_revision` differs between the two runs. Every
other case stays comparable. The run-level pins (judge model, `rubricSha`,
`judgePromptSha`, answerer model, retrieval mode) must still match for a band
to be quoted.

## A targeted fix needs a targeted test

A fix that repairs three cases on a 49-case set moves the total by less than
the A/A band, so a set-total comparison reads it as no effect. For a narrow
fix look at the cases it aimed at with `scripts/flip_table.py --targets
--noise-band`. This is a look, not the decision: the script only prints
advice. `keep-rule.md` decides, through `R decide` or `eval.py accept`.

1. **Name the cases before the run,** from the stable failures of the A/A,
   never from one run.
2. The targeted cases were failing, now pass, and none of them broke.
3. The untargeted flips sit at or below the A/A band. Above it, find out why
   before you trust the comparison.
4. **Run the post-edit arm twice and pass both** (`--b --b2`). An untargeted
   case that breaks in both post arms is worth reading however small the
   count. A correct new entity can pull a neighbouring question onto the wrong
   measure.

Report both halves.

Per-question entity recall (what the agent's own searches delivered) is
defined in `skill:eval-answer`, Step 4. Read it within one run, to attribute a
failure. To compare retrieval on fixed requests, with no answerer, use
`retrieval-replay.md`. Coverage (can the model answer this at all) is never
reported under a retrieval heading.
