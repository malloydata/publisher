<!-- How big a set must be for the claim you want to make, how to split it into groups, how to grow it from the model, and the set audit. The one home of the groups and their sizes. Read it when a set is created or split, or before you quote a rate as a reliability claim. -->

# Sizing and splitting a set

A set of 40 questions can catch a regression. It cannot show that a model is
right 99% of the time. This file says what each size supports, how to split a
set into groups, how to grow it, and what the set audit (`scripts/set_audit.py`)
checks before every quality run.

The groups are working (`split: dev` in `cases.jsonl`), holdout and test.
Every number on this page lives in `scripts/boxes/collect_rules.py`; the audit
and every script that adds a question read it there. How many questions a log
sample draws, and over what window, is `../workflows/sample-logs.md`.

## What a set of each size can say

| Questions | Groups | What a score is |
|---|---|---|
| under about 100 (`TWO_GROUPS_FROM`) | one group, every question working (the default); or working and holdout, to show that edits carry over | a regression check, not a reliability claim |
| 100 to 299 | working 60 to 80% and holdout 20 to 40% (`TWO_GROUP_SHARES`), or the three below | a regression check; a test group can show about 95% |
| about 300 and more (`RELIABILITY_FROM`) | working 25 to 35%, holdout 15 to 25%, test 45 to 55% (`THREE_GROUP_SHARES`) | a reliability claim, made on the test group alone |

Label every score from a set under 300 "a regression check, not a reliability
claim", with its lower bound: 40 of 40 right shows only at least 92.8% at 95%
confidence. The history app and `R begin` print that label for you.

**One group.** A normal case for a set of a few dozen questions: a holdout
of five tells you little. The loop sees every failure, and the keep rule's
holdout rows are not applicable (`keep-rule.md`). Three
things guard against an edit that only fits these questions: a person reviews
every kept edit in its pull request; a check refuses an edit that pastes a
case's answer into a doc (`skill:eval-improve`); and each candidate is
measured on the whole set, so an edit that breaks other questions loses net.

**Two groups under 100**, to show an edit carries over (as in a demo): the
holdout needs at least 20 questions (`MIN_HOLDOUT`), or the audit calls it a gap.
Put each known trap in both groups, in different families. A holdout pass
shows the edit generalized; it is not a reliability claim.

When a set passes about 100 questions, new questions start going to a holdout
by their hash. A question already working stays working.

### Why 99% needs about 300 questions

The claim is a lower bound: "at 95% confidence, the agent is right at least
99% of the time". Independent questions it takes (exact one-sided
Clopper-Pearson bound; `set_audit.questions_needed()` computes it):

| Wrong answers allowed | Questions needed for 99% |
|---|---|
| 0 | 299 |
| 1 | 473 |
| 2 | 628 |
| 3 | 773 |

- The agent must be better than 99% underneath: plan for about 99.7% before
  you try the claim.
- The claim is made on the test group alone. A set of 300 to 400 has a test
  group of 150 to 200, which supports about 98% to 98.5% with none wrong. Say
  that number, not 99%.
- Count questions, not tries. Repeats of one question are not more questions.

## A set too small is grown, not given up on

Every golden comes from a deterministic query, so a new question costs a
template, a few slot values and two derivations. When a held-out question
fails on a pattern, or a pair of patterns, no working question has, the loop
could not have learned it: add working questions on it. The audit lists each
such pattern and pair, and `R check` names them after every check
(`measurement.md`, "Held-out questions").

## Tagging a case

Every case carries (`skill:eval-import` `reference/case-format.md`):

- `patterns`: the pattern names the question exercises, such as
  `["rank", "bird-sum", "season"]`: one factor of the model's surface (a
  measure, a filter kind, a time grain) or a known trap. Use the same short,
  literal names across the set.
- `family`: the template the question was written from. Its paraphrases and
  other instances share the family, and a family never spans two groups.

## Growing a set from the model's surface

1. **List the surface**: every measure, dimension, join, filter kind, date
   grain, and every known trap (a convention the data does not state).
2. **Turn them into patterns** such as "measure, by a time grain, with a
   filter". Cover every pair of factor values at least once, and add three-way
   combinations for the known traps.
3. **Write 2 to 4 templates per pattern,** each a question shape with slots,
   and a few instances of each. A template and its instances are one family.
4. **Derive each golden twice** over the truth package (eval-import
   `reference/deriving-a-golden.md`), and keep it only where both agree.
5. **Add real questions from the logs** (`R begin --task sample-logs`). A
   logged question has no template, so the audit does not ask it for
   patterns; tag it by hand to count it in a pattern's coverage.

Read 30 or more generated questions for wording no person would use before a
run. About 40 patterns with 8 to 10 questions each gives 320 to 400 questions.

## Splitting

A question's group is given once, when it enters the set, and kept: by hand at
import (`skill:eval-import`, Step 6), or by `collect_rules.split_for` for a
question from the logs or production (a hash of its id against the bands of
the set's tier). When you split by hand, split by family, never by single
question, and balance each pattern across the groups.

**A question moves one way only:** from holdout or test to working, as a new
revision. Never back, and never between holdout and test: a golden the loop
has read cannot be held out again. A set that outgrows one group gets its
holdout from new questions.

- The improve loop reads **working** failures only.
- The **holdout** decides whether each edit is kept. It is reused every round,
  so it slowly leaks into the edits.
- The **test** group is measured and reported on every run and never decides
  anything; the loop never reads its goldens or failures. It is the number for
  people. When anyone reads a test failure while editing the model, move that
  family to working and write a replacement.

## The set audit

`python3 scripts/set_audit.py --set <set> [--baseline <run>]... [--traffic <file>] [--publisher <url> --environment <env> --package <package>]`

`R begin` runs it before every new quality run (`measure-quality`,
`improve-quality`, `sample-logs`), and `eval.py check` prints it. It reads each
case's split, state, patterns, family, question, golden query and needs from
the working copy, and prints ids and pattern names, never a golden.

| Check | Passes when | The fix it names |
|---|---|---|
| tagged | every measured case has `patterns`, and a `family` when the set has more than one group; a question from the logs (`from_logs`) needs neither | tag the cases it lists |
| groups | the group sizes fit the set's tier and its shares, and a holdout has at least `MIN_HOLDOUT` questions | add new questions (they split by their hash), or move held-out families into working; never a working question out |
| coverage | one group: every pattern has at least 2 questions. More groups: every pattern a held-out question has also has at least 2 working questions | "add questions on pattern X" |
| pairs | with more than one group: every two patterns that appear together in a held-out question also appear together in a working question | "add a working question on A + B" |
| families | no family has questions in two groups (a question from the logs is its own family) | move the family into working |
| duplicates | no two questions share a golden query, and no two ask one question (`collect_rules.near_duplicate`; a changed number is a new question) | keep one, or list the other as a paraphrase |
| parity | with more than one group, on the newest stored baseline, the first-try pass rates of working and of each held-out group do not differ (Fisher's exact test, p of 0.10 or more) | move held-out families into working, or grow the set, then measure a baseline again |
| traffic | with `--traffic` (a JSONL of real questions, each with `patterns` and an optional `weight`): every pattern of 1% or more of traffic is in the set, and the mix is within 0.2 of traffic's (total variation distance) | add questions on the patterns traffic asks more than the set does |
| needs | every question with a value golden lists the fields its answer needs (`expectedEntities`); given the model's fields, each need names a field the model has | list the fields each golden's query reads; name the field the model has now, or drop the need |

- Parity needs a stored baseline, so it does not run on a new set or with one
  group.
- **Needs only notes** (marked `~`): they never stop a run. The second half
  needs the model's fields: `--publisher <url> --environment <env> --package
  <package>` reads them from the compiled model, and `R begin` reads them from
  the model server named in eval.toml's `[model]` when it answers. A model
  serving a stale compile is not read, and the audit says so.
- **A gap refuses the run,** naming every gap and its fix. A `sample-logs` run
  goes ahead on the gaps more questions close (groups, coverage, pairs,
  traffic), and is refused only for the rest. A cases file the audit cannot
  read refuses the run. To run anyway: `R begin ... --skip-set-audit "<why>"`;
  the reason is stored with the set audit on the run's `workflow` row and shown
  in the history app.
- **A set behind storage refuses the run too.** `R begin` compares the set's
  cases and goldens with the newest stored `case` and `golden` rows (its out
  folder and a local store only). Fix: pull the set (`pull_set.py`). To go on:
  `R begin ... --stale-set "<why>"` (printed, not stored).
- The audit row stores the search mode the model server is set up for and the
  previous run's, and `R begin` warns when they differ: lexical and semantic
  scores are not comparable.

The thresholds come from judgement, not from any source's own numbers; the
size table is arithmetic. Change one in `collect_rules.py` (parity and traffic
in `set_audit.py`) and say why.

## What to report

- Each pattern's first-try pass rate, and whether its questions passed all 3
  tries (pass^3).
- The worst pattern's pass rate and its lower bound.
- Error bars per question, not per try.
- On a set that supports one, the claim line: test questions, wrong answers,
  and the exact one-sided lower bound.
- Never pass@k: users do not get retries.

## Not worth it at this scale

Thresholdout; full 4-way to 6-way factor combinations; cross-validating the
improve loop; fuzzed database copies; Bayesian per-pattern models; more than 3
tries per question; hundreds of labels to validate the judge (spot-check 30 of
its verdicts instead).
