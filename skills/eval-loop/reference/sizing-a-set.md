<!-- How big a set must be for the claim you want to make, how to split it, how to grow it from the model, and the audit that checks the split. Read it when a set is created, when it is split, or before you quote a rate as a reliability claim. -->

# Sizing and splitting a set

A set of 40 questions can catch a regression. It cannot show that a model is
right 99% of the time. This file says what each size can support, how to
split it, how to grow it until it supports the claim you want, and what the
set audit (`scripts/set_audit.py`) checks before every quality run.

"Working" below is the group the improve loop learns from: `split: dev` in
`cases.jsonl`. Holdout and test keep their names.

## What a set of each size can say

| Questions | Groups | What a score is |
|---|---|---|
| under about 100 | one group: every question working (the default); or working and holdout, about 70/30, to show that edits carry over | a regression check, not a reliability claim |
| 100 to 299 | working and holdout, about 70/30, or the three below | a regression check; a test group can show about 95% |
| about 300 and more | working about 30%, holdout about 20%, test about 50% | a reliability claim, made on the test group alone |

The tiers, the shares and every other number here live in one place,
`scripts/boxes/collect_rules.py`; the audit and every script that adds a
question read them there. Each step up the table is the next step as the set
grows. Label every score
from a set under 300 "a regression check, not a reliability claim", with its
lower bound: 40 of 40 right shows only at least 92.8% at 95% confidence. The
history app and `R begin` print that label for you.

### Under about 100 questions: one group, or two

Under about 100 questions, one working group is the default. A holdout of
12 or 15 questions is too small to catch much, and it hides failures the
loop could learn from. With one group:

- The loop sees every failure.
- The keep rule keeps an edit when its net gain over all questions is above
  0, with its usual judgement checks: tries, churn, a lost question that
  always passed, a doubted golden. The holdout checks are skipped, and say so:
  "No holdout: this set has one group".

Without a holdout, three things guard against an edit that only fits these
questions:

1. A person reviews every kept edit in its pull request.
2. A check refuses an edit that pastes a case's answer into a doc
   (`skill:eval-improve`, "It states a case's answer").
3. Each candidate is measured on the whole set, so an edit that helps its
   targets and breaks others loses net.

Two groups are also sound at this size, when you want to show that an edit
carries over to questions the loop never read, as in a demo. Give the
holdout about 30% of the set and at least 20 questions (`MIN_HOLDOUT`); a
smaller one says too little, and the audit calls it a gap. Then:

- The loop reads only working failures, and a kept edit must not break a
  holdout question that passed before (`keep-rule.md`).
- Put each known trap in both groups, in different families, so a fix
  learned on a working question can be seen to carry over to a holdout one.
- A holdout pass shows the edit generalized. It is not a reliability claim:
  25 of 25 right shows only at least 88.7% at 95% confidence.

When the set passes about 100 questions, new questions start going to a
holdout by their hash (below). A question already working stays working.

### Why 99% needs about 300 questions

The claim is a lower bound: "at 95% confidence, the agent is right at least
99% of the time". These are the independent questions it takes (exact
Clopper-Pearson bound, one-sided, 95%):

| Wrong answers allowed | Questions needed for 99% |
|---|---|
| 0 | 299 |
| 1 | 473 |
| 2 | 628 |
| 3 | 773 |

`set_audit.questions_needed()` computes this table, and its test pins it.

Three consequences:

- **The agent must be better than 99% underneath.** If its true rate is
  99.5%, a 473-question test that allows one wrong answer passes only about a
  third of the time. Plan for about 99.7% underneath before you try the claim.
- **The claim is made on the test group alone,** because the loop never reads
  it. At 30/20/50, a test group of 299 means about 600 questions in all. A set
  of 300 to 400 has a test group of 150 to 200, which supports about 98% to
  98.5% with none wrong. Say that number, not 99%.
- **Count questions, not tries.** Three tries of one question are not three
  questions: if a question fails every time, its repeats add nothing. Size the
  set as if repeats add nothing until the data shows otherwise.

The FeederWatch set has 88 questions: 63 working and 25 holdout. At best it
can show about 96.6% (88 of 88) at 95% confidence, and its holdout about 88.7%
(25 of 25).

## "The set is too small" is never the end of the story

When a set is too small for the claim someone wants, the answer is to grow it,
below. It is cheap here: every golden comes from a deterministic query, so a new
question costs a template, a few slot values and two derivations, not a
person's afternoon.

When a held-out question fails on a pattern, or a pair of patterns, that no
working question has, the loop could not have learned it. The action is to add
working questions on that pattern or pair. It is never "can't fix". The audit
lists each such pattern and pair with that fix, and the history app's "Why not
all right" block links each such failure to it. After every check, `R check`
also names the working questions that share each failing held-out question's
patterns, from tags only (`measurement.md`, "Held-out questions").

## Tagging a case

Every case carries two fields (`skill:eval-import` `reference/case-format.md`):

- `patterns`: a list of the pattern names the question exercises, such as
  `["rank", "bird-sum", "season"]`. A pattern is one factor of the model's
  surface (a measure, a filter kind, a time grain) or a known trap.
- `family`: the template the question was written from. Its paraphrases and
  its other instances share the family, and a family never spans two groups.

Use the same pattern names across the set, and keep them short and literal.

## Growing a set from the model's surface

1. **List the surface.** Every measure, dimension, join, filter kind
   (equality, range, null, string match), date grain, and every known trap:
   a convention the data does not state, such as FeederWatch's "a season
   starts in November", "valid rows only" and "species means full species".
2. **Turn them into patterns.** A pattern is a combination such as "measure,
   by a time grain, with a filter". Cover every pair of factor values at
   least once, and add three-way combinations for the known traps.
3. **Write 2 to 4 templates per pattern,** each a question shape with slots,
   and a few instances of each with different slot values. A template and its
   instances are one family.
4. **Derive each golden with two independent queries** over the truth package
   (`skill:eval-import`, "Deriving a golden yourself"). Keep a golden only where
   both agree. `verify_goldens.py --promote` enforces this.
5. **Add real questions from the logs** (`R begin --task sample-logs`). A
   logged question has no template, so the audit does not ask it for
   patterns; tag it by hand when you want it counted in a pattern's
   coverage. A pattern that shows up in the logs and has no template is a
   gap in coverage.

Then read 30 or more of the generated questions for wording no person would
use, before a run. A target of about 40 patterns with 8 to 10 questions each
gives 320 to 400 questions.

## Splitting

A set under about 100 questions needs no split, unless you want a holdout to
show that edits carry over (above). A question's group is given once, when it
enters the set, and kept: by hand at import (`skill:eval-import`, Step 6), or
by `collect_rules.split_for` for a question from the logs or from production
(a hash of its id against the bands of the set's tier). Whenever you split by
hand, split by family, never by single question, so a paraphrase and its
original always land in the same group. Within that, balance by pattern, so
each pattern's questions are spread across the groups in about the groups'
proportions.

**A question moves one way only:** from holdout or test to working, as a new
revision of the set. Never back, and never between holdout and test: once the
loop has read a golden, it cannot be held out again. So a set that has outgrown
one group gets its holdout from new questions, not by moving working ones.

- The improve loop reads **working** failures only.
- The **holdout** decides whether each edit is kept. It is reused every round,
  so it slowly leaks into the edits.
- The **test** group is measured and reported on every run, and never
  decides anything: no keep rule reads it, and the loop never reads its
  goldens or failures. It is the number for people. When anyone reads a test
  failure while editing the model, move that family to working and write a
  replacement.

## The set audit

`python3 scripts/set_audit.py --set <set> [--baseline <run>]... [--traffic <file>] [--publisher <url> --environment <env> --package <package>]`

`R begin` runs it before every new quality run (`measure-quality`,
`improve-quality`, `sample-logs`), and `eval.py check` prints it. It reads
each case's split, state, patterns, family, question, key query and needs, from the
working copy (a sealed golden is not there). It prints ids and pattern names,
never a golden. The checks:

| Check | Passes when | The fix it names |
|---|---|---|
| tagged | every measured case has `patterns`, and a `family` when the set has more than one group; a question from the logs (`from_logs`) needs neither | tag the cases it lists |
| groups | the group sizes fit the set's tier (table above; shares within the bands in `collect_rules.py`), and a holdout has at least 20 questions | add new questions (they split by their hash), or move held-out families into working; never a working question out |
| coverage | one group: every pattern has at least 2 questions. More groups: every pattern a holdout or test question has also has at least 2 working questions | "add questions on pattern X" |
| pairs | with more than one group: every two patterns that appear together in a holdout or test question also appear together in a working question | "add a working question on A + B" |
| families | no family has questions in two groups (a question from the logs is its own family) | move the family into working |
| duplicates | no two questions share a golden query, and no two ask one question (`collect_rules.near_duplicate`, the rule sample-logs merges wordings by; a changed number is a new question) | keep one, or list the other as a paraphrase |
| parity | with more than one group, on the newest stored baseline, the first-try pass rate of working and of each held-out group do not differ (Fisher's exact test, p of 0.10 or more) | move held-out families into working, or grow the set, then measure a baseline again |
| traffic | with real questions tagged by pattern: every pattern of 1% or more of traffic is in the set, and the mix is within 0.2 of traffic's (total variation distance) | add questions on the patterns traffic asks more than the set does |
| needs | every question with a value golden lists the fields its answer needs (`expectedEntities`); given the model's fields, each need names a field the model has | list the fields each golden's query reads; name the field the model has now, or drop the need |

Parity needs a baseline, so it does not run on a new set; it runs from the
first run after a baseline is stored. Traffic runs only with `--traffic`, a
JSONL of real questions each with `patterns` and an optional `weight`.

**Needs only notes.** A question with a value golden and no needs has a search
nobody scores, and a need naming a field the model does not have reads as a
retrieval miss on every run. The audit prints each as a note marked `~`,
which never stops a run and does not change the exit code. The second half
needs the model's fields: `--publisher <url> --environment <env> --package
<package>` reads them from the compiled model (or `audit(..., declared=)`
from code). `R begin` reads them from the model server `eval.toml`'s
`[model]` names, when that server answers. Without them only the first half
runs. A model serving a stale compile is not read, and the audit says so.

Working and held-out groups that differ do not help: a holdout full of easy
questions keeps every edit, and one full of hard questions keeps none. That is
why parity and coverage are checked, not only sizes. In one group there is no
held-out group to compare, so parity does not run.

**A gap refuses the run,** naming every gap and its fix. A run that grows
the set (`sample-logs`) goes ahead on the gaps more questions close (groups,
coverage, pairs, traffic), says so, and is refused only for the rest. A cases
file the audit cannot read refuses the run too. To run anyway, give a
reason: `R begin ... --skip-set-audit "<why this run goes ahead>"`. The reason
is stored on the run's `set_audit` row, the same way the keep rule stores an
`--explain`, and the history app shows it beside the audit.

**A set behind storage refuses the run too.** After the audit, `R begin`
compares the set's cases and keys with the newest stored `case` and `golden` rows
stored for the target. It reads its out folder and a local store; it does
not read other storage, and prints a line saying so. A question is named
when its file holds an older revision than the newest stored one, or when
storage holds it as selected and the set does not hold it at all. The fix
is to pull the set again (`pull_set.py`). To go on with the older set,
give a reason: `R begin ... --stale-set "<why this run uses the older set>"`.
That reason is printed, not stored.

**The thresholds are ours.** The tiers, the group shares, the smallest
holdout, 2 questions per pattern, the near-duplicate share, p below 0.10 and
a distance above 0.2 come from our reading of the sources in the design
research, or from judgement, not from any source's own numbers. The size
table is arithmetic. Change a threshold in `collect_rules.py` (or, for
parity and traffic, `set_audit.py`), and say why.

The audit row also stores the search mode the model server is set up for
(semantic or lexical) and the previous run's, and `R begin` warns when they
differ: a score from lexical search is not comparable with one from semantic
search.

## What to report

- Each pattern's first-try pass rate, and whether its questions passed all 3
  tries (pass^3, which measures consistency).
- The worst pattern's pass rate and its lower bound.
- Error bars computed per question, not per try: tries of one question
  agree with each other, so counting them as separate questions makes the
  range look narrower than it is.
- On a set that supports one, the claim line: test questions, wrong answers,
  and the exact one-sided lower bound.
- Never pass@k, which credits a question that any one try got right. Users do
  not get retries.

## Not worth it at this scale

- A differentially private holdout (thresholdout). Fresh test instances do
  the same job more simply.
- Full 4-way to 6-way combinations of factors. Pairs, plus triples for the
  known traps, are enough.
- Cross-validating the improve loop. Each fold is a whole loop of model
  spend; refresh the test group instead.
- Fuzzed copies of the database to tell queries apart. One real dataset and
  two independent key derivations are enough.
- Bayesian models of per-pattern rates. Exact binomial bounds per pattern are
  enough.
- More than 3 tries per question, or hundreds of labels to validate the
  judge. Keys are values, so the judge's job is small: spot-check 30 of its
  verdicts.
