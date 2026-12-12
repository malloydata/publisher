<!-- The judge measures the model; this measures the judge. Read after any change to judge doctrine or its inputs. -->

# Checking the judge

## Nothing else checks the judge

The A/A band measures whether the judge is *repeatable*. It says nothing about
whether it is *right* -- a judge answering `no_match` every time posts a perfect
band. Those come apart in practice, and when they do the loop keeps running and
every number it emits is wrong in the same direction.

So keep a small file of frozen predictions pinned to verdicts a human settled,
and re-run them after any edit to the judge prompt, a rubric, or what the judge
is given (`scripts/check_judge.py`, `judge-regressions.jsonl` in the set). Seed it
from the cases an A/A pair disagreed on: those are the contested ones, so they
are where a change will show first.

Three things about its shape:

- **The unit is a prediction, not a question.** One question earns different
  verdicts for different answers, legitimately. Key the fixture on the answer.
- **Judge through the same code path a run uses.** A reimplementation inside the
  checker can pass while the thing it stands for is broken.
- **Pin every fixture to a `goldenRevision`.** The verdict was settled against
  one golden, so a golden repair can leave it asserting something true about
  a question nobody is asking. `check_judge.py` names the unpinned ones, and
  skips a fixture whose pin the case has moved past rather than failing it: the
  judge did not regress, the golden moved. Re-settle and re-pin those.

## Cover the classes the verdicts turn on

A file of a dozen fixtures that all test the same decision checks one decision.
`check_judge.py` counts fixtures by their `protects` value and warns for each of
these that nothing covers:

| `protects` | What it holds |
|---|---|
| `required_disclosure` | An answer with the right number that omits a `REQUIRED` caveat. Both of the ecommerce set's headline failures turned on this. |
| `refusal_correct` | A refusal against an `unanswerable` golden, which is the pass. |
| `refusal_wrong` | A refusal against an answerable case that sounds unanswerable, which is `no_match`. Measuring only the first rewards a judge that blesses every refusal. |
| `judge_doubt` | A prediction whose golden is wrong, where the judge must score against the golden as written and separately say it does not believe it. |
| `near_match_boundary` | An answer sitting on the `match` / `near_match` line. This is where most measured judge noise lives. |

Seed each from a real prediction and settle the verdict by hand. Never author a
prediction to fill a slot: a fixture is a record of a judgement about something
an answerer actually produced, and an invented one tests the judge against
fiction.

## Prove a fixture bites

A fixture that has never failed is not yet known to be a test. Break the
doctrine on purpose once and confirm the right entry fails, on a copy so the
repo is never the broken thing:

```bash
cp -R skills /tmp/broken-skills
# remove ONE rule from /tmp/broken-skills/eval-judge/SKILL.md, such as the
# REQUIRED-disclosure clause, then:
python3 skills/eval-loop/scripts/check_judge.py --set <set> \
  --skills-root /tmp/broken-skills --only <the qid that rule protects>
```

The fixture protecting that rule should now FAIL. If it passes, the fixture is
not testing what its `protects` claims and the coverage count above is
overstating what you have. The judge pin follows `--skills-root`, so the report
names the broken doctrine rather than the repo's.

When a fixture fails, rule out judge nondeterminism (`--repeat`) before you
believe it. Then either you moved a verdict you did not mean to, or the fixture
was wrong -- re-settle it and record why. Deleting it throws away the only case
you had evidence about.

## Judge a run's answers again (the sample mode)

The fixtures check that the judge is right on settled cases. The sample mode
checks how often it agrees with itself on a real run:
`check_judge.py --from-run <run>` (what `R judge-check` calls, before the first
quality candidate) judges a run's answers again, `--repeat` times each (3 by
default), with the run's own judge.

- **What it samples.** Every answer a judge decided, the ones the judges were
  not sure of (`needs_human`) included, since those are the likeliest to split.
  It leaves out an answer the script scored by code and one the `mustNotUse`
  veto decided: no judge decided either. `--sample N` caps how many; `R
  judge-check` passes every answer.
- **What it compares.** Each new judgement is one raw vote, with no veto and no
  second votes. It is compared with the run's first raw vote, by outcome: pass,
  fail or neither (`score_rules.outcome`). A `match` against a `near_match` is a
  change, because one is a pass and the other is neither. A `near_match`
  against a `needs_human` is not. An answer is **mixed** when its repeats land
  on different outcomes; a judgement that fails is an error, never a mix.
- **The limit.** While more than `score_rules.JUDGE_MIXED_MAX` (10%) of the
  answers it judged are mixed, `R candidate` refuses: those are usually rubric
  problems, so fix the rubrics and run `R judge-check --again`, or go past with
  `R candidate --why`, which leaves the mixed questions out of its targets.
