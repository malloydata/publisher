<!-- The judge measures the model; this measures the judge. Read after any change to judge doctrine or its inputs. -->

# Checking the judge

The A/A band shows whether the judge is repeatable, not whether it is right: a
judge that answers `no_match` every time posts a perfect band. Two checks
cover the judge: frozen fixtures, and judging a run's answers again.

## Fixtures

Keep a small file of predictions pinned to verdicts a person settled,
`judge-regressions.jsonl` in the set, and run it with `scripts/check_judge.py`
after any edit to the judge prompt, a rubric, or what the judge is given. Seed
it from the cases an A/A pair disagreed on.

- **The unit is a prediction, not a question.** One question earns different
  verdicts for different answers. Key the fixture on the answer.
- **Judge through the same code path a run uses.** A reimplementation inside
  the checker can pass while the real path is broken.
- **Pin every fixture to a `goldenRevision`.** `check_judge.py` names the
  unpinned ones, and skips a fixture whose case has moved past its pin: the
  golden moved, the judge did not regress. Settle and pin those again.

`check_judge.py` counts fixtures by their `protects` value and warns for each
of these that nothing covers:

| `protects` | What it holds |
|---|---|
| `required_disclosure` | an answer with the right number that omits a `REQUIRED` caveat |
| `refusal_correct` | a refusal against an `unanswerable` golden, which passes |
| `refusal_wrong` | a refusal against an answerable case that sounds unanswerable, which is `no_match` |
| `judge_doubt` | a prediction whose golden is wrong: the judge scores against the golden as written and separately says it does not believe it |
| `tolerance_boundary` | an answer just inside or just outside the tolerance: `match`, or `no_match` tagged `outside_tolerance` |

Seed each from a real prediction and settle the verdict by hand. Never invent
a prediction to fill a slot.

**Prove a fixture bites.** Break the doctrine once, on a copy, and confirm the
right fixture fails:

```bash
cp -R skills /tmp/broken-skills
# remove ONE rule from /tmp/broken-skills/eval-judge/SKILL.md, then:
python3 skills/eval-loop/scripts/check_judge.py --set <set> \
  --skills-root /tmp/broken-skills --only <the qid that rule protects>
```

If it still passes, the fixture does not test what its `protects` claims. When
a fixture fails, rule out judge nondeterminism (`--repeat`) first. Then either
a verdict moved that you did not mean to move, or the fixture was wrong:
settle it again and record why. Do not delete it.

## Judging a run's answers again (the judge check)

`check_judge.py --from-run <run>` (what `R judge-check` calls before the
first quality candidate) judges a run's answers again, `--repeat` times each,
with the run's own judge.

- **Once per set version and judge.** Its result depends on the judge (its
  model, version and prompt) and the set version, not on the run. The row
  stores both, and a later run of the same set with the same judge reuses
  it: the gate holds, `R judge-check` spends nothing, and `R show` says which
  run's check it relies on. A new judge or a changed golden needs a new one.
- **What it samples.** Answers a judge decided, `needs_human` ones
  included. Not an answer the script scored by code, nor one the `mustNotUse`
  veto decided. `R judge-check` judges as many as about $1 buys
  (`measure_rules.JUDGE_CHECK_USD`), each twice (`JUDGE_CHECK_REPEAT`), the
  fewest judgements that can disagree; `--sample N` and `--repeat N` change
  both.
- **What it costs.** Each judgement costs about what the run's judge spent
  on one answer. It prints that estimate and its cost cap before it spends
  (`measure_rules.paid_calls`), and refuses when the estimate passes the
  cost cap or the run's budget, naming a `--sample` that fits the cap or a
  higher `--max-cost-usd`. `eval.py diagnose` prints its own the same way.
- **What it compares.** Each new judgement is one raw vote, with no veto and
  no second votes, compared with the run's first raw vote by outcome: pass,
  fail or neither (`score_rules.outcome`). `match` against `no_match` is a
  change; `needs_human` against `needs_human` is not. An answer is **mixed**
  when its repeats land on different outcomes. A judgement that fails is an
  error, never a mix.
- **The limit.** While more than `score_rules.JUDGE_MIXED_MAX` (10%) of the
  answers it judged are mixed, `R candidate` refuses. Fix those rubrics
  (`measurement.md`, "Fixing a rubric the judge split on") and run
  `R judge-check --again`, or go past with `R candidate --why`, which leaves
  the mixed questions out of its targets.
