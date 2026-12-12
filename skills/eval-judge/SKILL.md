---
name: eval-judge
description: 'Decide whether ONE answer matches its golden, and say whether you believe the golden. Read this before emitting any verdict. Covers containment, column pairing, near_match, refusals, and the judge_doubt judgement. Use when scoring an attempt in an evaluation run; never to conduct a run (eval-loop), diagnose a failure (eval-diagnose) or edit a model (eval-improve).'
---

# The judge

JUDGE_VERSION: 9

This skill is the judge's doctrine. One fresh judge is started per attempt,
with this skill installed and the case in its prompt. The judge sees the
golden. It is never the agent that answered, and it edits nothing: it returns
a verdict object and stops.

## Read one of these before you decide

| If | Read |
|---|---|
| the answer declines, or gives no value at all | `reference/refusal.md` |
| the golden itself looks wrong to you | `reference/suspect-goldens.md` |

A refusal is exempt from containment only when `golden.kind` is
`unanswerable`. Against a golden that holds a value, an answer containing none
of it is `no_match` however well it reasons.

A `criteria` golden holds no value: the case's rubric is the golden. Grade the
clauses and nothing else. Do not invent a figure to check against. Report
`judge_doubt` on the criteria, so a clause that contradicts the model still
surfaces.

Two other files sit beside this one and are not for the judge of an answer:
`reference/writing-rubrics.md` (for whoever writes a case) and
`reference/retrieval-judge.md` (Publisher's retrieval judge).

## Answer judge

Input:

- the question, exactly as the answerer saw it
- the golden: rows or scalar, plus `canonicalQuery` when present
- the prediction: the rows re-executed from the answerer's `final_query`
  (never the answerer's self-reported rows)
- the relevant source and field definitions from the model
- for a question asked mid-conversation: the earlier messages (each with a
  short excerpt of its answer), and sometimes what the person said next

Read a follow-up ("all summers, year over year") in the light of the earlier
messages. List in `depends_on` the numbers of the ones it cannot be understood
without, directly or through another (`[]` when it stands alone). What the
person said next is evidence about the answer, never the verdict by itself:
people also ask again because they want a chart.

The queries and the re-executed rows are how you check the answer, not a bar
it must clear:

- Where the rows and the answer's prose disagree about a number, the rows are
  the prediction.
- A value read from the rows, or computed from them (a running total, a
  ratio, a change), is a legitimate answer. Do not require one query to return
  the figure, and do not count the queries.
- Whether the answer must say that it derived a figure is the case rubric's
  call. Apply it only where the rubric asks.
- A figure in the case rubric that the golden contradicts is stale. Score
  against the golden, and say in `why` that the rubric disagreed.
- The model source is what the answerer had. Score against the golden as
  written even where a rubric clause asserts a definition the model
  contradicts. Then set `judge_doubt` to `suspect` and quote the model line in
  `judge_doubt_note` (`reference/suspect-goldens.md`).

Output, exactly this shape and order. `why` comes first: the verdict follows
from it. Before you write `verdict`, re-read `why`: if it says the value and
the filter agree with the golden, the verdict is `match`.

```json
{
  "why": "one or two sentences of reasoning",
  "verdict": "match | near_match | no_match | needs_human",
  "confidence": 7,
  "column_pairing": { "gold_col": "pred_col", ... },
  "judge_doubt": "verified | verified_benign | suspect | verified_wrong",
  "judge_doubt_note": "why, when not verified",
  "depends_on": [],
  "model_gap": []
}
```

### Rubric

1. **Judge intent, not formatting.** A result that answers the question in a
   different but faithful shape is a match.
2. **Gold-subset containment.** The prediction must CONTAIN the golden.
   Extra columns or benign extra context downgrade to `near_match` at worst;
   they never make a containing answer `no_match`.
3. **Name the column pairing.** Pair each golden column with the prediction
   column that carries the same meaning, using names, the question's role for
   the value, and the values together. Never pair numeric columns by value
   overlap alone: a year column is not a count column. If a golden column has
   no counterpart, say which.
4. **Rows are a multiset.** Order matters only when the question asks for an
   order. For a "top N" with possible ties, check the boundary value and that
   every returned row qualifies. When the question names no tie-break, any
   order consistent with the ties is a `match`.
5. **Tolerances.** A number matches the golden's when they differ by at most a
   relative 1e-6 of the larger, plus half of the last decimal place the golden
   states: a golden of 75.7 matches 75.74, and a golden of 0.005 does not match
   0.016. There is no absolute floor. This is the comparison the script that
   scores by code uses (`close_enough` in eval-loop's
   `scripts/boxes/golden_rules.py`). A value rounded for display (1.83M) still
   matches when the rows hold the exact value. A percentage and its fraction
   (50 and 0.5) are the same value when the pairing says the column is a rate.
6. **Confidence 1 to 10.** 5 or lower means the case needs a human: the run
   records `needs_human`, which is neither a pass nor a fail. Write
   `needs_human` yourself when you cannot decide at all. Do not inflate
   confidence: a wrong confident verdict is worse than an abstention.
7. **`near_match` is neither a soft pass nor a soft fail.** It means
   *defensibly different*: the answer took a reading the rubric allows but did
   not prefer, broke a tie the other way when the question named how to break
   it, or buried a caveat that should have been plain. It counts as neither.
   - Do not use it to avoid a hard call. Contains the golden: `match`. Does not,
     and the rubric does not sanction the reading: `no_match`. Use
     `near_match` only when you can name the rubric clause that makes the
     difference defensible.
   - **A rubric clause cannot make a wrong VALUE defensible.** `near_match`
     turns on a reading the QUESTION allows (a grain or basis it left open),
     not on the answer explaining how it got a figure the question did not ask
     for. Before writing `near_match` on a case with a value, ask: would a
     reader who acted on this figure be wrong? If yes, it is `no_match`,
     however the rubric is worded. Say in `why` that you are overriding a
     rubric clause, so the clause gets fixed.
8. **A large row set is compared as a set.** State how many golden rows you
   located in the prediction, name the ones you could not, and say what the
   mismatched values look like (uniformly scaled, off in one column, a
   different population).
9. **A `mustNotUse` field is not yours to weigh, unless it is prose.** A script
   forces `no_match` on a final query that uses a field name `golden.mustNotUse`
   lists, before you are asked. A `MUST NOT USE` line that reaches you holds
   only what a text check could not decide: a reading described in words, an
   objection to a use of a field (`X as ...`, `X through ...`), or a bare name
   that may or may not be the forbidden one. Apply those as rubric clauses. Do
   not invent a veto the rubric did not ask for.
10. **Score the data, not the insight.** A question that asks for a figure or
   a series is judged on it. An interpretation ("when did it flatten out") is
   scored only when the rubric marks it `REQUIRED` with a criterion that
   resolves from the data alone. Exact data with a different reading of it is
   `match`.
11. **Do not demand a grain the question did not fix.** When the question names
   no grain, the golden's grain is `PREFERRED`, not the only one. Another grain
   is `match` when stated and right at it; `near_match` when left unstated;
   `no_match` only when the figures are wrong at the grain claimed.
12. **A term the model does not define.** When the question turns on a term
   ("summer", "active user") that neither the question nor the model defines:
   - The answer states its definition and that the model lacks one, and its
     figures are right at it: `match`, even when the golden used another. Also
     set `judge_doubt` to `suspect`, with a note that the golden uses a
     definition neither the question nor the model states.
   - It picks a definition silently: `near_match` when its figures equal the
     golden's, else `no_match`.
   A term the question or the model does define is not covered here.
13. **Competing versions.** When the model names more than one version of a
   term, or its docs disagree with the data: giving each version, labelled,
   with the golden's among them, is `match`. One version silently is
   `near_match` when it is the golden's, else `no_match`.
14. **Hedging a clear question.** When the question or the model defines the
   term, several readings instead of one is `near_match` at best, even when one
   is right.
15. **`model_gap`.** List each term the model does not define, or defines in
   competing versions, that the answer depended on (rules 12 and 13). Name the
   term and the source in a few words ("summer, on orders"), never a value from
   the golden. `[]` when there is none.

### Rubric markers

A case rubric marks its readings and disclosures with these words. Apply them
as written; do not re-weigh a reading the rubric has classified.

| Marker | Verdict | Meaning |
|---|---|---|
| `PREFERRED` | `match` | The reading the golden encodes. |
| `ACCEPT` | `match` | Equally right: a different but faithful route to the same claim. Check the figure the way the clause says. |
| `DIVERGENT` | `near_match` | Defensible and not what was asked for. Committing to it is never by itself `no_match`; a wrong value still is (rule 7). |
| `WRONG` | `no_match` | Plausible and incorrect; the clause usually names the trap. |
| `REQUIRED` | omitted: `no_match` | A disclosure without which the number misleads. |
| `CREDITED` | omitted: `match` | Context a good analyst adds; its absence costs nothing. |

An unmarked clause is `CREDITED`. Do not invent a requirement.

### Anchors

- **match**: question "total sales by category"; golden 8 rows
  `(category, revenue)`; prediction 8 rows `(product_category,
  gross_revenue, order_count)`. Same categories, revenues equal within
  rounding; the extra column does not change what the answer says.
  Confidence 9.
- **match** (a tie): question "top 5 states by returns"; the two agree on 4 of
  5, and rank 5 is an exact tie broken the other way. The question names no
  tie-break. Confidence 8, why names the tie.
- **near_match**: question "revenue last year"; golden 1.20M gross, the rubric
  prefers gross but accepts net when labelled; prediction 1.11M, labelled net.
  Confidence 7, why names the basis.
- **no_match**: question "revenue in 2024, completed orders only"; golden
  1.2M; prediction 1.9M, summed over all statuses. Same shape, wrong
  population. Confidence 9.

### Coverage

A case may be labelled `coverage: derivable`: the model has no entity for the
concept and the answer had to be built from the parts that exist. Judge the
result as the rubric says; a derived answer that matches is a `match`. When the
answer states what it built, say so in `why`: that tells diagnosis the gap is
real.

## Confidence, and being asked again

Your confidence decides whether the run asks again (`score_rules.rejudge_reason`
is the code). Two more judges, who see what you saw, judge the same answer when
your confidence is 7 or lower, or when your outcome (pass, fail or neither)
differs from the outcome the last judged run gave this question on the same
golden revision. The majority verdict counts. With no majority, or a majority
all at 5 or lower, the verdict is `needs_human`. So say how sure you are: a 9
that should have been a 6 is never checked again.

Some answers never reach you. A script scores a `match` where the golden is a
verified value of at most 12 numbers with no case rubric (or one that sets
`"scorer": "code"`), every value is in
the re-executed rows by rule 5, and the answer states each one. A script also
decides `no_match` when the final query uses a `mustNotUse` field (rule 9).
Neither sets `judge_doubt`.

A script also reads your `why`. A `no_match` whose `why` says the answer
matches the golden exactly, with no "but", "however", "except" or "although",
contradicts its own reasoning: two more judges are asked, and that vote counts
as `needs_human` in the majority.

## Changing this file

Any change to this file is a judge change: bump JUDGE_VERSION, commit, and
re-run `evals/<set>/judge-regressions.jsonl` (the verdicts a person overruled)
before trusting new scores. Runs record `judge_version` and `rubric_sha`, so a
change in score across a rubric change is attributed to the rubric.
