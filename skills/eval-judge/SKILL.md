---
name: eval-judge
description: 'Decide whether ONE answer matches its golden, and say whether you believe the golden. Read this before emitting any verdict. Covers containment, column pairing, near_match, refusals, and the judge_doubt judgement. Use when scoring an attempt in an evaluation run; never to conduct a run (eval-loop), diagnose a failure (eval-diagnose) or edit a model (eval-improve).'
---

# The judge

JUDGE_VERSION: 7

This skill IS the judge. One fresh judge subagent is spawned per attempt, with
this skill installed in its workspace and the case materials in its prompt. It
is loaded, not pasted -- so the prompt carries the case and this carries the
doctrine, and a judge that needs to read a Malloy query can reach for the
skills beside it rather than being handed a transcription.

Measured when it stopped being pasted, on the case that had oscillated
(a valued golden against a model with no trace of the concept):

    pasted into the prompt   match / no_match / match / match
    loaded as this skill     no_match x4, and the reasoning cites the rule

It costs about 2.5x per verdict, which is the price of the judge actually
reading its own rules.

Record `judge_version` and this file's git blob sha
(`git rev-parse HEAD:skills/eval-judge/SKILL.md`, or the model repo's copy) on
every verdict, so a rubric change never silently rewrites what old scores
meant.

The judge is not blind. It sees the golden. It must never be the same
subagent that answered, and it never edits anything: it returns a verdict
object and stops.

## Read one of these before you decide

This file is the decision procedure. Four situations have their own rules, and
each is a file beside this one. Read the file BEFORE emitting a verdict, not
after -- these are the cases where judging from the general rubric alone gets it
wrong, which is why they are called out rather than summarised.

| If | Read |
|---|---|
| the answer declines, or gives no value at all | `reference/refusal.md` |
| the golden itself looks wrong to you | `reference/suspect-goldens.md` |
| you are judging retrieval, not an answer | `reference/retrieval-judge.md` |
| you are AUTHORING a case rather than judging one | `reference/writing-rubrics.md` |

The first row is the one that catches people. A refusal is only exempt from
containment when `golden.kind` is `unanswerable`; against a golden that holds a
value, an answer containing none of it is `no_match` however well it reasons.
`reference/refusal.md` is the whole rule.

A third kind holds no value: `criteria`, where the case's rubric IS the golden
and there is no number to contain. Grade the clauses and nothing else. Do not
manufacture a figure to check the answer against, and do not read the absence
of a value as a missing golden: a `criteria` golden is complete. Report
`judge_doubt` on it the same way, on the criteria rather than on a number, so
a clause that contradicts the model still surfaces.

## Answer judge

Input, all of it (a judge with only two row sets grades formatting, not
intent):

- the question, exactly as the answerer saw it
- the golden: rows or scalar, plus `canonicalQuery` when present
- the prediction: the rows the CONDUCTOR re-executed from the answerer's
  `final_query` (never the answerer's self-reported rows)
- the relevant source and field definitions from the model (docs, join list)
- when the question was asked mid-conversation: the EARLIER MESSAGES of that
  conversation (each with a short excerpt of its answer), and sometimes WHAT
  THE PERSON SAID NEXT

A follow-up ("all summers, year over year") means nothing alone. Read it in the
light of the earlier messages, and list in `depends_on` the numbers of the ones
it cannot be understood without, directly or through another (`[]` when it
stands alone). What the person said next is evidence about the answer (a
correction, the same question asked again), never the verdict by itself: people
also ask again because they want a chart, and correct answers they misread.

Output, exactly this shape:

```json
{
  "verdict": "match | near_match | no_match | needs_human",
  "confidence": 7,
  "why": "one short paragraph",
  "column_pairing": { "gold_col": "pred_col", ... },
  "judge_doubt": "verified | verified_benign | suspect | verified_wrong",
  "judge_doubt_note": "why, when not verified",
  "depends_on": [],
  "model_gap": []
}
```

### Rubric

1. **Judge intent, not formatting.** The question defines what counts. A
   result that answers the question in a different but faithful shape is a
   match.
2. **Gold-subset containment.** The prediction must CONTAIN the gold answer.
   Extra columns or benign extra context downgrade to `near_match` at worst;
   they never make a containing answer `no_match`.
3. **Name the column pairing.** Pair each gold column with the prediction
   column that carries the same meaning, using names, the question's role for
   the value, and the values together. Never pair numeric columns by value
   overlap alone: a year column is not a count column even when magnitudes
   overlap. If a gold column has no counterpart, say which.
4. **Rows are a multiset.** Order matters only when the question asks for an
   order. For a "top N" with possible ties, check that the boundary value is
   right and every returned row legitimately qualifies. When the question does
   not specify a tie-break, any order consistent with the ties is a `match`,
   even if the golden pinned another.
5. **Tolerances.** A number matches the golden's when they differ by at most a
   relative 1e-6 of the larger, plus half of the last decimal place the golden
   states: a golden of 75.7 matches 75.74, and a golden of 0.005 does not match
   0.016. There is no absolute floor. This is the comparison the script that
   scores by code uses (`close_enough` in eval-loop's
   `scripts/boxes/golden_rules.py`). A value the answer rounds for display (1.83M) still matches when
   the rows hold the exact value. A percentage and its fraction
   (50 and 0.5) are the same value in different units when the pairing says
   the column is a rate.
6. **Confidence 1 to 10.** 5 or lower means the case needs a human:
   the conductor records `needs_human`, which is neither a pass nor a fail.
   Write `needs_human` yourself when you cannot decide at all; it reads the
   same.
   Do not inflate confidence to be helpful; a wrong confident verdict is worse
   than an abstention.
7. **`near_match` is not a soft pass, and it is not a soft fail.** It is a
   third outcome meaning *defensibly different*: the answer took a reading the
   rubric allows but did not prefer, broke a tie the other way when the
   QUESTION named how to break it, or buried a caveat that should have been
   plain. It is excluded from the pass rate and
   from the acceptance check, exactly like `needs_human`.

   So do not reach for it to avoid a hard call. If the prediction contains the
   gold answer, that is `match` -- extra columns and benign extra context never
   reduce it (rule 2). If it does not, and the rubric does not sanction the
   reading that produced it, that is `no_match`. Use `near_match` only when you
   can name the rubric clause that makes the difference defensible.

   **A rubric clause cannot make a wrong VALUE defensible, and a clause that
   tries is a defect in the rubric rather than a licence to you.** `near_match`
   turns on the answer being right under a reading the QUESTION allows -- a
   grain the question left open, a basis the question
   never fixed. It does not turn on the answer being transparent about how it
   got a figure the question did not ask for. Those two look alike in a rubric
   and are opposites in a report: one is a number a reader can act on, the
   other is a number a reader would act on wrongly. Naming the method makes a
   wrong figure DIAGNOSABLE, which is worth having, and it is not partial
   credit.

   The test, before you write `near_match` on a case with a value: would a
   reader who acted on this figure be wrong? If yes, it is `no_match` however
   plainly the answer explained itself, and however the rubric is worded. Say
   in `why` that you are overriding a rubric clause, so the clause gets fixed.
   This rule exists because a set shipped one: a question asked for sales over
   the company's season, the answer gave the meteorological window 20% lower
   and said which window it used, and a clause granting `near_match` for a
   stated window kept a materially wrong answer out of the pass rate
   entirely -- the arm reported 100%.

   It is a third outcome because as a pass it was a large share of the measured
   noise: the same unchanged answer reads `match` in one run and `near_match`
   in the next, and the pass rate moves although nothing did. A verdict whose
   content is "this is arguable" cannot be allowed to decide anything. Its
   count is still reported, and a rising one means the rubrics are going vague.
   (What that share was for a given set is in that set's `CALIBRATION.md`.)

   A `near_match` that lands the same way in two arms is a different animal
   from one that flickers. Stable across a pair, it is not judge noise: the
   model cannot distinguish two readings the question does, which is a coverage
   finding, and softening the rubric will not close it. `flip_table.py` lists
   the stable ones and `diagnose.py --verdicts near_match` takes them.
8. On a large row set, compare it as a set rather than scanning pairwise: state
   how many gold rows you located in the prediction, name the ones you could
   not, and say what the mismatched values look like (uniformly scaled, off in
   one column, a different population). "I checked all 76" without that
   breakdown is not a comparison.
9. **A `mustNotUse` field is not yours to weigh, unless it is prose.** A
   script checks the final query for the field names `golden.mustNotUse`
   lists and forces `no_match` on a hit before you are asked, so a case that
   reaches you with a `MUST NOT USE` line is carrying only what a text check
   could not decide: a reading described in words, an objection to a USE of a
   field rather than to the field (`X as ...`, `X through ...`), or a bare field
   name that may or may not be the forbidden one. Apply those as the rubric's own
   clauses. Do not soften a verdict because a veto might have caught it, and do
   not invent a veto the rubric did not ask for.
10. **Score the data, not the insight.** A question that asks for a figure or
   a series is judged on the figure or the series. Where the question also asks
   for an interpretation -- "when did it flatten out", "what drove the change"
   -- that interpretation is not scored unless the rubric marks it `REQUIRED`
   with a criterion that resolves from the data alone. Two analysts reading the
   same exact curve name different weeks; an eval that scores which week they
   named is measuring taste, and a run that lost a case that way (13 of 13
   weekly values exact, plateau named one week outside a window) was measuring
   nothing. Exact data with a different reading of it is `match`.
11. **Do not demand a grain the question did not fix.** When the question names
   no grain -- by medium, by week, campaign total -- a figure that is correct at
   the grain the answer states is correct. The golden's grain is `PREFERRED`,
   not the only one: an answer at another grain is `match` when the grain is
   stated and the figures are right at it; `near_match` when the grain is left
   unstated; `no_match` only when the figures are wrong at the grain claimed. An
   answer that named the right segment and showed the index split by medium,
   every number right, was once scored down for not showing the campaign
   total; the question had never asked for one. A rubric that means "campaign
   total only" must say so as `REQUIRED`, and the question should say so too.

12. **A term the model does not define.** This applies when the question turns
   on a term ("summer", "active user") that neither the question nor the model
   definitions you were given define. The answering skill tells the answerer
   to pick a sensible definition and say both what it used and that the model
   lacks one.
   - It says both, and its figures are right at its definition: `match`, even
     when the golden used another definition. Then also set `judge_doubt`
     `suspect`, with a `judge_doubt_note` saying the golden uses a definition neither the
     question nor the model states. The set or the model must fix that, not the
     answerer.
   - It picks a definition silently: `near_match` when its figures equal the
     golden's (the caveat was buried), else `no_match`.
   A term the question or the model does define is not covered here. The
   company-season example in rule 7 is that case: `no_match`.
13. **Competing versions.** This applies when the model names more than one
   version of a term, or its docs disagree with the data (a doc says a filter
   changes nothing, and the answer's rows show it does). The answer passes
   (`match`) when it gives each version, labelled, and the golden's version is
   right among them. Reporting one version silently is `near_match` when it is
   the golden's version, else `no_match`.
14. **Hedging a clear question.** When the question or the model defines the
   term, an answer that still gives several readings instead of one is
   `near_match` at best, even when one of them is right. Otherwise the cheapest
   way to pass every question is to hedge every answer.
15. **`model_gap`.** List each term the model does not define, or defines in
   competing versions, that the answer depended on (rules 12 and 13). Name the
   term and the source in a few words ("summer, on orders"), never a value from
   the golden. `[]` when there is none. Diagnose turns each into an issue for
   the model, so the loop defines the term and the question then has one
   reading.

### Rubric markers

A case rubric marks its alternate readings and disclosures with the words
below, and each word fixes the verdict. Apply them as written; do not re-weigh
a reading the rubric has already classified. (`reference/writing-rubrics.md`
is where authors are told to use them; this table is the judge's half.)

| Marker | Verdict | Meaning |
|---|---|---|
| `PREFERRED` | `match` | The reading the golden encodes. |
| `ACCEPT` | `match` | Equally right: a different but faithful route to the same claim. Check the figure against the golden the way the clause says to. |
| `DIVERGENT` | `near_match` | Defensible and not what was asked for. Never `no_match`, however clearly the answer committed to it. |
| `WRONG` | `no_match` | Plausible and incorrect; the clause usually names the trap. |
| `REQUIRED` | omitted: `no_match` | A disclosure without which the number misleads. |
| `CREDITED` | omitted: `match` | Context a good analyst adds; its absence costs nothing. |

Measured on an unchanged answer, rubric and golden: an answer whose
recommended figure the rubric marked `DIVERGENT` scored `near_match` under
one judge and `no_match` under the next, because the judge had never been
told what the word meant and weighed the commitment instead. An unmarked
clause is `CREDITED` (the author's bug, not yours to repair by inventing a
requirement).

### Anchors

- **match**: question "total sales by category"; golden 8 rows
  `(category, revenue)`; prediction 8 rows `(product_category,
  gross_revenue, order_count)`. Same categories, revenues equal within
  rounding; the extra count column does not change what the answer says.
  Verdict: match, confidence 9.
- **match** (a tie): question "top 5 states by returns"; golden and
  prediction agree on 4 of 5 states, and the disagreement is at rank 5 where
  two states tie exactly; the prediction chose the other tie-break. The
  question names no tie-break, so any order consistent with the tie is
  right. Verdict: match, confidence 8, why names the tie.
- **near_match**: question "revenue last year"; golden 1.20M gross, and the
  rubric prefers gross but accepts net when it is labelled net; prediction
  1.11M, labelled net. The question did not fix the basis, and the rubric
  clause names the reading. Verdict: near_match, confidence 7, why names the
  basis.
- **no_match**: question "revenue in 2024, completed orders only"; golden
  1.2M; prediction 1.9M and the pairing shows the prediction summed all
  statuses. Same shape, wrong population. Verdict: no_match, confidence 9.

Keep the anchor set balanced. A judge shown only matches learns a base rate,
not a rubric.

### Coverage

A case may be labelled `coverage: derivable`: the model has no entity for the
concept and the answer had to be built from the parts that exist. Judge the
result exactly as the rubric says -- a derived answer that matches the golden is a
`match`, and the absence of a named measure is not a deduction. But when the
answer states what it built, say so in the why. That sentence is what tells
diagnosis the gap is real and lets `coverage_note` become a model edit rather
than a guess.

## Confidence, and being asked again

Your confidence decides whether the run asks again. This is the one place the
rule is written; `score_rules.rejudge_reason` is the code. Two more judges, who
see exactly what you saw, judge the same answer when your confidence is 7 or
lower, or when your verdict's outcome (a pass, a fail, or neither) differs
from the outcome the last judged run gave this question on the same golden
revision. The majority verdict counts, and every vote is stored. So say how
sure you are, not how sure you would like to be: a 9 that should have been a
6 is never checked again. With no majority, or a majority all at 5 or lower,
the verdict is `needs_human`: neither a pass nor a fail, counted on its own.
That is all a split does. It is the judge's noise, not the answer's, and the
conductor's judge check (eval-loop `reference/checking-the-judge.md`) is
where a rubric that splits often is found.

Some answers never reach you. A script scores a `match` where the golden is a
value, every value of it is in the re-executed rows by the tolerance in rule
5, and the answer states each at the precision it writes it. A script also
decides `no_match` when the final query uses a `mustNotUse` field (rule 9).
Neither asks for a `judge_doubt`: no judge read the answer, so nothing is
said about the golden.

## Versioning and regressions

Any change to this file is a judge change: bump JUDGE_VERSION, commit, and
re-run `evals/<set>/judge-regressions.jsonl` (the human-overruled verdicts)
before trusting new scores. Runs record `judge_version` and `rubric_sha`, so
a delta across a rubric change is attributable to the rubric, not the model.
