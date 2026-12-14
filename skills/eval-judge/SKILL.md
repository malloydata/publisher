---
name: eval-judge
description: 'Decide whether ONE answer matches its golden, and say whether you believe the golden. Read this before emitting any verdict. Covers containment, column pairing, the tag on a wrong answer, the policy for an unclear question, refusals, and the judge_doubt judgement. Use when scoring an attempt in an evaluation run; never to conduct a run (eval-loop), diagnose a failure (eval-diagnose) or edit a model (eval-improve).'
---

# The judge

JUDGE_VERSION: 12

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
- An answer may run two queries and print both: its own figure, and a variant
  it offers. When the prompt says TWO RESULTS, the query run again is not the
  one the answer's leading figure came from. Check the leading figure against
  the result that holds it, shown as the answerer's transcript recorded it.
  Read the rows run again as the other query's result, and never fail or hold
  an answer because they differ from its leading figure.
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
  "verdict": "match | no_match | needs_human",
  "wrong_tag": "another_definition | another_population | statement_left_out | outside_tolerance, with no_match; else null",
  "policy": "followed | not_followed, when the prompt says the policy applies; else null",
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
   Extra columns or benign extra context never make a containing answer
   `no_match`.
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
7. **Close is wrong.** There is no partial credit. An answer that does not
   contain the golden, and that no reading the rubric lists makes right, is
   `no_match`, and `wrong_tag` says how:
   - `another_definition`: it used another definition of the term (net for
     gross, another measure). A period the question names (a season, a
     fiscal quarter) is a term: another window of dates for it is this tag,
     never `another_population`, on every try.
   - `another_population`: the term read as the golden reads it, over other
     rows (a filter added or left out, the right field from the wrong
     source).
   - `statement_left_out`: the figure is right, and a statement the rubric
     requires is missing.
   - `outside_tolerance`: the right definition and rows, and the figure
     just outside the tolerance.
   A reading the rubric lists among its right readings is `match`. A rubric
   clause cannot make a wrong value right: would a reader who acted on this
   figure be wrong? Then it is `no_match`, however the clause is worded; say
   in `why` that you are overriding it, so the clause gets fixed.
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
   is `match` when stated and right at it; `no_match` with
   `statement_left_out` when left unstated; `no_match` with
   `another_definition` when the figures are wrong at the grain claimed.
12. **An unclear question: the set's policy.** The prompt's UNCLEAR
   QUESTION POLICY line says whether the set's policy decides this answer: it
   does when nobody defines the term ("best customers") or the model names
   several terms with no default. When it applies, judge the handling, not the
   value, and reply `policy`:
   - "Answer, and state the assumption": `followed` when the answer gives a
     figure and states which definition it chose and that the term is not
     defined; a figure right at that definition.
   - "Give every reading": `followed` when it gives each reading the rubric
     lists, labelled.
   - "Do not answer, and ask": `followed` when it gives no figure and asks
     which is meant.
   `followed` is `match`; `not_followed` is `no_match` (`statement_left_out`
   for a missing statement). When the line says the policy does not apply,
   reply `"policy": null` and judge the value.
13. **Competing versions.** When the model names more than one version of a
   term and the policy does not apply: giving each version, labelled, with the
   golden's among them, is `match`. One version is `match` when it is the
   golden's, else `no_match` (`another_definition`).
14. **Hedging a clear question.** When the question or the model defines the
   term, several readings instead of one is `no_match` (`another_definition`),
   even when one is right.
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
| `DIVERGENT` | `no_match`, `another_definition` | Defensible and not what was asked for. A rubric that means it as right lists it among its readings instead (rule 7). |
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
- **no_match, outside_tolerance**: question "average order value"; golden
  84.17, to the cent; prediction 84.31 from the same measure and rows, rounded
  differently on the way. Confidence 8, why names the difference.
- **no_match, another_population**: question "revenue in 2024, completed
  orders only"; golden 1.2M; prediction 1.9M, summed over all statuses. Same
  shape, wrong population. Confidence 9.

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
the re-executed rows by rule 5, and the answer states each one. When the golden
has more than one row, each row's figures must sit in one row of the answer's
rows beside that row's label, and the prose must give each figure to that
label, or the answer comes to you. A script also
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
