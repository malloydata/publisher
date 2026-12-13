<!-- For whoever AUTHORS a case. Not needed to judge one. -->

# Writing a rubric the judge can execute

Read by whoever writes a case. A case rubric is the part of the judge's
instructions that changes per case, so every clause must resolve to a verdict.
Where one does not, the judge fills in a rule of its own, and a different one
next time.

**An alternate reading** is a second defensible answer to the same question.
Mark each one:

| Marker | Verdict | Use when |
|---|---|---|
| `PREFERRED` | `match` | The reading the golden encodes. Exactly one. |
| `ACCEPT` | `match` | Equally right. A different but faithful route to the same claim. |
| `DIVERGENT` | `no_match`, tagged `another_definition` | Defensible, and not what was asked for. Usually a population or grain the model does not distinguish. A reading that is right belongs among the rubric's readings instead. |
| `WRONG` | `no_match` | Plausible and incorrect. Name the trap value so the judge can recognise it. |

**A disclosure** is something the answer must SAY, beyond the number:

| Marker | Verdict when omitted | Use when |
|---|---|---|
| `REQUIRED` | `no_match` | Without it the answer misleads, such as a year-over-year figure over a truncated year. |
| `CREDITED` | `match`, no deduction | It adds context a good analyst would give. |

Rules:

- **Write the question so its answer is data**: a figure, a series, or rows a
  truth query can produce. "When did it flatten out" is a request for an
  opinion; put it in a `CREDITED` clause if anywhere.
- **Fix the grain in the question, or accept every grain in the rubric.** If a
  by-medium answer would be wrong, the question must say "for the campaign as a
  whole" (judge rule 11).
- **Fix the cardinality in the question, or accept any prefix in the rubric.**
  "The most" names no N, but the golden fixes one. Either write the N into the
  question, or mark the rubric `ACCEPT the first N of the golden's order for
  any N of at least five`, and say which order the golden is in.
- **A right value with a missing `CREDITED` disclosure is a `match`.**
- **`DIVERGENT` is about definitions, not arithmetic.** It never excuses a
  computational error.
- **An unmarked clause is `CREDITED`.** A rubric that meant to require
  something must say `REQUIRED`.
- A wrong answer with the same tag across two runs is a finding for
  `eval-diagnose`, not something to fix in the rubric.

## Writing `mustNotUse`

Two shapes, and the shape decides whether a script or the judge applies it.

- **A bare name is a hard veto.** `shipped_at`, `total_sales_2021`,
  `products.retail_price`: a script looks for it in the final query and forces
  `no_match` on a hit, without asking the judge. Use it only when the field
  must not appear in the query **at all**: the wrong date column, last year's
  measure.
- **Anything else is prose, and goes to the judge.** `weekly_active_users as a
  cumulative series` or `product.cost through the order_items join` objects to
  a use of a field. The judge applies it as a `MUST NOT USE` line.

A wrong hard veto fails a correct answer silently (an answer that only showed
the field as an extra column), so `X as ...` and `X through ...` are always
prose. For the hard veto, write the bare name and nothing else.

`verify_goldens.py --model` reports a bare name that appears nowhere in the
model under test, because such a veto can never fire.
