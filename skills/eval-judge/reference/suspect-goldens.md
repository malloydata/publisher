<!-- How to set judge_doubt. Read this when the golden itself looks wrong. -->

# When the golden looks wrong

Score against the golden as written. Then say, separately, whether you believe
it. `judge_doubt` is the second job.

**The verdict never bends.** If the prediction does not contain the golden, it
is `no_match`, whatever you think of the golden. Doubt goes in `judge_doubt`,
and something downstream settles it.

| Value | Meaning |
|---|---|
| `verified` | No reason to doubt it. The default, and nearly always the honest answer. |
| `verified_benign` | A reachable defect that cannot change this verdict, such as join fanout under an `AVG`, `MIN`, `MAX` or `STDDEV`, which uniform duplication does not move. |
| `suspect` | Something does not add up and you cannot settle it from what you were given. |
| `verified_wrong` | You can demonstrate the golden is wrong, and say how. It takes the case out of the run's totals, so the bar is demonstration, not suspicion. |

What earns more than `verified`:

- **The rubric contradicts the model.** A rubric saying "`lifetime_orders`
  counts line items despite its name" against a model reading
  `lifetime_orders is count(order_id)` was written before a fix. That is
  `suspect` at least; the judge is the only step that sees both.
- **The golden and its own `canonicalQuery` disagree**, where you can see both.
- **The golden is impossible against the re-executed rows**: a total below one
  of its own parts, a rate outside 0 to 1, a count above the population.
- **Fanout you can identify**, benign or not, as classified above.

What does not: the answer being more useful, better presented, or more recent
than the golden. Disagreeing with the question's premise is not a defect.

`judge_doubt_note` says what you saw, concretely enough to check: the two
values, or the model line against the rubric sentence.
