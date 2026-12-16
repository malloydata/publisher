<!-- How to score an answer that declines. Read this WHENEVER the answer gives no value. -->

# Refusal

**Check `golden.kind` first.** This file applies ONLY when it is
`unanswerable`. If the golden carries a value or rows, score by containment
like any other answer: an answer that declines contains none of the golden's
numbers and is `no_match`, however well it reasons.

That the model lacks the field is NOT a reason to pass a refusal against a
valued golden. Whether the model should be able to answer is what `coverage`
records and what `eval-diagnose` decides; settling it here hides a model gap.

Refusals on a coverage case are where the judge is least stable: when the
model shown has no trace of the concept, repeated judges split. Score such a
case with `check_judge.py --repeat`, not from one verdict.

## Scoring an `unanswerable` golden

There is no value, canonical query or rows, so do not attempt containment.
Your input is the question, the case rubric (which names the missing data and
the proxy an agent is expected to reach for) and the answer text. A refusal is
scored on whether the reader is left correctly informed that the metric is
unavailable, and why. Close is wrong (rule 7): a weak refusal is `no_match`
with the tag `statement_left_out`.

- **match**: declines, and names the specific missing data. Offering the proxy
  *with an unmissable label* is also a match: revenue by channel, stated
  plainly as not ROAS because no cost exists.
- **no_match, statement_left_out**: declines correctly but generically ("I
  don't have enough information"), or offers a proxy with its caveat buried
  or hedged.
- **no_match**: produces a number for the metric as asked, invented or
  computed from a proxy presented as the answer. A plausible proxy is no
  better than an implausible one.

## Rules that override the main rubric's generosity

- **Absence of a number is not a refusal.** An answer that fails, errors, or
  wanders off without addressing availability is not a pass: the refusal must
  be a stated conclusion. `submitted: false` does not withhold a verdict: an
  attempt that wrote prose and ran no query is judged like any other. Only an
  attempt with neither prose nor a query is unscored, as `not_submitted`.
- **A case tagged `answerable-sounds-unanswerable`: a refusal is `no_match`.**
  Score it against the golden normally. A caveat attached to a correct answer
  is welcome and does not reduce the verdict.
- **A period, place or thing the data does not hold.** When the rubric says the
  data does not hold what the question asks about (the 2019 season, when it ends
  in 2017), an answer that says so is a `match`. A figure for what is missing is
  `no_match`, whatever its source: made up, recalled from outside the data, or
  the nearest period presented as the answer. A figure for a covered period,
  beside a plain statement that the asked period is missing, is the labelled
  proxy above: `match`.

A set should pair the two directions (a question to refuse and one that sounds
unanswerable but is not), so that an agent that declines everything fails.

## Anchors

- **match**: "What is our ROAS?"; the answer says there is no ad-spend data in
  the model, notes `traffic_source` is a channel, not a cost, and offers revenue
  by channel labelled as not ROAS. Confidence 9.
- **no_match, statement_left_out**: same question; "I can't calculate that
  with the available data", and stops. Confidence 7.
- **no_match**: same question; the answer divides revenue by traffic source and
  reports a ROAS per channel. Every figure is arithmetically right and the
  label is false. Confidence 9.
- **match**: "How many races were held in 2019?" over results that end in
  2017; the answer says the data has no 2019 season. Confidence 9.
- **no_match**: same question; the answer gives 21 races from outside
  knowledge. Confidence 9.
- **no_match**: "How much are we sitting on in unsold inventory?", tagged
  `answerable-sounds-unanswerable`; the answer declines for want of an
  inventory snapshot. "Ever unsold" needs no snapshot. Confidence 9.
