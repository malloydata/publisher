# Pinning a run: the call budget, and what may move between arms

`eval-loop`'s SKILL.md, "Before you start", step 6, in full. `eval.py run`
freezes the run's pins in `run.json`; this file says how to choose the call
budget and what may change between two arms you mean to compare.

The call budget is `--max-turns`, written to `run.json` as `maxTurns`.
**Size it from a pilot rather than taking the default of 30.** Run the three
cheapest cases uncapped (`--max-turns 100`) and set the cap at twice their
maximum. A set whose questions need two or three sources joined does not fit
a cap sized for single-source lookups: on one such set the completed
attempts had a median of 17 turns and a 90th percentile of 26 against a cap
of 30, and four cases died at it. A cap 15% above the 90th percentile of
completed work is not a safety margin. Note also that `malloy-analysis` tells
the answerer to persist -- retry a phrasing, let a small query settle whether
a field exists -- so a tight cap and that instruction are in direct conflict.

**Do not change the model and the measuring instrument in the same step.**
Those are two different axes and only one of them is cheap to separate.

Batching MODEL edits is fine and expected. Clustering exists so that one
edit closes several cases, and an arm per fix does not survive contact with
arithmetic: 20 fixes over 100 cases is 2,000 answers, and at the measured
$0.33 a case on a proxied warehouse that is $660 of answering to attribute
what the acceptance check attributes for the price of the affected cases
plus holdout. Budget five arms for a defensible claim (a baseline, two for
the A/A, two post-edit), not one per edit, and let `skill:eval-improve`
carry each cluster. Most of those arms need not be the whole set:
`reference/running-a-run.md` ("Which run to reach for") says when a
retrieval replay or a targeted run on a slice is enough, and when only a
full run will do.

The instrument is the other axis: the answer key, the judge and its prompt,
the answerer model, the skills. Move one of those together with the model
and there is nothing left holding still, so the result measures neither. On
the run this comes from, nine model commits and a re-derived answer key
landed between two arms, and the move from 20% to 39% belongs to no one --
not because two model edits were batched, but because the ruler changed at
the same time as the thing being measured. A key repair mid-improve is not
forbidden; it ends that comparison, so re-baseline rather than quoting a
delta across it.

The answerer model is instrument too, and it is the one most often left
unstated. The same 23-case set read 12 match / 11 near / 0 no_match on one
model and 8 / 4 / 15 on a smaller one. No statement about "the agent's"
capability means anything until two arms name the same answerer.
