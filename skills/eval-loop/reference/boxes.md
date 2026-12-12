# The seven boxes

Both loops (quality and latency) are one chain of seven steps, called boxes.
Each box takes stored values in and gives one stored value out. The code is
in `scripts/boxes/`, one small module per box, and `scripts/box.py` runs them
one at a time. This page is for whoever adds the next instrument.

## The chain

| Box | In | Out | Module |
| --- | --- | --- | --- |
| Pin | the set folder, the served model | a Workload and a Subject | `pin.py` |
| Measure | the Workload's items (no keys), a Subject | a Measurement | `measure_<instrument>.py` |
| Score | a Measurement and the Keys | a Scorecard | `score_<instrument>.py` |
| Diagnose | a Scorecard | Findings | not built |
| Propose | Findings, the model | a Candidate | not built |
| Compare | two Scorecards | a Comparison | `compare.py` |
| Decide | a Comparison and a keep rule | a Decision | `decide.py` |

Under them is the record (`store.py`): every value is written as rows in
`record.py`'s format, with its id and the ids of what it came from, and read
back by id.

## The nine words

`values.py` is the one definition of each.

- **Workload**: what is measured. The set's items with every key field left
  out, and a version: the set's content hash (`ledger.dataset_sha`).
- **Key**: the answer for each item. For the search check, each target's
  `expectedEntities`, the case's own, and its `coverage`.
- **Subject**: what it is measured on. The served package's content hash
  (`sourceContentSha`), the server, and how the server searches (`semantic`
  or `lexical`).
- **Measurement**: what came back when one instrument ran the workload on a
  subject, per item, with how long it took. No verdicts.
- **Scorecard**: a verdict per item and the totals. It also carries its
  statuses in order, best first, so Compare can rank them without knowing
  the instrument.
- **Finding**: failed items grouped by cause and owner. Not built.
- **Candidate**: one change to the model: its diff, the items it aims at,
  and the subject it applies to.
- **Comparison**: two scorecards paired item by item: each item gained,
  lost, the same, or undecided, and the totals side by side.
- **Decision**: kept, dropped or undecided, the rule, and the reason.

A value's id is a hash of its content and of its parents' ids. Equal content
from equal parents gets the same id: pinning an unchanged model twice gives
the same Subject.

## The four rules

1. One value in, one value out. A box reads its input and nothing else.
2. One job. Measure never scores. Score never changes a key. Compare never
   decides. Decide reads only the comparison.
3. Keys are read only in Score. The model is changed only in Propose. No box
   changes the workload.
4. Only Measure and Score have code per instrument. Pin, Compare, Decide and
   the record are the same for every instrument.

## The search check, the first instrument

Measure sends one `get_context` per item, as `retrieval_replay.py` does: the
request, the call and its event were moved into `boxes/measure_search.py`,
and that script now calls them there. It refuses an item that carries a key.

Score uses the skill's own scoring (`retrieval_replay.score`,
`search_rows.needs`) and gives each item a status: `ready` (every needed
field returned under its exact id, and every target's first hit is needed),
`shaky` (all returned, but some only under a sibling source or in a
description, or a first hit was wrong), `miss` (a needed field did not come
back), or `undecided` (the request failed, or there is no key). An
undecided item still counts in `items`. The total `recall_exact` is the
search-only run's own number.

The keep rule is `decide.SEARCH_RULE`, written as data: every item is judged on
both sides or neither (else the decision is undecided), the aimed items
improve (with none named, exact recall rises), no `ready` or `shaky` item
becomes a `miss`, and exact recall does not fall.

```
python3 box.py pin       --set <set> --record <dir>
python3 box.py measure   --instrument search --record <dir> --workload <id> --subject <id>
python3 box.py score     --set <set> --record <dir> --measurement <id>
python3 box.py candidate --record <dir> --subject <base subject> --diff <file> --aim <qid>
python3 box.py compare   --record <dir> --base <scorecard> --candidate <scorecard>
python3 box.py decide    --record <dir> --comparison <id> --candidate <id>
python3 box.py pin       --set <set> --record <dir> --check <workload id>
```

## Adding an instrument

1. Write `boxes/measure_<name>.py` with a `measure(items, subject, ...)` that
   returns a Measurement. Call the existing engine; do not copy it.
2. Write `boxes/score_<name>.py` with `keys(...)`, `score(...)` and its
   `STATUSES`, best first. Every verdict has a `status` and a `score` (higher
   is better, or None).
3. Add its keep rule to `decide.RULES`, using the checks Decide has
   (`all_judged`, `aimed_gained`, `no_move`, `total`). Add a check only when no rule can be
   written without one.
4. Register it in `box.py` (`MEASURES`, `SCORERS`), and add to
   `record.BOX_INSTRUMENTS`.

## What is built, and what is still the old code

Built: the values, the record, Pin, the search check's Measure and Score,
Compare, Decide and `box.py`. Propose is a stub that records a diff a person
made. Diagnose is not built.

Still the old code: the answer run (`run_baseline.py`), its judge and its keep
rule (`accept.py`), the latency replay and simulation, and every `R` and
`eval.py` command. They do not use the boxes, and the boxes do not change
what they print.
