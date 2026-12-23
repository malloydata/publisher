<!-- Validating a model's definitions once, so goldens need not be re-derived per case. Read before building or reading a ledger. -->

# The definition ledger

A golden must never be derived through the definitions the question tests,
or a model bug certifies its own golden. Deriving every golden independently
means rebuilding the model. The ledger avoids that: **a definition is checked
once, against the layer directly beneath it, and every case depending on it
inherits the result.** The rule:

> A golden is trustworthy if it was derived independently, **or** if every
> definition it tests has itself been validated.

Work grows with the number of definitions, not cases, and deep models gain
most because their chains share lower layers.

## What a record holds

```json
{
  "entityId": "measure:order_items:total_sales",
  "kind": "measure",
  "source": "order_items",
  "name": "total_sales",
  "expr": "sale_price.sum()",
  "exprSha": "3f9a…",
  "depends": ["measure:order_items:order_item_count"],
  "check": {"kind": "within_model", "slice": "first 200 rows"},
  "verdict": "agrees",
  "needs": null
}
```

`exprSha` covers the definition and everything beneath it, so a measure whose
own text did not move is still stale once something it builds on changes.

## The two check kinds

### `within_model`: no raw access, no truth package

Ask the model for the entity and for the expression it claims to be, in one
query, and compare. Both sides see the same rows, so a difference is the
definition:

```malloy
run: order_items -> {
  aggregate:
    stated is total_sales
    control is sale_price.sum()
}
```

A dimension cannot go in `aggregate:`, so it is compared row by row over a
slice, and the slice is recorded as weaker evidence. This catches a filter
nobody mentioned, a renamed column, the wrong aggregate, or a served model
that has moved away from the recorded text.

### `raw`: a check across a join

A within-model check is blind to fanout: a join that duplicates rows inflates
both sides equally. So an expression that reaches through a join (detected by
join name, not by a dot: `sale_price.sum()` is a method call) records
`unchecked`, never `agrees`. `AVG`, `STDDEV`, `MIN` and `MAX` survive uniform
duplication and stay checkable.

## A raw check is a control a person wrote

A raw check does not find a definition that is wrong about the business
unaided. It makes a person's assertion durable: the conductor writes a control
query onto the ledger record, and `verify_definitions.py` re-runs and compares
it on every rebuild.

```json
{
  "entityId": "measure:order_items:total_gross_margin",
  "check": {
    "kind": "raw",
    "against": "model",
    "query": "run: order_items -> { aggregate: control is sale_price.sum() { where: status != 'Cancelled' } - inventory_items.cost.sum() { where: status != 'Cancelled' } }",
    "note": "excludes Cancelled, per status's own doc and units_sold"
  },
  "cause": "RULE_UNWRITTEN"
}
```

- A control may be written on any measure record, and it supersedes the
  within-model check. That check can only say a measure is what its expression
  says; a control says what its population should be.
- The control returns one row with a `control` column. `against: model` (the
  default) runs it on the measure's server and asserts only the population.
  `against: truth` runs it on a truth package of raw tables
  (`--truth-publisher`, `--truth-package`), join included. The measure's own
  value is always fetched through the model.
- Writing a control is judgement, under the same rules as deriving a golden:
  where two populations are both defensible from the docs, record the
  ambiguity in `note` and leave the record `unchecked`. `cause` is the
  `eval-diagnose` code a disagreement should mean; it is carried onto the
  finding.

### Build once, then maintain

`--out` writes a fresh ledger. `--ledger <file>` reads an existing one, keeps
every field a person wrote (`check.query`, `check.against`, `check.note`,
`cause`), re-parses the model, re-runs every check, and writes it back. No
verdict is carried over, and a record whose definition the model no longer
declares is dropped, control and all.

## What it will not claim

Each of these records `unchecked`, which means "nobody has established this",
never "fine":

| Situation | Why not checked |
|---|---|
| reaches through a join, and no control has been written | fanout moves both sides equally |
| spans more than one line | only the first line was read |
| the query failed | a check that could not run did not pass |
| no rows came back | nothing to compare |
| every sampled row null on both sides | proves nothing |
| no enclosing source | nothing to query it against |

## Exit codes

The same as `verify_goldens.py`:

| | |
|---|---|
| **0** | every check that could run ran, and agreed |
| **1** | a definition disagrees with its own stated expression |
| **3** | could not run: no model, no server, or a ledger built and never checked |

Building the ledger without `--publisher` exits 3: it validated nothing.

## Running it

```bash
# build the ledger only (exits 3: nothing was checked)
python3 verify_definitions.py --model ecommerce.malloy --out evals/definitions/ecommerce.jsonl

# build and check
python3 verify_definitions.py --model ecommerce.malloy \
  --publisher http://localhost:4811 --environment samples \
  --package ecommerce --model-path ecommerce.malloy \
  --out evals/definitions/ecommerce.jsonl
```

Multi-line definitions and fields declared inside a nested block cannot be
addressed by the line scanner and stay `unchecked`.

## What a run reports

`run_baseline.py --definitions <ledger>` adds an EVIDENCE block saying what
the pass rate rests on, per case:

```
EVIDENCE
  basis         5 independent, 8 definitions, 36 unchecked
                ! those cases rest on a definition nobody has validated. Not a
                  failure, and not a pass either.
```

| basis | meaning |
|---|---|
| `independent` | the golden was established outside the model: two differently shaped derivations agree, or it holds no value (`criteria`, `unanswerable`) |
| `definitions` | the golden went through the model, and every definition it tests is validated |
| `unchecked` | at least one tested definition is unvalidated, stale, or absent from the ledger |
| `disagrees` | a definition the case depends on contradicts its own expression |

- Independence is read from `gold/<qid>.json` through
  `verify_goldens.evidence_blocker` (two derivations of the value the golden
  holds now, by its current `canonicalQuery`), never from the free-text
  `verifiedBy`.
- Which definitions a case tests comes from its `expectedEntities`.
- Without `--definitions` there is no EVIDENCE block at all.
- Staleness is a hash comparison against the run's own `model.malloy`
  snapshot.

## The composition rule at the gate

`verify_goldens.py --definitions <ledger>` applies the rule's second half. For
each value-bearing case it asks whether every entity in its `expectedEntities`
is `agrees` in the ledger and not stale against `--model`. If every case
passes, a set with no truth package exits 0 with a line saying what validated
it, and `--promote` may promote a `provisional` golden that also carries a
second derivation (`verifiedBy` names the ledger). Otherwise it exits 3 and
names the cases and definitions that fail. A case that names no entities is
unvalidated. `improve.py` passes `--definitions` through when it has one.

## Where it goes

`evals/definitions/<package>.jsonl`: keyed by package, not by set, because
definitions belong to the model and several sets share them. Never under the
served package tree.

It is a data test, not a unit test: a fixture test proves an expression
computes what you wrote, and cannot catch a correct expression over the wrong
population.
