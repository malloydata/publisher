# Deriving a golden

Use this when a question arrived with no golden, nobody knows the right answer,
and the set still needs one. It also says what "verified" takes, for every
golden.

**When `derive_keys.py` started you** (its prompt says so), the prompt sets your
tools and your reply. With a truth model you have no Publisher tools: read the
model text in your folder and run each query with the script the prompt names.
Then:

- Reply in one of the prompt's three shapes. A golden is `kind: scalar` or
  `rows`; the script refuses any other kind.
- Two defensible readings: reply `two_readings`. Do not write an ambiguous
  golden yourself; a person settles it later.
- The data lacks what the question asks: reply `not_answerable`, with two
  queries by different routes that confirm the gap.
- Take each `expectedEntities` id from the model text. You cannot run
  `get_context` or `check_findable.py`; the importer checks the ids later.

Everything else below applies to you too.

## Derive it

- Use your full model access, and query until you can defend the answer. The
  agent tested later holds only `get_context` and `execute_query`. You are not
  that agent.
- Write the query as `canonicalQuery`. A number with no query is a guess.
- Write a second query that reaches the same answer by another route as
  `golden.verification.verifyQuery`, with `primaryAxis` and `variesAxis` saying
  how the two differ. Two routes over the same raw parsing share its bugs. Where
  an independent source exists (the model's own answer, as a check, never as the
  golden), compare with it and find out why they disagree.
- Set `status: provisional`. You derived it through the model under test, so a
  model bug would certify its own golden.
- Where two readings are both defensible from the model, do not pick one. By
  hand, record the competing readings as an ambiguous golden (the eval-loop
  skill's `reference/golden-side-door.md`).
- By hand, a question no query can settle is not a failed derivation. It is a
  criteria golden (eval-import SKILL.md, step 4).

## Write `expectedEntities.required`

List the measures, dimensions and views the answer cannot be produced without,
as `kind:source:name`. You used them, so you are the one producer of this
field who is not guessing.

- Work from the model, not from memory or grep. When you have `get_context`,
  confirm every id with it before you write it.
- `requiredAnyOf` is for two routes the MODEL defines (a carrier's `name` and
  its `nickname`; `destination_count` and the `destination.airport_count` it
  wraps). It is never for "the model's entity, or a raw expression that agrees
  today". Keep the named entity in `required`: finding it is what the eval tests.
- Before you call any entity "not strictly required", run both expressions and
  compare the rows. Reading a definition is not evidence: a measure averaged
  over distinct aircraft and the inline average over flights gave 229 and 196.93.
- Agreeing today is no reason to drop the model's entity. A thin wrapper such as
  `airport_count is count()` stops agreeing the day someone adds a filter to it.

Then, by hand (an importer with Publisher access), prove each id is retrievable:

```
python3 check_findable.py --set <set> --mcp-url <mcp> --publisher <rest> --environment <env> --package <pkg>
```

It reads the compiled model (does the field exist, and is it a measure or a
dimension) and searches for each entity by its own name. Trust it over
`verify_goldens.py` check 5, which is a grep: a grep passes a field named as the
wrong kind and misses a field the source exposes from the data. A pass is a
floor: an entity found by its identifier can still be missed by the words a
question uses.

## What "verified" takes

A golden is scored only when its status is `verified` or `repaired` (the
eval-loop skill's `reference/set-states.md` lists every status). The ways in:

| Golden | Becomes `verified` by | `verifiedBy` |
|---|---|---|
| holds a value | `eval.py verify --set <set> --promote` (or `verify_goldens.py --set <set> --publisher <truth> --promote`), when the value re-derives from the truth package and the two derivations agree (below). | `verify_goldens.py --promote` |
| `kind: criteria` or `kind: unanswerable` | importing it with a `golden.rubric` that says what a passing answer says. With no rubric it stays provisional, and `--promote` says to write one. | `authored_criteria` |
| holds a value, has no second derivation, and a person vouches for it | `--promote --attest "<who vouched, when and how>"`; the value must still re-derive | `attested: ...` |

Two derivations agree when (`rows_agree` in the eval-loop skill's
`scripts/boxes/golden_rules.py`):

- they return the same number of rows, and each row of one pairs with a row of
  the other, in any order;
- every column both queries name agrees in each paired row, numbers within that
  module's `REL_TOLERANCE`. A column only one side names is how the routes
  differ, and is not compared;
- the answer's column (the value of a scalar golden; the fractional numeric
  columns of a rows golden) has the SAME name in both queries. With no column in
  common there is nothing to compare, and it does not count.

Both queries' rows are stored in `gold/<qid>.json`. A `verification` block with
no query, or a hand-written gold file, is not a derivation and does not count.
`--promote` is the only way a value-bearing golden becomes `verified`. Nothing an
import does counts as a derivation.
