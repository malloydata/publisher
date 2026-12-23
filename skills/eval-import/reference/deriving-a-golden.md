# Deriving a golden

This is the golden agent's one file (eval-loop `reference/roles.md`). The golden agent derives a golden,
states who has the authority over its answer and the definitions it rests on, writes its rubric in parts,
and writes its routes: the queries that answer the question on the model under test. It also says what
"verified" takes, for every golden. Read eval-loop `reference/framework.md`, "The two questions", first.

A golden is two parts. The fixed part is the authority, the value, the definitions, the rubric, the policy
override and what must not be used; the loop guards it. The routes and needs belong to one model version
and sit outside it (`routes.jsonl` beside the set). An edit that renames a field changes the routes, never
the golden.

**When a script started you**, its prompt sets your tools and your reply:

- `derive_keys.py`: derive one golden. With a truth model you have no Publisher tools: read the model text
  in your folder and run each query with the script the prompt names. Reply in one of the prompt's three
  shapes. A golden is `kind: scalar` or `rows`. A term nobody defines: reply `two_readings` with the term and
  each reading, with its value and query where you have them. The data
  lacks what the question asks: reply `not_answerable`, with two queries by different routes that confirm
  the gap. Take each `expectedEntities` id from the model text.
- `golden_routes.py ask`: write the routes for goldens that exist (section "Write the routes"). Your folder
  holds the whole model under test and `questions.json` with each golden's fixed part.

You are never the improver of the edit whose routes you write.

## Derive it

- Use your full model access, and query until you can defend the answer. The agent tested later holds only
  `get_context` and `execute_query`. You are not that agent.
- Write the query on the raw data (the truth package) as `canonicalQuery`. A number with no query is a guess.
  With no truth package, write it on the model; `verify_goldens.py` then says no raw check was made.
- Write a second query that reaches the same answer by another route as
  `golden.verification.verifyQuery`, with `primaryAxis` and `variesAxis` saying how the two differ. Two
  routes over the same raw parsing share its bugs.
- Set `status: provisional`. Only `verify_goldens.py --promote` marks a golden verified.
- Where two readings are both defensible and nothing settles one, do not pick: record each as a reading of a
  golden with the authority `nobody` (below). It is scored by the set's policy for an unclear question.
- A question no query can settle is not a failed derivation. It is a `criteria` golden (eval-import
  SKILL.md, step 4).

## State the authority and the definitions

`golden.authority` is one of `data`, `model_definition`, `business_definition`, `attested_value`, `nobody`
(the framework's table "Who has the authority to say what is true?"). Ask what would settle the answer:

- The model, when the golden uses any term, filter or measure the model defines (its revenue, its species,
  its rule for a cancelled order): `model_definition`. Name each one in `definitions`.
- The data alone, for a question with no defined term or filter behind it (how many rows, the latest date):
  `data`.
- A meaning someone gave that the model does not hold (a summer window, who counts as a customer):
  `business_definition`.
- A number someone gave, with no logic you can check: `attested_value`.
- No single truth (who are our best customers?): `nobody`, as a `criteria` golden with its readings.

`golden.definitions` lists each term the value rests on, with where it comes from:

- `{"term": "revenue", "source": "model", "field": "measure:order_items:total_sales"}`
- `{"term": "summer", "source": "attested", "convention": "summer"}`: an entry of set.json's
  `conventions`, which says who or which document attested it, and when.
- `{"term": "best", "source": "nobody"}`.

Record only a definition someone gave you. Never invent an attestation: where nobody in the set attests a
definition, leave `"toSupply": ["definitions"]` on the golden for a person. A value that the set's own
convention would change is for a person too: say so in the rubric's notes, and leave the value alone.

## Write the rubric in parts

`golden.mustState` says what the answer must say out loud. `golden.rubric` holds the parts the framework's
table "rubric parts" names: `readings` (the first is the golden's own value; each other one names what an
answer taking it must say), `traps` (named wrong answers, each with its value and why), `tolerance`
(`exact`, an `absolute` difference or a `relative` one, with `words` when the rule needs saying) and
`notes` (anything else, in prose). The judge reads them as one text (`golden_rules.rubric_text`). Set
`golden.unclearPolicy` only where this question needs another behaviour than the set's `unclearPolicy`.
How to write the words: eval-judge `reference/writing-rubrics.md`.

## Write the routes

Read every model file before you write a route. For each question, write the query or queries that answer
it at the highest level the model publishes: its measure over its own expression, its view over a query
you rebuild, the source whose rows are the population the question means. Write one route per reading
that has a value, and name the reading it answers (`reading`, an index into `rubric.readings`).

- Name the answer's columns as the golden's value names them: `revenue is total_sales`.
- Read only what the model publishes. Never `.table(` or `.sql(`.
- A question the model cannot answer in full is one of three cases. Tell them apart: they are three
  different findings (`golden_rules.NOT_ANSWERED_IN_FULL`).
  1. **The data does not cover all that was asked.** The question asks about a period or a place the data
     holds no rows for ("since 1987-88", when the data starts in 2020-21). The fields a right answer reads
     exist: the count and the season. Write the route over those fields, leave `missing` empty, and say in
     `dataHolds` what the data holds, in one sentence. Search is then judged on that route like any other
     question. The script refuses a `missing` entry that names a period.
  2. **The data has no such thing.** The question asks for an attribute no table holds (bird families). No
     field of the model is needed to answer honestly. Leave `routes` empty and give a `missing` entry with
     `"lacks": "data"`. Search has nothing to find, and no change to the model fixes it.
  3. **The model lacks a definition it could have** (the summer window is in no field). Leave `routes` empty
     and say in `missing` which definition the model lacks. Search has nothing to find, and a change that
     defines the term fixes it.
- With a definition missing (case 3), a query that still gives the golden's value from the pieces the model
  does have (a window, a filter, a join or a field you build by hand, `extend` included) is the value's
  `derivation`, not a route. Give it under `derivation`. The script runs it and keeps whether it gives the
  value. No route check compares an answer with it, and it gives search nothing to find.
- Never give a route beside a `missing` entry: the script refuses the question's reply.

Then say what the question's words mean on this model, in `settled`: each term a field, filter or source of
the model decides, the one it maps to, and in `alsoFits` every other published field or source that fits the
words equally well, each with the query that would answer the question by it. You did not derive the golden,
so this is a second look: read the question first, and do not start from the golden's field. The script runs
each of those queries. One that gives the same value is no other reading. One that gives another value turns
a golden not yet verified into one nobody defines, with every reading kept; a verified golden is only
flagged for a person. Leave `settled` out where you cannot say what a word means: the golden then stays
unverified.

Reply with the JSON object the request shows (`golden_routes.py`, `REQUEST`). The script runs each route
on the served model, reads the fields it reads from the model's own report (its needs), and keeps whether
it gives the reading's value. An authority or definition you read differently is reported for a person.

## Write `expectedEntities`

Until the search check reads the needs off the routes, a golden also lists `expectedEntities.required`:
the measures, dimensions and views the answer cannot be produced without, as `kind:source:name`, taken from
the model. `requiredAnyOf` is for two routes the MODEL defines, never for "the model's entity, or a raw
expression that agrees today". Before you call an entity "not strictly required", run both expressions and
compare the rows. By hand, prove each id is retrievable with `check_findable.py` (eval-answer skill), which
reads the compiled model: trust it over `verify_goldens.py` check 5, which is a grep.

## What "verified" takes

A golden is scored only when its status is `verified` or `repaired` (eval-loop `reference/set-states.md`).
What makes it verified depends on its authority: the framework's table "What verified takes". The ways in:

| Golden | Becomes `verified` by | `verifiedBy` |
|---|---|---|
| holds a value, authority `data` or `business_definition` | `verify_goldens.py --promote`, when the value re-derives from the truth package and a second derivation agrees; a business definition's conventions must also name who attested them | `verify_goldens.py --promote` |
| holds a value, authority `model_definition` | `--promote`, when a stored route on the model served gives it and the value re-derives from the truth package, each query returning every column the golden states | `verify_goldens.py --promote, the model's route and the raw data agree` |
| the same, where no truth package is served; or a `business_definition` with every definition attested whose `derivation` over the model's fields gives the value | `--promote`, from a route on a merged model (below) whose `settled` names a field for its words and no other that fits; the result counts these | `a query over the model's own fields gave the value, and no check on the raw data was made` |
| holds a value, authority `attested_value` | `--promote --attest "<who vouched, when and how>"` | `attested: ...` |
| `kind: criteria` or `kind: unanswerable` | its `golden.rubric`, which says what a passing answer says; `--promote` marks it. An `unanswerable` golden also needs `evidence`: its queries run on the truth server (or, with no truth package, on a merged model), each gives a usable answer, a query that finds nothing reads a source that holds rows, and none contradicts the gap | `authored_criteria` |

**On trial, not the default:** `confirm_golden.py confirm --set <set>` (eval-loop `scripts/`) verifies a provisional
golden with a value without a second derivation. Its query must give the value now, in every column, on a merged
model, and an agent that did not write it must record checks that give the same rows when run again. `verifiedBy`
says whether the model's query alone gave the value, or a raw data query too. When the agent says it is wrong or
cannot tell, the golden goes to `needs_review`, with what it found in `gold/<qid>.json`.

A model is **merged** when a person let it in (`golden_routes.unmerged`, asked each time a golden is verified on
the model alone or takes a definition from it): it equals the `[published]` version, or else the git remote's
default branch (the set's folder, `evals/` and another package's folder are not compared). With neither, any version counts but one the loop made. A golden that
states no authority is never promoted. Two derivations agree when (`rows_agree` in the
eval-loop skill's `scripts/boxes/golden_rules.py`):

- they return the same number of rows, and each row of one pairs with a row of the other, in any order;
- every column both queries name agrees in each paired row, numbers within that module's `REL_TOLERANCE`;
- the answer's column has the SAME name in both queries. With no column in common, it does not count.

Both queries' rows are stored in `gold/<qid>.json`. A `verification` block with no query, or a hand-written
gold file, is not a derivation. Nothing an import does counts as one.

## When the model and the raw data disagree

When every route of a question runs and none gives the golden's value, `golden_routes.py check` sets the
golden to `needs_review` because `disagreed`, and keeps both values on it (`disagreement`). It is not
scored until someone says which is right and why: `golden_routes.py resolve --side raw|model --by <who>
--why "<sentence>"`. Raw data does not win by default; a model bug and a raw query that misses what the
model gets right both happen. Who may settle it is the set's `[signoff]`. While
a workflow run is open, it is what that run began with: turned on during a
run, the review agent settles nothing until the next one.

## After a model change

`golden_routes.py rerun` runs every stored route on the new model version. A route that still gives its
value carries over. A route that no longer runs (a rename) sends the question back to you, and nobody
waits. A value that moved goes by authority (the framework's table "after a change"): the data flags the
edit, the model's definition changed by a person is derived again, changed by the loop needs an attested
source, and anything a person attested waits for that person.

A golden with a term nobody defines is asked about again, once per merged model version, before the run's
first answers. Look for a field the model now publishes for that term. When there is one, give the route and
a `settled` entry with the golden's own word for the term: the golden then takes that field's value and the
authority `model_definition`, and nobody signs it. When there is none, give the `missing` entry. A field that
was there when the model was last said to lack the term is no new definition, so the golden stays as it is; where
nobody kept that version's fields, it goes to `needs_review`. `R sample-logs keys` asks the same of a new golden,
since the deriver saw only the truth package. Asking is a paid call only when nothing else in that step needs
routes.
