<!-- What an arriving item maps to, and how to read the four formats questions arrive in. The file shapes are in eval-answer/reference/ledger-schema.md. -->

# Reading an arriving question list

The eval-answer skill's `reference/ledger-schema.md` defines `set.json`,
`cases.jsonl` and every field of a golden. This file covers what an arriving
item maps onto, and how the four formats break.

## What an import fills in

On the case:

| field | from the source | when it is missing |
|---|---|---|
| `qid` | their id, prefixed with the set name | a slug of the question's first words plus a counter. Keep it stable: scores are keyed on it |
| `question` | the text, byte for byte. Exception: a source hard-wrapped at a column width has each line break inside a question made one space, the seal is on the unwrapped text, and `sourceNote` says so | not a case. Never reconstruct a question from a criterion |
| `givens` | a region, a role or a report id that came with the question | absent when the answer does not depend on who asks. `{"REGION": "West"}`: the caller's givens, sent with the golden's query and with every search and query of the answering agent. The same question from two callers is two cases, each with its own golden. Never guess a value |
| `questionSha` | never | stamped by `import_cases.py --stamp` |
| `split` | rarely | you choose and freeze it at import (the eval-loop skill's `reference/sizing-a-set.md`) |
| `patterns` | almost never; their `category` or `tags` may suggest it | propose the pattern names the question exercises (`["rank", "season"]`) from the model's surface, and show them to the person. The set audit reads them |
| `family` | almost never | propose the template the question was written from (`top-species`), shared by its paraphrases. A family never spans two splits |
| `source` | the filename, or the log query | `unknown`, never a guess |
| `golden` | the classification table in `SKILL.md` | absent. A case with no golden is legitimate |
| `expectedEntities` | almost never | leave it out. A guessed `required` id can never be delivered, so it scores as a retrieval miss on every run. The exception is a golden you derived yourself (`reference/deriving-a-golden.md`) |
| `searchTargets` | almost never | leave it out, for the same reason. Propose it only when you derive a golden (`SKILL.md`, Proposing search targets) |

On `set.json`: `name`, `description`, `datasetVersion: 1`, `targetModelPath`,
`targetPackage` (the package under test; it arms the guard that refuses a truth
server also serving it), and a `sourceNote` saying where the questions came from
and in what shape. `truthPackage` is usually absent at import. A golden can be
verified without one. With one, raw data checks the values too.
`init_truth_package.py` (eval-answer skill) scaffolds it.

## The golden of the small loop

The small loop (eval-loop `reference/small-loop.md`) reads a golden as an approved value and one query on the model
that gives it:

```json
"golden": {"value": [{"category": "Jeans", "revenue": 81234.5}],
           "query": "run: orders -> { group_by: category; aggregate: revenue is total_sales; order_by: revenue desc; limit: 1 }",
           "rubric": {"notes": "Names the category."},
           "status": "verified", "approvedBy": "the set's owner", "approvedAt": "2026-01-31 00:00:00",
           "logic": []}
```

- **`query`** uses only what the package publishes: its sources, joins, views, measures and dimensions. It never writes
  a join, extends a source, makes a source or reads a raw table: `import-set` refuses it. Use the model's measure when
  there is one, and never write its logic again. A question that no query settles has a `rubric` and neither `value` nor
  `query`.
- **`rubric`** holds everything that affects scoring: `notes`, `readings`, `traps`, `tolerance`, `mustState`,
  `mustNotUse`. The judge reads all of it.
- **`logic`** has one entry for each thing the query works out itself:
  `{"part": "sale_price.avg()", "home": "model", "question": 3, "why": "one sentence"}`. `home` is `model` or `query`.
  `question` is the number of the question that decided it, in the `malloy-model` skill's `reference/analysis-to-model.md`,
  or null. `model` means it belongs there, not that it has to be added now. `import-set` lists what nobody has decided.
- **`approvedBy` and `approvedAt`** are about the value. When the query stops giving the value, the value stands. A
  person mends the query or the model.

Nobody writes down which fields the answer needs. The loop runs the query and reads them from it.

The rest of this file is about the golden that the other eval-loop scripts read, with `canonicalQuery` and
`expectedEntities`.

## A set that arrives with goldens

Before `verify_goldens.py --promote` can verify a golden with a value, the golden holds the result:
`golden.value` (or for rows, `golden.path` naming a file under `gold/`) is its query's result, the
rows or `{"column": value}` for a scalar. With the query alone, the value check fails with "kind=rows but
value is not a list". A query someone ran to get the number is provenance: put it in `sourceNote`.

Who has the authority over each answer, and so what makes it verified, is the golden agent's to state:
`reference/deriving-a-golden.md` says both, once. What nobody has stated yet stays in the golden's
`toSupply`.

`conventions` in set.json defines terms the way the business uses them, one object each:

```json
"conventions": [
  {"id": "summer", "term": "summer", "means": "25 May to 15 September inclusive.",
   "source": {"document": "as-received/questions.md", "by": "the business", "when": "2026-09-21"},
   "questions": ["shop-summer-sales"]}
]
```

`source` says who or which document attested it, and when. A golden that rests on it names it in its
`definitions`, and `import_cases.py --stamp` writes `questions` from those goldens. The coverage check
(`check_coverage.py`, eval-answer skill) shows each question only the conventions it rests on. Record only a
definition someone gave you. An invented one makes your guess the business's rule.

`unclearPolicy` in set.json says what a right answer does with an unclear question (eval-loop
`reference/framework.md`, "An unclear question"). With none, the default applies, and the loop says so.

## Their field names will not be your field names

Map an arriving JSONL explicitly, and write the mapping in `sourceNote`:

| theirs | usually means | trap |
|---|---|---|
| `prompt`, `query`, `input`, `nl_question` | the question | `query` is often the SQL or Malloy they ran |
| `answer`, `expected`, `output`, `ground_truth` | a golden value, prose, or both | a paragraph is criteria, not a value. Classify it |
| `sql`, `malloy`, `gold_query` | their derivation | Malloy: run it (`SKILL.md` step 3). SQL: keep it as evidence, do not run it, and derive the number in Malloy over the truth package |
| `criteria`, `rubric`, `assertions`, `must_include` | prose criteria | apply `SKILL.md` step 4 to EACH one |
| `id`, `case_id`, `uuid` | their id | keep it, prefixed, or two sets collide |
| `difficulty`, `category`, `tags` | their labels | copy into the case's `tags` (a `category` of `joins` becomes the tag `joins`) so a slice can select them. Never make one the `split` |
| `user`, `role`, `tenant`, a filter their app sets | the givens the question is asked with | when the model declares givens, the case's `givens`: `{"REGION": "West"}`. Without them a gated model refuses every query for it |
| `critical`, `must_pass`, a priority | a question that must stay right | add the tag `critical` only when they said so. The keep rule asks for judgement before keeping an edit that loses it |

A field you cannot map goes verbatim under `sourceFields` on the case, and is a
question for its author.

## The four formats

**JSONL.** Parse JSON per line. Watch for a trailing incomplete line and a `\n`
inside a question. Count the lines you produced against the lines sent, and
report it: a silent drop of 3 of 50 is a 47-case measurement claiming 50.

**CSV or a spreadsheet export.** Use a real CSV reader, never a split on `,`.
Watch for a header that is not row one, merged cells arriving empty, and numbers
as text (`1,234`, a currency sign). A number you cannot parse cleanly stays as
their text, and you say so.

**A markdown doc or an email thread.** A heading or numbered item is usually a
case boundary; a question mark inside a paragraph about something else usually
is not. Criteria tend to follow as bullets or "should" sentences. Quote a
boundary you are unsure of and ask: a question invented by a bad split cannot be
told apart later from one a person asked.

**A pull from production logs.** De-duplicate near-identical prompts; strip what
is not the question (a system preamble, a scope line, a pasted table); keep the
trace or request id as `source`. Most arrive with no golden, which is fine. A
question about something the data does not hold gets a `kind: unanswerable`
golden once two different queries confirm the gap, with a rubric naming what is
missing and both queries as evidence (`derive_keys.py` writes it, provisional,
and `--promote` verifies it). A query the agent ran, found in the log, is never
a golden: it is what an unevaluated agent did.

## A worked line

Theirs:

```json
{"case_id": "q-014", "prompt": "How did denim sell last quarter versus the one before?",
 "sql": "SELECT ...", "answer": "Up 12.4% to 1.83M. Should break out by channel.",
 "difficulty": "hard"}
```

Yours:

```json
{"qid": "ecom-q-014", "question": "How did denim sell last quarter versus the one before?",
 "questionSha": "<stamped>", "split": "dev", "source": "questions.jsonl",
 "golden": {"status": "provisional", "kind": "scalar", "value": {"denim_change": 1830000},
            "authority": "attested_value", "definitions": [],
            "rubric": {"readings": [{"reading": "their figure", "value": {"denim_change": 1830000}}],
                       "notes": "Reports the quarter-over-quarter change for denim, and breaks the figure out by channel."}},
 "sourceFields": {"difficulty": "hard", "sql": "SELECT ..."}}
```

Their number is an attested value until it is derived in Malloy over the truth
package, which can make its authority the data; their SQL is kept as evidence. "Should break out by channel" is a shape
no query settles, so it is rubric prose. "Up 12.4%" is a second figure the
rubric must state consistently with the value.

Criteria alone, no number:

```json
{"qid": "ecom-q-021", "question": "Which channels are underperforming?",
 "questionSha": "<stamped>", "split": "dev", "source": "questions.jsonl",
 "golden": {"status": "verified", "kind": "criteria", "verifiedBy": "authored_criteria",
            "authority": "nobody", "definitions": [{"term": "underperforming", "source": "nobody"}],
            "rubric": {"notes": "Names the channels and says what it measured underperformance against."},
            "mustNotUse": ["retail_price"]}}
```

No query settles "underperforming", so the clauses are the whole golden and the
case scores on the first run. A criterion reading "PASS: a refusal that names
the missing data" is `kind: unanswerable`, not `criteria`.

## A question asked mid-conversation

Two optional fields under `context`:

- `context.priorQuestions`: the earlier questions a follow-up needs, oldest
  first, at most three. A run asks them first, in the same session, and judges
  only the case's own question. Write it by hand. Derive
  the golden with them in mind.
- `context.earlierMessages` and `context.nextMessage`: for a question taken
  from a real session: the session's earlier user messages (each
  with `question`, `kind` and an `answer` excerpt) and what the person said next.
  The judge reads both. Read the earlier messages before you derive a golden for
  such a case: "all summers, year over year" after "Ray-Ban summer sales" is
  about Ray-Ban.
