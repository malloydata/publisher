<!-- What an arriving item maps to, and how to read the four formats questions actually arrive in. The file shapes themselves are in eval-answer/reference/ledger-schema.md; this is only what is specific to an import. -->

# Reading an arriving question list

`reference/ledger-schema.md` in `skill:eval-answer` defines `set.json`,
`cases.jsonl` and every field of a golden. This covers two things it does not: what
an arriving item maps onto, and how the four formats break.

## What an import fills in

On the case:

| field | from the source | when it is missing |
|---|---|---|
| `qid` | their id, if they gave one, prefixed with the set name | derive from the question: a slug of its first words plus a counter. Stable, because scores are keyed on it |
| `question` | the question text, byte for byte. One exception: a source hard-wrapped at a column width cannot be one line byte for byte, so a line break inside a question becomes one space, the seal is on the unwrapped text, and `sourceNote` says so | it is not a case. Do not reconstruct a question from a criterion |
| `questionSha` | never from the source | stamped at conversion by `import_cases.py --stamp` |
| `split` | rarely present | you choose, and freeze it at import: under about 100 questions every case is `dev` (working), or about 70/30 working and `holdout` (at least 20) to show that edits carry over; from about 100, by family, balanced by pattern (`skill:eval-loop` `reference/sizing-a-set.md`). After import it moves only from holdout or test to working |
| `patterns` | almost never present; their `category` or `tags` may suggest it | propose a list of pattern names the question exercises, such as `["rank", "bird-sum", "season"]`, from the model's surface, and show them to the person. The set audit reads them |
| `family` | almost never present | propose the template the question was written from, shared by its paraphrases and other instances, such as `top-species`. A family never spans two splits |
| `source` | how it arrived: the filename, or the log query | say `unknown` rather than guessing a provenance |
| `golden` | see the classification table in `SKILL.md` | absent. A case with no golden is legitimate |
| `expectedEntities` | almost never present | leave it out. Guessing which fields an answer needs invents a retrieval expectation nobody stated, and it scores as a retrieval miss forever. The one exception is a golden you derived yourself (`SKILL.md`, Deriving a golden yourself): then you are not guessing, you are recording what you used |
| `searchTargets` | almost never present | leave it out on arrival, for the same reason. Propose it only when you derive a golden yourself (`SKILL.md`, Proposing search targets) |

`expectedEntities` is the one most worth leaving empty. A wrong `required` id
cannot be delivered by any run, so it reads as a model failure on every case
it touches: five copied ids cost a real set two days.

On `set.json`: `name`, `description`, `datasetVersion: 1`,
`targetModelPath`, `targetPackage` (the package under test -- it arms the
guard that refuses a "truth" server also serving it), and a `sourceNote` saying
where the questions came from and what shape they arrived in. `truthPackage` is
usually absent at import, and until it exists no golden can reach `verified`;
`verify_goldens.py --promote` is what takes it there afterwards. `init_truth_package.py` in
`skill:eval-answer` scaffolds one.

## A set that arrives with keys

Two things must hold before `verify_goldens.py --promote` can verify a golden
with a value:

- **A `rows` or `scalar` key holds the result in the golden.** `golden.value`
  (or, for rows, `golden.path` naming a file under `gold/`) is the truth
  query's result: the rows, or `{"column": value}` for a scalar. With the
  query alone and no value, the value check fails with "kind=rows but value
  is not a list" and the golden stays `provisional`.
- **Both queries read the truth package, over raw sources.**
  `golden.canonicalQuery` and `golden.verification.verifyQuery` run on the
  truth package's raw tables, never on the model under test: a golden derived
  through the model would carry the model's flaw. A query someone ran on the
  model to get the number is provenance, not a golden: put it in the case's
  `sourceNote`.

`conventions` is optional: a list of strings, each defining one term the way
the business uses it, for a term the question does not define itself. The
coverage check (`check_coverage.py` in `skill:eval-answer`) shows them to its
judge as definitions it may not replace with its own reading. End each one with
the questions it governs, as an "Applies to questions that ..." sentence:

```json
"conventions": [
  "\"Summer\" means 25 May to 15 September inclusive. Applies to questions that ask about summer."
]
```

The scope sentence is what stops the judge applying a definition to every
question. Without it, one set came back with nine of twelve cases as gaps, and
the check warns about any convention that has none. Record only a definition
someone gave you. A convention you invent turns your guess into the business's
rule, and scores the model against it.

## Their field names will not be your field names

An arriving JSONL is somebody else's schema. Map it explicitly rather than
trusting a name that looks familiar, and write down the mapping you used in
`sourceNote`. Names seen in real sets:

| theirs | usually means | trap |
|---|---|---|
| `prompt`, `query`, `input`, `nl_question` | the question | `query` is the trap: in half of these it is the SQL or Malloy they ran, not the question |
| `answer`, `expected`, `output`, `ground_truth` | a golden value, prose, or both mixed in one string | a paragraph under `answer` is criteria, not a value. Classify it, do not store it as a number |
| `sql`, `malloy`, `gold_query` | their derivation | Malloy: run it (`SKILL.md` step 3). SQL: keep it as evidence of how they got the number, but do not run it; derive the number in Malloy over the truth package instead. Either way, this is the field that upgrades a typed number into something checkable |
| `criteria`, `rubric`, `assertions`, `must_include` | prose criteria | apply the query test in `SKILL.md` step 4 to EACH one, not to the field |
| `id`, `case_id`, `uuid` | their id | keep it, prefixed. Two sets from one customer collide otherwise |
| `difficulty`, `category`, `tags` | their own labels | keep as-is: copy them into the case's `tags` (a `category` of `joins` becomes the tag `joins`), so a slice in `slices.json` can select them. Never let one become `split` |
| `critical`, `must_pass`, a priority | a question that must stay right | add the tag `critical` only when they said so. The keep rule asks for judgement before keeping an edit that loses it |

A field you cannot map is a question for its author. Keep it verbatim under a
`sourceFields` object on the case rather than discarding it or forcing it into
a field it does not mean.

## The four formats

**JSONL.** One object per line, and the easy one. The failures are all in the
mapping above, plus two mechanical ones: a trailing incomplete line, and a
`\n` inside a question that a naive line split breaks. Parse it as JSON per
line, and count the lines you produced against the lines they sent. Report the
count in the import summary: an import that silently dropped 3 of 50 is a
measurement on 47 cases claiming to be one on 50.

**CSV or a spreadsheet export.** Questions contain commas, quotes and newlines,
so use a real CSV reader, never a split on `,`. Watch for a header row that is
not row one (an exported sheet often has a title and a blank line above it), for
merged cells arriving as empty strings that belong to the row above, and for a
number that arrived as text with a thousands separator or a currency symbol. A
number you cannot parse cleanly is a string; keep it as their text and say so,
rather than reading `1,234` as `1.234` or as `1234` without checking.

**A markdown doc or an email thread.** The questions are prose among other
prose, so the hard part is deciding what IS a question. Rules that hold up:
a heading or a numbered list item is usually a case boundary; a sentence
ending in a question mark inside a paragraph about something else usually is
not. Criteria attached to a question tend to follow it as a bullet list or a
"should" sentence. Quote a boundary you are unsure of and ask, rather than
splitting on your best guess: a question invented by a bad split is
indistinguishable, later, from one a human asked. Nothing in this format is
byte-clean, which makes the verbatim copy in `as-received/` load-bearing.

**A pull from production logs.** The best source, because real traffic asks
what people actually ask, and the messiest. Three things to do:
de-duplicate near-identical prompts before you import 40 of one question;
strip the parts that are not the question (a system preamble, a UI-injected
scope line, a pasted table); and keep the trace or request id on the case as
`source`, so a case can be taken back to the session it came from. Almost
none of these arrive with a golden, which is fine: bare questions are a
coverage measurement. One kind gets a golden from the data itself: a question
about something the data does not hold (a season after its last one). Once two
different queries confirm the gap, the golden is `kind: unanswerable`, with a
rubric naming what is missing and both queries kept as its evidence;
`derive_keys.py` in `skill:eval-loop` writes it that way, `provisional`.
`verify_goldens.py --promote` marks it `verified` because it has that rubric,
and from then on the question is scored like any other. A value-free key
with no rubric is never promoted. Where the log also holds the query the agent ran, that
is NOT a golden. It is what an unevaluated agent did, and importing it as a
golden scores the model against its own past behavior.

## A worked line

Theirs:

```json
{"case_id": "q-014", "prompt": "How did denim sell last quarter versus the one before?",
 "sql": "SELECT ...", "answer": "Up 12.4% to 1.83M. Should break out by channel.",
 "difficulty": "hard"}
```

Yours, after applying step 3 and step 4:

```json
{"qid": "ecom-q-014", "question": "How did denim sell last quarter versus the one before?",
 "questionSha": "<stamped>", "split": "dev", "source": "questions.jsonl",
 "golden": {"status": "provisional", "kind": "scalar", "value": {"denim_change": 1830000},
            "canonicalQuery": "SELECT ...", "verifiedBy": "authored_query",
            "rubric": "Reports the quarter-over-quarter change for denim, and breaks the figure out by channel."},
 "sourceFields": {"difficulty": "hard"}}
```

And one that arrived as criteria alone, with no number anywhere:

```json
{"qid": "ecom-q-021", "question": "Which channels are underperforming?",
 "questionSha": "<stamped>", "split": "dev", "source": "questions.jsonl",
 "golden": {"status": "verified", "kind": "criteria",
            "verifiedBy": "authored_criteria",
            "rubric": "Names the channels and says what it measured underperformance against. Does not use list price.",
            "mustNotUse": ["retail_price"]}}
```

No query settles "underperforming", so there is nothing to derive and nothing
that can be numerically wrong: the clauses are the whole key, and this case
scores on the first run.

`criteria` and `unanswerable` are the two kinds an import may mark `verified`,
and they arrive looking alike. A criterion reading "PASS: a refusal that names
the missing data" belongs to the second: the golden is that the data is absent,
so `kind: unanswerable`, and filing it as `criteria` beside a value would make
a correct refusal fail.

What happened to that one `answer` string: the number became a provisional
value, checkable because they sent the query that produced it; "should break
out by channel" is a shape nothing can settle with a query, so it became
rubric prose and scores on day one; and "Up 12.4%" is a second figure the
rubric now has to state consistently with the value, which
`verify_goldens.py` reads the accepting clause for.

## A question asked mid-conversation

Two optional fields under `context`:

- `context.priorQuestions`: the earlier questions a follow-up needs, oldest
  first, at most three. A run answers them first, in the same session, and
  judges only the case's own question. `eval.py build-set` writes it from what
  production judging recorded in `depends_on`; write it by hand for a
  hand-authored follow-up. The golden answers the case's question as asked after
  those, so derive it with them in mind.
- `context.earlierMessages` and `context.nextMessage`: written only on a
  judging set (`eval.py judge-sample pick`). The session's earlier user
  messages, each with `question`, `kind` and an `answer` excerpt, and what the
  person said next. The judge reads both. When you derive a golden for a judging
  case, read the earlier messages first: "all summers, year over year" after
  "Ray-Ban summer sales" is about Ray-Ban.
