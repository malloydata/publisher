# Questions From Outside Become a Set

This turns a list of questions, in whatever shape it came, into a set the loop can run: a folder with `cases.jsonl`.
You read the file and write the cases. No script guesses what a line means.

**The set goes beside the package, never inside it,** in the same git repository. Whoever can read a published package
can read every file in it. `examples/storefront-evals/storefront-tour/` is a finished one.

## 1. Keep the file as it came

Copy it into `<set>/as-received/` and never edit that copy. A doubt about a question is settled against it. If it holds names
or addresses that must not be committed, write in `set.json` where the original is, and say that nobody else can check it.

## 2. One case for each question

```json
{"qid": "top-category", "question": "Which category brings in the most revenue?", "split": "dev",
 "source": "as-received/questions.csv", "givens": {"REGION": "West"},
 "golden": {"value": [{"category": "Jeans", "revenue": 81234.5}],
            "query": "run: orders -> { group_by: category; aggregate: revenue is total_sales; order_by: revenue desc; limit: 1 }",
            "rubric": {"notes": "Names the category and its revenue."},
            "status": "proposed", "logic": []}}
```

- **`question`** is what the person wrote, letter for letter. Do not mend a typo or sharpen a vague word: vague is how people ask. Never
  invent a question.
- **`qid`** stays the same for good: results are kept by it. Use their id when they have one.
- **`split`** is `dev` for a working question and `holdout` for one held out. Set it before the first run. A question
  chosen after its first failure tests nothing. The next section says how many.
- **`givens`** is what the answer depends on besides the question, such as the caller's region. The same question from two
  callers is two cases. Never guess a value.
- **`source`** is the file or the log line it came from.

`set.json` holds `name`, `description`, `targetPackage`, and `sourceNote`: where the questions came from, and which of their columns
became which field. `import-set` stops when `targetPackage` names another package than the loop's.

**Their names will not be yours.** `query` is often the SQL they ran, not the question. `expected` may hold a number, a
paragraph or both. `user`, `role` or `tenant` may be a given. Put what you cannot place under `sourceFields`, and ask.

**How a file breaks.** Count the cases against the lines that came, and say so when some are missing.

- *JSONL*: a last line that is cut off, and line breaks inside a question.
- *CSV or a spreadsheet*: read it with a CSV reader. The header may not be the first row, merged cells come out empty, and numbers may be
  text such as `$1,234`.
- *A document or an email*: one numbered item is usually one question. Ask when you are not sure where one ends.
- *Logs*: merge questions that say the same, take out text that is not the question, and keep the id of the log line. An answer
  or a query found in a log is what an agent did. It is no golden.

## 3. How many, and which are held out

- Under about 100 questions a score shows that something got worse. It does not show how reliable the agent is: 40 right
  out of 40 only shows that it is right about 93% of the time or more.
- Hold some out when you want to see that an edit helps questions it was not written for. Hold out 20 or more, or leave the set in one group.
- Put rewordings of one question in the same group.
- Never move a question back to held out once an agent that edits the model has seen its golden.
- Take different kinds of question before more of one kind: other measures, periods, joins and filters. Two questions about each kind is a
  good start.
- Read them aloud. Most people say "last season", not "in the 2023-2024 season".

## 4. The golden

A golden is **a value a person approves, and one query on the model that gives it.** What came with the question decides where you start:

| What came | What you do |
|---|---|
| the question only | write the query, run it, and take what it gives as the value |
| a number and a query in Malloy | run it. When it gives their number, keep both. When it does not, or does not run, keep their number and report both |
| a number and SQL | write the query on the model. Keep the SQL under `sourceFields`. When the numbers differ, report both |
| a number only | write the query. When the numbers differ, report both |
| a description of a good answer | can a query settle it? "About 4.2M" and "the top one is Denim" are values: write the query. "Must break it out by region" is not: put it in `rubric` |

Never choose between two numbers yourself. Which one is wrong decides who has something to mend.

- **`query`** uses what the package publishes: its sources, joins, views, measures and dimensions. `import-set` refuses one
  that writes a join, extends a source, makes a source or reads a raw table. When the model has the measure, use it, and do not
  write its calculation again.
- **`value`** is what the query gives, as rows. Check it before you offer it: are the sizes possible, is each id counted once,
  does the period lie in the data?
- **No figure can settle it?** Leave out `value` and `query`, and let `rubric` say what a right answer says. The same goes for a
  question the data cannot answer: say what is missing, after two different queries found nothing.
- **`rubric`** is the scoring notes: `writing-rubrics.md`.
- **`logic`** has an entry for each thing the query works out itself:
  `{"part": "sale_price.avg()", "home": "model", "question": 3, "why": "one sentence"}`. `home` is `model` or `query`, and
  `question` is the number of the rule that decided it, in the `malloy-model` skill's `reference/analysis-to-model.md`, or null. `import-set` lists what
  nobody has decided.
- **A term nobody defined** ("best customers") gets each reading and its value in `rubric`. Do not pick one and do not make up a
  definition. A definition somebody gave you goes in the rubric's `notes`, with who gave it and when.

**A person approves it.** You write `"status": "proposed"`. They look at the value and the query, usually in a pull request, and it
becomes `"status": "verified"` with `approvedBy` ("the set's owner") and `approvedAt`. Never write those for them. The loop does not start while
a question has no approved golden.

The value is what was approved, so it stands when the query stops giving it. A person then mends the query or the model.
When a question is asked again in new words by its author, keep the `qid`, keep their new text in `as-received/`, and have the
golden approved again.

## 5. Import it

```bash
python3 <eval-loop>/scripts/loop_host_local.py import-set --loop DIR --set SET --approved-by "the set's owner"
```

It saves the questions and goldens in the loop's rows, runs each query, and lists the ones that do not give the approved value, that do not run, or
that work something out the model lacks. Run it again after a change: a
question you took out of the file is retired, and one you put back is asked again. A package has one set, so put two lists in one file. Then tell the person how many lines came, how many became
questions, how many have an approved golden, and what each of the others still needs.
