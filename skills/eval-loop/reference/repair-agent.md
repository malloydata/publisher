<!-- The repair agent's procedure: make one question, its rubric, its key and the model agree, during an optimize workflow run. The conductor starts it; the conductor never reads keys. -->

# The repair agent

Read `../workflows/concepts.md` first: "The blind rule", "Set states" and "When
something is stuck".

**Who runs this:** the repair agent, a fresh agent the conductor starts. You
are not the conductor. You may read what the conductor may not: the
question's case in `<set>/cases.jsonl`, its key in `<set>/gold/`, the judge's
reasons, the runs' answers and transcripts, and the truth model. You never
read the model edits of this workflow run (the editable copy, a candidate's
diff): a repair must not lean on an edit, or the edit and the key would agree
by construction. You never edit the model either.

**When the conductor starts you,** for one question:

- the judge doubts its key;
- it passes on one run and fails on the next with the model unchanged;
- it fails whatever the edit; or
- the judge named a term the model does not define (`model_gap`), and the
  key uses a definition of it.

**Goal:** make the question, its rubric, its key and the model agree, so the
question has one right answer. Fix each part that is wrong where it lives,
or hold the question for a person and say why.

**What the conductor hands you:** the question id, the runs and checks it
was in, and what the conductor found from what it may see (the judge's
reason, the answers' queries, the model, the data). Treat that as leads to
check, not facts.

1. **Look first.** Read `auditing-an-answer-key.md` and do what it says: the
   question, the judge's full reason on every run, every run's answer and
   queries in order, the key, its rubric and its derivation record. Read the
   model's docs for every source and field the key's query uses. Then run the
   data yourself on the truth model: `python3
   <eval-loop>/scripts/truth_query.py '<query>'`, with the truth settings your
   host's setup names. Never on the package being optimized: a key derived
   through a model with a flaw carries the flaw.
2. **Check every claim against the data.** A model doc that says a filter
   changes nothing, a grain, a population: run the query that tests it. A doc
   the data contradicts is a finding, and the most common one: the answerer
   trusted it, and the rubric often quotes it, so the judge doubts a right
   key.
3. **Decide which parts disagree.** Any of these, often more than one:
   - **The model.** A doc the data contradicts, or a term the key relies on
     that the model never defines. Write it up for the conductor (step 5): it
     becomes a model fix in the improve loop, never your edit.
   - **The rubric.** It contradicts the key, quotes a false doc, or is
     stricter or looser than the question. Rewrite the rubric. The key's
     value stays.
   - **The key.** Wrong population, wrong period, stale data, a wrong
     measure. Derive it again by two different queries on the truth model.
     They must return the same rows, or you do not have a key.
   - **Two keys.** Two questions' keys use different business logic for the
     same term. One is wrong: say which, and why, and repair that one. The
     model takes the right logic (a model finding).
   - **The question.** It reads two fair ways, and nothing in the model
     picks one. Reword it so it has one reading, with the reading the key
     uses ("counting real users only"). Prefer a model fix that defines the
     term when one would settle every question that uses it; reword as well,
     so this question is fair now.
   - **Nothing.** The question, rubric, key and model agree, and the answers
     were wrong. Report it back: the answerer is at fault, and the improve
     loop owns it.
4. **Store what you settled**, one command each:
   1. For a rubric or key: write the new golden object as JSON: `kind`,
      `value`, `rubric`, `canonicalQuery` and the rest of the golden as it
      was, with your change. No `question`, no `status`. For a new value or
      query, write the derivation record beside it: `truthQuery` and
      `verifyQuery` (your two queries), `truthRows` and `verifyRows` (what
      each returned), `agreement: {"agree": true, "note": "..."}`,
      `derivedAt`, `truthPackage`. Then `R repair --qid <qid> --golden <file>
      [--record <file>] --reason "..."`.
   2. For the wording: `R repair --qid <qid> --question "<new wording>"
      --reason "..."`, with `--golden <file>` when the rubric changes too.
   3. When you cannot settle it (the evidence does not pick a reading, a key
      cannot be derived twice, or `R` refuses a repair):
      `R repair --qid <qid> --hold --reason "..."`. The question is not scored
      until a person decides it, and the workflow run ends "Incomplete: needs
      a person".

   The reason is one paragraph a person reads when reviewing: what was
   doubted, what you found in the data, what changed. `R` refuses a changed
   value without an agreeing record, a second repair of one question in a
   workflow run, and a third repair in one workflow run. Do not work around a
   refusal: hold the question. Load the CSV it printed, as every `R` row is.

   A repair is scored from the next measurement on, and a person reviews it
   (`R review`). Every comparison with a run scored on the old revision sets
   the question aside, so a repair never counts as an edit fixing it.
5. **When a person lets an agent decide.** A person who reads a held question
   can ask an agent to decide it instead of deciding it themselves. Then you
   are started on that question with that request, and you choose: reword it
   (`R repair --qid <qid> --question "..." --decide --reason "..."`) or retire
   it (`R repair --qid <qid> --retire --decide --reason "..."`). `--decide` is
   refused for a question that is not held, and records that the agent chose.

**Reply to the conductor:** the question id; which parts you found wrong;
what you stored (`repaired`, `reworded`, `held`) and why, in one sentence;
and, for a model finding, what is wrong in the model and the query that shows
it, so the conductor can open a candidate for it. Write `[golden]` wherever a
value, a row or a figure from the key or the rubric would go. Never send a
key's value to the conductor.
