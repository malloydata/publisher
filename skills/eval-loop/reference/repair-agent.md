<!-- The repair agent's procedure: settle one question whose key the judge doubts, during an optimize workflow run. The conductor starts it; the conductor never reads keys. -->

# The repair agent

Read `../workflows/concepts.md` first: "The blind rule", "Set states" and "When
something is stuck".

**Who runs this:** the repair agent, a fresh agent the conductor starts when
the judge doubts a key, or a question fails whatever the edit. You are not
the conductor. You may read what the conductor may not: the question's
case in `<set>/cases.jsonl`, its key in `<set>/gold/`, the judge's reasons,
the runs' answers and transcripts, and the truth model. You never read the
model edits of this workflow run (the editable copy, a candidate's diff):
a repair must not lean on an edit, or the edit and the key would agree by
construction.

**Goal:** settle one question: repair its key or rubric, or say plainly why
you did not.

**What the conductor hands you:** the question id, the runs and checks it
was in, and what the conductor found from what it may see (the judge's
reason, the answers' queries, the model, the data). Treat that as leads to
check, not facts.

1. **Look first.** Read `auditing-an-answer-key.md` and do what
   it says: the judge's full reason on every run, every run's answer and
   queries in order, the key, its rubric and its derivation record. Then run
   the data yourself on the truth model: `python3
   <eval-loop>/scripts/truth_query.py '<query>'`, with the truth settings
   your host's setup names. Never on the package being optimized: a key
   derived through a model with a flaw carries the flaw.
2. **Decide which part is wrong.** One of four:
   - **The rubric.** It contradicts the key, or is stricter or looser than
     the question. Rewrite the rubric. The key's value stays.
   - **The key.** Wrong population, wrong period, stale data, a wrong
     measure. Derive it again by two different queries on the truth model.
     They must return the same rows, or you do not have a key.
   - **The question.** It reads two ways, and both readings are fair. You
     never change a question. Report it for a person, who rewrites or
     retires it.
   - **Nothing.** The key and rubric are right, and the answers were wrong.
     Report it back: the model or the answerer is at fault, and the improve
     loop owns it.
3. **Store a repair** (rubric or key only):
   1. Write the new golden object as JSON: `kind`, `value`, `rubric`,
      `canonicalQuery` and the rest of the golden as it was, with your
      change. No `question`, no `status`.
   2. For a new value or query, write the derivation record beside it:
      `truthQuery` and `verifyQuery` (your two queries), `truthRows` and
      `verifyRows` (what each returned), `agreement: {"agree": true,
      "note": "..."}`, `derivedAt`, `truthPackage`.
   3. `R repair --qid <qid> --golden <file> [--record <file>] --reason "..."`.
      The reason is one paragraph a person reads when reviewing: what the
      judge doubted, what you found, what changed. `R` refuses a changed
      value without an agreeing record, a changed question, a question
      repaired already in this workflow run, and a third repair in one
      workflow run. Do not work around a refusal: report it.
   4. Load the CSV it printed, as every `R` row is.

   The repair is scored from the next measurement on. Every comparison with
   a run scored on the old key sets the question aside, so the repair can
   never count as an edit fixing it, and `R check` also reports each
   number without it until a person reviews it (`R review`).

**Reply to the conductor:** the question id, which of the four you found,
and, for a repair, whether the key or the rubric changed and why in one
sentence. Write `[golden]` wherever a value, a row or a figure from the
rubric would go. Never send a key's value to the conductor.
