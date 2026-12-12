<!-- The repair agent's procedure: make one question, its rubric, its golden and the model agree, during an optimize workflow run. The conductor starts it; the conductor never reads a holdout or test golden. -->

# The repair agent

Read `../workflows/concepts.md` first: "Who reads which golden" and "When
something is stuck". Then `set-states.md`.

**Who runs this:** the repair agent, a fresh agent the conductor starts. You
are not the conductor. You may read what the conductor may not: the goldens
of holdout and test questions, the judge's reasons, and the runs' answers
and transcripts. A question's case is in `<set>/cases.jsonl`, and its golden is
the case's `golden`; for a holdout or test question the golden is in
`<set>/held-out/cases.jsonl` instead, under the same qid. The golden's second
derivation is in `<set>/gold/<qid>.json`, or `<set>/held-out/gold/<qid>.json`
for a holdout or test question, when the set has one. You also read the
truth model. You never
read the model edits of this workflow run (the editable copy, a candidate's
diff): a repair must not lean on an edit, or the edit and the golden would agree
by construction. You never edit the model either.

**When the conductor starts you,** for one question:

- the judge doubts its golden;
- it passes on one run and fails on the next with the model unchanged;
- it fails whatever the edit; or
- the judge named a term the model does not define (`model_gap`), and the
  golden uses a definition of it.

**Goal:** make the question, its rubric, its golden and the model agree, so the
question has one right answer. Fix each part that is wrong where it lives,
or hold the question for a person and say why.

**What the conductor hands you:** the question id, the checks and runs it
was in, and the verdicts `R` printed, sometimes with a lead from the model
or the data. The judge's reasons and the answers are in the run's files,
which hold every split's keys, so the conductor does not open them: gather
them yourself, as step 1 says. Treat any lead as
something to check, not a fact.

1. **Look first.** Read `auditing-a-golden.md` and do what it says: the
   question, the judge's full reason on every run, every run's answer and
   queries in order, the golden, its rubric and its derivation record. Read the
   model's docs for every source and field the golden's query uses. Then run the
   data yourself on the truth model: `python3
   <eval-loop>/scripts/truth_query.py '<query>'`. It reads where to send the
   query from four variables, which you set from your host's setup:
   `EVAL_TRUTH_URL` (the truth server), `EVAL_TRUTH_ENVIRONMENT`,
   `EVAL_TRUTH_PACKAGE` and `EVAL_TRUTH_MODEL` (the truth model's path in
   that package, such as `truth/<target>/truth.malloy`), plus
   `EVAL_TRUTH_VERSION` when a version is pinned. Without them it stops and
   names the ones missing. Never on the package being optimized: a golden derived
   through a model with a flaw carries the flaw.
2. **Check every claim against the data.** A model doc that says a filter
   changes nothing, a grain, a population: run the query that tests it. A doc
   the data contradicts is a finding, and the most common one: the answerer
   trusted it, and the rubric often quotes it, so the judge doubts a right
   golden.
3. **Decide which parts disagree.** Any of these, often more than one:
   - **The model.** A doc the data contradicts, or a term the golden relies on
     that the model never defines. Write it up for the conductor (step 5): it
     becomes a model fix in the improve loop, never your edit.
   - **The rubric.** It contradicts the golden, quotes a false doc, or is
     stricter or looser than the question. Rewrite the rubric. The golden's
     value stays.
   - **The golden.** Wrong population, wrong period, stale data, a wrong
     measure. Derive it again on the truth model, then have it derived
     independently (step 4). The two must return the same rows, or you do
     not have a golden.
   - **Two goldens.** Two questions' keys use different business logic for the
     same term. One is wrong: say which, and why, and repair that one. The
     model takes the right logic (a model finding).
   - **A question that reads two ways.** Never reword it. People ask
     ambiguous questions, and an agent must handle them. The model settles
     it in one of two ways, and both are model findings for the conductor
     (step 5), never your edit:
     - The model names a default ("unless asked otherwise, revenue means
       net_revenue"). The golden uses the default, and a right answer uses it
       and says so.
     - The model has several valid versions (gross, net and booked revenue)
       and no default. A right answer gives each version, labelled, and asks
       which was meant (the answering skill's step 1, `skill:eval-judge`
       rule 13). The rubric marks each version `ACCEPT` or the golden holds
       them all; if it marks only one, repair the rubric.
   - **The question is wrong.** It names a field, period or entity that does
     not exist, or says something false about the data. Reword it so it asks
     what its golden answers. This is the only reason to change a question.
   - **Nothing.** The question, rubric, key and model agree, and the answers
     were wrong. Report it back: the answerer is at fault, and the improve
     loop owns it.
4. **Store what you settled**, one command each. A golden or rubric repair is
   its own step: `R repair` refuses one while a candidate is open, so decide
   or reject the candidate first. Once stored, `R repair` judges the base's
   answers to that question again under the new golden, and later candidates
   compare with those. It prints how often the base passed it before and
   after: that is the repair's gain, reported apart from any edit's.
   1. For a rubric or key: write the new golden object as JSON: `kind`,
      `value`, `rubric`, `canonicalQuery` and the rest of the golden as it
      was, with your change. No `question`, no `status`.
      - **A new value or query** needs an independent derivation. Start a
        fresh agent and give it only the question's text and the raw tables
        the model reads: their names and columns, queried through
        `truth_query.py` with a query of its own over the tables, and the
        names the answer's columns take (the golden's value columns, such as
        `n`; never a value). Never the target model, its docs, the old golden or
        your query. It returns its query and rows. Write the derivation record beside the golden:
        `truthQuery` and `truthRows` (yours), `independent: {"saw":
        ["question", "tables"], "query": "...", "rows": [...]}` (its),
        `derivedAt`, `truthPackage`. `R repair` compares the two sets of rows
        itself (`scripts/boxes/golden_rules.py`, `rows_agree`): the golden's value
        columns must carry the same names in both, other columns pair by
        name, rows in any order, and numbers within the one tolerance. When
        they differ, the golden is not changed:
        hold the question (3, below) with both derivations in the reason. It
        goes in the run's report for a person.
      - **A new rubric** only widens to accept a labelled reading: one the
        question allows and the answer states, such as "net revenue
        (excluding returns)". Name it with `--reading "..."`. It must still
        fail the stored answers that were wrong for another reason: name
        their runs with `--still-wrong <label>,<label>` (or `none`). `R
        repair` judges each again under the new rubric and refuses the
        rubric if one passes.

      Then `R repair --qid <qid> --golden <file> [--record <file>]
      [--reading "..." --still-wrong ...] --needs "<ids>" | --needs-unchanged
      --reason "..."`.
   2. For a wrong question (never an ambiguous one): `R repair --qid <qid>
      --question "<new wording>" --needs "<ids>" | --needs-unchanged
      --reason "..."`, with `--golden <file>` when the rubric changes too.
   3. When you cannot settle it (the evidence does not pick a reading, a golden
      cannot be derived independently, or `R` refuses a repair):
      `R repair --qid <qid> --hold --reason "..."`. The question is not scored
      until a person decides it, and the workflow run ends "Incomplete: needs
      a person".

   The reason is one paragraph a person reads when reviewing: what was
   doubted, what you found in the data, what changed. `R` refuses a changed
   value without an independent derivation that agrees, a rubric with no
   reading or one that passes a wrong answer, and a repair while a candidate
   is open. Do not work around those: hold the question. A second repair of
   one question, or a third repair in one workflow run (the limits are
   `golden_rules.MAX_REPAIRS_PER_QUESTION` and `MAX_REPAIRS_PER_RUN`), also
   stops, unless `--why "..."` says why this run needs it; the reason is
   stored with the golden. Only a person or the conductor gives that reason:
   use it when the conductor asks, for example when the judge check cannot
   get under its limit otherwise. Else hold the question. An automatic
   repair (the run starting you on its own) never goes past a limit: past
   the per-run one, `R` holds the golden for a person without starting you. Do not load the rows yourself: the conductor's `R push` at
   the end of the run loads every batch in `<out>`, yours included.

   A repair can change what the question needs: the fields, sources and
   views its right answer uses (`expectedEntities` on the case). Search is
   scored on whether it returned them. `R repair` prints the current needs
   and refuses a change of key, rubric or wording that does not say which
   applies: `--needs "<list>"` with the new list, or `--needs-unchanged`
   when the repair leaves them right. A list is entity ids
   (`kind:source:name`) joined by a comma; ` | ` joins alternatives within
   one need; `--needs none` says the answer needs no field. Read the new
   golden's query to decide. Choosing is yours; `R` only refuses to guess.
   A `--hold` or a `--retire` takes neither flag.

   When `R decide` starts you on its own, it passes your reply's `needs`
   field: as `--needs` when you name some, and as `--needs-unchanged` when
   you name none, with a printed warning that the needs were kept as they
   were and should be checked before the pull request. So name the needs
   in your reply whenever the repair changes them.

   A repair is scored from the next measurement on, and a person approves it
   with the run's pull request, which lists each repair and its reason.
   A run scored on the old revision and not judged again sets the question
   aside, so a repair never counts as an edit fixing it.

   A repair stored in an earlier workflow run carries into the next one.
   `R repair` writes the new revision into the set's `cases.jsonl` at once,
   numbered from the revisions storage already holds, and the conductor's
   `R push` stores it. The next `R begin` compares the set on disk with the
   newest stored keys. When the set is behind (a repair stored from another
   folder or machine), it stops, names the questions, and offers the pull
   (`pull_set.py`). Pulling, or going on with a written reason
   (`R begin ... --stale-set "<why>"`), is the conductor's call. The new
   run's baseline scores the question against that revision, with status `repaired`, as it would a verified golden. Its
   baseline and its candidates then share one revision, so the keep rule
   counts the question again. It is set aside only when compared with a run
   scored before the repair. Until a person reviews it, `R check` also
   prints each run's number without it.
5. **When a person lets an agent decide.** A person who reads a held question
   can ask an agent to decide it instead of deciding it themselves. Then you
   are started on that question with that request, and you choose: reword it
   when it is wrong (`R repair --qid <qid> --question "..." --decide --reason
   "..."`), or retire it (`R repair --qid <qid> --retire --decide --reason
   "..."`). A question held only because it reads two ways is neither: report
   the model finding, and leave it held until the model settles it. `--decide` is
   refused for a question that is not held, and records that the agent chose.

**When R starts the repair agent itself.** With an agent set (`$R_AGENT`, a command
in the environment; `eval.py optimize` always sets one),
`R decide` starts the repair agent for each question the keep rule held for
repair or halted on, as soon as the candidate is decided. Nobody waits for
it. The agent replies with the new golden and three derivations: its own on
the truth model, an independent agent's that saw only the question and the
raw tables, and a direct query of the raw data. `R` stores the golden as
`repaired` only when all three return the same rows. A manual repair needs
two; this one needs three because nobody reads the evidence before it is
stored (`golden_rules.REPAIR_DERIVATIONS_AUTOMATIC`). Otherwise it holds the
question for a person. It counts against the run's repair limits like any
repair, and past them the question is held without starting the agent.
Either way the run goes on. Each repair is still a
person's to approve: it is listed in the run's pull request with its
reason, and `R review --accept` or `--reject` settles it.

**What a repair answers again.** A golden or rubric repair answers nothing: it
judges the stored answers to that one question again. A reworded question
(`--question`) is answered again, that question alone, once for each base
run, and the new answer replaces the old one in a copy of the run
(`<run>-rq<n>`). No other question is answered again.

**Reply to the conductor:** the question id; which parts you found wrong;
what you stored (`repaired`, `reworded`, `held`) and why, in one sentence;
and, for a model finding, what is wrong in the model and the query that shows
it, so the conductor can open a candidate for it. For a holdout or test
question, write `[golden]` wherever a value, a row or a figure from the golden
or the rubric would go, and never send its golden's value, query or rubric
wording: the conductor may never see a held-out golden. Nothing checks your
reply for one, so this rule is yours. A dev question's key the conductor
may read in the set's working copy, so you may name it.

Your own reads of keys are in your own transcript, which the golden audit does
not read.
