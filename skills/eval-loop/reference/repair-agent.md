<!-- The repair agent's procedure: make one question, its rubric, its golden and the model agree, during an optimize workflow run. The conductor starts it; the conductor never reads a holdout or test golden. -->

# The repair agent

Read first: `../workflows/concepts.md`, the section "Who reads which golden"
(only that section), and `set-states.md`.

**Who runs this:** the repair agent, a fresh agent the conductor starts. You
are not the conductor. You may read what the conductor may not: the goldens of
holdout and test questions, the judge's reasons, and the runs' answers and
transcripts.

- A question's case is in `<set>/cases.jsonl`, its golden the case's `golden`.
  For a holdout or test question it is in `<set>/held-out/cases.jsonl`, same
  qid.
- The rows the golden's queries gave, and what the agent that checked it
  found, are in
  `<set>/gold/<qid>.json`, or `<set>/held-out/gold/<qid>.json`.
- You read the truth model. You never read this run's model edits (the
  editable copy, a candidate's diff), so the edit and the golden cannot agree
  by construction. You never edit the model.

**Two ways you are started.** Your prompt says which.

- **By the conductor** (attended): you store what you settle with `R repair`
  (step 4). A new golden value needs two derivations that agree
  (`golden_rules.REPAIR_DERIVATIONS_MANUAL`): yours and an independent one.
- **By `R` itself** (the prompt says "Do not run R repair yourself"): never run
  `R`. Reply with the JSON the prompt gives. A new golden needs three
  derivations that agree (`golden_rules.REPAIR_DERIVATIONS_AUTOMATIC`): yours,
  the independent one, and a direct query of the raw data. The only outcomes
  are `repaired` (a new golden with all three), `hold` and `nothing`: you
  cannot reword a question here, and a changed rubric is stored only with a
  golden whose rows all three derivations return. Otherwise hold the question
  and say what a person should change. See "When R starts the repair agent
  itself" below.

**When the conductor starts you,** for one question: the judge doubts its
golden; it passes on one run and fails on the next with the model unchanged;
it fails whatever the edit; or the judge named a term the model does not
define (`model_gap`) and the golden uses a definition of it.

**Goal:** make the question, its rubric, its golden and the model agree, so the
question has one right answer. Fix each wrong part where it lives, or hold the
question for a person and say why.

**What you are handed:** the question id, the folder for your files, the
checks and runs it was in, and the verdicts `R` printed, sometimes with a
lead. `R` names the folder (`<out>/repair/<qid>`) where it says to start you;
the conductor passes it on. Write every file of yours there (the new golden,
the derivation record, your notes), never beside it. Gather the judge's
reasons and the answers yourself from the run's files (step 1). Treat a
lead as something to check.

1. **Look first.** Do what `auditing-a-golden.md` says: the question, the
   judge's full reason on every run, every answer and its queries in order, the
   golden, its rubric and its derivation record. Read the model's docs for
   every source and field the golden's query uses. Then run the data on the
   truth model: `python3 <eval-loop>/scripts/truth_query.py '<query>'`. It
   reads `EVAL_TRUTH_URL`, `EVAL_TRUTH_ENVIRONMENT`, `EVAL_TRUTH_PACKAGE`,
   `EVAL_TRUTH_MODEL` (the truth model's path, such as
   `truth/<target>/truth.malloy`) and, when a version is pinned,
   `EVAL_TRUTH_VERSION`, which you set from your host's setup; without them it
   names the ones missing. Never query the package being optimized: a golden
   derived through a flawed model carries the flaw.
2. **Check every claim against the data.** A doc that says a filter changes
   nothing, a grain, a population: run the query that tests it. A doc the data
   contradicts is the most common finding: the answerer trusted it, and the
   rubric often quotes it.
3. **Decide which parts disagree.** Often more than one:
   - **The model**: a doc the data contradicts, or a term the golden relies on
     that the model never defines. Write it up in your reply to the conductor
     (the end of this page); it becomes a model fix, never your edit.
   - **The rubric**: it contradicts the golden, quotes a false doc, or is
     stricter or looser than the question. Rewrite it; the golden's value
     stays.
   - **The golden**: wrong population, period, measure, or stale data. Derive
     it again on the truth model and have it derived independently (step 4).
   - **Two goldens** use different logic for one term. Say which is wrong, and
     why, and repair that one. The right logic is a model finding.
   - **A question that reads two ways.** Never reword it. The model settles it
     (a model finding for the conductor): either it names a default, which the
     golden uses and a right answer uses and states; or it has several valid
     versions and no default, and a right answer gives each, labelled, and asks
     which was meant (`skill:eval-judge` rule 13). The rubric marks each
     version `ACCEPT`, or the golden holds them all.
   - **The question is wrong**: it names a field, period or entity that does
     not exist, or says something false about the data. Reword it so it asks
     what its golden answers. This is the only reason to change a question.
   - **Nothing**: all four agree and the answers were wrong. Report that the
     answerer is at fault; the improve loop owns it. When the judge doubted
     the golden (`suspect`), store that the doubt is cleared: `R repair --qid
     <qid> --clear --reason "..."`. Until then the question is left out of
     the targets. When no judge doubted it and `R show` sent you because its
     judging read as the flaky half, the same command stores that you found
     nothing to repair: `R show` then says so and stops asking for you.
4. **Store what you settled**, one command each. (Started by `R`: skip the
   commands; derive as in 4.1 and reply.) You write for the conductor, under
   its lock. In the conductor's Claude Code session, run `R repair` as it is:
   the lock names the session. When the conductor set `R_HOLDER`, or you run
   elsewhere, `R repair` refuses and prints the holder; run it again as
   `R_HOLDER=<that holder> R repair ...`. `R repair` refuses while a
   candidate is open, so the conductor decides or rejects it first. It also
   refuses while another command works on the run, another repair included,
   and names it: run it again once that one ended. `R judge-check` may run
   beside it. Once
   stored, `R repair` judges the base's answers to that question again under
   the new golden and prints how often the base passed before and after: the
   repair's gain, reported apart from any edit's.
   1. **A rubric or golden.** Write the new golden object as JSON (`kind`,
      `value`, `rubric`, `canonicalQuery` and the rest as it was, with your
      change; no `question`, no `status`).
      - **A new value or query** needs an independent derivation. Start a
        fresh agent and give it only the question's text, the raw tables the
        model reads (their names and columns, queried through
        `truth_query.py`) and the names the answer's columns take (never a
        value). Never the target model, its docs, the old golden or your
        query. It returns its query and rows. Write the derivation record
        beside the golden: `truthQuery` and `truthRows` (yours),
        `independent: {"saw": ["question", "tables"], "query": "...", "rows":
        [...]}` (its), `derivedAt`, `truthPackage`. `R repair` compares the
        rows itself (`golden_rules.rows_agree`): the same number of rows, each
        paired with one of the other in any order, and every shared column
        equal. The answer's column must have the same name in both. When they
        differ, the golden is not changed: hold the question (3, below) with
        both derivations in the reason.
      - **A new rubric** only widens to accept a labelled reading the question
        allows and the answer states. Name it with `--reading "..."`. It must
        still fail the stored answers that were wrong for another reason: name
        their runs with `--still-wrong <label>,<label>` (or `none`). `R repair`
        judges each again and refuses the rubric if one passes.

      Then `R repair --qid <qid> --golden <file> [--record <file>]
      [--reading "..." --still-wrong ...] --needs "<ids>" | --needs-unchanged
      --reason "..."`.
   2. **A wrong question** (never an ambiguous one): `R repair --qid <qid>
      --question "<new wording>" --needs "<ids>" | --needs-unchanged --reason
      "..."`, with `--golden <file>` when the rubric changes too.
   3. **When you cannot settle it** (the evidence picks no reading, no
      independent derivation agrees, or `R` refuses): `R repair --qid <qid>
      --hold --reason "..."`. The question is not scored until a person
      decides, and the run ends "Incomplete: needs a person".

   The reason is one paragraph a person reads: what was doubted, what the data
   showed, what changed. Do not work around a refusal: hold the question.

   **Limits.** A second repair of one question, or a repair past
   `golden_rules.MAX_REPAIRS_PER_RUN` in one run
   (`MAX_REPAIRS_PER_QUESTION` per question), stops unless `--why "..."` says
   why. Only a person or the conductor gives that reason. An automatic repair
   never goes past a limit: `R` holds the golden for a person instead.

   **Needs.** A repair can change what the question needs: the fields its
   right answer uses (`expectedEntities`). `R repair` prints the current needs
   and refuses a change of golden, rubric or wording that does not say which
   applies: `--needs "<list>"` (entity ids `kind:source:name` joined by a
   comma; ` | ` joins alternatives; `--needs none` for no field) or
   `--needs-unchanged`. Read the new golden's query to decide. `--hold` and
   `--retire` take neither. When `R decide` starts you, it passes your reply's
   `needs` field (as `--needs-unchanged`, with a warning, when you name none),
   so name the needs whenever the repair changes them.

   Do not load rows yourself: the conductor's `R push` loads every batch in
   `<out>`. `R repair` writes the new revision into the set's `cases.jsonl`,
   and the next `R begin` compares the set on disk with the newest stored
   goldens; a set that is behind stops, names the questions and offers
   `pull_set.py` (or `R begin ... --stale-set "<why>"`, the conductor's call).
   A repaired golden is scored from the next measurement on, in this run; a
   later run waits for a pull request where the set has an approved home
   (`set-states.md`, "Where the approved goldens are"). A run scored on
   the old revision sets the question aside, so a repair never counts as an
   edit fixing it. Who signs it off is below ("Who signs a repair").
5. **When a person lets an agent decide** a held question, you are started on
   it with that request: reword it when it is wrong (`R repair --qid <qid>
   --question "..." --decide --reason "..."`) or retire it (`R repair --qid
   <qid> --retire --decide --reason "..."`). A question held only because it
   reads two ways is neither: report the model finding and leave it held.
   `--decide` is refused for a question that is not held.

**When R starts the repair agent itself.** With an agent set (`$R_AGENT`, a
command; `eval.py optimize` always sets one), `R decide` starts you for each
question the keep rule held for repair or halted on, as soon as the candidate
is decided. Nobody waits. You reply with the new golden and three
derivations: your own on the truth model, an independent agent's that saw only
the question and the raw tables, and a direct query of the raw data. `R`
stores it as `repaired` only when all three return the same rows
(`golden_rules.REPAIR_DERIVATIONS_AUTOMATIC`; a manual repair needs
`REPAIR_DERIVATIONS_MANUAL`), and otherwise holds the question. On `nothing`
it clears a doubt the base's runs raised (`R repair --clear`). It counts
against the run's limits. Each repair is still signed off ("Who signs a
repair").

**Who signs a repair.** `R repair` names what changed and who signs it, by one
rule (`framework.md`, "Who signs off"; `golden_rules.repair_act`):

- **A rename the model made** (the golden names a field by its new id in
  `definitions` or `mustNotUse`, and nothing else changed): applied without
  a person, once the served model shows the old id gone and the new one
  there. It needs no `--needs` flag, is not counted against the limits, and
  the question stays in every comparison.
- **A term the merged model now defines**, in a golden that called it
  undefined: applied by `R sample-logs keys`, or by `R measure` before the
  run's first answers, never by `R repair`. When a script cannot tell that
  the field is new, it waits for a person (`needs_review`). By hand it is a change to a definition, which a person signs.
- **A repair** (a rubric, a wording), and **a new value where the data or the
  model is the authority**: stored as `repaired`, scored in this run, set aside
  for the rest of the run, and signed by a person with `R review --accept
  <qid> --reviewer <name>` (or `--reject`). When the set's owner turned the
  review agent on (`[signoff]` in `eval.toml`), it may sign these with
  `--signer review_agent`.
- **A new value where a person or a document is the authority, a change to
  the authority or to a definition the golden rests on, or to the policy for
  an unclear question:** refused. Hold the question (`--hold`) with the
  evidence; the person changes it.

A golden file that leaves out `authority`, `definitions`, `unclearPolicy` or
`mustNotUse` keeps the old golden's. A rubric may be prose or the parts in
`framework.md` ("A golden's two parts"); either can be signed.

**What a repair answers again.** A golden or rubric repair answers nothing; it
judges the stored answers to that question again. A reworded question is
answered again, alone, once for each base run, in a copy of the run
(`<run>-rq<n>`), on the model that run measured. A run whose model R cannot
serve is not answered again, and sets the question aside. So does an answer
the server reloaded under: R sets it aside and refuses once the rest are done.

**Reply to the conductor:** the question id; which parts you found wrong; what
you stored (`repaired`, `reworded`, `held`, `cleared`) and why, in one
sentence; and, for a model finding, what is wrong in the model and the
evidence: the docs it quotes, and a truth-model query (`truth_query.py`) when
one shows it. You never query the model being optimized. For a
holdout or test question write `[golden]` wherever a value, row or figure from
the golden or rubric would go, and never send its golden's value, query or
rubric wording: the conductor may never see a held-out golden, and nothing
checks your reply for one. A working question's golden you may name.
