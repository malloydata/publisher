# Roles: who reads what

Every agent the eval skills start, what starts it, and which files it reads. `agent_harness.spawn_agent`
copies a spawned role's files into a scratch workspace: the list for that role in
`agent_harness.ROLE_FILES` (its eval files and the `malloy-*` skills it works with), and nothing else.
The answerer and the judge keep their skill lists (`run_baseline.py`), where a `skill:` name in a
SKILL.md also copies that skill, one level deep. Name another skill in plain words when the reader does
not need it.

| Role | Started by | Model (default) | Told by the script | Reads |
| --- | --- | --- | --- | --- |
| Conductor | a person, through skill:eval-loop | the session's | nothing | eval-loop `SKILL.md`, `workflows/concepts.md`, `reference/recording.md`, and the workflow it runs |
| Conductor, unattended edit | `optimize.py agent` (role `conductor`, `candidate`) | `--model` in `$OPTIMIZE_CLAUDE_FLAGS`, else opus | do steps 2.1 and 2.3; reply with its JSON (`"search": false` for an edit search cannot test); which files it may never open is in `workflows/concepts.md` | `workflows/improve-quality.md` step 2, skill:eval-improve |
| Conductor, unattended reason | `optimize.py agent` (role `conductor`, `explain`), asked by `R decide` | same | give the reason the keep rule asks for, or reject | `reference/keep-rule.md` "When it asks for your judgement" |
| Conductor, definitions | `optimize.py agent` (role `conductor`, `define`), asked by `R definitions` | same; Read, Grep, Glob in a copy of the package, `get_context`, `execute_query` and `compile_model`, and no other tool | propose a definition, or a question for a person, for each term nobody defined; reply with its JSON | eval-improve `SKILL.md` "Propose a definition for a person" |
| Blind answerer | `run_baseline.py` | sonnet (`--model`) | answer with `get_context` and `execute_query`; end with the number and the final query | the analysis skills and the package's skills; no eval file |
| Judge | `run_baseline.py run_judge`; `check_judge.py` | sonnet (`--judge-model`) | the case, the reply format, and follow skill:eval-judge | eval-judge `SKILL.md` and its `reference/` |
| Flip classifier | `flip_triage.py`, inside `R check` | opus (`--model`), 4 turns | four classes and two tie-breaks, complete in the prompt | nothing (no skill is installed) |
| Golden deriver (the golden agent) | `derive_keys.py` (`R sample-logs keys`, judge-sample, build-set; `--rewrite` for an existing set's goldens); `golden_routes.py ask` for routes | opus (`--model`) | follow eval-import `reference/deriving-a-golden.md`; reply in one of three shapes, or with the routes `golden_routes.REQUEST` shows | eval-import `reference/deriving-a-golden.md`, `reference/framework.md` |
| Confirming agent | `confirm_golden.py`, started by `verify_goldens.py --promote`, `R sample-logs keys` and `R measure`, one per golden | opus (`--confirm-model`), 40 turns; Read, Grep and Glob in its own folder, and the script's `query` command | the question, the golden's query and value, and the model's files, never what its writer reasoned; reply confirmed, wrong or cannot tell, with the checks it ran | malloy-analysis and malloy-queries `SKILL.md` |
| Second deriver | the repair agent, with its own agent tool | the repair agent's choice | only the question and the raw tables (`reference/repair-agent.md` step 4.1) | nothing |
| Repair agent | `optimize.py agent` (role `repair`), asked by `R repair` | `--model` in `$OPTIMIZE_CLAUDE_FLAGS`, else opus | follow `reference/repair-agent.md`; do not run `R repair`; reply with its JSON | `reference/repair-agent.md`, `workflows/concepts.md` "Who reads which golden", `reference/set-states.md` |
| Coverage checker | `check_coverage.py` | sonnet (`--agent-model`), 2 turns | its four verdicts, complete in the prompt | nothing (its skill tools are blocked) |
| Figure judge | `verify_goldens.py --verify-figures` | sonnet (`--figure-model`) | query the data to check one quoted figure | nothing named |
| Diagnoser | `diagnose.py`, one per failed answer | sonnet (`--model`) | apply eval-diagnose to one case; reply per `## Per case` | eval-diagnose `SKILL.md` and `reference/output-contract.md`; for a speed finding, eval-loop `reference/query-performance.md` |
| Cluster agent | `diagnose.py cluster` | opus (`--cluster-model`), no MCP | apply Step 5; reply per `## Per run, clustering` | eval-diagnose Step 5 and `reference/output-contract.md` |
| Improver | `improve.py`, one per group of failures | opus (`--model`) | apply eval-improve to one group; never repeat a dropped edit | eval-improve `SKILL.md` and `reference/output-contract.md`; for latency, eval-loop `reference/latency-concepts.md` and `reference/query-performance.md` |
| Model reader | `read_model.py ask`, once per run before the base check (`eval.py optimize` runs it too) | opus (`--model`), 30 turns; Read, Grep, Glob, `get_context` and `compile_model`, and no other tool | follow the malloy-review skill over every model file; report only `read_model.REQUEST`'s codes, each with a claim a script checks | the malloy-review skill, `reference/framework.md`, malloy-queries |
| Search probe | `R measure --search --probe` (`search_probe.py`), one call a question | the model and skills of the base's answer runs (sonnet with none before the base check), 12 turns; `get_context`, and Read, Skill, Glob, Grep for its skills; no query tool | search as an analyst would until it has the fields the question needs, name them, and give no answer; its calls become a run of tries the search check sends | `search_probe.PROMPT`, and the answering skills it is given |
| Transcript reviewer | `review_transcripts.py` | opus (`--model`) | follow skill:eval-transcript-review; the rubric is pasted in | eval-transcript-review `SKILL.md` |
| Scorer, by hand | the conductor, through skill:eval-answer | the session's | nothing | eval-answer `SKILL.md` and `reference/ledger-schema*.md` |
| Importer | the conductor, through skill:eval-import | the session's | nothing | eval-import `SKILL.md` and `reference/case-format.md` |
| Report writer | the conductor, through skill:eval-report | the session's | nothing | eval-report `SKILL.md` |

`hosted_query.py` also runs `claude -p`, only to carry credentials to one hosted query. It judges nothing.

## The one file that holds each role's rules

Change a role's rule here, and nowhere else. Where the script's prompt also states a rule, the prompt and
this file must agree; the prompt should only point here.

- Conductor, attended: `workflows/concepts.md`, with the steps in the workflow it runs.
- Conductor, unattended edit: `workflows/improve-quality.md` step 2 (prompt: `optimize.py` `PROMPTS`).
- Conductor, unattended reason: `reference/keep-rule.md` "When it asks for your judgement".
- Conductor, definitions: eval-improve `SKILL.md` "Propose a definition for a person".
- Blind answerer: its prompt only (`run_baseline.py` `ANSWER_PROMPT`, `PLATFORM_PROMPT`, `SCOPE_LINE`).
- Judge: eval-judge `SKILL.md` (prompt: `boxes/score_answer.py` `JUDGE_PROMPT`).
- Flip classifier: its prompt only (`flip_triage.py` `PROMPT`); the classes are `diagnose_rules.FLIP_CLASSES`.
- Golden deriver: eval-import `reference/deriving-a-golden.md` (prompt: `derive_keys.py` `PROMPT`).
- Confirming agent: its prompt (`confirm_golden.py` `FRAME`, with `VALUE` or `REFUSAL`) and malloy-analysis; what its reply comes to is `golden_rules.confirm_outcome`.
- Second deriver: `reference/repair-agent.md` step 4.1, which the repair agent passes on.
- Repair agent: `reference/repair-agent.md` (prompt: `optimize.py` `PROMPTS`).
- Coverage checker: its prompt only (`check_coverage.py` `PROMPT`).
- Figure judge: its prompt only (`verify_goldens.py` `FIGURE_JUDGE`).
- Diagnoser: eval-diagnose `SKILL.md`, reply shape in its `reference/output-contract.md` "## Per case".
- Cluster agent: eval-diagnose `SKILL.md` Step 5, reply shape in "## Per run, clustering".
- Improver: eval-improve `SKILL.md`; for a speed edit, `reference/latency-concepts.md` "Which table to propose".
- Transcript reviewer: eval-transcript-review `rubric.md`, pasted into its prompt.
- Report writer: eval-report `SKILL.md`.

## The framework page, by role

`reference/framework.md` states what is true, where to look for a failure, the failure groups and the kinds
of edit. Each role reads only the sections named here. The page names three roles:

- **Golden agent**: derives a golden, states its authority and definitions, and writes its routes (the
  queries that answer it on this model). It is the golden deriver above; `golden_routes.py` asks it for
  routes and checks its reply. Before run a of a baseline check, `R measure` has it write the first routes
  of scored goldens with a value that have none on the served model, and look again at a term nobody
  defined when a new model is merged (`record.first_routes`), in the same call. After an edit that changed the model's fields, `R measure` has it write
  again the routes of the questions the edit aims at, before the edit is scored, and keeps a route only
  when it gives the golden's value (`workflows/improve-quality.md`, step 2.4). For a question the model
  cannot answer as its authority asks it writes no route: it names the definition the model lacks, and
  gives the query that still reaches the value as the value's derivation, which nothing reads as a
  route. It holds Read, Grep and Glob, and no other tool. It is never the improver of the same edit.
- **Review agent**: signs off a change to a golden's fixed part, when a person has turned it on for the set
  (`[signoff]` in eval.toml). No script starts it yet.
- **Model reader**: reads the whole model before an answer run, with the compiler and search at hand, using
  the malloy-review skill. It holds no shell and no query tool: of the Publisher tools only `get_context`
  and `compile_model` exist in its session. `read_model.py ask` starts it, checks each
  claim it makes (a shared expression is in the model text; an example fails to compile; two queries it
  names return different numbers, which the script runs) and stores what holds as Findings of the model
  version, which `R show` lists. It prints what the call cost and keeps that and the transcript in
  `<out>/model-reader/`. When it runs is in `workflows/improve-quality.md`, step 1.

| Role | Sections of `reference/framework.md` |
| --- | --- |
| Conductor | all of it |
| Golden agent, golden deriver | "The two questions" (with "A golden's two parts") |
| Review agent | "Who signs off", "The two questions" |
| Repair agent | "The two questions", "Who signs off" |
| Judge | none: it reads the golden's fields, never the page |
| Model reader | "Where to look for a failure", "The failure groups" |
| Diagnoser, cluster agent | "Where to look for a failure", "The failure groups" |
| Improver, conductor's unattended edit | "The kinds of edit" |
| Report writer | "What is scored" |

## Where each rule is stated

Each rule is stated in one file. Every other file points there.

- Which texts count as questions, sample size, window, near-duplicates: `workflows/sample-logs.md`.
- Groups (working, holdout, test), set sizes and shares, the set audit: `reference/sizing-a-set.md`.
- A log line becoming a case: `reference/log-scrape.md`.
- Golden statuses, and which are scored: `reference/set-states.md`.
- Deriving a golden, and what "verified" takes: eval-import `reference/deriving-a-golden.md`.
- Repairing a golden with `R repair`: `reference/repair-agent.md`. Without R, a set kept as files:
  `reference/golden-side-door.md`.
- Judging whether a golden is right: `reference/auditing-a-golden.md`. A golden the judge doubts:
  eval-judge `reference/suspect-goldens.md`.
- Who reads which golden: `workflows/concepts.md` "Who reads which golden".
- Pins, readiness and the two servers: `reference/pinning-a-run.md`.
- The answerer's tools: eval-loop `SKILL.md` "Roles".
- Voids, recovery, retries and the cost cap: `reference/measurement.md` "Voided answers".
- When an `R check` counts (no verdict, doubted goldens, a failed run): `workflows/concepts.md` "When a quality
  number counts".
- How an answer is judged: skill:eval-judge. Writing a rubric or `mustNotUse`: eval-judge
  `reference/writing-rubrics.md`.
- Pass, fail or neither, and the pass rate: `workflows/concepts.md` "What counts as scored".
- When the `mustNotUse` veto applies, and what search delivered: eval-answer `SKILL.md`.
- The judge check: `reference/checking-the-judge.md`.
- The 95% range and which questions are stable: `workflows/concepts.md`.
- Timing a query, the same-answer check, the simulation and latency candidates: `reference/query-performance.md`.
- Causes, codes, owners and grouping: skill:eval-diagnose. The classes of a flip between two runs:
  `workflows/concepts.md`.
- What a good edit is: skill:eval-improve.
- The quality keep rule: `reference/keep-rule.md`. The latency keep rule, band and floor:
  `reference/latency-concepts.md` "The keep rule". The search check's: `reference/boxes.md`.
- Candidate states and outcome words: `workflows/concepts.md` "Candidate states".
- When a loop stops: `workflows/concepts.md`, and for the search loop `reference/boxes.md`.
- Which finding to act on next: `workflows/improve-quality.md` step 2.
- The record (`R` and its tables): `reference/recording.md`. Ledger fields: eval-answer
  `reference/ledger-schema.md`.
- Who does each step, an agent or a script: the last section of this file.
- The report: skill:eval-report.

## Who does each step: an agent or a script

An agent does a step that needs judgement: what a question means, whether an answer is right, why it
failed, what edit fixes it. A script does a step whose answer follows from stored data by a rule. When a
step changes the model's code, an agent makes the change and a script checks it. This is what runs today.

| Step | What it does | Done by | Why |
| --- | --- | --- | --- |
| Collect | Sort logged texts into questions and the rest (labels, instructions, discovery, follow-ups) | Script, by regular expressions (`collect_rules.kind_of`) | A first pass. A person or the conductor reviews what was set aside in `set_aside.jsonl` and adds one back with `sample_logs.py add-back`. |
| Collect | Merge near-duplicates; drop a question the set already covers | Script, by word overlap (`collect_rules.near_duplicate`) | A first pass. A false match drops a real question without a trace. |
| Collect | Sample size, window, draw, group (working, holdout, test), set audit | Script (`collect_rules`, `set_audit.py`) | Rules over stored data. |
| Golden | Derive a golden: query and value | Agent (`derive_keys.py`, or the importer by hand) | What a question means is judgement. |
| Golden | Compare a golden's value with what its queries give, on the model and on the raw data | Script (`confirm_golden.py`, `golden_rules.rows_disagreement`) | Row comparison. Where the two differ, a person decides. |
| Golden | Verify a golden's value | Agent that did not write it (`confirm_golden.py`); script runs its checks again | What could make an answer wrong is judgement. Whether a check still gives its rows is not. |
| Golden | What search must find (`expectedEntities`) | Agent writes it; script checks it against the compiled model (`check_findable`, `run_baseline.expected_entity_lint`) | The agent types what the golden query already names. |
| Golden | Search targets (`searchTargets`) | Agent (the importer); or a script copies one blind run's searches (`targets_from_run.py`) | How a question splits into searches is judgement. The copy is a replay fixture only. |
| Golden | Re-derive values, find drift, check rubric numbers and names | Script (`verify_goldens.py`) | Row and text checks. |
| Golden | Check a figure quoted in a prose golden | Agent, when asked (`eval.py verify --verify-figures`, the figure model) | The figure carries no query, so something must read the prose. |
| Golden | Can the model express the answer (coverage) | Agent (`check_coverage.py`) | Judgement over the model text. |
| Golden | Repair a doubted golden | Agent (the repair agent); script checks the derivations agree (`R repair`) | Judgement, then a row comparison. |
| Pin | Pins, readiness, staleness, hashes | Script (`pin.py`, `pin_rules`) | Facts. |
| Measure | Answer each question | Agent (the blind answerer, `run_baseline.py`) | It is what is under test. |
| Measure | Voids, contamination, re-running the final query, retries, timing | Script (`measure_rules`, `check_contamination.py`, `measure_replay.py`) | Facts about the attempt. |
| Score | A golden of a few plain numbers | Script (`run_baseline.code_score`): it can only pass; a miss goes to the judge | Number comparison. |
| Score | Every other answer | Agent (the judge, with votes) | Judgement. |
| Score | Ask up to two more judges when a fail's reason reads as agreement | Script, by six fixed phrases (`score_answer.contradicts`, `score_rules.rejudge_reason`); the majority decides | The phrases only choose who is asked again. |
| Score | Pass, fail or neither; pass rate; what search delivered; the mustNotUse veto; replay rows; simulation | Script (`score_rules`, `check_must_not_use.py`, `score_replay`, `score_simulation`) | Rules over stored verdicts and rows. |
| Score | Check the judge | Script runs the fixtures and re-judging (`check_judge.py`); the judge is an agent | |
| Diagnose | Why one answer failed | Agent per failure (`diagnose.py`); script checks its codes and owner (`diagnose_rules`) | Judgement. |
| Diagnose | Group failures by cause | Agent (the cluster agent); script checks each failure is in one group (`diagnose_rules.check_groups`). `cluster_failures.py` also groups by rule, when run by hand. | Judgement. |
| Diagnose | Search-check and latency findings | Script (`diagnose_search.py`, `perf_findings.py`) | Causes read off stored data. |
| Diagnose | Why an answer flipped between two runs | Script for "the run failed" (`diagnose_rules.failed_run`); agent for the rest (`flip_triage.py`) | Which reading an answer took is judgement; a failed run is a fact. |
| Propose | Edit the model or a package skill for quality | Agent (the conductor, or `eval.py improve`); script checks the candidate (`propose_rules.check_candidate`) | An edit is judgement. |
| Propose | Choose which stored tables to try | Script (`simulate.py`) | A forecast from timings and sizes. |
| Propose | Write the stored-table annotation into the model | Agent, which then loads the package without building (`eval.py simulate --candidate`) and fixes what it names; `R candidate --option` checks only that the option exists. `propose_rules.option_mismatch` compares the tables the edit declares with the option's kind, source and grain; R does not call it yet | An edit to model code. |
| Compare | Pair, pool, set aside, stable pass, regression | Script (`compare.py`, `compare_rules`) | Rules. |
| Decide | Keep, drop or undecided | Script (`keep_answer.py`, `decide_rules`) | Rules. |
| Decide | The written reason the keep rule sometimes asks for | Agent or person (`R decide --explain`); script checks its length, and for a ton of movement that it names each lost question | A judgement on a trade. |
| The loop | Which finding to act on next | Agent (the conductor) | Judgement. |
| The loop | When to stop | Script (`loop_rules`, the budget in `optimize.py`); the conductor may also stop | Rules. |
| The report | Tables, case matrix, recall numbers, history app | Script (`eval.py package`, `eval.py history`) | Computed. |
| The report | The written summary and "What to do next" | Agent (skill:eval-report) | Writing; the next-step table is a fixed list the writer applies by hand. |
