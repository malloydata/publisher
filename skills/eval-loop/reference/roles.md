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
| Blind answerer | `run_baseline.py` | sonnet (`--model`) | answer with `get_context` and `execute_query`; end with the number and the final query | the analysis skills and the package's skills; no eval file |
| Judge | `run_baseline.py run_judge`; `check_judge.py` | sonnet (`--judge-model`) | the case, the reply format, and follow skill:eval-judge | eval-judge `SKILL.md` and its `reference/` |
| Flip classifier | `flip_triage.py`, inside `R check` | opus (`--model`), 4 turns | four classes and two tie-breaks, complete in the prompt | nothing (no skill is installed) |
| Golden deriver | `derive_keys.py` (`R sample-logs keys`, judge-sample, build-set) | opus (`--model`) | follow eval-import `reference/deriving-a-golden.md`; reply in one of three shapes | eval-import `reference/deriving-a-golden.md` |
| Second deriver | the repair agent, with its own agent tool | the repair agent's choice | only the question and the raw tables (`reference/repair-agent.md` step 4.1) | nothing |
| Repair agent | `optimize.py agent` (role `repair`), asked by `R repair` | `--model` in `$OPTIMIZE_CLAUDE_FLAGS`, else opus | follow `reference/repair-agent.md`; do not run `R repair`; reply with its JSON | `reference/repair-agent.md`, `workflows/concepts.md` "Who reads which golden", `reference/set-states.md` |
| Coverage checker | `check_coverage.py` | sonnet (`--agent-model`), 2 turns | its four verdicts, complete in the prompt | nothing (its skill tools are blocked) |
| Figure judge | `verify_goldens.py --verify-figures` | sonnet (`--figure-model`) | query the data to check one quoted figure | nothing named |
| Diagnoser | `diagnose.py`, one per failed answer | sonnet (`--model`) | apply eval-diagnose to one case; reply per `## Per case` | eval-diagnose `SKILL.md` and `reference/output-contract.md`; for a speed finding, eval-loop `reference/query-performance.md` |
| Cluster agent | `diagnose.py cluster` | opus (`--cluster-model`), no MCP | apply Step 5; reply per `## Per run, clustering` | eval-diagnose Step 5 and `reference/output-contract.md` |
| Improver | `improve.py`, one per group of failures | opus (`--model`) | apply eval-improve to one group; never repeat a dropped edit | eval-improve `SKILL.md` and `reference/output-contract.md`; for latency, eval-loop `reference/latency-concepts.md` and `reference/query-performance.md` |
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
- Blind answerer: its prompt only (`run_baseline.py` `ANSWER_PROMPT`, `PLATFORM_PROMPT`, `SCOPE_LINE`).
- Judge: eval-judge `SKILL.md` (prompt: `boxes/score_answer.py` `JUDGE_PROMPT`).
- Flip classifier: its prompt only (`flip_triage.py` `PROMPT`); the classes are `diagnose_rules.FLIP_CLASSES`.
- Golden deriver: eval-import `reference/deriving-a-golden.md` (prompt: `derive_keys.py` `PROMPT`).
- Second deriver: `reference/repair-agent.md` step 4.1, which the repair agent passes on.
- Repair agent: `reference/repair-agent.md` (prompt: `optimize.py` `PROMPTS`).
- Coverage checker: its prompt only (`check_coverage.py` `PROMPT`).
- Figure judge: its prompt only (`verify_goldens.py` `FIGURE_JUDGE`).
- Diagnoser: eval-diagnose `SKILL.md`, reply shape in its `reference/output-contract.md` "## Per case".
- Cluster agent: eval-diagnose `SKILL.md` Step 5, reply shape in "## Per run, clustering".
- Improver: eval-improve `SKILL.md`; for a speed edit, `reference/latency-concepts.md` "Which table to propose".
- Transcript reviewer: eval-transcript-review `rubric.md`, pasted into its prompt.
- Report writer: eval-report `SKILL.md`.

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
- Who does each step, an agent or a script: `reference/boxes.md`.
- The report: skill:eval-report.
