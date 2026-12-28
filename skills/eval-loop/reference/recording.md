# Recording

This file uses the words of `../workflows/concepts.md`.

`R` is `python3 <eval-loop>/scripts/record.py`. Every workflow step is an `R`
verb. `R` holds the workflow run, its step numbers, roles and links in
`<out>/state.json`, refuses a step out of order, and writes each batch of rows
as a small CSV named for what it holds, printing one line per CSV. `R push`
loads them into storage. Where loading is slow (`R begin --origin hosted`), it
prints nothing until `R flush`, once a turn, which merges the batches into few
tables and loads them. `R begin` of the next task in a workflow run ends the
step left open. `python3 record.py --help` lists every verb and flag.

One command at a time works on a run. A second is refused at once and names
the first; run it again when that one ends. Only `R show`, `R unlock` and `R
judge-check` run beside another, and no run is ended or replaced while its
judge check works. `eval.py optimize` holds the run until it ends, `R
judge-check` included. A command that was killed holds nothing.

## Where the rows go

The set's `eval.toml` says, under `[storage]`. When it has none (`R begin` says
so, and `R push` refuses), stop before the first measurement and ask the
person which they want:

- **Local files** (`kind = "local"`): the rows stay on this machine, one
  typed Parquet file per table in the history package's `rows/` folder, and a
  local Publisher serves the history app from them. Nobody else sees them.
- **A loader command** (`kind = "command"`): the rows go to your host's keyed
  tables, in the hosted record database, where the team's history package
  reads them. The person gives the keyed load command their host provides.

Write the answer into `eval.toml`:

    [storage]
    kind = "local"            # dir defaults to <[truth] package_dir>/rows

    [storage]
    kind   = "command"
    append = "<loader> {database} {table} {parquet} --key {key}"

Either way a batch merges into its table by key: a new key is added, a row of
a key already stored replaces it, and a table with a `revision` keeps every
revision. `R push` merges each table's new batches into one typed Parquet
file first, so a host load gets one file per table. `{database}` and
`{table}` come from `record.hosted.malloy` in the history package template,
the one place the hosted names are written. `R flush` exits 1 while a table it
loads still fails, and loads it again at the next flush. A host that loads
what `R flush` prints with its own tool sets `kind = "manual"` and is never
asked. The comment above `storage()` in `record.py` lists every placeholder.
DuckDB writes the Parquet: the `duckdb` command, or `uv`, which runs it from
Python; `R push` refuses when neither is there.

A local store written before a column was added still takes a push: the
push adds the column, empty on the rows the store held, and says which.

A local store has one writer at a time. `R push` and `R flush` take the
store's lock (`.writer.lock` in its folder, with the holder and the time)
while they read, merge and replace its files, so two runs that push to one
store both land. A second writer waits, up to five minutes, then refuses and
marks nothing stored. A lock whose writer is gone is taken over, and said.
When the store holds a run the pushing folder does not (two runs written to
two out folders), the push works the stored facts out again over the whole
store, so a kept change's number counts every run of the target.

A hosted record is loaded by the host, so R's out folder holds this run's
rows only: what this computer wrote, and the rows a resume fetched. A fact
of this run's row that a resume fetched (the run's own row, a step begun on
another computer) is written again, in a batch of its own, when it changes.
R never writes a row of another run. So the facts that span runs stay
pending, and the run's row says `facts_pending`. `fill_facts.py` over the
whole record fills them.

## What is stored

The record is the stored tables below, record shape 3 (`record_schema.RECORD_SCHEMA_VERSION`).
A value's table holds one row a value; its items table one row an item. Rows
of several kinds that a reader lists together share one table, and
`from_table` says which kind a row is: what a workflow run did
(`workflow_event`: its steps, spend, pins, a change's events, voids, copies,
overrides, linked runs and judge checks), a check's rows (`check_item`), a
search verdict's tries, needs and fields (`search_try`), the calls a run made
(`call`), the fields a call named or returned (`call_field`), and a
Finding, a script's or the diagnose agent's (`finding`: `finding` and
`issue`; the questions each names are its `finding_item` rows). A Routes
value is a `routes` row with its `route` rows. The set audit and the price
card are columns of the run's own `workflow` row. A shared
row's `key` is its kind's key after the kind's name; `kind_key` is the kind's
own key. Read a kind by filtering its table on `from_table`. A record of an
older shape is refused, never read in part or converted: start a new record.

<!-- stored tables: generated by record_schema.write_storage_reference() from record_schema.SCHEMA -->

| Table | One row a | Columns | Kinds of row (`from_table`) |
|---|---|---|---|
| `agreement` | `agreement_id` | 17 |  |
| `agreement_item` | `agreement_id` and `qid` | 9 |  |
| `build` | `build_id` | 25 |  |
| `call` | kind and the kind's key | 35 | `tool_call`, `query_run`, `replay_call` |
| `call_field` | kind and the kind's key | 39 | `search_target`, `search_hit`, `search_candidate` |
| `candidate` | `candidate_id` | 69 |  |
| `candidate_target` | `candidate_id` and `qid` | 4 |  |
| `case` | `target` and `qid` | 15 |  |
| `case_ask` | `target` and `qid` and `sample_id` | 8 |  |
| `check` | `workflow_run_id` and `check_n` | 32 |  |
| `check_item` | kind and the kind's key | 21 | `check_item`, `check_try_run`, `check_try_split`, `candidate_route` |
| `comparison` | `comparison_id` | 24 |  |
| `comparison_item` | `comparison_id` and `qid` | 24 |  |
| `decision` | `candidate_id` and `round` | 35 |  |
| `decision_item` | `candidate_id` and `round` and `qid` | 12 |  |
| `domain_result` | `simulation_id` and `option` and `domain` and `recorded_from` | 29 |  |
| `finding` | kind and the kind's key | 25 | `finding`, `issue` |
| `finding_item` | `finding_id` and `qid` | 12 |  |
| `golden` | `target` and `qid` | 21 |  |
| `host_build` | `run_id` and `build_id` | 23 |  |
| `host_build_unit` | `run_id` and `build_id` and `unit_kind` and `name` | 9 |  |
| `log_sample` | `sample_id` | 19 |  |
| `measurement` | `run_id` | 64 |  |
| `measurement_item` | `run_id` and `qid` | 43 |  |
| `message` | `run_id` and `qid` and `attempt` and `seq` and `part` | 14 |  |
| `model_edit` | `edit_id` | 20 |  |
| `option` | `simulation_id` and `option` | 55 |  |
| `option_query` | `simulation_id` and `option` and `query_id` | 15 |  |
| `review` | `target` and `qid` and `revision` | 10 |  |
| `route` | `routes_id` and `qid` and `seq` | 23 |  |
| `routes` | `routes_id` | 7 |  |
| `scorecard` | `scorecard_id` | 53 |  |
| `scorer` | `target` and `scorer_id` | 9 |  |
| `search_try` | kind and the kind's key | 45 | `search_try`, `search_need`, `try_field` |
| `set_member` | `target` and `set_sha` and `qid` | 8 |  |
| `set_meta` | `target` | 5 |  |
| `set_version` | `target` and `set_sha` | 8 |  |
| `source_size` | `target` and `source` and `kind` and `grain` and `measured_at` | 14 |  |
| `subject` | `subject_id` | 18 |  |
| `subject_field` | `subject_id` and `source` and `name` | 14 |  |
| `target` | `environment` and `target` | 9 |  |
| `verdict` | `scorecard_id` and `qid` | 50 |  |
| `workflow` | `workflow_run_id` | 85 |  |
| `workflow_event` | kind and the kind's key | 57 | `step`, `spend`, `golden_pin`, `candidate_event`, `measurement_void`, `run_copy`, `answer_override`, `candidate_run`, `judge_check` |
| `workload` | `workload_id` and `set_sha` | 10 |  |
| `workload_item` | `workload_id` and `set_sha` and `qid` | 12 |  |

<!-- end of the stored tables -->

- **The set.** Questions (`case`), their goldens with their queries
  (`golden`), a person's review of a golden (`review`), how often each was
  asked in a log sample (`case_ask`), and the set's description (`set_meta`).
  How revisions are numbered and read is `set-states.md`.
- **The set each run measured.** The first time a workflow run measures a
  version of the set: a `set_version` row (its hash, `set_sha`, its questions
  by split), a `set_member` row per question (`case_sha`, `golden_sha`, split,
  state), and any `case` or `golden` row storage lacked. Each answer names the
  question (`case_sha`) and golden (`golden_sha`) it was scored against. A
  latency replay names its workload file's hash (`workload_sha`).
- **What each run did**: ids, verdicts, timings, classes, numbers and
  versions, and the text a person needs to see why. `record.py`'s
  `STORED_TEXT` is the whole list with each column's length limit; a longer
  value is cut and ends with `[…]`.
  - Per answer: the final query, the answer, the judge's reason as one line;
    seconds, turns, tool calls, cost; the entities the golden depends on and
    the ones retrieval delivered; who scored it (`scorer`: `llm` or `code`),
    every judge vote (`judge_votes`, `judge_agree`).
  - Per answer, what it searched for (`scripts/search_rows.py`): each MCP
    call with its arguments (`call`, from_table `tool_call`); each search target
    (`call_field`, `search_target`); each entity returned, with its source's place
    and its rank (`call_field`, `search_hit`;
    target 0 is what matched no target); and each need of the golden, whether
    search delivered it and if not why (`search_try` rows of kind `search_need`: `never_asked`, no
    search of its kind was sent; `undecided`, one was and it did not come
    back). Ranks are positions: search sends no score.
  - Per answer, its transcript (`message`, `scripts/message_rows.py`): one row
    per block, a long block in pieces of 32,000 characters. Nothing is cut.
  - Per set version and judge: one `workflow_event` row of kind `judge_check` from
    `R judge-check`, counts only.
  - Per measurement: the answerer and judge models, the turn limit and when
    it ended. Its cost is the sum of its answers' `cost_usd`.
  - Per replayed query: its error, its text, its fastest and slowest repeat,
    and how often the workload says it ran.
  - Per hosted replay, the builds the host ran (`host_build`,
    `host_build_unit`, `scripts/host_build_rows.py`), with `overlaps_replay`
    when a build ran during the replay. Save the package's build runs, as your
    host's setup lists them, as JSON to `host_builds.json` in the replay's
    folder before R records the replay. No file, no rows: the builds are
    unknown, not none.
  - Per diagnosed issue (`findings.jsonl`), a `finding` row of kind `issue`
    and a `finding_item` row for each question it names: its `code` (eval-diagnose's, or
    `OTHER`), `subject` (field, term or source), `kind` (quality or
    performance), latest `status`, and `issue_key`, a hash of its target,
    cause and subject that names the same gap in every run.
  - Per decision (`decision`): one row each, whoever made it, written by one
    function (`boxes/store.py`, `write_decision`). It holds the Decision's id,
    its Comparison and its candidate, the rule whole with its name and version
    (`rule_json`, `rule`, `rule_version`), the candidate's aims (`aims_json`),
    every condition and its outcome (`conditions_json`), the `result` and its
    `reason` code, the rule's own words (`detail`), the items it counted lost
    (`lost_json`), and the reason a person or agent wrote when the rule asked
    for one (`explanation`). That is what it takes to make the decision again
    (`box.py redo`). A keep-rule round (instrument `answer`, rule
    `answer_run_keep`) also holds its gains and losses and its reading of each
    question (`questions_json`, and a `decision_item` row each); each
    question's tallies are the items of the Comparison it names. The confirm
    check stores one decision for each kept edit (rule `confirm_check`), an
    undecided one too. A latency confirm stores its Comparison and decision
    the same way, instrument `replay` (`latency-data.md`), and the search
    check instrument `search`. A candidate's outcome events say the same with
    the reason (`workflow_event`, from_table `candidate_event`). When R could not serve a model the run
    goes on from (after a decision, or the kept edits after it answered
    questions on the model before them), it stores `serve_owed`: the git
    `tree` to serve, the `side` the serve command is asked for, and the
    tree the `files` held then. It stores `owed_served` once it serves it.
    Both carry the debt's id in `reason`. Every command that serves or
    measures serves an owed model first, or refuses. A resume reads them,
    so it owes the same serve. The app does not show them.
  - Per check: its result, reasons and numbers, each split's tallies and
    each side's runs (`check`, and `check_item` rows of kinds `check_try_split`
    and `check_try_run`), and the Comparison of its two sides. Each
    flip is a Finding of run b's Scorecard, code `flip`. There are no
    `check_run`, `check_split` or `flip` tables.
  - Per candidate: `R candidate`'s `--title` and `--what`. Write `--what` for
    the pull request's reviewer: what the edit is and why, with no golden
    value in it.
  - Per candidate, its change to the model's files (`model_edit`), when
    eval.toml's `[model] repo` is a git repository. `R candidate` notes the
    commit and branch the edit starts from; `R decide`, `R predict` and
    `R reject` store the unified diff from there (to the new commit, or the
    working tree), leaving out the set's folder, cut at 200,000 bytes.
    The text of each version of the model `R` names is in `<out>/model_text/`
    (files up to 1 MB), which is what `R undo` writes back. It changes only the files this run's edits
    changed, prints each, and names the others that differ. A file that may hold a person's own change (text
    no edit of the run gave it, or a file added beside the model) stops it before it writes: `--others leave`
    undoes the rest, `--others replace` undoes that file too. A file `R` holds no copy of is never written
    over. Reruns serve other models from the same folder. When they end, or at the next command after a
    kill, the folder holds what it held before. `R` names the files that are not as they were measured.
    `R pr` adds the pull request.
  - Per step: a label R writes ("Baseline, run a of check 1"), never a
    command's arguments or output.

Nothing else an agent wrote is stored: no diagnosis prose, no rejection note.
These rows hold every split's answers, and an answer or a judge's reason can
state a golden, so you do not read them (`../workflows/concepts.md`, "Who reads
which golden"). Your notes on a candidate go in `<out>/notes/` and the pull
request. Only the history package's model reads these tables. The target's
own model never names a stored table, and is the only package served to an
answerer: `R measure` refuses otherwise.

## Commands that change what is stored

- **A caveat on a run**, when a reader must know something before trusting
  it (a flaw planted on purpose for a demo): `R begin --caveat "..."`, or
  `R caveat --text "..."` while the run is open. Plain words, never a golden.
  `R measure` adds one itself when it could not compare a file with the published
  version, and `R end` prints the caveat for your reply.
- **A change stored by hand**: `R model-edit` stores one change from the
  model repo (`--base` to `--commit`) or a diff file (`--diff`). Use it for a
  candidate recorded before R stored changes, or a diff you set aside by hand,
  which is lost with the machine otherwise (`--candidate <id>`), or for a
  change a reader must see that the run did not make (`--planted --id
  <name>`, with the run's caveat). A candidate that undoes it names it with
  `--undoes <name>`.
- **Blanking stored text**: `R redact --target T --qid Q` (or `--run R`)
  stores those answers again with their text blank, verdicts and numbers kept.
  With a loader command, pass `--rows` with the rows to blank.
- **A person corrects a verdict**: `R override --run R --qid Q --outcome
  pass|fail --reviewer P --why "..."`. Only the person runs it, after reading
  the answer and its golden in the app; you never do. The judge's row stays,
  and the history reads the person's outcome (`scorer` reads `person`). On a
  hosted record it corrects only a run the open workflow measured: R fills the
  stored outcome from that run's own rows, so it refuses an earlier run.
- **A measurement that must not count**: `R void --run <run_id> --why
  "<text>"` adds a `workflow_event` row of kind `measurement_void`. It refuses a run of the open check
  (`R check --abandon` drops that whole check) and a run the next decision
  reads (decide or `R reject` the candidate first). A voided rerun of the open
  candidate is run again by `R measure --rerun` under the label with a `-2`
  suffix. A step that went wrong: `R void --step <n> --why "<text>"`; the open
  step is refused, `R end` it first. Never redo a run by hand under its old
  label, and never edit `state.json`.
- **A damaged `state.json`**: every `R` command refuses it, changes nothing and
  pays for nothing, and prints the commands that move it aside and rebuild the
  run from its stored rows. Never begin another run over it.

Each workflow row names the skills commit it ran with (`harness_commit`, and
`harness_dirty` when the skills differed) and its `--agents-version`. A
resume with another one adds it: `0.1.13, 0.1.14`.

## Ending a step early

`R end --status stopped --reason <code>` (or `--status skipped`). Use one of
`logs_unreadable`, `no_questions`, `budget_reached`, `turn_limit`, `refused`,
`check_invalid`, `nothing_to_do`, `blocked` when it fits; any other
`lowercase_code` of at most 40 characters is stored too. A sentence is
refused: put it in `--why "<text>"`, which the app shows beside the reason
(always give it with `blocked`). A command `R` runs stores its own exit
(`exit N`). A quality run that kept an edit with no confirm check cannot end as
done: `R end` prints the commands that check it, and any other status ends it
as it is. Always end a step: one never ended shows as "no end recorded".

## Going on from another machine

`R begin --resume <W>` goes on with a run whose machine was replaced. It
fetches the run's stored rows through the history package, from the server
that eval.toml's `[truth]` names, and rebuilds the run's state from them:
steps, checks, measurements, candidates and their events, and the goldens it
repaired or held. A hosted server needs `EVAL_PUBLISHER_TOKEN`, as the pull of
the set does. The rows land in `<out>-rows`, beside the out folder. Where the
rows are on this machine already, `--rows <folder>` reads them there: R's own
out folder, or a local store's rows folder.

A value that runs share (a model version, a set's questions) is stored once, so
its row may carry another run's id or none. The resume reads such a row by the
id the run's own rows name.

The resume refuses when the server cannot be read, when it holds no row of the
run, when a stored result or question set came without all of its questions, or
when a value the run names is stored nowhere (it names the value).

Of a golden it fetches only the question, the revision and the status, never
its content. An edit whose diff states a golden is written without its diff. A verdict holds the judge's reason, which quotes the golden, so
the fetched `opt_verdict__*` file is one the golden audit counts a read of:
never open it. The model's `stored_golden` and `stored_verdict` sources are
places the audit counts too.

`R check` and `R decide` then read the stored results of the runs, whose
folders are gone. Pull the set first: when a question, its dev/test split or a
golden changed since a stored run was judged, `R decide` refuses, and the base
and the edit are measured again in a new run. A judged copy (`R repair`) is
never stored: with its folder gone, `R decide` refuses. `R measure --search`
sends the searches the base's stored check sent. What needs a run's own files
says so, with what to do instead: answering a voided answer again
(`R check --recover`), judging a stored answer under a new rubric, clearing a
doubt, and diagnosing a run. A check that cannot be finished is dropped with
`R check --abandon`.

`R measure` refuses a candidate while the model server serves the content its
base's runs measured: that check would be recorded as the edit's.

What a decision reads of a candidate comes back from its rows: the runs it
is compared with (its `workflow_event` rows of kind `candidate_run`), the round its next decision is,
the version of the keep rule that decided it (`rule_version` on its
decision), a round of reruns half done (stored on the decision that asked
for it), the copies judged again after a repair (`workflow_event` rows of kind `run_copy`), and the
confirm check as the base once it kept the edits of a search run. A confirm
check left undecided comes back from its stored decision, so `R show` says
the kept edits are not confirmed at once. A record written before every
decision had one writer is refused by the resume: nothing of an older
record migrates, so start a new record. A latency run gets back
the model it keeps (the git trees on its workflow and candidate rows), the
replays of that model, each candidate's base and noise replays, and the
workload file each replay ran (`measurement.workload_path`), so a confirm
replays the workload its base replayed. A candidate confirmed with no state
that knows it (`state.json` lost, or another run resumed since) is read from
the record by the same functions (`record.stored_pin`): its base, its noise
replays, its workload and the queries it aimed at. So it is decided as it
would be with the state.
The run's budget (`R begin --budget-usd`) and what it paid (`workflow_event` rows of kind `spend`) come
back too: its answers, judging, diagnosis, flip classifier and model reading, and every other agent call.
R writes what a run folder holds the cost of as each command ends; what a script beside R paid (a diagnosis) is
stored by the next command, `R flush` included. The total never falls on a resume: a run measured on two machines
was paid for twice. A run measured with no such row is named by `R show` as not in the total.
Its objective comes back from the same row (`workflow.objective`); a row with none is `answer_quality`.

What the run pinned when it began comes back from its rows too: each golden's
hash (`workflow_event` rows of kind `golden_pin`, written when its improve-quality step began) and who
signs off (on its workflow row). Neither is ever taken from the set as it is
now, which would hide a change made during the run. A run recorded before
these were stored says so: its questions read "first pin unknown", so a golden
changed during the run is not caught for them, and a person signs every change
off until the run ends.

The set a run starts from is read the same way: `pull_set.py` reads the stored
`case`, `golden`, `review` and `set_meta` rows as stored and keeps each
question's newest revision. That is not the model's `questions` source, which
is the set the latest run measured. The two differ after a repair, or after a
question is stored, until the next measurement.

The stored `routes` and `route` rows come with it, as the set's routes files,
so the golden agent is not paid for them again. When the approved set is a
folder in a repository, `--base <folder>` scores that folder's set, and what
runs stored since waits (`set-states.md`, "Where the approved goldens are"). The
folder's `slices.json` and the routes of its current goldens come too. The pull
names what it did not take from either side: `edited_in_base` (a question or
golden storage has never held; the folder's is scored), `split_not_moved` (only
holdout or test to dev is applied) and `not_in_base` (a stored question the
folder does not hold and no run proposes).

A resumed run is pulled with `--workflow <W>` too. It gets the set it measured
last, found through its `measurement` rows and read by hash from the
`set_member` rows, with its own repairs. A repair a person rejected gives way to
the golden before it. A run that measured nothing gets the approved set.

## Who sees a golden

The history app shows goldens to the people optimizing: values, canonical and
verify queries, every revision. Only modelers can read the history package.
You are not one of its readers: it holds holdout and test goldens beside the
working ones, so the scripts never print a golden to you, and you never query
the sources that hold one. You read the working goldens in the set's working
copy.

## The golden audit

`scripts/golden_audit.py` reads the conductor's own transcript since the run
began and writes `<out>/audit/<workflow>.json`. It looks for a tool call that
names a place a holdout or test golden is kept, and counts that call as a
read: it cannot tell a call that opened the place from one that only named
it. It is free, and it runs:

- at `R begin`, which says what it counts and whether it has a transcript
  to read;
- before every step that can cost money: each `R measure` (the answer runs
  and the golden agent's routes), `R check` (the flip classifier), `R
  judge-check` and `R exec` (diagnose, the model reader, the golden agent by
  hand);
- at `R show`, so a hit is said before you start a repair agent;
- at `R candidate`, `R decide` and `R end`.

A hit voids the run, and every one of those commands then gives the same
refusal: what the audit found (the tool, the place, the transcript's file
and line), that the run is void, and the one thing to do next. Nothing is
measured or decided after it. `R show` prints one `VOID:` line with the same
words, first and last, and no other next step. A hit writes an `undecided`
event with reason `golden_read` for each candidate of the run, and `R end`
refuses (exit 1) and ends the step as stopped with reason `golden_read`,
with what the audit found on the step's row.

**A fresh session can keep the paid checks.** When the run stopped with a
VALID check of the base model and before its first candidate, a new agent
session with the same set and out folder runs `R begin --take-over`. The run
keeps its id and a new step begins. It refuses unless the model served has
the content hash each run of those checks measured and the set's dataset
hash (every golden, held-out ones included) is the one they were scored on.
It also refuses when the server now runs another release than the one those
runs were measured on: a new run measures the base again.
The stopped session's audit marks are set aside, so the audit reads the
fresh session's transcript, from the run's start. Nothing an agent of the
stopped session chose is kept: a run that opened a candidate is not taken
over. The same command takes over a run that stopped for any other reason
before its first candidate.

- **Whose transcript.** Only the agent that ran `R begin`. Every `R begin`
  prints a new mark as its last line (`# golden audit mark ka-<hex>`) and keeps
  only its digest and the time it printed it. The audit reads the transcript
  where a shell command that had started by then got the newest mark back:
  only a command running `R` can, however `R` was called (by its path,
  through a variable, from a sourced file). A command started later (an
  `echo`, a `cat` of a log) or a sub-agent's reply does not count, so the mark
  cannot be copied into another transcript. That leaves out the caller that
  started the conductor and the repair agent, which may read goldens. Claude Code keeps the main agent at
  `<config>/projects/<folder>/<$CLAUDE_CODE_SESSION_ID>.jsonl` and each
  sub-agent at `<session>/subagents/agent-<id>.jsonl`. The audit searches those,
  or `--transcript <file or folder>` (repeatable), or `$R_TRANSCRIPT` (paths
  split by `:`).
- **Could not audit.** When no transcript holds the newest mark, every
  command above but `R show` and `R begin` refuses, and `R end` ends the step
  as stopped, `golden_audit_failed`. Fix:
  run `R begin --mark` in the conducting agent with its output shown (no
  `2>/dev/null`), then the command again. With no transcript at all (another
  agent CLI, a hosted conductor), nothing is refused: the step ends with
  `golden_audit_skipped` and the audit file says `{"skipped": true, ...}`.
- **A script reads the code, not the words.** A refusal a script acts on
  ends with a line `Reason code: <code>`. The ones an unattended run stops
  for as a safety stop are one list, `SAFETY_REFUSALS` in `refusals.py`:
  `golden_read`, `golden_audit_failed`, `lock_held` (another conductor holds
  the lock) and `lock_unwritable`. `eval.py optimize` exits 1 on each.
- **A sub-agent's calls are its own** and are not audited; its reply is not
  scanned.
- **A golden read voids the session.** The read stays in the transcript, so a
  new run in the same agent is void too. Start again from a fresh session.
- **What it checks**: a tool call that reads (`Read`, a search's path, a shell
  command, an MCP query) naming a place a held-out golden lives: the set's
  `held-out/` folder; `cases.jsonl` while it still holds a held-out golden;
  the history model's `stored_golden` and `stored_verdict` sources;
  and the places `../workflows/concepts.md` lists ("Who reads which golden"),
  and `--show-values`. A shell line is checked one command at a time, split on
  `;`, `&&`, `||` and `|`; only `R`, `record.py` and `eval.py` commands are
  exempt, so `cd held-out` is a read.
- **Text a command only writes is not a read** (changed 2026-12-14). The
  body of a here-document fed to `cat` or `tee`, as in `cat > notes.md
  <<'EOF' ... EOF`, is not checked: that command opens nothing its text
  names. Before, each line of the body was checked as a command, so notes
  that held the sealed folder's name voided a run that had read nothing.
  The body still counts when it is fed to any other command (`python3 -
  <<EOF`, `bash <<EOF`, `sh`, `node`), when the command is piped on, when an
  unquoted body holds `$(` or a backtick, when the file it writes is named
  again in the same command, or when its end line is missing. The command's
  own line is checked as before, and no other rule changed. A file tool is
  still the way to write notes: `echo held-out >> notes.md` counts.
- **What it cannot catch**: a script that reads a golden and prints only
  something derived from it, or a copy of the sealed folder under another
  name. **What it gets wrong**: a code search naming a golden's file or
  column (`grep judge_reason *.py`) counts as a read, and so does any other
  command that names one of those places without opening it.
- **On a remote machine**, run the audit there, in the same turn as `R end`,
  where the session's files are whole.

## One path, one writer

A decision is asked for three ways: `box.py decide`, `R` (`R decide`, `R measure --confirm`,
`R measure --search`) and `eval.py optimize` (which drives R).
All three go one way. Compare makes a Comparison. `boxes/decide.py` (`decide`) applies the instrument's
rule to it: `answer_rule`, `confirm_rule`, `SEARCH_RULE` or `replay_rule`. `boxes/store.py`
(`write_decision`) stores the Decision, and it is the only writer of a `decision` row.
`boxes/chain.py` (`confirm_replay`) is the whole latency path in one function, which `R measure
--confirm` calls.

No caller reads a rule's result its own way. The reason code is `decide.reason_code`. What only a
workflow knows rides in the rule as data: the earlier kept edits the flip trigger reads, and the edits
kept at search that a candidate's answer check also measured. With no Comparison to read, the Decision is
undecided and says what is missing (`decide.without_comparison`). A candidate a person or the conductor
dropped with no rule applied (`R reject`) is a Decision too (`decide.stated`), and it is never a kept one.

`scripts/entry_points_test.py` sends the same evidence through all three entry points and holds the
decision, the reason code and the stored row equal. An entry point that cannot express a case is named
there with why.
