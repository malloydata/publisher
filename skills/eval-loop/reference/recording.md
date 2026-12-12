# Recording

Read `../workflows/concepts.md` first; this file uses its words.


`R` is `python3 <eval-loop>/scripts/record.py`. Every workflow step is an `R`
verb. `R` holds the workflow run, step numbers, roles and links in
`<out>/state.json`, refuses a step out of order, and writes each batch of rows
as a small CSV named for what it holds. It prints one line per CSV: load each
into storage with `R push` (Where the rows go, below). Where loading is slow
(`R begin --origin hosted`), it prints nothing until `R flush`, once a turn,
which merges the batches into few tables and loads them. `R begin` of the
next task in a workflow run ends the step left open.

**Where the rows go.** The set's `eval.toml` says, under `[storage]`, and
once it is set nobody is asked again. When it has no `[storage]` (`R begin`
says so, and `R push` refuses), stop before the first measurement and ask
the person which they want, with one line on each:

- **Local files** (`kind = "local"`): the rows stay on this machine, in the
  `rows/` folder of the the history package package, and a local Publisher serves
  the history app from them. Nothing to set up; nobody else sees them.
- **A loader command** (`kind = "command"`): the rows go to your host's
  storage, where the team's hosted the history package reads them. The person
  gives the `append` and `create` commands their host provides.

Write the answer into `eval.toml` and go on:

    [storage]
    kind = "local"            # dir defaults to <[truth] package_dir>/rows

    [storage]
    kind     = "command"
    database = "<name>"
    append   = "<loader> {database} {table} {parquet} --key {key}"
    create   = "<loader> {database} {name} {csv}"
    exists   = "<the exact text create prints when the table is already there>"

`exists` is optional. With it, a create that fails with that text counts as
loaded by an earlier push; without it, every failed create is a failure, and
`R flush` warns once each flush that `create` is set without `exists`.
`R flush` exits 1 while a table it loads itself still fails, and loads it
again at the next flush.

A host that sets `[storage]` itself (`kind = "manual"` when its own tool
loads what `R flush` prints) is never asked. `python3 record.py --help` and
the comment above `storage()` in `record.py` list every placeholder.

Storage holds two kinds of rows:

- **The set.** Questions (`case`), their goldens with both derivation queries
  (`golden`), a person's review of a golden (`review`), how often each was
  asked in a log sample (`case_ask`), and the set's description (`set_meta`).
  A row is never changed: a change is a new row with a higher revision, and
  readers take the highest revision per question.
- **The set each run measured.** The first time a workflow run measures a
  version of the set, `R` stores it: a `set_version` row (its hash, the
  measurement's `set_sha`, and its questions by split), a `set_member` row
  per question (`case_sha`, `golden_sha`, split, state), and any `case` or
  `golden` row storage lacked. Each answer names the question it answered
  (`case_sha`) and the golden it was scored against (`golden_sha`). A latency
  replay names its workload file's hash (`workload_sha`) instead.
- **What each run did:** ids, verdicts, timings, classes, numbers and
  versions, and the text below, which a person needs to see why an answer
  got its verdict or why a pull request holds what it does. `record.py`'s
  `STORED_TEXT` is the whole list, with each column's length limit; a longer
  value is cut and ends with `[…]`.
  - Per answer: the answerer's final query (4,000 characters), its answer
    (2,000), and the judge's reason as one line (4,000). Also seconds, turns,
    tool calls, cost, and the entities the golden depends on with the ones
    retrieval delivered. Who scored it (`scorer`: `llm` or `code`), and
    every judge vote (`judge_votes`, `judge_agree`).
  - Per set version: one `judge_check` row from `R judge-check`, counts
    only: how many answers were judged again, how many verdicts the judge was
    sure of changed, and how many split.
  - Per measurement: the answerer and judge models, the turn limit and when
    it ended. What it cost is the sum of its answers' `cost_usd`.
  - Per replayed query: its error as one line (1,000), its text (4,000), its fastest repeat (with the
    slowest, its noise band) and how often the workload says it ran.
  - Per hosted replay, the builds the host ran (`host_build`,
    `host_build_unit`, `scripts/host_build_rows.py`): each build run with its
    status, version, times and counts, `overlaps_replay` when it ran while
    the replay did, and each table or index it could not make, with why
    (2,000). A replay cannot see these through the query API: save the
    package's build runs, as your host's setup lists them, as JSON to
    `host_builds.json` in the replay's folder, then record or backfill it.
    No file, no rows: the builds are unknown, not none.
  - Per answer, what it searched for and got back (`scripts/search_rows.py`):
    each MCP call in order with its arguments (16,000) (`tool_call`); each
    search target, kept when nothing came back (`search_target`); each entity
    returned, under the target it came back for, with its source's place in
    the response and its rank in that source (`search_hit`; target 0 is what
    matched no target); and each need of the golden, whether search delivered
    it and, if not, why (`retrieval_need`: `never_asked`, no search of its
    kind was sent; `undecided`, one was and it did not come back). Ranks are
    positions: search sends no score.
  - Per answer, its transcript as the answerer saw it (`message`,
    `scripts/message_rows.py`): one row per block (what it wrote, reasoned,
    called and got back), a long block in pieces of 32,000 characters to
    join in order. Nothing is cut off.
  - Per diagnosed issue (the run's `findings.jsonl`): its cause (`code`, one
    of eval-diagnose's codes, or `OTHER`), what it is about (`subject`: the
    field, term or source), its `kind` (quality or performance), its latest
    `status`, and `issue_key`, which names the same gap in every run: a hash
    of its target, its cause (code and component) and its subject, so two
    gaps of one code about different fields get two goldens.
  - Per keep-rule round: its `result` (kept, dropped or undecided) and
    `reason` (the first rule that failed, or why it is undecided), every rule
    that failed, gains and losses, each question's tallies, and `--explain`
    (2,000) (`decision`, `decision_question`). A candidate's outcome events
    say the same three words with the reason (`candidate_event`).
  - Per candidate: `R candidate`'s `--title` (200) and `--what` (2,000).
    Write `--what` for the person who reviews the pull request: what the
    edit is and why, with no golden value in it.
  - Per candidate, its change to the model's files (`model_edit`), when
    eval.toml's `[model] repo` is in a git repository. `R candidate` notes
    the commit and branch the edit starts from. `R decide`, `R predict` and
    `R reject` store the unified diff of the model's files from there: to
    the new commit when the edit is committed, else the working tree's, with
    no commit. The set's own folder is left out. At most 200,000 bytes of the
    diff are kept, cut at a line and marked `truncated`; the file and line
    counts are for the whole diff. `R pr` adds the pull request. The history
    app shows it on the candidate's page, added lines in green and removed
    in red.
  - Per step: a label R writes ("Baseline, run a of check 1"). A command's
    label is its name, never its arguments or output.

  Nothing else an agent wrote is stored: no diagnosis prose,
  no rejection note. An answer that passed states its golden, and a judge's
  reason can quote one, so these rows are as private as the goldens. They
  hold every split's answers, so you do not read them: not the `answer` CSVs
  in `<out>`, and not the history package's `answers` source
  (`../workflows/concepts.md`, "Who reads which golden").

**A caveat on a run.** When a reader must know something about a run
before trusting it, say it with `R begin --caveat "..."`, or `R caveat
--text "..."` while the run is open. For example: the flaw this run fixes
was planted on purpose for a demo. The history app shows it on the run's
page, on each of its candidates' pages, and beside their marks on the
charts. Write it in plain words, and never put a golden in it.

**A change stored by hand.** `R model-edit` stores one change from the
model repo (`--base` to `--commit`) or from a diff file (`--diff`). Use it
for a candidate recorded before R stored changes (`--candidate <id>`), or
for a change the run did not make that a reader must see, such as a flaw
planted for a demo (`--planted --id <name>`, with the run's caveat). A
candidate that undoes it names it with `--undoes <name>`, and its page then
shows that change beside its own.

**Blanking stored text.** `R redact --target T --qid Q` (or `--run R`)
stores those answers again with their text blank (the final query, the
answer, the judge's reason and the model gaps) under the same goldens, so a load
replaces the stored rows; verdicts and numbers stay. It reads local storage
by itself; with a loader command, pass `--rows` with the rows to blank.

**Storing older runs again.** `R backfill --target T` stores each of the
target's replays and quality runs again from its run folder, for the columns
and tables added since it was recorded (`timing`'s path-report columns,
`timing_call`, and host builds from a `host_builds.json`; a quality run's search tables, scored against the set's cases
as they are now, and its transcripts). Each keeps its workflow run and its goldens, so a load
replaces the stored rows. A run whose folder is not on this machine is named
and left as it was. An answer `R redact` blanked keeps its text blank: the
run folder still holds it, and backfill does not put it back. It
reads local storage and the set's `runs/` by itself; otherwise pass `--rows`
and `--runs`.

**A person corrects a verdict** with `R override --run R --qid Q --outcome
pass|fail --reviewer P --why "..."`. Only the person runs it, after reading
the answer and its golden in the app; you never do. The judge's row stays, and
the history reads the person's outcome, with `scorer` read as `person`. Each
workflow row names the skills commit it ran with (`harness_commit`, and
`harness_dirty` when the skills differed from it), so a run can be run again.

**Who sees a golden.** The history app shows goldens to the person: a
question's page and an answer's page show the golden's value (or, for a
question the data cannot answer, the refusal that is right), its canonical
and verify queries and each revision. The app is for the people optimizing,
and only modelers can read the history package. You are not one of its readers:
it holds the holdout and test goldens beside the dev ones, so the scripts never
print a golden to you, and you never query the sources that hold one. You
read the dev goldens in the set's working copy.

**Ending a step early.** When a step cannot go on, end it with why:
`R end --status stopped --reason <code>` (or `--status skipped`). The code
is one short lowercase word group, stored in the step's `reason` column and
shown in the app in words ("stopped: the logs could not be read"). Use one
of these when it fits: `logs_unreadable`, `no_questions`, `budget_reached`,
`turn_limit`, `refused`, `check_invalid`, `nothing_to_do`, `blocked`. Any
other `lowercase_code` of at most 40 characters is stored too. A sentence is
refused: put it in your reply. A command `R` runs stores its own exit
(`exit N`). A step that is never ended shows in the app as "no end
recorded", which tells the person nothing: always end it.

Only the history package's model may read these tables, and only modelers can read
the history package. The target's own model never names a stored table, and is
the only model package served to an answerer: `R measure` refuses otherwise.
Your notes on a candidate (why it was dropped, what you learned) go in
`<out>/notes/`, and into the pull request.

**Going on from another machine.** `R begin --resume <W> --rows <folder>`
rebuilds the run's state from its own stored rows: its steps, checks,
measurements, candidates and their events, and the goldens it repaired or held.
The folder is R's out folder, a local store's rows folder, or one
`<table>.jsonl` per table that you save from the history package's history model:
`R begin --resume <W> --print-queries` prints the query for each. A resume
that finds no row of the run refuses, rather than start over and write over
them. A resumed run's batch names carry a tag of their own, so none repeats a
name an earlier machine loaded.

A check whose run folders are gone is compared from the stored answer rows in
that folder. Resume also rebuilds each check's selection from its measurement
rows (a focus run, a confirm check), and the questions run a answered come back
from its folder or its stored answer rows, so run b answers the same ones. One
that cannot be finished is dropped with `R check --abandon`.

A measurement that must not count (it ended incomplete, or measured the
wrong thing) is voided with `R void --run <run_id> --why "<text>"`. It adds a
`measurement_void` row with the reason and changes no older row. `R void`
refuses a run of the open check: `R check --abandon` drops that whole check
instead. It also refuses a run the next decision reads (the base's runs, the
open candidate's check, or an undecided confirm check and the baseline it
compares with): decide or `R reject` the candidate first, or
measure the model again as a new check. A voided rerun of the open candidate
leaves its round, so `R measure --rerun` runs it again under the same label
with a `-2` suffix (`-3` the time after), so no run id is used twice. A step
that went wrong is voided with `R void --step <n> --why "<text>"`: it adds a
`voided` row for that step and changes no older row. The open step is
refused; `R end` it first. Never redo a run by hand under the label it
already had, and never edit `state.json` to void one.

`python3 record.py --help` lists every verb and flag.

**The golden audit.** `R end` and `R decide` run `scripts/golden_audit.py` over the
conductor's own transcript since the run began, and write what it found to
`<out>/audit/<workflow>.json`. It looks for a read of a holdout or test golden:
the conductor may read the dev goldens. A hit writes an `undecided` event with
the reason `golden_read` for each candidate of the run, which voids it; `R decide` then refuses. `R end` refuses
too (exit 1) and ends the step as stopped with reason `golden_read`, so a run
with no candidate, such as a measurement, still records the golden read.

- **Whose transcript.** Only the conductor's: the agent that ran `R begin`.
  Every `R begin` prints a mark as its last line (`# key audit mark
  ka-<hex>`) and keeps it in the run's state. The audit reads the transcript
  where an `R` command the agent ran itself got the newest mark back. That
  leaves out two transcripts that may hold keys legitimately: the caller
  that started the conductor (it may have written the set), and the repair
  agent, which reads keys by design. Each is a transcript of its own.
  Claude Code keeps the main agent at
  `<config>/projects/<folder>/<$CLAUDE_CODE_SESSION_ID>.jsonl` and each
  sub-agent at `<session>/subagents/agent-<id>.jsonl`. The audit searches
  those files, or `--transcript <file or folder>` (repeatable), or
  `$R_TRANSCRIPT` (paths split by `:`).
- **Could not audit.** When no transcript searched holds the newest mark,
  `R decide` refuses and decides nothing, and `R end` refuses and ends the
  step as stopped with reason `golden_audit_failed`. It never audits another
  agent's transcript instead. Fix: run `R begin --mark` in the agent
  conducting the run, with its output shown (no `2>/dev/null`), then run the
  command again. With no transcript at all (no Claude Code session and no
  `--transcript`, as under another agent CLI or a hosted conductor), `R`
  refuses nothing: it prints that the run was not audited, ends the step
  with reason `golden_audit_skipped` when no other reason was given, and
  writes `{"skipped": true, "why": ...}` to the audit file.
- **A sub-agent's calls are its own.** A sub-agent's tool calls are not
  audited, the repair agent's included, and what it replies is not scanned.
  The repair agent's reply must not carry a held-out golden; that is its rule,
  and nothing checks it.
- **A golden read voids the session, not only the run.** The read stays in the
  conductor's transcript, so a new run in the same agent is void too. Start
  again from a fresh session that has never read a held-out golden.
- **What it checks.** One thing: a call to a tool that reads (`Read`, a
  search's path, a shell command, an MCP query) naming a place a held-out
  golden lives. That is the set's sealed folder, `held-out/`, where `pull_set.py`
  and `R begin` keep the holdout and test goldens and their derivation records;
  the set's `cases.jsonl`, only while it still holds a held-out golden (a set
  that was never sealed); and the places that hold every split's keys
  together, as `../workflows/concepts.md` lists them (`as-received/`,
  `new_cases.jsonl`, `judge-regressions.jsonl`, a run's `artifacts/` and
  `events.jsonl`, the stored `golden` and `answer` rows, the `answer_text`
  and `judge_reason` columns, the history package's `goldens` and
  `golden_history` sources), and `--show-values`. Reading the working copy's
  dev goldens, the truth model or the target model is not a hit. What the
  conductor receives is not scanned: a brief that lists the same columns as
  a golden's rubric is not a read.
- **What it cannot catch.** A command that reads the sealed folder without
  naming it, such as a recursive search of the whole set folder; a script
  that reads a golden and prints only something derived from it. On a laptop
  the conductor and the scripts run as one user, so the seal is a separate
  folder plus this check, not a file permission.
- **A shell line is split.** A shell command is checked one command at a
  time, split on `;`, `&&`, `||` and `|`. Only the `R`, `record.py` and
  `eval.py` commands among them are exempt, so `R status && cat
  held-out/cases.jsonl` is a read, and so is `cd held-out`.
- **What it gets wrong.** A shell command that names a key's file or column
  while searching code (`grep judge_reason *.py`) counts as a read.
- **Where the conductor runs on a remote machine**, a copy of the transcript
  kept elsewhere may be cut short, so the audit runs on that machine, in the
  same turn as `R end`, where the session's own files are whole.

