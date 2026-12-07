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
  `rows/` folder of the `<target>-opt` package, and a local Publisher serves
  the history app from them. Nothing to set up; nobody else sees them.
- **A loader command** (`kind = "command"`): the rows go to your host's
  storage, where the team's hosted `<target>-opt` reads them. The person
  gives the `append` and `create` commands their host provides.

Write the answer into `eval.toml` and go on:

    [storage]
    kind = "local"            # dir defaults to <[truth] package_dir>/rows

    [storage]
    kind     = "command"
    database = "<name>"
    append   = "<loader> {database} {table} {parquet} --key {key}"
    create   = "<loader> {database} {name} {csv}"

A host that sets `[storage]` itself (`kind = "manual"` when its own tool
loads what `R flush` prints) is never asked. `python3 record.py --help` and
the comment above `storage()` in `record.py` list every placeholder.

Storage holds two kinds of rows:

- **The set.** Questions (`case`), their goldens with both derivation queries
  (`golden`), a person's review of a golden (`review`), how often each was
  asked in a log sample (`case_ask`), and the set's description (`set_meta`).
  A row is never changed: a change is a new row with a higher revision, and
  readers take the highest revision per question.
- **What each run did:** ids, verdicts, timings, classes, numbers and
  versions, and the text below, which a person needs to see why an answer
  got its verdict or why a pull request holds what it does. `record.py`'s
  `STORED_TEXT` is the whole list, with each column's length limit; a longer
  value is cut and ends with `[…]`.
  - Per answer: the answerer's final query (4,000 characters), its answer
    (2,000), and the judge's reason as one line (300). Also seconds, turns,
    tool calls, cost, and the entities the golden depends on with the ones
    retrieval delivered. Who scored it (`scorer`: `llm` or `code`), and
    every judge vote (`judge_votes`, `judge_agree`).
  - Per set version: one `judge_check` row from `R judge-check`, counts
    only: how many answers were judged again, how many verdicts the judge was
    sure of changed, and how many split.
  - Per measurement: the answerer and judge models, the turn limit, when it
    ended and what it cost.
  - Per replayed query: its text (4,000), its fastest repeat (with the
    slowest, its noise band) and how often the workload says it ran.
  - Per candidate: `R candidate`'s `--title` (200) and `--what` (2,000).
    Write `--what` for the person who reviews the pull request: what the
    edit is and why, with no golden value in it.
  - Per step: a label R writes ("Baseline, run a of check 1"). A command's
    label is its name, never its arguments or output.

  Nothing else an agent wrote is stored: no transcript, no diagnosis prose,
  no rejection note. An answer that passed states its golden, and a judge's
  reason can quote one, so these rows are as private as the goldens. You do
  not read them: not the `answer` CSVs in `<out>`, and not `-opt`'s
  `answers` source (the blind rule).

**Who sees a golden.** The history app shows goldens to the person: a
question's page and an answer's page show the key's value (or, for a
question the data cannot answer, the refusal that is right), its canonical
and verify queries and each revision. The app is for the people optimizing,
and only modelers can read `<target>-opt`. You are not one of its readers:
the scripts never print a golden to you, and you never query the sources
that hold one.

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

Only `<target>-opt`'s model may read these tables, and only modelers can read
`<target>-opt`. The target's own model never names a stored table, and is
the only model package served to an answerer: `R measure` refuses otherwise.
Your notes on a candidate (why it was rejected, what you learned) go in
`<out>/notes/`, and into the pull request.

A check whose run folders are on a machine that is gone is compared from the
stored answer rows (`R begin --resume ... --rows`). Resume also rebuilds
each check's selection: a run's name marks a focus run or a confirm check,
and the questions run a answered come back from its folder or its stored
answer rows, so run b answers the same ones. One that cannot be finished is
dropped with `R check --abandon`.

`python3 record.py --help` lists every verb and flag.

**The key audit.** `R end` and `R decide` run `scripts/key_audit.py` over the
transcripts of the run since it began, and write what it found to
`<out>/audit/<workflow>.json`. A strong hit writes a `key_read` event for each
candidate of the run, which voids it; `R decide` then refuses.

- **Which transcripts.** `--transcript <file or folder>` (repeatable), else
  `$R_TRANSCRIPT` (paths split by `:`), else the running Claude Code session's
  own: `<config>/projects/<folder>/<$CLAUDE_CODE_SESSION_ID>.jsonl`, with its
  sub-agents under `<session>/subagents/` and long tool results under
  `<session>/tool-results/`. With none, `R` says so and audits nothing.
- **What it checks.** Inputs: a call to a tool that reads (`Read`, a search's
  path, a shell command, an MCP query) naming a place a key lives, as the
  blind rule lists them, or the stored `golden`, `answer` and `answer_text` or
  `judge_reason` columns. Content: a key's query, verify query, rubric,
  agreement note or text value, in anything the agent received. A key's
  numbers count only as weak hits, which void nothing: a correct query
  result holds the same number.
- **What it cannot catch.** A script that reads a key and prints only
  something derived from it; a key that is only numbers; text an agent was
  told to paraphrase.
- **What it gets wrong.** A shell command that names a key's file or column
  while searching code (`grep judge_reason *.py`) counts as a read.
- **On a hosted agent computer**, the chat keeps a copy of the transcript
  only up to 50 MiB, so the audit runs on the box, in the same turn as
  `R end`, where the session's own file is whole.

