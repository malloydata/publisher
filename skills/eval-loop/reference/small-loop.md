# Conducting a Run

One script, `scripts/loop.py`, and three commands. It improves answers, or the speed of the queries people run.

```bash
python3 loop.py next   --loop DIR          # do the next step, or say what is wanted from you
python3 loop.py submit --loop DIR FILE     # hand in what `next` asked for
python3 loop.py status --loop DIR          # where the run stands
```

Run `next` until it prints a task or says the run is over. When it is over, stop: another `next` starts a new run.

One round of answers takes several calls of `next`: one for each try, then the judging, the comparison and the
decision. A step can take 20 minutes. If your shell stops a command sooner, start `next` in the background with its output in a
file, and wait for it to end. If one is cut short, run `next` again. Answers and verdicts are saved in groups
as they end, and only those not saved yet are done again. "Another `loop.py` is at work" means the last one has not
ended yet.

To take over a run that someone else left half finished, run `status`, then `next`.

## What it does without you

It answers every question three times, judges each answer against its golden, sends searches, compares, decides, and
puts a dropped edit back. The judge is told `reference/judge.md` and nothing else. Do not put files back yourself
after a decision, and do not touch the model while `next` runs.

## What is yours

**Diagnose** (`diagnose.md`). `next` lists each question that is not right on every try, with the judge's reason, the golden, what
the agent searched for and what search returned. Find why. Hand in one finding for each question: the cause, who owns
the fix, and the evidence you saw. After a kept edit you are asked again, for the questions that are still not right.
A question that was wrong on a try in the last few runs of the same set, or on an earlier model of this one, is listed
too, though it may be right now. The most often wrong comes first.

- Read the model's files. `next` names the folder, and the names a query needs.
- Run queries to see what the data says. Use the Publisher's `execute_query` tool when you have it. If not, send the
  same query over REST:
  `curl -s -X POST PUBLISHER/api/v0/environments/ENV/packages/PACKAGE/models/MODEL_PATH/query -H 'content-type: application/json' -d '{"query": "run: ...", "compactJson": true}'`
- The agent owns a miss only when search did return the needed fields and it used another. `submit` refuses that finding
  when one of them did not come back: then say why it did not.
- `next` says of each needed field that did not come back whether it was `NEVER-ASKED` (no search of the try asked for what it means) or
  `NOT-RETURNED` (one did, and search did not return it). The judge says which, on right answers as well as wrong ones, and `next` and `status` count
  the two apart. The kind of target does not settle it: a search for some other dimension did not ask for this one.
  `NOT-RETURNED` is mended in the model. `NEVER-ASKED` is mended in the search guidance the agents read, not in the model (`diagnose.md`).
- For each try `next` says whether its last query used the measures of the golden's query, or which it did not use. It
  changes no verdict. It is listed for right answers too, and then no finding is asked for. When search had returned the
  measure, look at its name and its description. When it had not, and a search asked for it, the search stage works on it.
- "Not defined in the model: custom query logic" names what the golden's query has to work out itself. That is where the
  model may lack something. The question still counts in the search stage, on the plain fields the query reads.

**Propose** (`improve.md`). Make one small edit to the model, save it, and submit its title and the questions it aims at. The
script reads the change from the files. `submit` also checks that the model compiles, and refuses it with the error
if it does not. Before the first edit, read the Malloy guides `malloy-gotchas-modeling` and
`malloy-document` (as skills, or with the Publisher's `get_skill` tool).

A description is enough when the model has a field that gives the answer, and the agents did not find it or read it
wrongly. It is not enough when no field holds the rule, so that each agent writes the filter, the ratio or the grain by
itself from a sentence, or when agents that were sent the sentence still answered wrongly. Then add a new field or
measure that holds the rule, with a description, on the source the agents use. Do not change what a field gives when others
may use it and a new one will do. Change it only when its own definition is wrong.

What belongs in the model and what in the query is in the `malloy-model` skill, `reference/analysis-to-model.md`. Never
add a measure for a filter value that a question names. When a new field takes the place of logic that a golden's query
writes itself, hand in the shorter query with the edit: `"queries": {"QUESTION": "run: ..."}`. The script takes it when it
gives the approved value and writes less logic itself, and reads the fields search has to find from it for the rest of the run. The set is not
changed. The end of the run lists these queries for a person.

`submit` runs the query of every golden on your edit. An edit that moves one away from its approved value is refused. One
that brings a query back to its value is not.

Write a description longer than one line as one block: `#|(doc)`, the text on its own lines, then `|#`. When you edit a
description that is stacked `#(doc)` lines, rewrite it as a block in the same edit, and leave those you do not edit alone.

Do not commit. The script compares the files with the last commit, so an edit that was committed looks like no edit
at all. The kept edits stay in the files, uncommitted, and a person commits them after the run.

There are two stages. Each goes on while questions are left to fix, and ends after three edits in a row that were not
kept. It keeps at most as many edits as there are working questions, so it always ends:

1. *Search.* Can an agent find the fields that the golden's query reads? No agent runs. The searches the agents sent
   are sent again on your edit, so this stage can mend `NOT-RETURNED` only. It works on every question with such a field, answered right or wrong, whatever else the try lacked. The
   score of a question is how many of the needed fields came back, counted on each try, and a field that was `NEVER-ASKED` is in no count, also when it
   had come back unasked before the edit. `next` lists those apart: they go to a person, or to an edit of the package's own guidance in the answer stage. An edit is kept when more questions gain than lose.
2. *Answers.* Every question is answered again three times, first with all the kept search edits together. Finding more is a gain by itself, so they stay when the
   answers stayed the same. They are taken out, all of them, only when the answers got worse: more working questions lost than gained, or a
   held-out question lost. A field that the agents' own searches now miss is named in the reason, and takes nothing out. After that each edit is tested on answers, and has to gain.
   An agent that ran a query and ends its turn without printing it, on any model and any question, is asked once for its
   final answer, with no tools. What it says then stands. `status` says how many had to be asked.

An edit the search stage dropped may be handed in once more in the answer stage: a better description can change an
answer without changing a search. Save it again and submit it, with no `next` in between, since `next` puts it back.

A dropped edit leaves its question open: `next` lists it again, for another edit, until the stage ends.

An answer edit is kept when all of these hold. A question gains or loses when two or more of its three tries change.

- Half or more of the questions it aims at gained. One that was wrong on only one try cannot gain in three, so
  it is not counted beside one that can. So aim at what the edit is meant to fix, and at nothing else.
- More questions gained than lost, and right tries rose by two or more in all.
- No held-out question was lost.

A question that slipped is asked again before the edit is decided. One wrong answer more than before is often bad
luck, so it neither drops an edit nor lets it pass until it is checked. When the edit would be kept if every slip were
bad luck, `next` asks each question that slipped three more times, one try a call. All three right: it was bad luck, and the slip is not counted, not in the total either. One wrong: the question got worse, so a
held-out one drops the edit and a working one counts as lost. A held-out question slips when it has fewer right tries
than its best on any model this run has kept. The extra tries settle that edit only: a model's score is its first three
tries. You are told that a held-out question got worse, never which. Do not go looking for it: make a narrower edit.

A question that is only sometimes wrong is a failure too. Aim an edit at it alone, or with others like it. Three tries
cannot show that it is mended, so it gets nine on the model before, counting those of recent runs on that same model, and nine
with the edit. The edit gains it when all nine are right and three or more of the nine before were wrong. Then right
tries in all need only not fall. When it was wrong less often than that before and is never wrong now, a person decides.
An edit whose agents were sent nothing it wrote gains nothing this way.

When an edit gains what it aims at, and all that stands against it is a slip on a question that was already wrong at
times before, a person decides that too. Mend that question next. Once that edit is kept, hand the first in again.

The reason of a decision may say that what the edit wrote **did not come back** to the agents of a question it aims at.
Then the edit was not tested there, and writing it better in the same place will not help. Put the rule on a field those
agents do get back. The reason names some.

**An answer edit must not undo what search found.** When every needed field came back on every try of a question before the edit, and with it one is
`NOT-RETURNED`, the question has lost a field. One try is asked again three more times, as above. When it holds, an edit that the answers
would keep waits for a person instead. A field that is `NEVER-ASKED`, or whose cause is not known, holds nothing back. The reason names the question and the field.

An edit that is not kept is taken out of the files. That is so when it is dropped, and also when it *waits*: the
result rests on a golden the judge doubts, or on too few verdicts, and a person has to look. Its text is saved. When a later kept edit makes the
same change, or mends questions that were wrong on two or more tries, it is not needed any more, and the end summary lists it so.

**To use an edit that waits,** a person follows the steps that the end summary and `status` print: commit the kept edits first, then put this
edit in and commit it on its own, then run `next --kind measure_quality`. If the answers are not better, they undo that one commit, and the kept edits
stay. To leave it out they do nothing. `reporting.md` has the rest.

When no edit can help in a stage, submit `{"no_edit": "why"}`. It ends that stage. When
only some questions cannot be helped, because a meaning is not stated, submit `needs_person` for those. It does not count as an edit.

One mistake can hide another. An edit that is right gains nothing while a second mistake still spoils the same answer.
Mend the second one first. Once that edit is kept, hand the first in again as a new answer edit.

## Working on speed

```bash
python3 loop.py next --loop DIR --kind improve_latency
```

This starts a run about speed. After that, plain `next` goes on with it. It times the queries run most often
and, where the log holds times, the slowest, three times each, and works out what a stored table would save. **Nothing is built to try a table.** What a table
would do is a prediction until it is published.

**Where the tables are kept is a person's choice, made before any table is proposed.** `store` under `[speed]` is
`"warehouse"` or `"managed"`. There is no default, and neither is the better one: they differ, and the person who
owns the data decides. Without `store` no `improve_latency` run starts, and `next` says what differs. A `measure_latency` run still times the
queries then: it proposes no table, and ends with the same choice. Pass that on as it is, and do not
choose for them.

| | `store = "warehouse"` | `store = "managed"` |
|---|---|---|
| The tables | built in the source's own database, by `#(materialize)` and `#(rollup)` | copies in a managed database beside the server, by `#(extract)` |
| Access to the warehouse | its connection writes there | it is only read |
| A query the table cannot answer, or whose table is not built or too old | is answered live | fails: a copy is never answered live |
| Where the data is | it stays in the warehouse | the copied data leaves it |
| What can be kept | a rollup of measures, a copy of a source, the result of a view or a named query | the result of a view or a named query, or a source written as a query. No rollup |
| `store_in` | the dataset, where a table needs one | the name of the managed connection |
| `fresh_for` | not read | how old a copy may get, such as `"7d"`. Past twice that, its queries fail |

The rules of each annotation are the `malloy-materialization` skill's: its `SKILL.md` for `#(materialize)` and
`#(rollup)`, and its `reference/extract.md` for `#(extract)`. Read the one for the place that was chosen before you
write a line. This page repeats none of them.

**What the tables are for is a person's choice too.** `goal` under `[speed]` is `"faster"`, which is what a run does when
nothing is set, or `"cost"`: the tables that together make a day of these queries cost least, their builds and storage counted.
With `"cost"` the list is ordered by what each table saves, the set `next` recommends is the cheapest one, and a table is kept when a
day costs less with it, measured. It may make a query slower: `next` names each such query, so say so to the person. Other
rows or a query that fails still send it back. The second run keeps the goal the tables were picked for.

`next` shows a day's cost now and with each table, in its parts, and whether the table's reads pay for its builds. The prices are
at the top of `loop.toml`, and `scripts/loop_speed.py` lists them. On BigQuery the list price is used when none is set, and
`next` says so. On any other warehouse with no price it shows the data read or the time worked, and no dollars. A warehouse billed
by the time it runs gives a range: low when it already runs for others, high when it runs these queries only. No figure is
a bill. Pass on what `next` says is not counted. Do not choose a goal or a price yourself.

1. **Pick.** `next` lists a few tables: the queries each would answer, the time now and predicted, its size, what a
   build reads, and how often it is built. The same queries give the same list. A table that is not predicted to help
   is listed too, and says so. A query is predicted, and counted, only when the table is sure to answer it. One that
   `may` be answered is named apart: only the build can tell. One that your draft's server would not build is left out, with the server's reason: `next` tries each on a copy
   of the model, and builds nothing. Only a table that needs nothing but its own lines is listed. When a
   query could be helped only by a change to the model, `next` says so after the list, with no predicted time: a rollup
   answers only the source it is written on, and no view that reads a given in its own text. Tell the person. It is
   nothing to pick, and you do not make that change here. Every time shown is the median of the query's timed calls, and each query is shown with
   the model file it runs on: name that file, not another. It also names the slowest queries that no table helps.
   After the list `next` recommends a set of tables to take together, with what the set is predicted to do as a whole.
   A table is in the set only when it makes a query faster by more than that query's own times spread, and no table
   of the set is one the others make needless. The set's prediction counts the same gains and no other. A table with
   a query of which `next` cannot tell whether it would still run is not in the set, and is named. Each table listed
   helps by itself and needs no other, so any part of the set can be taken. A person takes the set, some of the
   numbers, or none. The choice is never yours. Show them the list and the set, and submit what they said:
   `{"pick": [1, 3], "picked_by": "who", "reason": "what they said"}`, with `"pick": []` for none. One publish adds
   every table picked. A script that stands in for a person adds `"decided_by": "script"`.
2. **Draft.** Write each picked table into the model, and nothing else: `#(materialize)` directly before the
   source, view or query, or `#(rollup) grain=[...]` directly before each measure, with the grain and the measures the
   list names. In managed storage it is one line, `#(extract) into="..." freshness.window="..."`, directly before the
   view, the named query, or the source written as a query. `next` prints the whole line of each table, with a `name=` when a dataset is set. Write it so, with no other key. The `malloy-materialization`
   skill has the syntax. Save, and submit one line on what you wrote. **Do not commit it first**: the
   script reads what changed since the last commit. `submit` checks that the draft is the published model with
   exactly those lines added, that it compiles, and that the server would build each table that was picked. Any other
   change is refused, and the line is named: a filter, a doc, a comment, or `publisher.json`, whose version the person raises. It says so when something could not be checked. Pass that on to the person.
   If a table cannot be written so that the server builds it, take what you wrote out again and ask the person for
   another pick. While its lines are in the files no other pick is taken. Submit it as the first one: the new list takes the place of the first, and `"pick": []` ends the run.
3. **Publish.** Stop there: this is a person's to do, and the run waits, for days if it must. They commit the draft,
   raise `version` in `publisher.json`, publish that as a new version beside the old one, and have its tables built.
   On a Publisher they run themselves, PUBLISHER, ENV and PACKAGE being those of `[speed]`:

   ```bash
   P=PUBLISHER/api/v0/environments/ENV/packages
   curl -s -X POST $P -H 'content-type: application/json' -d '{"name": "PACKAGE", "location": "/path/to/the/model"}'
   curl -s -X POST $P/PACKAGE/materializations -H 'content-type: application/json' -d '{}'    # builds its tables
   curl -s $P/PACKAGE/status       # built when "manifestBindingStatus" is "bound"
   ```

   Publishing needs a higher `version` than the last one, and the build takes a moment: wait for `bound` before `next`.
   Until then `next` says what is missing. A copy in managed storage is built by the same command, and the status
   names it under `serveVerdicts`: built when its `verdict` is `serves`. Until then every query on it fails.

   The built-in `duckdb` keeps stored tables in memory. After a server restart, run the materializations command
   again, wait until `GET $P/PACKAGE/materializations/ID`, with the id it returned, says `MANIFEST_FILE_READY`, then
   run `next`. Until then no query uses the table, and the reason a query gives is `NOT_BUILT`, although the package
   status still says `bound`.
4. **Measure.** After that, `next` starts a second run. It times the same queries on the version before the publish
   and on the new one, in turns, so a busy hour slows both. One timing serves all the picked tables, and
   `next` says for each table: keep it or go back. The old version has to stay published until this is done.

With the goal `"faster"`, a table is kept when a query it answers got clearly faster, no query got slower,
and every row is the same. The last digits of a decimal number may differ, by up to a billionth of its value: a table
adds the same numbers in another order. Whole numbers, text,
dates and the number of rows have to be equal, and so does the order when the query sets one. A query
that timed out before and has an answer now is a reason to keep the table, but what it saves was not measured. Each picked table gets the credit for the queries it answered, and none for a query that another
picked table answered or one that was there before. An older server does not say which stored view answered. The credit
then goes to the table whose view or named query the query calls by name. When that settles nothing, as for two rollups
it does not name, the query is a gain for neither and, if it got slower, counts against both. Such
tables are published one at a time.
One round of three calls on each version settles nothing, since a server can be slow or quick for a minute. A query that looks
slower, or that a table seems to make faster, is timed again on both, in turns. If the two rounds disagree a third
is timed, and two of three decide. A gain also counts when every time with the table is under every time
without it. If nothing settles it, the table waits for a person, with the times in the reason.
A slower query that no picked table answered drops no table, since the publish does not change how it runs: the tables wait for a person. Go back is for a
query that fails, returns other rows or got slower, and for a table that makes no query faster. A query that fails on both versions blocks nothing. The reason counts it with the
others whose rows could not be compared. When rows differed and could not be read again to settle it, the table
waits for a person. A query can go on without the table: `status` names each one that was predicted to use it
and did not, with the server's reason. When no timing can settle it, such as a query whose rows change from one call to
the next, a person may settle it: submit `{"keep": "what they said", "picked_by": "who"}`, or the same with
`"reject"`. A table that changed rows cannot be kept, nor, with the goal `"faster"`, one that made a query it answered slower. If the data was loaded after the
table was built, its rows can differ for that reason alone: have it built again, then offer it in a new run.

If it says keep, two things are a person's. The old version can be retired. The
table is not built again by itself: after each data load they run the build of step 3 again, or give the package a schedule.

If it says go back for a table, `next` prints that table's line. Take it out of the model by hand, and have a person
publish that as a new version. The tables it says to keep stay. No script does it.

`next --kind measure_latency` times the queries, works out the same tables and saves them as proposals, then ends. It
names the recommended set and what it is predicted to do, or says that no table clearly helps. Nobody is asked to pick, nothing is written in the model, and nothing is built. To act on a proposal,
start an `improve_latency` run: it times the queries again and lists the tables for a person.
When the tables cannot be worked out, the run keeps the times and ends with the reason. If a server only did not answer,
it stops first, and one more `next` tries again. While an older run waits for a person, no measuring run starts.

**Checking the costs against BigQuery's own log.** On BigQuery, compare what the timed calls said they read with what was billed:

```bash
python3 <eval-loop>/scripts/reconcile_jobs.py --loop DIR --run ID [--region us] [--project PROJECT]
```

It needs the `bq` command and the right to read the project's job log. It only reads, and reading the log is itself a small query.
It says how many calls it matched to a job and how, how far apart the two counts are, and which calls and jobs it could not match.
It reads the calls from `calls-ID.jsonl` beside `loop.toml`, on the computer that timed them.

**Short turns.** Timing and proposing may each take several calls of `next`. A query goes on from its saved calls, and the
answers the proposal needs are kept in `asked-RUN.json` beside `loop.toml`. That file is on this computer only: on another
one, every query is sent once more. A query over the time limit, or cut off by the server, is listed with the time it took
"at least". That is a limit, not a measured time: say "at least" when you pass it on. When it makes the ranking
uncertain, `next` names the other table that may save more: pass on both. When the served model changes while the tables
are worked out, the run ends as failed. Start a new one.

**Where the queries go.** A server that builds no tables cannot show what a table does. The `[speed]` part of
`loop.toml` names the place every query is sent, when it is not the server your draft is on. It has to serve published
versions. Your draft's server is asked one thing only: which tables it would build.
`scripts/loop_speed.py` lists what `[speed]` holds.
With `store = "warehouse"`, on a warehouse where a table needs a dataset, such as BigQuery, `store_in` names one that the connection may write to.
Without it `next` names the tables that would help and their predicted times, which no server has checked, and offers none.
Tell the person that, and that they have to name a dataset. When they set `store`, `store_in` and `fresh_for` somewhere else than in `loop.toml`,
`store_is_set` says where, and `next` repeats it. Do not choose any of them yourself.

With `store = "managed"`, `next` offers only what one line can keep. A source written on a table, a query that calls
no view, and a source joined with another are named after the list with the reason, as a change for a person. A copy is never answered live, so the result of a view or a named query is offered only when none of
the timed queries is known to fail under its copy. A call is taken to be answered, `run: s -> v` or `run: q`, as it is,
with a `limit:` or with later stages (`-> { ... }`), on the view's own source, on the model file that declares it or one that imports that
whole file. Three shapes are known to be refused: a call on a file that imports only some names
(`import { a } from "m.malloy"`), a call through a source that extends the view's own, and a nest. A view with such a
query is named after the list with the query and the change that would mend it, such as importing the whole file. So
is one that the model names again: the server refuses a whole version in which another view refines
or nests a copied one. Of any other query that names it, such as one that adds a `where:`, or a `limit:` to a view with its own, `next` cannot tell: the table is offered, the query is
named, and nothing says that none would fail. This is read from the model's text: the server says so only once a version with the line is loaded. If a query is refused after the publish all the same, the second run says
go back. A predicted time there is what a small copy took when it was measured, and `next` says where. The first read of a copy after a build or a server start takes longer, and `next` gives that time apart.
A copy of over a million rows gets no predicted time. A draft server with no managed database cannot check the line:
`next` and `submit` say so, and the server that builds it has the last word. The queries come from one file, the one
`scripts/workload_from_logs.py` writes, or one you write: a JSON object on each line,
`{"query": "run: orders -> by_day", "count": 120, "loggedMs": 850}`, where `count` is how often it runs in a day and `loggedMs`
how long it took in the log. The run takes the one run most, then the slowest, and so on in turns, up to `top`, and `next` says why it took each.
With no `loggedMs` it takes those run most.

**Take the log from before the loop's runs.** The loop sends its own queries to the same server: it times queries, and it runs
goldens and the agents' queries. `workload_from_logs.py` leaves out and counts the queries that carry the loop's own text: the timed
ones with its always-true filter, and its row counts. The others look like anybody's, so a log that covers a run counts them as people's.

The loop itself reads no log of the questions people asked: a host that keeps them brings its own reader, and its questions become a set as `import.md` says.

**Queries whose givens have no value in the log.** A log may keep the names of a query's givens and not their values. Such a line
holds `givenKeys`, the names it still needs. A person sets the values to time with under `[speed]`, such as
`givens = { REPORT_ID = 7 }`. `next` says which values were used, and the rows keep them. A query that still lacks one is left out and
counted, and `next` names the given to add. Do not choose a value yourself.

One Publisher can be both. Give its config file two environments that name the same folder, `draft` and `live`, and
start it with `--watch-env draft`. Then `environment = "draft"` in `loop.toml`, and under `[speed]`
`environment = "live"` and `queries = "queries.jsonl"`.

## Rules

- Write in the model what a thing means. Never write in an answer: `submit` refuses an edit that holds one.
- You may read the goldens `next` shows you. Some questions are held out: `next` counts them and never names them.
  Do not look for them, or for the rows.
- When a fix needs a business meaning that neither the model nor a golden states, do not invent it. Submit
  `needs_person`, and go on with the other questions.
- When the golden itself looks wrong, do not change the model to match it. Submit `needs_person` for that question too,
  and say what looks wrong with the golden. When a person asks you to check it, read `checking-a-golden.md`.
- A golden the judge doubts does not stop the run. The judge also doubts a golden that a wrong model contradicts, so
  look at the model first. When a doubt is left at the end, the run
  ends as waiting for a person and names the question. That is not a failure: pass it on.
- Never say for a person that a golden is right. When it is, they run this in their own terminal, and the question
  waits no longer: `python3 loop_host_local.py golden-is-right --loop DIR --question ID --approved-by "the set's owner"`.
  It shows them the golden and the judge's doubt first. This settles the last run only: a later run may doubt it again,
  and an edit that waits still waits. To change a golden, they change the set and import it again.

## Setting one up

A person does this once. The computer needs Python 3.11 or newer, the `duckdb` command, and Claude Code signed in. The `claude` that comes first on the PATH has to be
2.1.295 or newer: `claude --version` says which it is, and an older one lacks or does not fully keep `--restricted`, which every agent is started with.

1. Put the model's folder in a git checkout with no uncommitted change.
2. Serve it in watch mode, so that a saved edit is served. Any running Publisher that does so will do. To
   start one, with a config file that names one environment and, in it, the package by its folder's path:
   `npx @malloy-publisher/server@latest --config publisher.config.json --watch-env ENV --init`
3. Write `DIR/loop.toml`. `scripts/loop_host_local.py` says what it holds.
4. Import the questions and goldens:
   `python3 loop_host_local.py import-set --loop DIR --set SET --approved-by "the set's owner"`

A package has one set, so put two lists of questions in one file. `import-set` retires each question of the package that the
file does not hold, and says how many: no run asks it again, and earlier runs still show it. Importing the earlier file brings it back.

The rows hold the goldens of held-out questions. Keep `DIR` out of the folders the conducting agent may read.

A golden is an approved value and one query on the model that gives it. `import.md` says how to write one. `import-set`, and every run when it starts, runs each query. They say which ones do not give
the approved value, which do not run, and which work something out that the model does not define. None of that stops a
run. `import-set` refuses a query that writes a join, extends a source, makes a source or reads a raw table.

**When the answer depends on who asks**, such as a user's region, a case holds `givens`: `{"REGION": "West"}`. The same question from two
callers is two cases, each with its own golden. The loop adds the givens to the golden's query, and to every search and query of the
answering agent, which is not told what they are. The judge, `next` and the results page show them. A case with no givens on a model that needs one is
named by `import-set`, with the given to add.

The fields that search has to find are read from the query, so nobody writes them down. A golden with no query is left out
of the search stage. When none has one the stage is skipped: `next` and `status` say so, and the run goes straight to
answers.

To measure a model and change nothing, start the run with `next --kind measure_quality`. It ends after the first
measurement.
