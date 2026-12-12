# Build the history app

Read `concepts.md` first.

**Goal:** the history package (`optimization`, one per environment;
`concepts.md`) holds a data app that shows every workflow run on every
target, local and hosted, one target at a time: what each run measured, each
candidate and what became of it, and the pull requests. A person picks the
target on the Overview (it stays in the address as `?target=<target>`), then
can open any run, then a measurement in it, then one answer (the question,
the verdict, the judge's reason, the answer and its final query), and any
question or candidate from wherever it is named. Its "What the words mean"
page defines the few terms it cannot avoid. It is its own package so a target's model never reads its
own history.

When every batch is merged into its keyed table, the model is the same after
every run: a run adds rows and publishes nothing. Rebuild the app only when
`eval-loop` changes, when the package is first made, or when a quality target
is added (its truth model goes into `truth/<target>/`). This workflow is that
rebuild:

1. `R begin --task build-history-app --target <target>` (any listed target:
   the rebuild covers them all).
2. Rebuild the app (below).
3. `R end`.

## Rebuild the app

Three cases, by how the rows were loaded (`[storage]` in the set's
`eval.toml`, `../reference/recording.md`, "Where the rows go"):

- **Local files** (`kind = "local"`). The model reads each table's folder
  whole, so it names no batch and prints `static yes`. Rebuild it once, and
  again only when `eval-loop` changes; new rows show without a rebuild. The
  copy is the local history package itself: there is no pull request
  (see `reference/optimizing-locally.md`).
- **Every batch was merged into its keyed table** (`opt.<table>`). The
  model then names no batch: `history_model.py` prints `static yes`. When
  the published history model's `// Tables read:` line is the same as
  the one just written, there is nothing to rebuild: skip steps 1 and 5 and
  give the published app's address.
- **Each batch is its own table** (a load command that only creates new
  tables, or a schema `opt` that does not exist yet). The app reads only the tables that
  exist when you write its model, so every run would have to rebuild it, in
  its own pull request. The one history package for every target needs
  keyed loads: where a host cannot merge into a keyed table, say so and stop.

**Stored tables, when pages are slow.** Every page deduplicates the stored
rows as it reads them, so pages slow down as the history grows. Add
`--materialize` in step 3 to mark the stored tables' sources and the
measurements `#(materialize)`. A built table is as old as its last build, so
use it only with a `rebuild` command in `[storage]`, which `R push` runs after
every load that loaded something:

    rebuild = "malloy-pub materialize --environment <env> --package optimization --force-refresh --wait"

Until the first build, those sources answer live, as before.

Rebuild it last: inside another workflow, after that workflow's `R end` and
after `R push` (or `R flush`) has loaded every CSV `R` wrote.
There these steps are not recorded, because the step has already ended; a
step left open would show as running in the app until a later step of the
run begins.

1. **Get an editable copy of the history package** (a new package if there is
   none; your host's setup says how). A new one starts with `truth/` and its
   note, and `cost.malloy`: public list prices and rough dollar estimates
   over them, which the app never shows. It is written once, so a person may
   edit a price. If an earlier run left an editable copy
   that is not merged yet, use that one: this rebuild replaces its app.
2. **List the stored tables** and write every name, one a line, to
   `<out>/tables.txt`: every schema, so the keyed tables appear as
   `opt.<table>` beside the batch tables (`opt.case`, `opt.golden` and
   `opt.set_meta` hold the set). With a command loader, `R push` writes that
   file, and `<db>` is `[storage] database`. With local files there is no
   listing: pass `--local <copy>/rows` in place of `--database` and
   `--tables` in step 3.
3. **Write the app:**

       python3 <eval-loop>/scripts/history_model.py \
         --database <db> --tables <out>/tables.txt --package <copy> --run <W> \
         --set <set> [--publisher <url> --environment <env> --package-name optimization]

   `<W>` is this workflow run's id (`state.json`'s `workflow`); leave
   `--run` out when this workflow runs on its own. `--schema <name>` builds
   the same package over another schema's keyed tables, such as a copy of
   the app over made-up rows; it then reads no batch table. `--recording` marks
   a copy kept only to read, such as a worked example: every page then says
   it is a recording and nothing runs live. Never pass it for a live install. It writes the model
   (`history.malloy`), puts the app in `public/` (the template's page,
   script, words and styles, and in `public/kit/` the data app kit they are
   built on, copied whole from the `malloy-html-data-apps` skill),
   names this run in `public/index.html` (the Overview then opens with a link
   to this run's page), and bumps the
   copy's version in `publisher.json`, because a published version never
   changes. The new version goes above the copy's own and the highest
   published one (`--publisher` reads it; `--published-version` names it;
   `--new-package` only for a package never published). It prints the new
   version. It refuses, writing nothing, when the listing lacks a table the
   model it replaces read, or the set holds questions and the listing names
   no `case` or `golden` table: the model would lose those rows. The model reads only the tables
   `record.py` writes, every target's rows, and defines every status and
   number the app shows. Never edit the model or the page by hand: if a page
   is wrong or missing something, say so; the template is fixed in
   `eval-loop`, not in the copy.
4. Reload the copy and run every view the app runs on its own:
   `targets -> picker` (every target, for the app's picker; the only view
   the app runs whole), then each of these with
   `+ { where: target = '<target>' }`, as the app runs them:
   `names -> every` (what the app calls each run, measurement, question and
   candidate, in one answer), `retrieval_points -> trend`, `quality_points -> trend`,
   `question_stability -> totals`,
   `measurements -> latency_trend`, `workflows -> work_by_kind`,
   `attention -> needs_person`, `model_edits -> every`, `workflows -> run_row`, `workflows -> run_total`,
   `candidates -> candidate_row`, `candidates -> status_counts`, `questions -> by_question`,
   `options -> by_option`, `query_pairs -> by_query`, `set_events -> by_day`, `set_measured -> by_run`,
   `candidate_evidence -> story`, `recently_asked -> by_check`,
   `log_samples -> by_window`, `timings -> latest_replay`, `timings -> traffic_by_source`,
   `timings -> traffic_by_query`, `needs -> totals`, `needs -> by_source`,
   `needs -> by_entity`, `questions -> most_asked`, `domain_results -> by_domain`,
   `domain_results -> by_option`, `set_audits -> latest`, `tool_calls -> by_mode`. Each must compile and run, and
   `workflows -> run_row` must list this workflow run. Then run what a
   run's page needs, filtered to this run: `workflows -> run_row`,
   `retrieval_points -> in_run`, `timeline -> by_time` and
   `measurements -> in_run`, each with
   `+ { where: workflow_run_id = '<W>' }`. Never run `golden_history`,
   `goldens` or `answers`: they hold the holdout and test goldens beside the
   dev ones (`concepts.md`, "Who reads which golden").
   `recently_asked -> by_check` holds counts only: its row for this run's
   last valid check of every question is the recently-asked headline a
   quality workflow reports (`concepts.md`, "Recently asked").
   If one fails, say which and why. Where you can open a browser, load
   `public/index.html` from the reloaded copy and add `?check=1` to its
   address: a banner says whether any section failed.
5. **Pull request** with the package; never merge it. Its description names
   the workflow run it was rebuilt after. A person merges it, and the app
   shows the new runs once that version is published.

**The app's address** is the first line of every workflow's reply:
`index.html?target=<target>` of the history package (your host's setup says
how to write its address), then the app's pull request when this run rebuilt
it. Say that its
Overview opens with a link to this run's page, and that the page exists once
a person merges that pull request and the version is published. The app is
one page: a console lists every `.html` file under `public/` as a data app
of its own, so there is no separate page for the run.

**Reply (this workflow on its own):** first, the app's address (`index.html`
of the new version); then the runs and candidates it shows, and anything that
did not work.
