# Build the history app

Read `concepts.md` first.

**Goal:** a package `<target>-opt` whose data app shows every workflow run on
the target, local and hosted: what each measured, each candidate and what
became of it, and the pull requests. A person can open any run, then a
measurement in it, then one answer (the question, the verdict, the judge's
reason, the answer and its final query), and any question or candidate from
wherever it is named. Its Glossary page defines every word it uses. It is its own package so the target's
model never reads its own history.

Every other workflow in this folder ends with "Rebuild the app" below, so the
app is up to date after each run. This workflow is the same steps on their
own, for when you only want the app:

1. `R begin --task build-history-app --target <target>`.
2. Rebuild the app (below).
3. `R end`.

## Rebuild the app

Three cases, by how the rows were loaded (`[storage]` in the set's
`eval.toml`, `../reference/recording.md`, "Where the rows go"):

- **Local files** (`kind = "local"`). The model reads each table's folder
  whole, so it names no batch and prints `static yes`. Rebuild it once, and
  again only when `eval-loop` changes; new rows show without a rebuild. The
  copy is the local `<target>-opt` package itself: there is no pull request
  (see `reference/optimizing-locally.md`).

- **Each batch is its own table** (a computer without `load_database_table`, or
  a schema `opt` that does not exist yet). The app
  reads only the tables that exist when you write its model, so every run
  rebuilds it, in its own pull request.
- **Every batch was merged into its keyed table** (`opt.<table>`). The
  model then names no batch: `history_model.py` prints `static yes`. When
  the published `<target>-opt` model's `// Tables read:` line is the same as
  the one just written, there is nothing to rebuild: skip steps 1 and 5 and
  give the published app's address.

Rebuild it last: inside another workflow, after that workflow's `R end` and
after `R push` (or `R flush`) has loaded every CSV `R` wrote.
There these steps are not recorded, because the step has already ended; a
step left open would show as running in the app until a later step of the
run begins.

1. **Get an editable copy of `<target>-opt`** (a new package if there is
   none; your host's setup says how). If an earlier run left an editable copy
   that is not merged yet, use that one: this rebuild replaces its app.
2. **List the stored tables** and write every name, one a line, to
   `<out>/tables.txt`: every schema, so the keyed tables appear as
   `opt.<table>` beside the batch tables (`opt.case`, `opt.golden` and
   `opt.set_meta` hold the set). With a command loader, `R push` writes that
   file, and `<db>` is `[storage] database`. With local files there is no
   listing: pass `--local <copy>/rows` in place of `--database` and
   `--tables` in step 3.
3. **Write the app:**

       python3 <eval-loop>/scripts/history_model.py --target <target> \
         --database <db> --tables <out>/tables.txt --package <copy> --run <W> \
         --set <set> [--publisher <url> --environment <env> --package-name <target>-opt]

   `<W>` is this workflow run's id (`state.json`'s `workflow`); leave
   `--run` out when this workflow runs on its own. It writes the model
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
   `record.py` writes, keeps the target's rows, and defines every status and
   number the app shows. Never edit the model or the page by hand: if a page
   is wrong or missing something, say so; the template is fixed in
   `eval-loop`, not in the copy.
4. Reload the copy and run every view the app runs on its own:
   `names -> every` (what the app calls each run, measurement, question and
   candidate, in one answer), `quality_points -> trend`,
   `measurements -> latency_trend`, `workflows -> work_by_kind`,
   `attention -> needs_person`, `workflows -> run_row`,
   `candidates -> candidate_row`, `questions -> by_question`,
   `options -> by_option`, `set_events -> by_day`, `set_measured -> by_run`,
   `candidate_evidence -> story`, `recently_asked -> by_check`,
   `log_samples -> by_window`, `timings -> latest_replay`, `timings -> traffic_by_source`,
   `timings -> traffic_by_query`, `needs -> totals`, `needs -> by_source`,
   `needs -> by_entity`, `questions -> most_asked`. Each must compile and run, and
   `workflows -> run_row` must list this workflow run. Then run what a
   run's page needs, filtered to this run: `workflows -> run_row`,
   `timeline -> by_time` and `measurements -> in_run`, each with
   `+ { where: workflow_run_id = '<W>' }`. Never run `key_history`,
   `goldens` or `answers`: they hold the answer keys (the blind rule).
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
`index.html` of the new version of `<target>-opt` (your host's setup says
how to write its address), then the app's pull request. Say that its
Overview opens with a link to this run's page, and that the page exists once
a person merges that pull request and the version is published. The app is
one page: a console lists every `.html` file under `public/` as a data app
of its own, so there is no separate page for the run.

**Reply (this workflow on its own):** first, the app's address (`index.html`
of the new version); then the runs and candidates it shows, and anything that
did not work.
