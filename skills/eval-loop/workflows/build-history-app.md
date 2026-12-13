# Build the history app

Read `concepts.md` first.

**Goal:** the history package (`optimization`, one per environment) holds a
data app that shows every workflow run on every target, one target at a time
(`?target=<target>`): each run, its measurements, each answer, each candidate
and what became of it, and the pull requests. It is its own package so a
target's model never reads its own history.

Rebuild the app only when `eval-loop` changes, when the package is first
made, or when a quality target is added (its truth model goes into
`truth/<target>/`). Run on its own:

1. `R begin --task build-history-app --target <target>` (any listed target).
2. Rebuild the app (below).
3. `R end`.

## Rebuild the app

Whether a run needs a rebuild depends on how rows were loaded (`[storage]`
in `eval.toml`; `../reference/recording.md`, "Where the rows go"):

- **Local files** (`kind = "local"`): the model reads each table's folder
  whole and prints `static yes`. Rebuild once, and again only when
  `eval-loop` changes. The copy is the local history package; no pull request
  (`../reference/optimizing-locally.md`).
- **Every batch merged into its keyed table** (`opt.<table>`):
  `history_model.py` prints `static yes`. When the published model's `//
  Tables read:` line equals the one just written, skip steps 1 and 5 and give
  the published app's address.
- **Each batch its own table**: every run would need a rebuild and a pull
  request. One history package for every target needs keyed loads; where a
  host cannot merge into a keyed table, say so and stop.

**Slow pages.** Add `--materialize` in step 3 to mark the stored tables'
sources `#(materialize)`. Use it only with a `rebuild` command in
`[storage]`, which `R push` runs after every load:

    rebuild = "malloy-pub materialize --environment <env> --package optimization --force-refresh --wait"

Inside another workflow, rebuild last: after its `R end` and after `R push`
(or `R flush`) loaded every CSV. These steps are then not recorded.

1. **Get an editable copy of the history package** (a new one if there is
   none; your host's setup says how). A new one starts with `truth/` and
   `cost.malloy` (list prices a person may edit). Reuse an earlier copy that
   is not merged yet.
2. **List the stored tables** to `<out>/tables.txt`, one a line, every schema
   (so `opt.<table>` appears beside batch tables). With a command loader, `R
   push` writes the file and `<db>` is `[storage] database`. With local
   files, pass `--local <copy>/rows` in place of `--database` and `--tables`.
3. **Write the app:**

       python3 <eval-loop>/scripts/history_model.py \
         --database <db> --tables <out>/tables.txt --package <copy> --run <W> \
         --set <set> [--publisher <url> --environment <env> --package-name optimization]

   `<W>` is this workflow run's id (`state.json`'s `workflow`); leave out
   `--run` when this workflow runs on its own. `--schema <name>` builds over
   another schema's keyed tables. `--recording` marks a copy kept only to
   read (never a live install). It writes `history.malloy`, `record.malloy`
   (one source per stored table) beside it, copies the template's static
   model files (`search.malloy`, `checks.malloy`, `answers.malloy` and the files they import,
   which `history.malloy` imports), the app in
   `public/` (with the data app kit from the `malloy-html-data-apps` skill in
   `public/kit/`), names this run in `public/index.html`, and bumps the
   copy's version above its own and the highest published one (`--publisher`
   reads it, `--published-version` names it, `--new-package` for a package
   never published). It refuses, writing nothing, when the listing lacks a
   table the model it replaces read, or names no `case` or `golden` table for
   a set with questions. Never edit the model or the page by hand; report
   what is wrong.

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
   `domain_results -> by_option`, `set_audits -> latest`, `tool_calls -> by_mode`, `search_checks -> over_time`,
   `search_checks -> by_run`, `search_items -> current`. Each must compile and run, and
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
   If one fails, say which and why. In a browser, `public/index.html?check=1`
   shows a banner when any section failed.
5. **Pull request** with the package, naming the workflow run it was
   rebuilt after; never merge it. The app shows the new runs once a person
   merges it and the version is published.

**The app's address** is the first line of every workflow's reply:
`index.html?target=<target>` of the history package (your host's setup says
how to write it), then the app's pull request when this run rebuilt it. Its
Overview opens with a link to this run's page, which exists once that pull
request is merged and published.

**Reply (this workflow on its own):** the app's address; the runs and
candidates it shows; anything that did not work.
