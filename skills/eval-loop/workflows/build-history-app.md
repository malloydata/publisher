# Build the history app

Read `concepts.md` first.

**Goal:** the history package (`optimization`, one per environment) holds a
data app that shows every workflow run on every target, one target at a time
(`?target=<target>`): each run, its measurements, each answer, each candidate
and what became of it, and the pull requests. It is its own package so a
target's model never reads its own history.

Rebuild the app only when `eval-loop` changes, when the package is first
made, or when a quality target is added (its truth model goes into
`truth/<target>/`). A person can query the same model the app reads:
`../reference/querying-the-record.md` has example queries. Run on its own:

1. `R begin --task build-history-app --target <target>` (any listed target).
2. Rebuild the app (below).
3. `R end`.

## Rebuild the app

A run's rows do not need a rebuild: the model reads each stored table whole,
through `record.malloy`, and a stored table is replaced by `R push` while the
server runs (`../reference/recording.md`, "Where the rows go"). Rebuild once,
and again only when `eval-loop` changes. With local files (`kind = "local"`)
the copy is the local history package; no pull request
(`../reference/optimizing-locally.md`).

Inside another workflow, rebuild last: after its `R end` and after `R push`
(or `R flush`) loaded every CSV. These steps are then not recorded.

1. **Get an editable copy of the history package** (a new one if there is
   none; your host's setup says how). A new one starts with `truth/` and
   `cost.malloy` (list prices a person may edit). Reuse an earlier copy that
   is not merged yet.
2. **Write the app:**

       python3 <eval-loop>/scripts/history_model.py \
         --package <copy> --run <W> --set <set> \
         [--publisher <url> --environment <env> --package-name optimization]

   `<W>` is this workflow run's id (`state.json`'s `workflow`); leave out
   `--run` when this workflow runs on its own. `--recording` marks a copy kept
   only to read (never a live install). It lays down `record.malloy`, one
   source per stored table, in the form the set's `[storage]` kind reads
   (local: a Parquet file per table in `<copy>/rows/`; command or manual: a
   keyed table in the hosted database), and says which; `--record local` or
   `--record hosted` chooses it instead. It copies the template's static model
   files (`runs.malloy`, `questions.malloy`, `checks.malloy` and the rest),
   writes `history.malloy`, which imports them all and holds the few sources
   still written as SQL, writes `index.malloy`, which publishes the sources
   something reads, and copies the app in `public/` (with the data app kit from the
   `malloy-html-data-apps` skill in `public/kit/`), names this run in
   `public/index.html`, and bumps the copy's version above its own and the
   highest published one (`--publisher` reads it, `--published-version` names
   it, `--new-package` for a package never published). It refuses, writing
   nothing, when the local record names a set row it does not hold. Never
   edit the model or the page by hand; report what is wrong.

3. Reload the copy and run every view the app runs on its own, with
   `index.malloy` as the model:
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
   `search_checks -> by_run`, `search_tries -> sentence`, `search_answers -> current_answered`, `search_answers -> held_out_current`, `search_answers -> by_status`,
   `model_findings -> every`. Each must compile and run, and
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
4. **Pull request** with the package, naming the workflow run it was
   rebuilt after; never merge it. The app shows the new runs once a person
   merges it and the version is published.

**The app's address** is the first line of every workflow's reply:
`index.html?target=<target>` of the history package (your host's setup says
how to write it), then the app's pull request when this run rebuilt it. Its
Overview opens with a link to this run's page, which exists once that pull
request is merged and published.

**Reply (this workflow on its own):** the app's address; the runs and
candidates it shows; anything that did not work.
