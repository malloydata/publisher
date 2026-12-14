# Measure latency

Read `concepts.md` first, then `../reference/latency-concepts.md`.

**Goal:** how long each of the target's queries takes, cold: the typical
query (p50), the slowest 5% (p95) and the share over 1 second, each query
counted as often as it runs, with each query's noise band.

**This workflow measures and proposes nothing.** It changes no model and
names no table to build. To propose a change, run `improve-latency.md`,
which starts from a measurement like this one.

## The workload

A workload is the list of queries to time, each with a count. Choose it
before measuring, and say which and why:

- **From the logs** (the default when the logs hold at least 5 distinct
  queries for the window): every query that ran without error in the window.
  Nothing is sampled: every run counts, and identical queries are one line
  with their count. Your host's setup has the logs query. Then:

      python3 <eval-loop>/scripts/logs_rows.py <logs>/queries.json > <logs>/queries.jsonl
      python3 <eval-loop>/scripts/workload_from_logs.py --package <target> \
        --rows <logs>/queries.jsonl > <logs>/workload.jsonl

  `count` comes out as runs a day, from the rows' timestamps; rows with no
  time need `--days <the window>`.
  On a Publisher on this machine with the logs store, `workload_from_logs.py
  --package <target> --publisher http://localhost:<port>` reads its `logs`
  package instead. The store keeps no query text, so only named queries and
  views come through; for ad-hoc queries read its log at debug level with
  `--publisher-log`.

  The window is chosen as in `sample-logs` step 2.
- **A written workload**: `workload.jsonl` in the history package, written by a
  person. Read its `workloadNote` in `set.json`; it may say the counts mean
  something else. It is not part of `<set>`: pass it with `R measure
  --workload <file>`. A hosted run cannot read it, because the history package is
  not mounted while measuring; there, use the logs.
- **Synthesized**, when there are no logs and no written workload: the
  model's named views and queries, each with count 1. Say it is synthetic:
  it says nothing about real traffic.

Queries are replayed cold (no result cache), one at a time, 3 times each.
Cold times the warehouse rather than the cache; one at a time keeps runs
comparable. Both understate what users feel under load; say so when it
matters.

**A replay costs warehouse time.** Every workload query runs 3 times
against the real warehouse. Before replaying against a production
warehouse, tell the person how many queries will run and ask, unless the
set's `eval.toml` records their yes (`[performance] replay_approved =
true`). A smaller written workload (`R measure --workload <file>`) runs
fewer.

**A table's effect is measured only over the built table.** Each replayed
query says what answered it (`servedFrom` and its path): label each number
`live` or by the table that answered it, or `unknown` when the server sent
no path report (older than 0.13), never `live` by default. A time whose `measuredOn` is
`live` is the warehouse's, even when a table is named (under simulated
materialization the table is planned, not built). Say which connection timed it: a
direct one (laptop to warehouse, or local DuckDB), or a proxy to a host
(`type: "publisher"`), whose time includes the hop through the host. On a
direct connection a local server builds tables for real, so a candidate
can be confirmed here (`improve-latency.md`, step 3.7). Over a proxy, its
tables are the host's, and only a confirm replay on the host after a person
publishes measures them. `../reference/optimizing-locally.md`, "Latency,
measured locally", has the rule and its sources.

## Steps

1. `R begin --task measure-latency --target <target>`.
2. Choose the workload (above).
3. `R measure [--workload <file>]`. If the instruction names a published
   candidate to confirm, `R measure --confirm <candidate>`: this replay is its
   measured effect, compared with its baseline. Same answers is judged on
   the same data (`../reference/latency-concepts.md`): a query whose rows differ on a source
   whose row count is the same in both replays changed its answer, and `R`
   records the candidate as refused (`answers_changed`). One whose source's
   count moved is reported as data moved, undecided: replay the baseline
   (the version before the candidate) and the candidate at the same time,
   right after a refresh, and compare those. A workload's counts of 1 are a
   demo's: never read the measured saving as "not worth the build".
   A confirm replay that no stored table answered, or that failed on every
   call, leaves the candidate `undecided`: it measured the model as it was.
   So does a replay whose comparison file cannot be read: an unread
   comparison is not a pass.
   R names the likely causes; fix the one that applies and confirm again.
   The latest confirm replay's outcome is the candidate's status.
   When the candidate is published as a separate test package or version
   on the same host (`<target>_test` on staging, say), compare it with the
   untouched one replayed at the same moment: `R measure --confirm
   <candidate> --candidate-package <target>_test --baseline-package
   <target>`. For a version not made latest, name it with
   `--candidate-version <v>` (and pin the baseline's with
   `--baseline-version <v>`). R replays the baseline package first,
   records it as a baseline measurement, then replays the candidate's
   package and compares the two. Each measurement records the package it
   ran, so both land in the history app side by side. Name the packages
   with these flags, not with `--package` after `--`: the baseline replay
   drops that one.
   On a log-shaped source (rows keep arriving), replay as of the
   candidate's build time so new rows do not read as a changed answer:
   pass `-- --as-of <time> --time-field <source>=<time field>` to `R
   measure`. The summary counts the queries it could not apply to
   (`as_of_not_applied`), and the pipelines it had to cut off by extending
   their source (`as_of_extended`): no stored table answers those. Float results equal to a relative 1e-9 are the
   same answer (`within_float_tolerance`).
4. **Decide whether the number stands.** Queries that failed or could not be
   replayed make the total smaller than it should be: say how many, and leave
   them out of any comparison.
   **A query an extract answered** is recorded as answered by `extract`,
   with `dataAsOf`, how old its data is. Say that age beside its time.
   **A query an extract refused** failed. It was not slow, and it did not
   run live: an extract never falls back. The replay names its reason: on
   Publisher 0.25.0 the refusal is `SOURCE_REFUSED` with an `extract` object,
   and the reason below is named from its `finding.code` (`load-table-unbuilt`,
   `load-table-expired`, or an `extract-*` code for `EXTRACT_REFUSED`), not
   from `detail.legacyReason`, which the server keeps for one minor only.
   `EXTRACT_AWAITING_BUILD` (`load-table-unbuilt` with an `extract` object: no
   copy built here yet) was retried once and still refused; it is the only
   refusal retried, and a stored `refuse` table's `load-table-unbuilt`, which
   carries no `extract` object, is not. `EXTRACT_EXPIRED` (the copy is past
   its bound: its `freshness.max`, or twice its window; only a newer build
   clears it), `EXTRACT_REFUSED` (refused when the package loaded),
   `EXTRACT_REFINEMENT_REFUSED` and `EXTRACT_TIMEZONE_REFUSED` (the copy
   cannot answer this query) are never retried. On a confirm replay, any
   of them means the extract does not answer the workload: say which
   queries, and why.
5. `R end`.
6. **The history app:** "Rebuild the app" in `build-history-app.md`
   says whether this run needs one: with local storage the app is rebuilt
   once and new rows show without it, and with merged tables an unchanged
   `// Tables read:` line needs none. When it does, rebuild it in its own
   pull request (none for a local copy), and never merge it.

**Reply:** first, this run's page in the history app. Then the workload and
why, queries timed and failed, the p50, the p95 and the share over 1 second
against the baseline when there is one (within noise or not), and for a
confirm: each query's measured time against its prediction, each build's
time against the budget, and whether every answer held, with any query
whose data moved.
