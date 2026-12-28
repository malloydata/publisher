# Measure latency

Read `concepts.md` first, then `../reference/latency-concepts.md`.

**Goal:** how long each of the target's queries takes, cold: the p50, the
p95 and the share over 1 second, each query counted as often as it runs.
This workflow changes no model and names no table to build; to propose one,
run `improve-latency.md`.

## The workload

A workload is the list of queries to time, each with a count. Choose it
before measuring, and say which and why:

- **From the logs** (the default when the logs hold at least 5 distinct
  queries for the window, chosen as in `sample-logs` step 2): every query
  that ran without error, identical queries as one line with their count.
  Your host's setup has the logs query. Then:

      python3 <eval-loop>/scripts/logs_rows.py <logs>/queries.json > <logs>/queries.jsonl
      python3 <eval-loop>/scripts/workload_from_logs.py --package <target> \
        --rows <logs>/queries.jsonl --reuse-windows 600,3600,86400 > <logs>/workload.jsonl

  `count` is runs a day; rows with no time need `--days <the window>`. On a
  local Publisher with the logs store, `workload_from_logs.py --package
  <target> --publisher http://localhost:<port>` reads its `logs` package
  instead; it keeps no query text, so for ad hoc queries read its debug log
  with `--publisher-log`. Logs keep no given values, so when the model's
  sources need one, add `--given NAME=VALUE` with a value a real caller has.
  Each line's `logged` says how many runs the log counted and the bytes they
  read (`scannedBytes` on a row, when the log has it): keep it when you
  rewrite a line, since only counted runs can say whether a table's reads pay
  for its builds. On a warehouse billed by the hour it is awake, add
  `--run-times`, so runs close together count as one wake-up.
  Its summary says two things to pass on, both counted from the log
  (`../reference/query-performance.md`, "Time what people ran"):
  - **Likely automated runs**: a monitor or a test suite, with the figures with
    and without them. It is a guess: show the owner the questions it names, and
    pass what they say as `--test-question` or `--not-test-question`. When most
    of the time is automated, suggest a cheaper check or a longer interval
    before any table.
  - **Repeated answers**: the runs that would not reach the warehouse if the
    calling application reused an answer for that long.
- **A written workload**: `workload.jsonl` in the history package. Read its
  `workloadNote` in `set.json`. Pass it with `R measure --workload <file>`. A
  hosted run cannot read it; there, use the logs.
- **Written for this run**, when there is neither: write `workload.jsonl`
  yourself, one named view or query a line, count 1:
  `{"qid": "by_category", "count": 1, "query": "run: order_items -> by_category", "modelPath": "storefront.malloy"}`.
  Say it is written, not logged: it says nothing about real traffic.

How queries are timed (cold, one at a time, the repeats):
`../reference/query-performance.md`, section 1. Both cold and one at a time
understate what users feel under load; say so when it matters.

**A replay costs warehouse time.** Before replaying against a production
warehouse, tell the person how many queries will run and ask, unless
`eval.toml` records their yes (`[performance] replay_approved = true`).
To make it cheaper, time fewer queries, never fewer times each: keep
`repeats` at 3 or more. One time per query is too noisy to compare models:
two replays of one unchanged model gave a p95 of 4,954 ms with one time per
query and 2,681 ms with three.

**Label each number by what answered it** (`servedFrom` and its path): `live`,
the table, or `unknown` when the server sent no path report, never `live` by
default. A time whose `measuredOn` is `live` is the warehouse's, even when a
table is named. Say which connection timed it: direct, or a proxy to a host
(`type: "publisher"`), whose time includes the hop. Only a direct connection
can build and confirm a candidate here (`../reference/optimizing-locally.md`,
"Latency, measured locally").

## Steps

1. `R begin --task measure-latency --target <target>`.
2. Choose the workload (above).
3. `R measure [--workload <file>]`. To confirm a published candidate, `R
   measure --confirm <candidate>`: it compares with the candidate's baseline
   and decides by the latency keep rule (`../reference/latency-concepts.md`).
   - Stopped by a time limit: run the same command again, as often as it
     takes. It goes on from the queries already timed, and a query that needs
     longer than one command gets is recorded as not measured, never as
     failed.
   - A query whose source's row count moved between the replays is set
     aside. To settle it, replay the baseline and the candidate together,
     right after a refresh.
   - A replay in which too many queries errored is marked incomplete. It
     is kept as a run and is never the base: fix what its first error
     names, then `R measure` again, as usual.
   - A confirm replay that no stored table answered, that failed on every
     call, or whose comparison file cannot be read leaves the candidate
     `undecided`; `R` names the likely causes. So does one in which every
     answer held and nothing got slower, and no query the candidate was
     aimed at got measurably faster (`no_measured_gain`): a candidate is
     kept only for a measured gain. The latest confirm replay's
     outcome is the candidate's status.
   - A candidate published as a separate test package on the same host:
     `R measure --confirm <candidate> --candidate-package <target>_test
     --baseline-package <target>` (a version not made latest:
     `--candidate-version <v>`, `--baseline-version <v>`). R replays the
     baseline first, then the candidate, and compares. Use these flags, not
     `--package` after `--`.
   - A log-shaped source (rows keep arriving): replay as of the build time,
     `R measure -- --as-of <time> --time-field <source>=<time field>`. The
     summary counts `as_of_not_applied` and `as_of_extended` queries.
   - A workload's counts of 1 are a demo's: never read its saving as "not
     worth the build".
4. **Decide whether the number stands.** Say how many queries failed or could
   not be replayed, and leave them out of any comparison. A query an extract
   answered is labelled `extract` with `dataAsOf`: give that age beside its
   time. A query an extract refused failed; it did not run live. On
   Publisher 0.25.0 the refusal is `SOURCE_REFUSED` with an `extract`
   object, and the reason the replay names comes from its `finding.code`
   (`load-table-unbuilt`, `load-table-expired`, or an `extract-*` code for
   `EXTRACT_REFUSED`). `EXTRACT_AWAITING_BUILD` (no copy built here yet) was
   retried once; it is the only refusal retried. `EXTRACT_EXPIRED` (the copy
   is past its bound; only a newer build clears it), `EXTRACT_REFUSED`,
   `EXTRACT_REFINEMENT_REFUSED` and `EXTRACT_TIMEZONE_REFUSED` are never
   retried. On a confirm replay any of
   them means the extract does not answer the workload: say which queries.
5. `R end`.
6. **The history app:** `build-history-app.md`, "Rebuild the app", says
   whether this run needs one.

**Reply:** lead with the largest saving the run found, even when it is not a
table: automated runs, or answers to reuse. Label each number *counted* (from the
log), *predicted* or *measured*. Then: this run's page in the history app; the
workload and why; queries
timed and failed; the p50, the p95 and the share of runs over 1 second (`R
measure` prints all three, `runs over 1 s`) against the
baseline, if any, and whether each change is outside the keep rule's band
(`../reference/latency-concepts.md`); and for a confirm: each query's
measured time against its prediction, each build's time against the budget,
and whether every answer held, with any query whose data moved. Then what a
day costs as measured, in bytes or database time a day, with its unit, and
in dollars only where there is a price (`../reference/cost-model.md`); after
a confirm, beside the predicted range: `simulate --check` prints both, for the
queries still live, the reads of the tables and the builds. A replay that
reported no bytes has an unknown cost, never $0. `R end` prints what this
run's own replays read; say it, and keep it out of the day's cost.
