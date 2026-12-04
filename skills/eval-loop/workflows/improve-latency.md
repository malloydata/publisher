# Improve latency

Read `concepts.md` first, "Latency: the goal and when a change counts" above
all: the goal, the two limits and the same-answers rule are there.

**Locally, this loop predicts and proposes; it never accepts.** A local
server cannot build tables, so every table's effect here is a forecast. A
candidate ends `predicted`, never `confirmed`: the measured check is a
confirm replay on the host after a person publishes. Do not run `eval.py
publish` or `experiment start` to build a candidate over a proxy to a host:
both refuse, and their Fix line says what to do instead.

**Goal:** materialization annotations that lower the latency of the target's
queries (the share over 1 second, the p95, the p50) with every answer
unchanged, within the refresh cadence and the build budget, proposed with
each query's predicted time before and after. Build time is a limit. It is
never weighed against the time one replay saved, and how often a query ran
in the workload never decides whether a table is worth building. The real
effect is measured after a person publishes.

1. **Baseline.** `R begin --task improve-latency --target <target>`, then a
   replay as in `measure-latency` (`R measure`). A replay of the same model
   from an earlier workflow run can stand in: `R candidate ...
   --baseline-replay <label>` says how old it is and refuses it only when
   the model content differs. Its cost rule applies: say
   how many queries the replay and `--count-rows` will run against the
   warehouse, and ask first. On a laptop, `R begin` refuses unless the model
   server watches the target (`../reference/optimizing-locally.md`).
   Every number this loop measures locally is live, and every table's time
   is predicted: never quote a local or simulated time as a table's.
2. **The goal and limits.** Keep the defaults (daily refresh, one hour of
   builds a day) unless the instruction names others; write those into
   `<set>/eval.toml` under `[performance]` (`max_staleness_hours`,
   `max_build_ms_per_day`, `slow_query_ms`). Say which you used. Set
   `table_storage` to where your host builds tables, and `source_bytes` for
   each source whose size the catalog reports, so stored size is known.
3. **Loop**, at most 3 candidates:
   1. **Options.** `R exec -- EVAL simulate --set <set> --from <baseline
      replay> --count-rows`, then `R options --simulation <its folder>`
      (it stores each option, and each option's forecast for each query,
      which the app's page of one query reads).
      The simulator scores, per source, a stored copy of the source and
      rollups, and picks `fastest`: the set of tables with the lowest
      latency inside the limits, with the fewest tables among equals. It
      prints each option's p50 and p95 before and after, its build time a
      refresh and a day against the budget, its stored size, and why an
      option is out; then `fastest` query by query. `--count-rows` counts
      each source once: without it a stored copy is never chosen. Read the
      rejected candidates for this target first.
   2. **Choose** `fastest`. Do not pick a slower option because it builds
      less, and do not drop `fastest` because its builds take longer than
      the replay's queries did: both are the old goal. When `fastest` is the
      model as it is, no table was forecast to help inside the limits: the
      report says why for each (a distinct count forecast slower on a
      stored copy than live, a budget, a join to a source not stored). Say
      that, name what would change it (a measured read speed, a larger
      budget), and stop: `R end --status stopped --reason nothing_to_do`.
   3. **Open the candidate:** `R candidate --option fastest --title "..."
      --what "..."`.
   4. **Edit,** in an editable copy of the target: annotations only, as the
      `malloy-materialization` skill's authoring rule says. A stored copy is
      `#(materialize)` on the source as it is written, with `storage=` where
      your host stores tables, and `freshness.window` for the cadence
      (`"24h"`, or `"1h"`). Never add, split or restructure a source; if
      only a shape change would help, say so in the reply as a proposal for
      a person.
   5. **Dry run.** `R exec -- EVAL simulate --set <set> --from <baseline
      replay> --candidate <copy dir> --count-rows`. It plans each table
      without building it and says whether it would serve.
   6. **Decide.** The report's "dry run:" line says one of three things.
      Its tables would serve: `R predict --metric p95_ms --before <x>
      --after <y> --basis predicted --dry-run serves`, and go to 4. No table
      would serve, or it serves far less: `R reject --reason
      no_table_serves|worse_than_predicted`, and back to 1. **Not checkable
      here** (over a proxy to a host, every `storage=` table is refused as
      `storage_source_unsupported`, which says nothing about the host):
      `R predict ... --dry-run not_checkable`, and go to 4. Never reject it
      as `no_table_serves`: nothing showed that. Its check is a test package
      on a host (the next step, below). `constraint` is
      for a limit the dry run showed broken (the build budget), never for
      "the build takes longer than it saves".
      **A string comparison the table cannot prove.** When a replay's path
      report passes over the candidate's table with `ROW_LEVEL_GATE` (or
      `COMPARISON_SEMANTICS`), the source's `where:`, or the query's filter,
      compares a string the stored table may not compare as the warehouse
      does (a collation). That is not a grain problem, and no other table on
      that source serves under that filter. Reject the candidate
      (`--reason no_table_serves`), pass that replay to every later
      `simulate` with `--blocked-by <replay>` (it then proposes no table on
      that source and says why), and name the Publisher fix in the reply:
      the router must be able to prove the comparison. `diagnose` reports it
      as `GATE-BLOCKED`, owned by Publisher.
4. **Propose it.** The candidate is now proposed (`predicted`). Write up: the
   diff; every option with its p50 and p95 before and after, build time a
   refresh and a day against the budget, cadence and stored size, and why
   each was chosen or not; `fastest` query by query (the simulator printed
   it); and how each number is known. Where your host opens a pull request
   for review, open it with that as its body and `R pr --url <url>`; never
   merge it. Where sending the edit publishes it at once, do not send it:
   leave the annotations in the editable copy, do not run `R pr`, and put
   the write-up in the reply. A person publishes. Never build a table: an
   editable copy cannot, and a build here would write into the warehouse.
5. `R end`.
6. **Rebuild the history app:** "Rebuild the app" in `build-history-app.md`,
   in its own pull request. Never merge it. Rebuild it even when the run
   stopped early or kept nothing.

**The next step, offered in the reply.** A forecast is not a measurement,
and production is not the only place to measure. Offer the person this:
publish the candidate as a separate test package or version on a
non-production host (for example `<target>_test` in a staging environment),
let the host build its tables, then confirm there with `measure-latency`
and `R measure --confirm <candidate> --candidate-package <target>_test
--baseline-package <target>`, comparing against the untouched package on
the same host replayed at the same time (`measure-latency.md`). Only then
publish to production.

After it is published, a `measure-latency` with `--confirm <candidate>`
measures the real effect, each build's real time, and whether every answer
held on the same data.

**Reply:** first, this run's page in the history app. Then the goal and
limits used; each option with its p50 and p95 before → after, build time
against the budget, and why it was chosen or not; the chosen option's
predicted time for each query, before → after; the dry run's verdicts; where
the annotations are (the pull request, or the draft) for a person to
publish; and what could not be known before a build.
