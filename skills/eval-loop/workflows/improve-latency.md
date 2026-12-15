# Improve latency

Read `concepts.md` first, then `../reference/latency-concepts.md` above
all: the goal, the two limits and the same-answers rule are there.

**The forecast chooses; a build measures.** The simulator's forecast picks
the candidate. What a table really does is measured only once it is built
and a confirm replay runs over it. Where that build happens depends on the
model server's connection:

- **A direct connection** (local DuckDB files, or your own credentials to a
  warehouse): a local Publisher builds `#(materialize)` and `#(rollup)`
  tables for real. After the dry run, build them and confirm the candidate
  here (step 3.7). A build on a warehouse writes tables there and bills it:
  ask first, as for a replay.
- **A proxy to a host** (`type: "publisher"`): its tables are the host's.
  The candidate ends `predicted`, and the measured check is a confirm
  replay on the host after a person publishes. Do not build it here:
  `eval.py publish`, `experiment start` and `R measure --confirm` refuse,
  and their Fix line says what to do instead.

An extract needs a managed DuckLake destination to build into
(`../reference/optimizing-locally.md`, "An extract, dry-run locally").

**Goal:** materialization annotations that lower the latency of the target's
queries (the share over 1 second, the p95, the p50) with every answer
unchanged, within the refresh cadence and the build budget, proposed with
each query's predicted time before and after. Build time is a limit. It is
never weighed against the time one replay saved, and how often a query ran
in the workload never decides whether a table is worth building. The real
effect is measured by a confirm replay over the built tables.

1. **Baseline.** `R begin --task improve-latency --target <target>`, then a
   replay as in `measure-latency` (`R measure`). A replay of the same model
   from an earlier workflow run can stand in: `R candidate ...
   --baseline-replay <label>` says how old it is and refuses it only when
   the model content differs. Its cost rule applies: say
   how many queries the replay and `--count-rows` will run against the
   warehouse, and ask first. On a laptop, `R begin` refuses unless the model
   server watches the target (`../reference/optimizing-locally.md`).
   Until a table is built, its time is predicted: never quote a simulated
   time as a table's.
2. **The goal and limits.** Keep the defaults (each domain's data at most
   24 h old and its slowest runs, tiles and reports under 1 s; one hour of
   builds a day) unless the instruction names others; write those into
   `<set>/eval.toml` under `[performance]` (`freshness_hours`, `tail_ms`,
   a `[performance.domain.<source>]` per domain that differs,
   `max_build_ms_per_day`; reference/query-performance.md). Say which you
   used. Set `objective = "latency"` there too: this loop's goal is lower
   latency, and only that objective names its lead option `fastest`. Under
   the default (`targets`), when no option meets every domain's targets the
   simulator prints only `closest`, and `R candidate --option fastest`
   names nothing. Set `serving` to where your host builds tables, and `source_bytes` for
   each source whose size the catalog reports, so stored size is known.
3. **Loop**, usually at most 3 candidates (`R candidate --max-tries N --why
   "..."` goes past):
   1. **Options.** `R exec -- EVAL simulate --set <set> --from <baseline
      replay> --count-rows`, then `R options --simulation <its folder>`
      (it stores each option, and each option's forecast for each query,
      which the app's page of one query reads).
      The simulator scores the forms `serving` allows: per source, a stored
      copy and rollups in the warehouse (each query's grain and unions of
      pairs and triples of mergeable queries' grains, at most 12 a source),
      an extract in the lake, or both, and by default an exact stored result
      for each slow query no rollup or copy serves fast
      (`../reference/latency-concepts.md`). It picks `fastest`: the set of tables with the lowest
      latency inside the limits, with the fewest tables among equals, each
      table earning its place (`min_table_saved_ms_per_day`,
      `min_table_gain`). It
      prints each option's p50 and p95 before and after, its build time a
      refresh and a day against the budget, its stored size, and why an
      option is out; then `fastest` query by query, each surface's p95, slow
      share and open time, and the Pareto front of what it scored.
      `--count-rows` counts each candidate once, after the per-source cap:
      without it a stored copy is never chosen. Read the
      rejected candidates for this target first.
      When the replay ran on a Publisher you started, add `--server-log
      <its publisher.log>`. When Publisher's collation probe of a BigQuery
      source fails, it says so only in that log, and it answers live every
      query that compares one of that source's strings. With the log, those
      queries are forecast live ("collation probe:"); without it, they read
      "collation unknown".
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
      `#(materialize)` on the source as it is written. An extract is
      `#(extract) into="<managed connection>.<name>"` on a source written as a
      query: how to write one is that skill's `reference/serving.md`, and
      simulate prints the line for each extract it proposes. Set
      `freshness.window` for the cadence (`"24h"`, or `"1h"`). `freshness.window`
      alone is refreshed by the host's scheduler; a package-level
      `materialization.schedule` cannot be combined with sources that declare
      freshness. Never write `storage=`: it is retired, and a host refuses
      a version that adds it. **Before a `#(rollup)` or a stored view or query, follow the source's
      `where:`.** When the source, or a source it is built from (an
      `extend`, or a query of it), inherits a `where:` from a base declared
      in another file, add a bare `import` of that file to the target's model
      path (set.json `targetModelPath`, usually `index.malloy`) in the same
      edit, unexported. Without it, Publisher refuses every query routed to
      the table (403 `INHERITED_FILTER_UNVERIFIED`), and no dry run shows
      it. `simulate` predicts it and prints the line to add
      (`inherited_filter_unverified`); the `malloy-materialization` skill's
      Gotchas explain it. The import is the one edit here that is not an
      annotation. An option that stores a table where `serving`
      does not allow is rejected: `R reject --reason serving_rule`. Never add,
      split or restructure a source; if only a shape change would help (an
      extract of a source written on a table), say so in the reply as a
      proposal for a person. A stored result `fastest` picks on a view or
      named query the workload already calls is `#(materialize)` on that
      definition: an annotation, written here. An ad hoc query gets none by
      default, because a stored result serves only a call by name; the
      report says so for each. Only with `--answers` is one proposed in the
      answer form (a new named query, its caller rewritten to `run:` it), a
      model change (`changes_shape: true`): leave it out of this edit and put
      the lines the report prints under `model changes` in the reply, for a
      person to approve. A dashboard whose tiles are views (`source -> view`,
      as a report's tiles are) can be made fast by annotation alone.
   5. **Dry run.** `R exec -- EVAL simulate --set <set> --from <baseline
      replay> --candidate <copy dir> --count-rows`. Locally the copy is
      `[model] repo`, the watched package: a copy anywhere else is not what
      the model server serves, so a replay would time the baseline. It loads the copy on the
      local server without building anything, and says whether each table
      would serve and whether each extract is planned.
      **Then replay it under simulated materialization**, which the dry run
      cannot stand in for: the dry run plans tables, while this sends every
      workload query through the router over them. It shows exactly which
      table answers each query, and every query the router refuses (FeederWatch's
      first candidate passed the dry run, and its three rollups were refused
      403 `INHERITED_FILTER_UNVERIFIED` here, unbuilt, as after the build).
      Do it before any build that writes into a warehouse; on a local
      package's own DuckDB it is optional, because a build and confirm there
      cost about the same. Restart the model server with
      `EVAL serve model --set <set> --watch-env <env>
      --materialize-simulate` (`--stop` it first), replay the workload
      (`R exec -- EVAL query-replay --set <set> --queries <workload> --label
      <sim label>`; its cost rule applies, since every query runs live), and
      rerun this step with `--served <sim label>`, keeping `--count-rows`
      (without it a stored copy has no row count, and its read is forecast
      at its live time). Coverage is then `exact`;
      speed and build time stay predicted, because every time in that replay
      is live. Each `REFUSED under simulation` line is a query the built
      table meets the same way: fix it in this candidate (for
      `INHERITED_FILTER_UNVERIFIED` with `unresolved_declaration`, the import
      step 4 names), and replay again. Restart without
      `--materialize-simulate` before step 7, which builds.
   6. **Decide.** The report's "dry run:" line says one of four things.
      - **Its tables would serve, or its extracts are planned:** `R predict
        --metric p95_ms --before <x> --after <y> --basis predicted --dry-run
        serves`. On a direct connection, go to 7; over a proxy, go to 4. A
        planned extract with no local destination is not built here: its
        time is a forecast until a host builds it.
      - **No table would serve,** or it serves far less: `R reject --reason
        no_table_serves|worse_than_predicted`, and back to 1.
      - **Not checkable here:** every extract was refused as
        `extract-origin-unreachable`. This server could not describe the
        origin (over a `publisher` proxy, the remote did not answer the
        describe). Or the package loaded and the dry run sent no build
        plan, which Publisher does for a package whose only tables are
        extracts. Either says nothing about the host. `R predict ...
        --dry-run not_checkable`, and go to 4. Never reject it as
        `no_table_serves`.
      - **The package does not load.** The line lists each
        `<file>:<line>: [<code>]` finding. This is not "no table serves".
        When every finding is `extract-into-invalid` or
        `extract-destination-unconfigured`, this server has no managed
        DuckLake connection and storage destination to build the extract
        into, so the origin was never described. Configure one locally
        (`../reference/optimizing-locally.md`) and dry-run again. If you
        cannot, `R predict ... --dry-run load_fails` and say in the
        write-up that no dry run checked the extract. Any other finding is
        a mistake in the edit: fix what the line names and go back to 5.
        Never predict a candidate that fails to load for its own text.

      Its real check is a confirm replay over built tables: here on a
      direct connection (step 7), or a test package on a host (the next
      step, below). `constraint` is for a limit the dry run showed broken (the build
      budget), never for "the build takes longer than it saves".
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
   7. **Build and confirm, on a direct connection.** The model server must
      run without `--materialize-simulate` (a scaffold's `npm start` turns it
      on; `eval.py serve` does not). Build the candidate's tables:
      `malloy-pub materialize --url <model server> --environment <env>
      --package <target> --wait`. It prints each table as `built; served
      from its table`, or why not. Then `R measure --confirm <candidate>`
      replays the workload over them and records one outcome
      (`concepts.md`, "Candidate states"): `answers_changed` when a query's
      rows changed, it failed, it is missing or its result was cut off;
      `slower` when any one query is slower beyond the band; `undecided`
      when the replay measured nothing it can trust, or its comparison
      could not be read; otherwise `confirmed`. Nothing requires a query
      to get faster: a change that speeds up nothing beyond the band is
      confirmed too. A dry
      run does not run the workload over a bound table, so only this replay
      finds a query the router refuses once the table exists. Each build's
      time is in the replay's summary.
      - The build binds until the package next reloads. Any edit to the
        watched copy unbinds it, so build after the last edit and replay
        before the next.
      - Times from another session are not comparable: one machine timed
        the same model 2.5 times faster in the afternoon than overnight. The
        same-answers verdict holds across sessions, but quote speed against
        the base replayed on the same server right after: check out the base,
        `R measure`, and compare the two replays.
      - `answers_changed`: name each query and its error or changed rows,
        and whether the edit or Publisher owns it. A query that failed is
        not a wrong answer: read its error first; `R` names the cause. A 403
        with `reason: INHERITED_FILTER_UNVERIFIED` and
        `unresolved_declaration` is Publisher refusing the table, not the
        table changing a row: add the import step 4 names, open a new
        candidate with the same option, build, and confirm again. Do not
        drop the tables for it. Its other reasons (`redefined_field`,
        `unrecorded_join` and the rest) are not fixed by an import: report
        them as Publisher's (`malloy-source-unreachable`).
      - `confirmed`: write up the measured numbers beside the forecast. Then
        calibrate the simulator from this replay, so the next forecast uses
        this machine's read speeds: `R exec -- EVAL simulate --set <set>
        --check <the simulation> --against <this confirm replay>` writes
        `simulations/<the simulation>/check-<replay>.json`, with what it
        measured for `table_read_ms` and the stored-copy read speeds. Pass
        that file to every later `simulate` with `--calibrate <file>`, or
        copy its values into `[performance]` in eval.toml. A replay taken at
        other server settings (another `PUBLISHER_DUCKDB_THREADS`, another
        machine) calibrates for those settings only: say which.
      - **Under load.** The replay sends one query at a time, so it cannot
        show queueing. On one package, Publisher's DuckDB queries run one
        after another, so a dashboard whose tiles open together waits for
        its slowest live tiles whatever the stored ones save, and past
        `PUBLISHER_QUERY_MAX_CONCURRENT` (32) further queries are refused
        503. When the workload has a surface many people open at once, run
        `python3 <eval-loop>/scripts/surface_load.py --set <set> --queries
        <workload.jsonl> --surface <name> --users 1,4` on the base and on the
        candidate, and report time to last tile beside the replay's
        numbers.
      Then go to 4.
4. **Propose it.** The candidate is now proposed (`predicted`, or measured
   in step 7). A candidate refused in step 7 is not proposed: say why and go
   back to 1. Write up: the
   diff; every option with its p50 and p95 before and after, build time a
   refresh and a day against the budget, cadence and stored size, and why
   each was chosen or not; `fastest` query by query (the simulator printed
   it); and how each number is known. Where your host opens a pull request
   for review, open it with that as its body and `R pr --url <url>`; never
   merge it. Where sending the edit publishes it at once, do not send it:
   leave the annotations in the editable copy, do not run `R pr`, and put
   the write-up in the reply. A person publishes. Never build on a host or
   through a proxy to one: only a published version builds there.
5. `R end`. It gives back the lock `R begin` took (`improve-quality.md`,
   "One conductor at a time"); read the run with `R show` rather than its
   files.
6. **The history app:** `R publish-recording --package <copy>` builds it
   in a subprocess, and only after `R end`. "Rebuild the app" in
   `build-history-app.md` says whether this run needs one: with local storage the app is rebuilt
   once and new rows show without it, and with merged tables an unchanged
   `// Tables read:` line needs none. When it does, rebuild it in its own
   pull request (none for a local copy), and never merge it. Rebuild it even when the run
   stopped early or kept nothing.

**Rewriting callers.** A stored view or named query answers only a call of
it by name, so a slow ad hoc query that no rollup or copy serves stays slow
whatever is stored. When the person asks for it, or the run's request names
those queries, make each a stored named query and change its callers:

1. `R exec -- EVAL simulate --set <set> --from <baseline replay>
   --count-rows --rewrite-callers`. Each such query gets a stored result in
   the answer form; the report prints the `query:` to add (and the export, when
   the target model has an `export { }`). A result that nests, reads a given,
   or sits behind a row-level gate is never proposed: Publisher builds none of
   those. Choose and open the candidate as in step 2 and 3.
2. In the editable copy, add each named query with `#(materialize)` and
   its export. Copy the workload to `<set>/workloads/<name>-rewritten.jsonl`
   and change only those queries' `query` to `run: <name>`, keeping each
   qid, count and surface. That file is the candidate's change to its
   callers: say in the write-up which dashboard, app or person sends each,
   since a person changes them when it is published.
3. Dry run with `--candidate <copy dir> --rewritten-workload <that file>`,
   so the stored queries match the new calls, then build as in step 7.
4. Confirm against the baseline replayed with the old text:
   `R measure --confirm <candidate> --workload <rewritten file> --rewritten
   <qid,qid>`. Each named qid must return the baseline's rows for its old
   text, and is timed; any other query whose text differs is not compared,
   and the confirm says so. A rewrite whose rows differ is a wrong answer:
   check the named query's `order_by` and `limit` match the original's.

**The next step, offered in the reply.** A forecast is not a measurement,
and a local build on DuckDB is not the host's warehouse. Offer the person this:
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
predicted time for each query, before → after, and its measured time when
step 7 ran; the dry run's verdicts; where
the annotations are (the pull request, or the draft) for a person to
publish; and what could not be known before a build.
