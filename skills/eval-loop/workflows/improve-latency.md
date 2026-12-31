# Improve latency

Read `concepts.md` first, then `../reference/latency-concepts.md`: the goal,
the limits and the keep rule are there. The simulator and its options:
`../reference/query-performance.md`, section 4b.

**The forecast chooses; a build measures.** What a table really does is
measured only by a confirm replay over the built table. Where it is built
depends on the model server's connection:

- **Direct** (local DuckDB files, or your own warehouse credentials): a local
  Publisher builds `#(materialize)` and `#(rollup)` tables, so build and
  confirm here (step 3.7). A warehouse build writes tables and bills it: ask
  first.
- **A proxy to a host** (`type: "publisher"`): the tables are the host's. The
  candidate ends `predicted` and is confirmed on the host after a person
  publishes. `eval.py publish` and `R measure --confirm`
  refuse here, and their Fix line says what to do.

An extract needs a managed DuckLake destination
(`../reference/optimizing-locally.md`, "An extract, dry-run locally").

`R show` names the next step, command and all, and each `R` command
prints it as `Next:`.

**Goal:** materialization annotations that lower the target's latency (the
share over 1 second, the p95, the p50) with every answer unchanged, within
the refresh cadence and the build budget, each query's predicted time before
and after. Until a table is built its time is predicted: never quote a
simulated time as a table's.

1. **Baseline.** `R begin --task improve-latency --target <target>` (on a
   laptop it refuses unless the model server watches the target). Before any
   replay, set `serving` (step 2) and run `R exec -- EVAL simulate --set
   <set> --gates`. It reads the model's text and names each source no table can be built over because of
   an access gate, such as a row filter the source inherits. That holds for
   the model as it is written now, not for good, and it prints the shape that
   is allowed. Do not write that shape yourself: "When an access gate blocks
   the tables" (below) says what to suggest. In a package with an access gate
   your edit adds table annotations and nothing else (step 3.4).
   Then replay the unchanged model twice as in `measure-latency` (`R measure`,
   `R measure`): the second is the base, and each query's noise counts
   every such replay (`../reference/latency-concepts.md`, "The band, the
   floor and the noise"). Whether to ask before replaying, and how to make a
   replay cheaper, is `measure-latency.md`'s rule ("A replay costs warehouse
   time"); count the `--count-rows` queries with the replays. When the
   workload is too costly to replay twice again, two replays of the same
   model from an earlier workflow run can stand in: `R candidate ...
   --baseline-replay <first>,<second>` (oldest first, the last is the
   base), before the edit is in the watched
   package (it checks what the server serves now).
2. **The goal and limits.** Keep the defaults unless the instruction names
   others, and write them in `<set>/eval.toml` under `[performance]`
   (`freshness_hours`, `tail_ms`, `[performance.domain.<source>]`,
   `max_build_ms_per_day`; `../reference/query-performance.md`). Set
   `objective = "latency"` (only that objective names its lead option
   `fastest`), `serving` to where tables may live, and `source_bytes` for
   each source whose size the catalog reports. Say which limits you used.
   Cost is reported beside the speed of every option, and limited only when
   the person says so. In their words, and the setting:

   | They say | `[performance]` |
   |---|---|
   | "spend at most $5 a day" | `max_usd_per_day = 5` |
   | "no more than today" | `max_cost_vs_baseline = 1.0` (`1.1`: 10% more is fine). It needs no price |
   | "read at most 50 GB a day" | `max_bytes_per_day = 50e9`. It needs no price |
   | "weekly refresh is fine" | `freshness_hours = 168`; one domain: `[performance.domain.<source>]` |
   | "at most 10 minutes of builds a day" | `max_build_ms_per_day = 600000` |
   | "no query over 2 seconds" | `max_query_ms = 2000` |
   | "the cheapest that is fast enough" | `objective = "targets"`, with `tail_ms` |

   A limit is met only when the top of an option's range is within it. One
   that cannot be checked (a dollar limit on a warehouse whose cost cannot be
   predicted, or bytes nobody reported) is not met, and the report says what
   would settle it. When no option meets the limits, the report names what
   stopped each and the closest one: give both, and ask whether to change the
   limit. Never change it yourself.
   `serving` is the owner's rule:
   - `warehouse`: `#(materialize)` and `#(rollup)` tables, in the owner's own
     warehouse. Publisher needs permission to write there.
   - `lake`: `#(extract)` copies, in the managed lake.
   - `either`: both.

   Say in the reply which one you used and what it means. When nobody said,
   the default is `lake`: say that you assumed it. The report's `serving =`
   line has the words. `freshness_hours` is the owner's rule too: while the
   report marks it ASSUMED, ask how old an answer may be, and say in the reply
   that 24 hours was assumed.
3. **Loop** until the stop rules end it (`concepts.md`, "Candidate states":
   `R candidate` refuses a fourth candidate without `--max-tries N --why
   "..."`):
   1. **Options.** Read the dropped candidates for this target. Then `R exec
      -- EVAL simulate --set <set> --from <baseline replay> --count-rows`
      and `R options --simulation <its folder>` (stores each option and its
      per-query forecast). Without `--count-rows` a stored copy is never
      chosen. When the replay ran on a Publisher you started, add
      `--server-log <its publisher.log>`, so a source whose collation probe
      failed is forecast live rather than "collation unknown".
   2. **Choose** `fastest`. Do not pick a slower option because it builds
      less. When the simulation picked no table, say why for each table
      (the report does), name what would change it, and end: `R end
      --reason nothing_to_do`. That is a normal end, not a stop that needs a
      person. When it scored one that helps and did not pick it, or one whose
      time is not known, `R` names it: open it, or say so in the reply. When
      the report also names keys the slow queries share, do "A
      new source for a shared key" below before you end; when it names a
      source whose access gate blocks every table, do "When an access gate
      blocks the tables". The report, `R options` and `R end`
      say when one covers more of the slow runs than `fastest` speeds up: then
      do both, or say in the reply that it is open. When the workload's summary
      shows repeated answers or likely automated runs (`measure-latency.md`),
      put them in the reply too: neither needs a table.
   3. **Open the candidate** before editing: `R candidate --option fastest
      --title "..." --what "..."`. It is aimed at the queries the option is
      forecast to answer from a stored table; name others with `--targets
      <qid,qid>`. With neither, `R` refuses. An option already dropped in
      this run needs `--why` saying what is different. After an earlier candidate's
      confirm, first `R measure` the unchanged model once more, so the base
      is replayed beside this candidate (`R` says so when it was not).
   4. **Edit** (an agent writes it), in an editable copy: annotations only,
      by the `malloy-materialization` skill's authoring rule.
      - **In a package where any file has an access gate**, the dry run, `R
        candidate`, `R predict` and `R measure --confirm` refuse every other
        change to the model: a source, query, field, given, import, export or
        gate. (They pass a doc or `#(index)`, which changes no rows.) The import below, a lookup's measures and a rewritten caller's
        named query are then a person's to write: suggest them in the reply,
        with the table that needs them. Do not commit the edit before the dry
        run, which compares the copy with its last commit. No
        `refresh="incremental"` on a gated source: a row that changes owner
        stays with the old one.
      - A stored copy is `#(materialize)` on the source as written. An
        extract is `#(extract) into="<managed connection>.<name>"` on a
        source written as a query (that skill's `reference/serving.md`;
        simulate prints the line). Writing an existing source as a query for
        it changes the model, so a confirm leaves it undecided
        (`needs_approval`) for a person. Never write `storage=`.
      - Where a table's name needs a dataset (BigQuery), each `#(materialize)`
        takes `name="<dataset>.<table>"`, with a dataset that exists. A
        `#(rollup)` uses the dataset of its source's `#(materialize)` and
        needs a `name=` of its own only when that names none. With no dataset
        the dry run refuses the table (`needs_qualified_name`).
      - Every table annotation the edit writes (`#(materialize)`,
        `#(rollup)`, `#(extract)`) takes `freshness.window`, from
        `[performance] freshness_hours` (`"24h"`, or `"1h"`). A
        package-level `materialization.schedule` cannot be combined with
        sources that declare freshness.
      - Before a `#(rollup)` or a stored view or query, follow the source's
        `where:`. When it inherits a `where:` from a base declared in another
        file, add a bare, unexported `import` of that file to the target's
        model path (set.json `targetModelPath`) in the same edit, or
        Publisher refuses every query routed to the table (403
        `INHERITED_FILTER_UNVERIFIED`). Simulate prints the line
        (`inherited_filter_unverified`). Outside a package with an
        access gate, this import is the one edit that is not an annotation. In
        one, the dry run refuses a table the edit adds: leave it out. One that
        was there stays: suggest its import.
      - A stored result on a view or named query the workload already calls
        is `#(materialize)` on that definition. An ad hoc query gets none:
        a stored result serves only a call by name. With `--answers`,
        simulate proposes the answer form (a new named query, its caller
        rewritten): a model change, so put the lines it prints under `model
        changes` in the reply for a person, not in this edit. See
        "Rewriting callers" below.
      - An option that stores a table where `serving` does not allow: `R
        reject --reason serving_rule`.
      - Never split or restructure an existing source here. A new source is
        allowed only as a proposal: "A new source for a shared key" below.
   5. **Dry run.** `R exec -- EVAL simulate --set <set> --from <baseline
      replay> --candidate <copy dir> --count-rows`. Locally the copy is
      `[model] repo`, the watched package. It loads the copy without
      building and says whether each table would serve and each extract is
      planned. Fix any load error it names and dry-run again.
      **Then replay under simulated materialization** before any build that
      writes into a warehouse (optional on a local package's own DuckDB): it
      sends every workload query through the router and shows which table
      answers each, and every query the router refuses, which the dry run
      cannot. Restart the model server with `EVAL serve model --set <set>
      --watch-env <env> --materialize-simulate` (`--stop` it first), replay
      (`R exec -- EVAL query-replay --set <set> --queries <workload> --label
      <sim label>`), and rerun this step with `--served <sim label>`,
      keeping `--count-rows`. Coverage is then exact; times stay predicted.
      Fix each `REFUSED under simulation` line in this candidate and replay
      again. Restart without `--materialize-simulate` before 3.7.
   6. **Decide.** The report's "dry run:" line says one of four things:
      - **Tables would serve, or extracts are planned:** `R predict --metric
        p95_ms --before <x> --after <y> --basis predicted --dry-run serves`.
        Direct connection: go to 3.7. Proxy: go to step 4 (Propose it).
      - **No table would serve,** or far less: `R reject --reason
        no_table_serves|worse_than_predicted`, back to 3.1.
      - **Not checkable here** (every extract refused
        `extract-origin-unreachable`, or no build plan for an extracts-only
        package): `R predict ... --dry-run not_checkable`, go to step 4. Never
        reject it as `no_table_serves`.
      - **The package does not load** (`<file>:<line>: [<code>]` findings).
        When every finding is `extract-into-invalid` or
        `extract-destination-unconfigured`, configure a managed DuckLake
        destination (`../reference/optimizing-locally.md`) and dry-run
        again, or `R predict ... --dry-run load_fails` and say no dry run
        checked the extract. Any other finding is a mistake in the edit: fix
        it and go back to 3.5.

      `constraint` is for a limit the dry run showed broken (the build
      budget), never for "the build takes longer than it saves".
      **A string comparison the table cannot prove:** when a replay's path
      report passes over the table with `COMPARISON_SEMANTICS`, or with
      `ROW_LEVEL_GATE` and a `detail` that says so, no table on that source
      serves under that filter. Reject (`--reason no_table_serves`), pass that replay to every
      later `simulate` with `--blocked-by <replay>`, and name the Publisher
      fix in the reply (`GATE-BLOCKED`, owned by Publisher).
   7. **Build and confirm, on a direct connection.** The model server runs
      without `--materialize-simulate` (`eval.py serve` does not set it; a
      scaffold's `npm start` does). Build after the last edit: `malloy-pub
      materialize --url <model server> --environment <env> --package
      <target> --wait` (not installed: `npx @malloy-publisher/cli@latest`
      in place of `malloy-pub`). Then `R measure --confirm <n>`, `<n>` the
      candidate's number (or its id, `<workflow>_c<n>`): it replays the
      workload its base replayed over the tables, compares, and decides by
      the latency keep rule, and prints the decision with its numbers; both
      are stored (`../reference/latency-data.md`). Only this replay finds a
      query the router refuses once the table exists.
      - Any edit to the watched copy unbinds the build: replay before the
        next edit.
      - Times from another session or server are not comparable: quote
        speed against this candidate's base, replayed on the same server.
      - Dropped for changed rows or a failed query: name each query and its
        error or rows, and who owns it. A 403 `INHERITED_FILTER_UNVERIFIED`
        with `unresolved_declaration` is Publisher refusing the table: add
        the import from step 4 (in a package with an access gate, leave out
        a table the edit added), open a new candidate with the same option,
        build and confirm again. Its other reasons (`redefined_field`,
        `unrecorded_join`) are Publisher's (`malloy-source-unreachable`).
      - Kept: write the measured numbers beside the forecast, then calibrate:
        `R exec -- EVAL simulate --set <set> --check <the simulation>
        --against <this confirm replay>` prints the day's cost, predicted and
        measured, part by part, and writes `check-<replay>.json`; pass
        it to later runs with `--calibrate <file>`, or copy its values into
        `[performance]`. It holds for these server settings only (another
        `PUBLISHER_DUCKDB_THREADS` or machine needs its own).
      - **Under load.** The replay sends one query at a time. Past
        `PUBLISHER_QUERY_MAX_CONCURRENT` (32) queries are refused 503, and
        one package's DuckDB queries run in turn. For a surface many people
        open at once, run `python3 <eval-loop>/scripts/surface_load.py --set
        <set> --queries <workload.jsonl> --surface <name> --users 1,4` on
        the base and the candidate, and report time to last tile.
      - Undecided for no measured gain (`no_measured_gain`): every answer
        held and nothing got slower, and no query it was aimed at got faster
        beyond the band, the floor and its noise. It is not kept. Replay it
        once more when the machine is quiet, or treat it as dropped.
      - Undecided because a query it aimed at was not measured
        (`aim_not_measured`): the confirm replay must run every query the
        candidate aimed at. Replay it again with no `--only` or `--slice`
        that leaves one out.
      Kept, or `needs_approval`: calibrate (above) and commit the edit in the
      copy, one that waits for a person on a branch of its own (step 4). Only
      "A new source for a shared key", when the report names one, or a rewrite
      somebody asked for may follow; then step 4. Dropped, or undecided
      for any other reason: `R undo`, then back to 3.1, until the stop rules
      end the loop.
4. **Propose it** (`predicted`, or measured in step 7; one refused in step 7
   is not proposed). Write up the diff; every option with p50 and p95 before
   and after, build time a refresh and a day against the budget, cadence,
   stored size, and why chosen or not; `fastest` query by query; and how each
   number is known. When callers must change, say who changes each, and what
   the builds cost a day against the query time they save. An edit that waits
   for a person goes on its own branch (`git switch -c proposal/<name>`, then
   commit), so a kept edit can ship without it. Where your host opens a pull
   request, open it with that body and `R pr --url <url>`; never merge it.
   Where sending the edit publishes it, do not send it: leave it in the copy,
   skip `R pr`, and put the write-up in the reply, with what `R end` says of
   publishing it. Store a diff you set aside in the record, since a file is lost
   with the machine: `R model-edit --candidate <id> --diff <file>`, then `R push`. Never build on a host or through a proxy.
5. `R end` (it gives back the lock), with no `--reason` after a keep:
   `nothing_to_do` is only for a run that ends at step 3.2.
6. **The history app:** `R publish-recording` after `R end`, even when the
   run stopped early (`R end` prints it as it works for this set: with
   `--package <copy>` only when no history package holds `[storage] dir`);
   `build-history-app.md` says whether a rebuild is needed.

**Lookup models.** Some models store a figure that cannot be added up, such
as a unique count, once per key, and guard its measure so it answers only for
one row: `pick null when count(unique_visitors) > 1 else
unique_visitors.max()`. That is a lookup, not a distinct count. **Never add up
or average such a measure**, in a query, a rollup or a new measure: a visitor
seen in two weeks would count twice.

`simulate` names each lookup measure, and with `--count-rows` checks its key:
the most rows any key holds must be 1. The key is every field the queries group
or filter by, and the field the source's access gate reads. When a key holds
more, nothing is proposed, and the report names a field that completes the key
when it finds one. Otherwise write what it prints:

```malloy
measure:
  #(rollup) grain=["region", "site", "week"]
  lookup_rows is count()
  #(rollup) grain=["region", "site", "week"]
  unique_visitors_stored is unique_visitors.max()
  unique_visitors_one_row is pick null when lookup_rows > 1 else unique_visitors_stored
```

- `#(rollup)` goes on the two stored measures, never on the `pick`: that one
  is not built, and runs live.
- A gated source must declare the gate itself, with the gate's field in the
  grain. One that inherits its gate runs live: it needs a new source over the
  table, with its own gate, which a person writes.
- An extension that adds a `where:` is not answered by its base's rollup.
  Write the measures on the extension itself.
- `count()` is stricter than `count(x)`: two rows holding the same value pass
  the old guard, and give null under this one. Compare the two measures'
  answers, and report each difference as a repeated key, never as noise.

**Rewriting callers.** A slow ad hoc query that no rollup or copy serves
stays slow whatever is stored. When asked, make each a stored named query
and change its callers:

1. `R exec -- EVAL simulate --set <set> --from <baseline replay>
   --count-rows --rewrite-callers` prints the `query:` to add (and the export).
   A result that nests, reads a given, groups by nothing, or sits behind a
   row-level gate is never proposed; one that groups by nothing works as a
   source of one row ("A new source for a shared key", step 3). Choose and
   open the candidate as in steps 3.2 and 3.3.
2. In the copy, add each named query with `#(materialize)` and its export.
   Copy the workload to `<set>/workloads/<name>-rewritten.jsonl` and change
   only those queries' `query` to `run: <name>`, keeping qid, count and
   surface. A person changes the callers.
3. Dry run with `--candidate <copy dir> --rewritten-workload <that file>`,
   then build as in step 3.7.
4. `R measure --confirm <candidate> --workload <rewritten file> --rewritten
   <qid,qid>`. Each named qid must return the baseline's rows for its old
   text; differing rows usually mean the named query's `order_by` or `limit`
   differs. Name every rewritten qid: one left out is never compared, and when
   a stored table answers it the candidate stays undecided. It is never kept
   by itself: callers must change to gain from it, so when every rule holds it
   is undecided with `needs_approval`.

**A new source for a shared key.** Several slow queries may each work out the
same groups from the raw rows again: one row per order, or per site and
season. No annotation on the existing sources fixes that. `simulate` reports
each key two or more slow queries on one source share: the queries, their share
of the slow runs, and with `--count-rows` how many keys there are. That is
evidence, not an option. You write the source; no script writes Malloy, and a
person approves it.

1. **Read each query the report names.** One row per key can answer it only when
   every field it groups or filters by has one value per key, and every measure
   can be worked out from what the row holds. Rewrite only those. Keep a total
   as a sum, never an average, and never add up a distinct count across keys.
2. **Score it, then open the candidate**, before you edit. `simulate` cannot
   propose this table, so write it in a JSON file: `[{"kind": "<kind>",
   "source": "<new source>", "rows": <keys>, "answers": [<qids you will
   rewrite>]}]`. The kind is the annotation step 6 writes: `materialized` for
   `#(materialize)` where `serving` is `warehouse`, `extract` for `#(extract)`
   where it is `lake`, and either pair under `either`. Then `R exec -- EVAL simulate --set <set> --from <base replay>
   --tables <file>`, `R options --simulation <its folder>`, and `R candidate
   --option <its option> --simulation <its folder> --title "<what the edit
   does>"`. The run's own options stay as they are. A time it cannot forecast reads "not known": that is
   no reason to stop.
3. **Write the source in the copy, with no annotation yet**: `source: <new
   source> is <base> -> { group_by: <the key, and fields with one value per
   key> aggregate: ... } extend { ... }`. Leave every existing source as it is,
   so a query you do not rewrite is unchanged. Compile it (`compile_model`,
   scope `package`). In a package with an access gate, write nothing: suggest
   the source in the reply, with the checklist below.
4. **Rewrite the queries** in a copy of the workload, as in "Rewriting callers"
   step 2: change only `query`, and keep qid and count.
5. **Check the rows, before the annotation.** An `#(extract)` with no built
   table refuses its queries, so this comes first. With the copy served, replay the
   rewritten file: `R exec -- EVAL query-replay --set <set> --queries <rewritten
   file> --label <label> --cold --baseline <base replay> --rewritten
   <qid,qid>`. It says for how many the new text returned the old text's rows.
   Fix each one that did not, or put its old text back and say so.
6. **Add the annotation** of step 2's kind, with its `freshness.window`.
   **Dry-run it (step 3.5), then `R predict`** (step 3.6). `predicted` means a
   person decides. Propose it (step 4) with the source, each rewritten query
   before and after, and the rows check. When no query can be rewritten with
   the same rows, `R reject --reason other` and say why.

It is never kept by itself. A confirm replay (step 3.7, with `--workload
<rewritten file> --rewritten <qid,qid>`) measures it, and when every rule holds
the result is undecided with `needs_approval`: propose it with the measured
numbers.

**When an access gate blocks the tables.** `simulate` names each source slow
queries read that no table may be built over: the fields its gate reads and its
share of the slow runs. **Only suggest a new source.** A person writes and merges
it, and a later run may measure it: a mistake there shows a caller rows that are
not theirs. A gate that comes through a join has no such way out.

**Predict what each suggested source would save.** Write them all in one file,
as in step 2 of "A new source for a shared key". `rows` is what the source would
hold for every caller, not for one given's value: when you cannot count it, leave
`rows` out and report no prediction. `answers` is the slow queries that would
move, and `build_ms` the slowest of them. Then `R exec -- EVAL simulate --set
<set> --from <base replay> --tables <file>` and `R options --simulation <its
folder>`, with no `R candidate`. This simulation has a folder of its own and is
stored beside the run's options, which stay the ones to choose from. Compare the
source's line (not `fastest`, which leaves it out) with those options.

Say in the reply which source, its share, its prediction, the gate's fields,
the slow queries that would move, and this checklist. **No script checks the
checklist.**

- The new source has the same gate as the one it replaces, word for word,
  written above `source:`.
- Every field the gate reads is a bare name in the copied part's `group_by`,
  not renamed or worked out, there or after.
- The copied part has no `limit:`, `top:`, `all()`, window function or second
  stage: it runs over every caller's rows, before the gate.
- Every `where:` of the old source, and of each source under it, is copied.
- No field the old source hides is given out (`except:`, `private`, `internal`,
  or not in its `accept:`).
- To hide the gate's field, add this to the new source, with both lines: with
  `internal:` alone, every other field is private too. The gate still reads the
  field, and a caller can still ask for it by name.

  ```malloy
  include {
    public: *
    internal: area
  }
  ```

- The `given:` is still the imported one, and still `#(secure)`.
- The ungated table is read inline. No source or export gives it a name that
  anyone can query.
- `freshness.max` is set beside `freshness.window`. A row that changes owner is
  still shown to the old one until then, or for twice the window when it is not
  set. Never `refresh="incremental"` here: the row would stay with the old one.
- The caller runs the old query when the new one returns no rows, for a key
  newer than the table (`when_empty`, `../reference/query-performance.md`).
- A given that holds several values, only some of them new, gets rows without
  the new ones. Such a query stays on the old source, unless its caller can ask
  for one value at a time.
- Whoever can read the stored table itself can read every caller's rows.

**After a person has merged it**, measure it: replay the old queries, then the
rewritten ones with `R exec -- EVAL query-replay --set <set> --queries
<rewritten file> --label <label> --cold --baseline <base replay> --rewritten
<qid,qid>`, each line with its `when_empty`. Ask for a key the table lacks too:
on local DuckDB files, take the new key's rows out, build, and put them back.
Otherwise the replay prints `NOT TESTED: a key the stored table lacks`: say so.

**Offer in the reply:** publish the candidate as a test package on a
non-production host (`<target>_test`), let the host build, then confirm with
`R measure --confirm <candidate> --candidate-package <target>_test
--baseline-package <target>` (`measure-latency.md`). After it is published,
`measure-latency` with `--confirm <candidate>` measures the real effect.

**Reply:** lead with the largest saving, even when it needs a change to the
model or to the calling application. Label each number: *counted* (from the
log), *predicted* (the simulator's) or *measured* (a replay's). Rank each
source you suggest among the options, as "predicted", and say that a person
writes it when an access gate is why. With no prediction, say so and why, and
never say that no table comes close to another option, such as reusing answers
in the application. Then: this run's page in the history app; the goal and
limits used; each option's p50 and p95 before and after, build time against the budget,
and why chosen or not; the chosen option's predicted (and, after step 7,
measured) time per query; the dry run's verdicts; where the annotations are
for a person to publish; and what could not be known before a build.

**The cost, in the same reply.** Copy the `cost:` block of the simulation's
report, for the option you propose. Say, in this order:

1. When it costs more than it saves, that sentence first, with how rare a
   refresh would have to be to pay. It is still the option you propose: the
   aim is speed, and the person decides.
2. Today's day, in the report's own word for it (*measured*, *from dry runs*
   or *partly unknown*), and the day with the option, *predicted* low to high,
   each in bytes (or database time), with dollars where there is a price, and
   whose price it is.
3. What the range comes from: the queries still live, the reads of the tables,
   the builds. Name the widest part and what would narrow it.
4. The reads between two refreshes that pay for each table's build, beside how
   many the log shows. Report it; never refuse a table for it.
5. The same option refreshed weekly, when the owner allows older answers.
6. What is not in the numbers. An unknown is "not known", never $0.

For example:

    Cost (BigQuery on demand, billed by bytes read)
      Today, measured: 9.29 GB a day, $0.05 at list price.
      With the two tables, predicted, refreshed daily: 8.16 to 11.9 GB a day (12% less to 29% more).
        Still answered live: 3.24 GB. Read from the tables: 0.04 to 2.83 GB. Builds: 4.88 to 5.87 GB.
      checklists pays for its build after 1.8 to 5.1 reads; the log shows 3.6 between refreshes: about even.
      site_seasons needs 1 read and gets 0.26: refresh it every 4 days or less often.
      Refreshed weekly: 3.98 to 6.91 GB a day (26% to 57% less).
      Not counted: the free first TiB a month, discounts, this run's own replays.
