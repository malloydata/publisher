# dbt as a pipeline origin

> **Status: proposed. A design; nothing in it ships.** This page is the dbt kind of
> [external pipeline](external-pipelines.md): how Publisher runs Apache dbt-core in a child process
> as part of a build, the same way it runs dlt for ingest ([ingest](ingest-design.md)), and how it accepts the signal
> of a dbt run that happened elsewhere. The [dbt roadmap](dbt-roadmap.md) stays the roadmap; this
> page is the design its [S13](dbt-roadmap.md#the-open-source-primitives) and phases P6 to P8 point
> at. The shared child contract (transport, framing, secrets, identity, cancel) is in
> [external pipelines](external-pipelines.md#2-the-child-contract) and is not restated here. Every
> name introduced on this page is pending unless it says otherwise;
> `#(pipeline)` and its `dbt=` key are decided. "Decided" below means confirmed directly;
> "relayed, to confirm" means a ruling carried from another review that is not yet confirmed.

## 1. Two ways a dbt run reaches Publisher

**Decided:** Publisher running dbt is an option beside the external-run path, not a replacement for
it.

| Path | Who runs dbt | How Publisher learns of it |
| --- | --- | --- |
| **The dbt child** | Publisher, as a [pipeline child](external-pipelines.md) in a build, started by an on-demand run, the [standalone scheduler](materialization.md#the-standalone-scheduler) or a host's control plane | the results of the child's own dbt steps ([§4](#4-plan-run-and-manifest)) |
| **An external run** | dbt Cloud, Airflow, Dagster, a cron job, a developer's laptop | the run-finished hook, [S6](dbt-roadmap.md#the-open-source-primitives)'s `table-changes` route, as the roadmap describes it. Its run start (decided) is `invocation_started_at` from the run results it is sent, or `runStartedAt` on the body (`dbt refresh --run-started-at`); with neither, the route refuses the call with `table-changes-run-start-missing` |

A `publisher.json` key chooses the path, with the values `child` and `external`. Its name is
pending: the change list proposed `dbt.engine`, which the roadmap's
[names](dbt-roadmap.md#the-names) already use for the dbt version (`"dbt-core@1.12"`), so one of
the two meanings needs another name. This page calls it "the engine key".

Both paths feed the same [S6](dbt-roadmap.md#the-open-source-primitives) core and emit one
"new data arrived" batch per run ([inputs §6](inputs.md#6-drift-and-recovery)). On the external
path, everything on this page about the child does not apply: Publisher reads the artifacts it is
given and holds no dbt credential.

This reverses the roadmap's earlier ground rule that Publisher never runs dbt
([ground rules](dbt-roadmap.md#ground-rules)).

## 2. The dbt child

**Decided:**

- **`profiles.yml` is generated, and only inside the child.** Publisher generates it from the
  package's Publisher connection (`dbt.connection`), with the target named by `dbt.target`, inside
  the child's private temporary filesystem. No `profiles.yml` is read from the package, and none is
  written anywhere else. Its credential fields read `DBT_ENV_SECRET_*` environment variables, which
  dbt allows only in `profiles.yml` and `packages.yml` and scrubs from its logs
  ([`env_var`](https://docs.getdbt.com/reference/dbt-jinja-functions/env_var)); Publisher sets them
  by the child contract's secrets-by-name rule
  ([external pipelines §2](external-pipelines.md#2-the-child-contract)). The temporary filesystem
  protects the credential at rest; a project macro can still read the environment it runs in.
- **dbt dependencies are vendored at publish, so a run has no egress for packages.** The author,
  or the author's CI, runs `dbt deps` and commits `package-lock.yml` (dbt 1.7 and later) and
  `dbt_packages/`. Publish runs no Python
  and renders no Jinja. The serving Publisher carries no Python tool and has no egress to package
  hosts, so it cannot run `dbt deps` itself. The check is based only on what is committed
  (decided 2026-12-12): `package-lock.yml`'s resolved entries (a version, or a commit SHA for a git
  package) and the `dbt_packages/` tree. A project that lists no packages in either
  `packages.yml` or `dependencies.yml` (dbt reads both) needs neither a lock nor `dbt_packages/`,
  and publish checks both files before it exempts the project.
  Otherwise publish checks, offline, that the tree matches its lock: every lock entry has its
  `dbt_packages/<name>` directory, and the tree holds no package the lock does not list. It does
  not re-hash `packages.yml` (so `env_var()` there is fine, since publish renders nothing), and it
  does not compare a hub package's `dbt_project.yml` `version` field, which dbt treats as
  cosmetic. A git package's commit SHA cannot be checked from the vendored tree, and is not.

  A failed check refuses the publish. For integrity, Publisher hashes the
  committed `dbt_packages/` tree at publish and stores the hash with the version, and a run
  verifies the tree against it before it starts. That proves the run uses what was published, not
  where the packages came from. Publisher never resolves deps itself, in a build runner or
  elsewhere.
- **A Postgres run's `threads` count against its connection's build pool.** A dbt run on a
  Postgres connection is a reservation, like a DuckDB attach to Postgres
  ([build runner §7](build-runner.md#7-database-sessions)), from that connection's `build` pool
  (since 0.27.0 sessions are pooled per connection; the [database-sessions design](database-sessions.md),
  #2456, merged; the Postgres broker is built, #2461). As this design reads it (relayed,
  to confirm): Publisher reserves `threads + 1` sessions, since dbt holds one connection
  on its main thread beside its worker threads, and writes `threads` into the generated profile
  from the sessions granted. A reservation above the build pool's size waits, and then fails the
  run with 503.
- **Selection.** A run's selection comes from its plan ([§4](#4-plan-run-and-manifest)). dbt has no
  `unique_id` selector method
  ([node selection methods](https://docs.getdbt.com/reference/node-selection/methods)), so the
  wrapper maps each planned `unique_id` to its `fqn` from the committed manifest and selects on the
  command line: `dbt build --select "+fqn:<dotted fqn>" "+fqn:<dotted fqn>" …
  --exclude "resource_type:snapshot"` (decided). An `fqn:` criterion also matches every node whose
  fqn it prefixes (`fqn:shop.orders` matches `shop.orders.daily`), so before writing anything the
  wrapper checks each criterion, the build's and a snapshot step's, against the committed manifest
  and refuses the run when a criterion's `fqn:` part, before the `+`, matches any node other than
  the one it was written for (decided). The parents
  the `+` adds are intended, unplanned parents included, and are never a reason to refuse. Refinement, relayed, to confirm: the
  wrapper adds `--indirect-selection eager` on the command line, which overrides a
  `flags.indirect_selection` in the project, because the test gate ([§5](#5-tests)) needs every
  test of a selected node to run. It writes no
  selector file, since a generated `selectors.yml` would replace the customer's own (a
  `default: true` selector included), and dbt has no flag that names another file. What the
  selection covers:
  - **Each injection point with its parents** (`+`), so in place a mart is never rebuilt over
    parents the run did not refresh. The plan decides injection points only; the selection is a
    superset of it ([§4](#4-plan-run-and-manifest) says what a parent outside the plan reports).
  - **Not ancestor snapshots** (decided). `--exclude "resource_type:snapshot"` keeps a snapshot's
    cadence its own ([§6](#6-snapshots)). Ancestor seeds are rebuilt with every run, from the
    committed CSV (decided).
  - **A planned snapshot** (refinement, relayed, to confirm). A snapshot the plan names
    (an injection point over a snapshot) runs in the same run, as its own `dbt snapshot --select
    "fqn:<dotted fqn>"` step, since the build's exclusion would drop it. It runs **before** the
    build, so it captures the state of any model it reads as of before this run's rebuild of that
    model; a snapshot meant to capture the rebuilt state needs its own later run. `dbt snapshot`
    runs no tests, so the planned snapshot's own tests join the follow-up test step below.
  - **Tests the exclusion would drop** (decided). dbt drops a
    test whenever any of its parents is excluded, in every indirect-selection mode, so a test over
    a selected model or seed and an excluded snapshot would never run. The wrapper finds those tests in
    the committed manifest, together with the tests of any planned snapshot, and runs them by name
    (each `fqn:` checked against the committed manifest first, as the build's are, so a prefix
    never selects an unplanned test),
    `dbt test --select "fqn:<test fqn>"`, after the
    build and before anything binds; their outcomes count as the build's own, and a failure there
    fails the tested node's built descendants too ([§5](#5-tests)). An alternative to probe:
    `--exclude-resource-type snapshot` (dbt 1.8 and later) in place of the `--exclude`, which may
    keep such tests in the build itself.
  - `dbt.select` and `dbt.exclude` keep their meaning, the nodes `dbt import` binds; a node they
    leave out has no injection point, and a run builds it only as a parent.

  In place, the child passes no `state:` selection and no `--defer` (this follows from the
  selection decision, since the selection is generated): a customer's own selectors and deferral
  apply to the customer's own invocations (an external run), not to the child. In generations mode
  ([§3](#3-where-the-data-lands)), Publisher owns both (relayed, to confirm).
- **One result set per run** (refinement, relayed, to confirm). Each dbt invocation in a
  run (a planned snapshot step, the build, the follow-up tests, a clone) overwrites
  `target/run_results.json`. The wrapper collects each step's results as it finishes, from
  `dbtRunner`'s result object or a target path of its own per step, and merges them into the one
  result set [§4](#4-plan-run-and-manifest) maps to outcomes.
- **Hosted, the child needs runner isolation,** the same as dlt ([§9](#9-hosted)).

**Relayed, to confirm:**

- **An image variant of its own.** The `-dbt` image variant shares one child
  protocol and one Python base with `-dlt`
  ([external pipelines §4](external-pipelines.md#4-images)). It carries Apache dbt-core and
  adapters only, never the proprietary `dbt` package, each pinned by hash. Adapters are added one
  at a time, starting with postgres, snowflake, bigquery, databricks and duckdb. The wrapper runs
  dbt through its programmatic runner (`dbtRunner`) and sends dbt's own logs to stderr, so only the
  wrapper's events reach the NDJSON channel.
- **Parse.** The committed `manifest.json` serves the pull-request check and publish: neither runs
  dbt to parse. A run re-parses the project in the child and compares the result with the version's
  committed manifest before it builds anything; a mismatch fails the run with `dbt-manifest-stale`. The comparison covers the node set and, per node, its `checksum`,
  `depends_on` and `config`. It excludes what the target decides (`database`, `schema`,
  `relation_name`, and the naming keys `database`, `schema` and `alias` inside `config`, which a
  project may derive from `target`, as `alias=target.name ~ '_orders'` does) and what every
  invocation changes (`generated_at`, `invocation_id`), since the generated profile's target need
  not match the one the committed manifest was parsed with. The names those keys produce are
  checked separately, against the checked set ([§10](#10-ownership)). Other `config` a project
  derives from `target` makes the comparison fail; such a project commits a manifest parsed under
  the generated target.
  [§4](#4-plan-run-and-manifest)'s cloned-node relations rest on this parse, so they are relayed
  with it. [§10](#10-ownership)'s parse-only child, and the build child's failing before it writes
  when its resolved names differ from the checked set, are decided.


## 3. Where the data lands

**Decided:** in place by default, generations opt-in.

### In place (the default)

dbt writes where its project says, with its own materializations, incremental models included.
Each dbt model's relation is an **input** with a contract, as [inputs](inputs.md#2-contracts)
defines it: the `#(pipeline) dbt=` source is its injection point, and the `#(pipeline) dbt=` provider resolves
its handle to the relation the run actually wrote (`results[].relation_name` in
`run_results.json`). Package versions share these relations, as they do today (relayed, to confirm). The contracts and generated files follow the layout the semantic-interop design sets out (its proposal 9): the contracts in `contracts/<connection>.malloy`, and the generated semantics in
`generated/dbt/`.

**Past its bound, a source over an in-place relation is refused** (decided, planned; freshness
Decision 13). A dbt output is never live: it has no Malloy query behind it, only the relation dbt
wrote. So a source over it serves the relation within its bound, and past its `freshness.max`
(Decision 12's default of twice its window applies) it is refused, `409 SOURCE_REFUSED` with
`load-table-expired`, as an extract or ingest source is, rather than answering from an old relation
indefinitely. dbt in place is not built yet: when it is, a source past its bound is refused, as in
generations mode, with no warning release first.
A stored table over the relation follows its own fallback ([§8](#8-freshness-and-scheduling)).

**What in place cannot promise.** dbt writes a relation before Publisher can check it. A plain
source over a dbt relation (one with no stored table of its own) sees a changed shape from the moment dbt replaces the relation, until
Publisher's check refuses the handle. Stored tables over it are protected, since the run does not
rebuild them over a relation that fails its contract ([inputs §4](inputs.md#4-the-binding-check)).
Two things narrow the window:

- **Publisher checks per node, as each node finishes,** from the child's node events, not once at
  the run's end.
- **Recommended: dbt's enforced model contracts** (`contract: {enforced: true}`) on every
  injection-point model. dbt checks an enforced contract before it writes
  ([model contracts](https://docs.getdbt.com/reference/resource-configs/contract)), so a shape
  change fails the dbt node instead of reaching a reader, as long as the dbt contract also keeps
  the columns every serving version's Publisher contract requires: a project that changes a model
  and its dbt contract together still reaches an older version's plain sources over it before Publisher's
  check refuses it. An incremental model with an enforced
  contract needs `on_schema_change` set to `append_new_columns` or `fail`.

### Generations (opt-in)

Each run writes a versioned schema, one per run, and the version's handles swap to it atomically
when the run binds. Readers of one version never see a half-built run, and a rolled-back version
keeps the generation it was bound to. Planned snapshots are the exception: they write their own
stable schema, outside the generation, before the build ([§6](#6-snapshots)), so plain sources over a snapshot can
see a new snapshot while the previous generation stays bound, even when a later model fails. Offered only on warehouses with zero-copy clones: Snowflake,
BigQuery and Databricks. Readers outside Publisher reach the current generation through stable
alias views, which the swap repoints.

**Relayed, to confirm:**

- **A run binds whole.** A generation is one consistent batch
  ([inputs §6](inputs.md#6-drift-and-recovery)): every node the run selected binds together, or
  none does. Planned snapshots are outside the batch, since they are never part of a generation.
- **Carried forward by `dbt clone`.** Nodes the run did not select, and incremental nodes, are
  carried into the new schema with [`dbt clone`](https://docs.getdbt.com/reference/commands/clone),
  so the generation is complete without rebuilding them. A selected incremental node is cloned
  first and then built in the new schema, so its incremental run starts from the previous
  generation's rows and processes the new input; its build's final outcome is its entry in the
  batch. What that rests on:
  - `dbt clone` makes a zero-copy clone only where the warehouse has one (Snowflake, BigQuery,
    Databricks). Elsewhere it makes pointer views, and on Databricks it also makes views for
    row-filtered or masked tables. dbt-databricks clones are shallow.
  - Pointer views and shallow clones read the previous generation. So either reclaim keeps every
    generation that a bound generation still references, or the design uses deep clones and
    rebuilds views. Open ([§11](#11-open-decisions), Decision 1).
  - `dbt clone` needs the previous generation's `manifest.json` as `--state`, so Publisher keeps
    each generation's dbt artifacts with it.
- **Publisher owns `state:` and `--defer`** in this mode. A run either clones from the previous
  generation or defers to it, never both.
- **The first generation** (relayed, to confirm). The first run in generations mode has
  no previous generation to clone from or defer to, so it builds every node its selection reaches,
  with no clone and no defer, and binds when that whole build is complete. Unselected nodes it
  does not reach are absent from the first generation until a later run selects them; a source
  over one answers as before a provider's first build. The same holds for any node, incremental
  included, that a later run selects and no bound generation holds: with nothing to clone, it is
  built in full in the new generation.
- **A dependent reads only a bound generation.** Past its bound, a source over a dbt relation is
  refused rather than answering from that generation, as in place (decided, planned;
  [freshness](freshness.md#5-open-decisions), Decision 13).

How a generation's schema is named, and when an unbound generation is reclaimed, is open
([§11](#11-open-decisions)).

## 4. Plan, run and manifest

**Decided** ([materialization architecture](materialization-architecture.md#open-decisions),
Decision 2): dbt is the `dbt` runner of the one pipeline origin kind, a run of the dbt child is one
more plan entry of its package's run, the plan entry is per `#(pipeline) dbt=` injection point, and
run status and manifest entries come from `run_results.json`, per node. The details below are
relayed, to confirm.

**Relayed, to confirm:**

- **The origin.** dbt is the `dbt` runner of the one pipeline origin kind
  ([external pipelines §3](external-pipelines.md#3-one-origin-kind-for-pipelines)).
- **The plan entry is per `#(pipeline) dbt=` injection point,** keyed by its dbt node's `unique_id`. Decided:
  the plan decides injection points only; the run's selection is a superset ([§2](#2-the-dbt-child)). A
  parent that is itself an injection point, though not in this run's plan, is rebuilt all the
  same (in place, or in generations mode in the new generation, binding with it), so it gets a manifest entry and a `changed[]` item exactly as a planned one does. A
  parent that is no injection point gets no manifest entry, since nothing in the package reads it
  through a provider, but the relation it wrote is still named in `changed[]`, so a reader
  elsewhere that reads it by table path (another package's plain relation) is told.
- **Run status and manifest entries come from `run_results.json`, per node**
  ([run results, schema v6](https://schemas.getdbt.com/dbt/run-results/v6.json)). When the run
  ends, the merged results of every dbt step the run took ([§2](#2-the-dbt-child)) are read, not
  one `target/run_results.json`, which each step overwrites. Each status maps to an outcome:

  | `run_results.json` status | Outcome |
  | --- | --- |
  | `success` (a model, seed or snapshot) | succeeded: a manifest entry, and named in `changed[]`, even for an incremental run that added no rows |
  | `pass` (a test) | succeeded |
  | `warn` (a test) | succeeded, with `test-failed` at warning severity ([§5](#5-tests)) |
  | `no-op` | succeeded, not named in `changed[]`: nothing was written |
  | `error`, `runtime error`, `skipped` (a model, seed or snapshot) | failed: in the manifest's `failures` and named in `failed[]` |
  | `fail` (an error-severity test), or `error` or `skipped` on a test | the **tested model's** relation is failed: in `failures` and named in `failed[]`; the test node itself is never in either. The tested model is the test's `attached_node`; a test with none (a singular test) fails every model, seed or snapshot in its `depends_on` that the run built, and each of their dependents is held as [§5](#5-tests) says |
  | `partial success` (a microbatch model) | failed, as above. Some batches were already written in place, so readers of the relation may see part of the new data; its dependent stored tables are not rebuilt |

  The outcome is per relation, and final: a relation whose node wrote successfully and whose
  error-severity test then failed is named only in `failed[]`, never also in `changed[]`, so S6
  keeps the stored tables over it rather than inferring success from a passing shape check.

  A failed or skipped node's dependents keep their last good tables, with
  `dbt-upstream-run-failed` ([S6](dbt-roadmap.md#the-open-source-primitives)).
- **A node that fails Publisher's contract check** (its per-node check, [§3](#3-where-the-data-lands))
  is failed, whatever dbt reported: it moves from `changed[]` to `failed[]`, its manifest entry is
  a failure carrying the `load-*` code, and the batch rebuilds no stored table over it. In
  generations mode the generation does not bind, since a run binds whole. In place, its handle is
  refused, as any drift is ([inputs §6](inputs.md#6-drift-and-recovery)).
- **Cloned nodes in generations mode.** A node carried forward by `dbt clone` has no result in the
  build's `run_results.json`. Its relation comes from the run's own parse, which is made under the
  generated target before anything is written, so every node's `relation_name` in the new
  generation is known from it; the clone step's results confirm each clone succeeded before the
  generation binds. A clone keeps the age of what it copies: its manifest entry carries the
  `dataAsOf` of the relation it was cloned from, never the new run's start, so a relation no run
  rebuilt never looks fresher than it is ([freshness](freshness.md#5-open-decisions), Decision 10).
  A cloned node is not named in `changed[]`.
- **The manifest entry** carries `dbt { relation, runId, manifestHash }`, and
  `generation` in generations mode.
- **A failed node fails its built descendants.** Whenever a model, a seed or a planned snapshot
  fails, in the build, in the snapshot step or in the
  follow-up test step, including through a test over several nodes that dbt reports while still
  building a descendant of one of them, every descendant of it that the run built is failed too:
  out of `changed[]`, into `failed[]`. A stored table never rebuilds from a relation built over a
  failed input. The same holds across runs: a relation whose hold is unresolved
  ([inputs §6](inputs.md#6-drift-and-recovery)) passes its hold to every dbt node a later run
  builds from it, so a stored table never rebuilds from data derived from a gap. How the hold
  reaches those descendants is part of Decision 6.
- **Whose contract decides a node's outcome** (decided). A contract is stored per version
  ([inputs §2](inputs.md#2-contracts)), and several versions of a package can serve one in-place
  relation. The version whose run it is decides the node's outcome, and the batch's, by its own
  contract. Every other serving version checks the relation against its own contract and, where it
  fails, refuses its own handle by drift ([inputs §6](inputs.md#6-drift-and-recovery)) without
  holding the batch back. In generations mode the running version's contract likewise decides
  whether the generation binds.
- **"New data arrived."** A succeeded node is the signal that its relation has new data. The run
  sends one [S6](dbt-roadmap.md#the-open-source-primitives) batch at its end, never one per node.
  In generations mode the batch follows the binding: a generation that binds sends its outcomes
  as mapped; a run whose generation does not bind sends every node it selected in `failed[]`, so
  nothing rebuilds over a generation no reader sees. A planned snapshot is the exception: it
  writes outside the generation, before the build ([§2](#2-the-dbt-child)), so a snapshot whose
  final outcome passed (its step succeeded and its follow-up tests passed) stays in `changed[]`
  even when the generation does not bind; one whose tests failed is only in `failed[]`. In place, the
  per-node outcomes stand, since each relation is already written.
  Its `asOf` is the run's start ([freshness](freshness.md#5-open-decisions), Decision 10): for the
  child, the time Publisher started the child process, which it records itself and which is never
  later than dbt's own start. No artifact field is needed: dbt-core 1.9's `run_results.json` has no
  `metadata.invocation_started_at`, and its `elapsed_time` starts after dbt initializes, so
  `generated_at` less `elapsed_time` would make the data look newer than it is.

## 5. Tests

**Relayed, to confirm:** `dbt test` runs inside `dbt build`, so a node's tests run before
its dependents build. A warning-severity failure reports `test-failed` with `upstream { tool: "dbt",
id: "test.…" }`, the dbt test's `unique_id` as its `id`, and binds.

What an error-severity failure holds depends on where the data lands:

- **In generations mode,** it holds the run's results from binding, the
  [testing design's D8](testing-design.md#decided): the previous generation keeps serving.
- **In place,** dbt has already written the tested relation, so plain sources over it see the new data. The
  run names the node in `failed[]`, the stored tables over it are not rebuilt and keep serving,
  and dbt skips the node's dependents. A failure in a follow-up `dbt test` step
  ([§2](#2-the-dbt-child)) comes after the build has already built those dependents, so the
  wrapper marks the tested model's built descendants failed too, out of `changed[]`, as an
  in-build failure would have left them. An in-place run is outside D8's guarantee for plain sources over it.
- **dbt unit tests** run before the model is written, so a failing unit test holds in both modes.

## 6. Snapshots

**Relayed, to confirm:** a dbt snapshot is primary data, not a cache. It is never part
of a generation, and its rows are never rebuilt from current state.

- **Where it lives.** In the snapshot's own target schema, as the project configures it (`schema`
  or `target_schema`), which stays the same across runs and generations.
- **A primary-data marker.** Besides the package's ownership mark
  ([whose table it is](materialization.md#whose-table-it-is)), the relation carries a primary-data
  marker that both the reclaimer and the [drop route](materialization.md#the-drop-route) refuse to
  drop. Where the ownership mark is a table comment, dbt's `persist_docs` can rewrite it, so the
  marker must not depend on the comment alone (where it lives is open, [§11](#11-open-decisions)).
- **A shrink guard.** dbt commits its own `MERGE`, so there is no point between the write and the
  commit for Publisher to check. Instead, before the run, Publisher checks each snapshot it has a
  recorded row count for: it refuses the run if that snapshot's relation is missing or its count
  is below the one recorded. A snapshot with no recorded count, one that has never run, passes; its
  first run creates the relation, and Publisher records the count after it. After the run, it compares counts again and reports a
  shrink, like the ingest design's row-drop guard. A snapshot that shrank
  during the run is failed, whatever dbt reported: it is out of `changed[]` and in `failed[]`, and
  its readers' stored tables stay held until it is recovered ([inputs §6](inputs.md#6-drift-and-recovery)).
  `hard_deletes` needs
  no exception: its documented modes (`ignore`, `invalidate`, `new_record`) close out or add rows
  and never remove them, so any shrink is data loss
  ([hard_deletes](https://docs.getdbt.com/reference/resource-configs/hard-deletes)).

## 7. Stored tables over dbt outputs

**Decided** ([materialization architecture](materialization-architecture.md#open-decisions)): a
Malloy stored table (`#(materialize)`, `#(rollup)`, a persisted query) may read a dbt output.

- **In place,** it is an ordinary stored table over a table input: it rebuilds on "new data
  arrived", by [inputs §6](inputs.md#6-drift-and-recovery).
- **In generations mode,** it is built in the same run as the generation it reads, after the dbt
  nodes, and bound with them in one manifest, so a stored table never reads one generation while
  serving beside another.
- **Extracts still refuse it.** A stored table over an extract's reader stays refused at load
  ([extracts](extracts.md#stored-tables-over-an-extract)).
- **The dbt output's bound does not refuse it.** Past the dbt output's bound, a plain source over the
  output is refused ([§8](#8-freshness-and-scheduling); freshness Decision 13), but a stored table
  over it is not refused for that reason. It follows its own `freshness.fallback` (freshness
  Decision 6): under `live` it answers live, by its own query over the dbt relation; under `refuse`
  it is refused.

## 8. Freshness and scheduling

**Decided:**

- **One cadence rule for dbt and ingest.** A dbt-provided source's cadence is set on its `#(pipeline) dbt=`
  injection point as for `#(pipeline) dlt=` (Decision 2): its `freshness.window`, which the
  planned freshness design v1 makes the cadence ([freshness](freshness.md#5-open-decisions),
  Decision 3). There is no `dbt.schedule` key.
- **`dataAsOf` is the run's start** (freshness Decision 10; [§4](#4-plan-run-and-manifest)).
- **Past the bound, a dbt-provided source is refused, in either mode** (freshness Decision 13;
  planned). A dbt output is never live, so past its `freshness.max`, or Decision 12's default of
  twice its window, a source over it answers `409 SOURCE_REFUSED` with `load-table-expired`, as an
  extract or ingest source does. `freshness.fallback` does not apply to it: a pipeline's fallback
  is `refuse`, fixed. In generations mode, a source past its bound is refused rather than answering
  from its bound generation; in place, which is not built yet ([§3](#3-where-the-data-lands)), it
  will be refused the same way.
- **A stored table over a dbt output keeps its own fallback** (freshness Decision 6). Past its own
  bound, a warehouse-backed stored table over a dbt output answers live under `live`: its own query
  reading the dbt relation (in generations mode, the bound generation's). That is the stored table's
  fallback, not the dbt source's.

On the external path, a cadence is the external scheduler's; the `freshness.*` keys still say how
stale a dependent's answer may be.

## 9. Hosted

**Decided:** a hosted dbt run needs runner isolation, the same as dlt.

**Relayed, to confirm:**

- dbt runs only in per-build [runners](build-runner.md#6-isolation), and only after the dlt
  runner's prerequisites are in place.
- The child holds only its target connection's credential, with no lake key.
- Its egress reaches the warehouse only: its query hosts, and the endpoints the warehouse's driver
  needs beside them (authentication, certificate-status checks, staging and result-download
  endpoints).
- Parsing never runs on a serving worker: the committed manifest serves publish
  ([§2](#2-the-dbt-child)), and a run's re-parse happens in the runner.

## 10. Ownership

[Inputs](inputs.md#ownership) leaves each provider's ownership rule to the provider. For dbt
(decided):

- **A relation has one owning package:** the package whose dbt child runs the project that writes
  it. Other packages read it as an input, with no provider of their own.
- **What counts as a clash.** Two packages clash when their dbt children would write overlapping
  relations: the `relation_name`s their nodes resolve to **under each package's run target**
  intersect **on the same warehouse**. The key is the warehouse the generated profile targets (its
  host or account) together with the `relation_name`, so two packages writing the same database,
  schema and table names on different servers do not clash. A project's name and schemas alone do
  not decide it.
- **Two versions of one package are one package.** They never clash with each other. They can
  still run at once, so (decided) a dbt child run claims every relation its
  parse resolves under the existing single-writer rule, that two runs never write one table at once
  ([package versions](package-versions.md#materializations)), before it writes; a run of another
  version that needs one of those relations waits for the claim.
- **Scope and persistence.** Ownership is decided per environment (per server, standalone) and
  recorded where Publisher keeps the version's other records (`publisher.db` standalone, the host's
  store behind a host), so it survives a restart and never depends on the order packages load at
  boot. The package published first owns the overlapping relations: "published first" is the
  publish time of each package's first version, not of its latest.
- **What the second package gets.** It loads and serves, but its dbt runs do not start, and it
  carries a warning naming the owner. The load is never refused, since
  dbt, not Publisher, decides where a project writes; the ingest design's rule for one
  landing schema is the same at publish, a warning, and refuses only
  the pull of a package that isn't the schema's owner, whichever was published first.
- **Checking at run time** (decided). Publish does not parse, so
  at publish the names compared are those in each committed manifest. The child contract has no
  reply channel once stdin closes, so the check is its own step: Publisher first starts a
  parse-only child (`dbt parse` under the generated target, which writes nothing to the
  warehouse), reads the run-target names from the manifest it emits, runs the check, and only then
  starts the build child, whose own re-parse must match ([§2](#2-the-dbt-child)), and whose
  resolved `relation_name`s must equal the checked set: the §2 comparison leaves target-derived
  fields out, so this comparison is made separately, and a mismatch fails the run with
  `dbt-manifest-stale` before anything is written. That parse
  resolves the run-target names;
  Publisher records them for the package and checks them against the names recorded for every
  earlier-published package before the build starts. A run whose names overlap stops there,
  writing nothing. A clash found only this way puts the warning on the second package from that
  run on: it is reported in the package's status and on its next load, and its later runs are not
  started. **The window, plainly:** until a package has run once, its recorded names are its
  committed manifest's. If the owner has not yet run and a target-sensitive schema macro makes its
  real names differ, a later-published package's run can pass the check and write the overlapping
  relations; and the owner's own later run is checked only against earlier-published packages, so
  it does not catch that either. The window closes for a pair once both have run under their real
  targets.
- **How the second package binds** while its runs are held (decided). It reads no other package's provider
  ([inputs](inputs.md#the-resolution-order)). In place, its `#(pipeline) dbt=` handles resolve to the
  relations its own committed manifest names under its generated target, read as they stand, as
  on the external path; they are the owner's writes, checked against the second package's own
  contracts. In generations mode it has no bound generation of its own, so its dbt-provided
  sources answer as before a provider's first build ([inputs §5](inputs.md#5-serving-and-refusal))
  until it can run. Its committed manifest may have been parsed under another target, so
  (decided) the names it binds are those its own parse-only child resolves
  under its generated target, the step [checking at run time](#10-ownership) defines, run at its
  first load and again when its target changes; that step writes nothing. Standalone, Publisher
  starts it as it starts any child; hosted, where it runs and how its result reaches the package
  loader is open ([§11](#11-open-decisions), Decision 5). Until it has run, the
  package's `#(pipeline) dbt=` handles answer as before a provider's first build.
- **Ownership moves** only when the owner is unpublished, or retargeted so its relations no longer
  overlap (or switched to `external`); the second package's runs then start. They start only once
  no run of the old owner is in flight (relayed, to confirm): Publisher, or the host for
  a runner, waits until the old owner's admitted child has exited, or been cancelled and exited,
  and a late result from that child is recorded under the ownership it started with. Changing the
  ownership record is not proof that the old writer has stopped, and neither is the child's exit:
  warehouse work it already submitted can keep running. The successor starts only after that work
  has stopped or the old writer is fenced off the relations; how that is established is open
  (Decision 8).

## 11. Open decisions

**Decision 1 (open, for the maintainers): generation names and reclaim.** How a generation's schema
and its alias views are named; how many unbound generations are kept for rollback; and whether
reclaim keeps every generation a bound one references (through pointer views or shallow clones),
or the design uses deep clones and rebuilds views.

**Decision 2 (open, for the maintainers): a killed dbt child.** What an interrupted run leaves
(in place: relations dbt had already replaced; in generations mode: a partial schema), who cleans
it up ([external pipelines, Decision 2](external-pipelines.md#7-open-decisions)), and who
reconciles readers. A child killed before its `finished` event and `run_results.json` may already
have committed in-place writes, and sends no batch. The decision must name a recovery owner and a
reconcile step that never counts partial writes as a successful refresh nor confuses them with a
later run. One option: Publisher, from its own node events, sends one batch for the interrupted run
(keyed by its run id) naming every relation the run selected in `failed[]`, so their stored tables
keep their last good tables, and re-checks those handles; the hold lifts only once a later run
shows those relations complete ([inputs §6](inputs.md#6-drift-and-recovery)), not on the next run
that merely succeeds.

**Decision 3 (open, for the maintainers): S7's run-started signal on the external path.** The
child knows its run start; an external run does not tell Publisher when it starts, so S7's
run-started signal stays open there (its run start for `asOf` is decided, [§1](#1-two-ways-a-dbt-run-reaches-publisher))
([S7](dbt-roadmap.md#the-open-source-primitives)).

**Decision 4 (open, for the maintainers): the snapshot marker.** Where the primary-data marker
lives, so `persist_docs` cannot rewrite it.

**Decision 5 (open, for the maintainers): the held package's load-time parse, hosted.** Parsing
never runs on a serving worker ([§9](#9-hosted)), so a hosted held package's parse-only child
([§10](#10-ownership), decided) needs: the component that starts it at load,
the runner or process that runs it, and how its names reach the package loader. Until this is
decided, a hosted held package's `#(pipeline) dbt=` handles keep answering as before a provider's first
build.

**Decision 6 (open, for the maintainers): recovering a partially written relation.** A relation
dbt left partly written (a microbatch's `partial success`, or batches that failed) keeps its
readers' stored tables held until it is shown complete ([inputs §6](inputs.md#6-drift-and-recovery)).
Who runs the recovery (`dbt retry`, or a backfill of the failed time range with
`--event-time-start` and `--event-time-end`), how completeness is recorded, and how the hold
reaches the dbt nodes later runs build from the relation before it is complete, is open.

**Decision 7 (open, for the maintainers): writes from dbt hooks.** `dbt build` also runs the
project's hooks (`on-run-start`, `on-run-end`, and a model's `pre-hook` and `post-hook`). A hook can
write a relation outside the selected nodes, if the target credential allows it, and that write is
neither in the ownership check's resolved names ([§10](#10-ownership)) nor in the run's batch
([§4](#4-plan-run-and-manifest)), so another package can write the same relation and readers miss
the change. Options: (a) refuse a project with run-level hooks under the child engine; (b) the
`dbt` block declares the relations hooks write, which the ownership check claims and the batch
names; (c) accept the gap and document it. Until decided, hook writes are outside both.

**Decision 8 (open, for the maintainers): fencing a former owner's warehouse work.** Before a
successor runs ([§10](#10-ownership)), the old owner's submitted warehouse work must have stopped,
or the old writer be fenced. Options include cancelling the old child's warehouse queries and
confirming they ended, revoking the old writer's write grant on the relations, or waiting out a
bound on the old run's warehouse statements.

**Decision 9 (open, for the maintainers): one atomic switch for outside readers.** When a run
repoints several alias views, an outside query between two repoints could join two generations.
Some warehouses cannot repoint views in one transaction (BigQuery's transactions exclude
permanent-object DDL). Whether outside readers get an atomic switch, and how, is open.

**Decision 10 (open, for the maintainers): incremental history over a pointer-view clone.** Where
`dbt clone` makes a view rather than a table, which in generations mode (offered only on the
zero-copy warehouses) is Databricks' case for a row-filtered or masked table, an incremental model built over it is rebuilt from its query,
so rows its source no longer keeps are lost though the build succeeds. Options: require a
table-backed copy for an incremental node, or refuse that case before binding.

## 12. The names

New keys, codes and fields this page introduces, each pending until it is signed off:

- `publisher.json`: the engine key, `child` or `external` (the change list's `dbt.engine`, which
  collides; [§1](#1-two-ways-a-dbt-run-reaches-publisher)); under `child`, `dbt.target` becomes the
  target Publisher generates, and `dbt.manifest`, `dbt.semanticManifest` and `dbt.catalog` become
  overrides of the paths a run writes ([S1](dbt-roadmap.md#the-open-source-primitives)).
- `#(pipeline)`: the cadence key is `freshness.window`, settled by freshness Decision 3 under the planned design v1 (the annotation and its `dbt=` key are decided; [external pipelines §3](external-pipelines.md#3-one-origin-kind-for-pipelines)).
- Codes: `dbt-manifest-stale`; the ambiguous-selection refusal's code; the deps lock and tree-hash check's code; the snapshot shrink guard's code; the
  two-packages-one-project ownership warning's code.
- Manifest: `dbt { relation, runId, manifestHash }`, `generation`.
- Findings: `upstream { tool: "dbt", id: "test.…" }` on `test-failed`.
- The `-dbt` image variant; the generations alias views.

## Future work

Not in v1.

- **MetricFlow in the runner.** Running `mf query` in the dbt child, for reconciliation against the
  imported metrics.
- **dbt writing into the managed DuckLake.** dbt-duckdb in the child, attaching the destination's
  DuckLake catalog. Its outputs become lake generations on the ingest path ([ingest](ingest-design.md)),
  and the child holds a lake-only identity. Open within it:
  - **Writable only in its own schema: to probe.** DuckLake has no per-schema grants, so confining
    the child to its own schema needs a mechanism that is not yet shown to exist.
  - **Upstream sources.** Recommended: (a) extract or ingest them into the lake first; the
    alternative is (b) a read-only attach of the warehouse.
  - **Choosing the destination.** Inferred from `dbt.connection` naming a managed connection, or a
    new `dbt.destination` key.
  - **Later decisions:** whether such a run counts as an external writer to the lake (recommended:
    no); and a whole-run atomic commit, to probe first.

  The roadmap's phase [P8](dbt-roadmap.md#phases) tracks it.
