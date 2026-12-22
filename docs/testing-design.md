<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Testing for Malloy and Publisher (design)

> **A design proposal. Nothing in it ships yet.** Every tag, file layout, command, endpoint and code
> below is a sketch until it is built, unless the text says it exists today. Phases and dependencies
> only, no estimates. It builds on the [dbt roadmap](dbt-roadmap.md), whose
> [declared shapes](dbt-roadmap.md#declared-shapes-the-binding-to-dbt-and-hermetic-tests) section
> this extends, and on [extracts](extracts.md), which is on main. The
> [appendix](#appendix-consistency-across-dbt-extracts-and-testing) lines the three up. Every finding and result is reported in the
> [shared check format](check-format.md), and every tag follows the
> [annotation rules](annotation-rules.md). How a source's data is supplied (interfaces, providers,
> one resolution order, one contract check) is the shared rule in [inputs](inputs.md), which merged
> with the dbt roadmap (#2063) and is partly built (0.25.0); this design applies it to tests.
>
> **Decided:** tags come first; a `test:` statement in the language comes later, only if tags prove
> awkward. Every test is written on the `#(test)` route, never as a bare `# test.*`. D1 to D9
> [below](#decided) settle what a failing test does (it warns, and may only hold a new build from
> binding), where `#(test)` attaches, how custom tests are written, how tests are named, who sees a
> result, who a data test runs as, what a test on an unpublished object reports, and where dbt's
> own results stand. In the
> [appendix](#appendix-consistency-across-dbt-extracts-and-testing), rows 1, 2 and 4 are decided,
> and rows 3 and 5 to 8 stand as the verdicts given there. The practices taken from current test
> frameworks ([2b](#2b-what-modern-test-frameworks-offer); T1, T1b and later phases) are decided as
> direction; their key spellings stay sketches. Open question 12 is resolved, and open questions 1
> (`max_failures=` plus `severity=`, with per-test overrides), 2 (one test per line), 3 (a test runs
> on the object that declares it), 5 (an explicit `run_as=`), 14 (`use=` as written, plus composite
> keys), 15 (one stream, if dbt's results are imported), 17 (no host gate on a code version), 18
> (`cases=` is a list of tag objects with an `id`) and 19 (a test that reads the clock without
> `now=` is `test-not-run`) are decided, and 9 (fixtures are named `<connection>.<handle>`) is
> answered by [inputs](inputs.md).
> **Open:** the questions in [section 7](#7-open-questions-for-reviewers), each with a
> recommendation. Feedback is most useful there.
> [Section 8](#8-extensions) has ideas that came out of building T1 to T6.

## Decided

- **D1. A failing test only warns, and may hold a new build.** It reports `test-failed`. A test
  never fails a load, a publish or serving. It may stop a new build from binding (D8). There is no
  `publish.requireTests`. Outside a build, `severity=` decides only whether a CI run fails. A
  malformed `#(test)` note is different: it is an error in the model, and it still fails the load.
- **D2. `#(test)` becomes a real route in T1.** It attaches to a source, a named query, a dimension
  and a measure, and its keys are checked per placement. A misplaced note, one that does not parse
  and an unknown key each fail the load, with the codes every owned route uses: `test-invalid`,
  `test-unparseable` and `test-unknown-key`. Turning the checks on is a breaking change for any
  deployed package that already writes `#(test)`, so before T1 ships, the hosted service scans its
  deployed packages for `#(test)` notes the new checks would refuse.
- **D3. The key set is closed.** A package cannot declare test names of its own. A custom test is
  written `use="<view or named query>"`, naming a view or query that returns the failing rows.
- **D4. Every test has a stable name.** By default it is derived as `<subject>.<kind>`, for example
  `orders.order_key.unique` or `orders.recency`; a named query's test is named for the query, and
  a case adds `[<id>]`. An optional `name=` key names a second test of the same kind on one
  subject (`#(test) range.max=10000 name="orders.revenue.range_hard"`). Two tests with one name in
  a package version are `test-invalid`. The name keys per-test overrides in `publisher.json`, a
  test's result history and the results read ([3.7](#37-where-results-go)).
- **D5. A result has an audience.** `audience="readers"` or `audience="maintainers"`. `get_context`
  carries only reader-facing results, so an agent and the people reading its answers see the
  caveats meant for them. `/status`, `get_status`, the Console and the results read carry every
  result. The default is `readers` for `severity="error"` and `maintainers` for `severity="warn"`.
- **D6. Who a data test runs as is explicit:** `run_as="system"` or `run_as="caller"`. Whether a
  test sets givens does not decide it, because many givens are not about access: a snapshot, an
  as-of date, deployment configuration. A non-access given is allowed in either mode. A
  [`#(secure)`](annotation-reference.md#secure) given is allowed only with `run_as="caller"`; a system run that sets one
  is `test-invalid`. The default is `system` for field, source and `use=` tests, and `caller` for
  a test whose intent needs the gates: one that writes `expect.refused` or sets a `#(secure)`
  given. A system run goes through the mechanism of the
  [data-management bypass](authorize.md#authorize-bypass-for-trusted-data-management-callers),
  and only when the request that started the run presents it. In a run without the bypass, a
  system test on a gated source reports `test-not-run` with reason `no_bypass`, and a system test
  on an ungated source runs as usual. A test that sets a `#(secure)` given itself also needs the
  bypass, since its note would otherwise replace the secure givens the gateway set; without it the
  test reports `test-not-run` (`no_bypass`). A system test on a gated source checks the data, not
  the gate. To check what a role sees, write the test with `run_as="caller"` and that role's
  givens, e.g. `givens.ROLE="analyst" givens.REGIONS=["emea"]`; when `ROLE` is `#(secure)`, that
  test needs the bypass too, so it runs in CI or over REST with the bypass header. Default givens
  for data tests are set in `publisher.json`. A `test-runs` request may supply givens of its own,
  since deployment configuration usually lives with the host, and they reach the tests that run as
  the caller only, never a system test. Consequences: a result never carries row values, and a
  shared read withholds a gated source's counts: `test-results` and another reader's view of a
  run from every request without the bypass header, the package warnings from everyone, and
  `get_context` from a caller whose `#(secure)` givens do not pass the source's lock; `test-runs`, its `givens` and MCP `run_tests`
  join the requests a gateway must restrict, like the bypass header and a query's givens
  ([operating model](security-posture.md#operating-model-a-microservice-behind-your-gateway));
  MCP accepts no bypass, so `run_tests` over MCP runs a system test on an ungated source and a
  caller test that sets no `#(secure)` given, and never one that sets a secure given, which is
  most access tests; only a run with the bypass and the package's own givens replaces the shared
  latest results, and a run with less reports only to its caller; and the access record marks a
  test's queries, a system run as bypassed.
- **D7. A test on an unpublished object is not applicable.** A test on an object outside the
  package version's published set, curated out by `index.malloy` or absent from this build, is
  reported as `test-not-applicable` in the run's detail, never in the results read (which leaves
  it out, as discovery hides its object) and never as a package warning. A package built per deployment from a shared model, shipping only the sources
  that deployment has inputs for, carries no noise for the sources it does not serve.
- **D8. A failing test may hold a new build, never a serving table.** An `error`-severity data test
  on the output of an extract or a stored table runs after the build and before the bind. When it
  fails, the previous generation keeps serving, and the run reports `test-failed` and the build's
  refusal. Nothing a test finds takes a serving table away. It is the rule the dbt roadmap's
  [S6](dbt-roadmap.md#the-open-source-primitives)
  applies to a failed dbt model, whose dependents keep their last good tables, extended to a failed
  test. Activating a code version is not gated ([open question 17](#7-open-questions-for-reviewers)).
  The same rule holds a dbt run's batch in generations mode (relayed, to confirm): when
  Publisher runs dbt in its [dbt child](dbt.md#5-tests), `dbt test` runs inside `dbt build` (except
  the tests a snapshot exclusion drops, which run in a follow-up step before binding, where a
  failure also fails the tested model's built descendants: [dbt §2](dbt.md#2-the-dbt-child)), and in
  generations mode an error-severity failure holds the run's results from binding, so the previous
  generation keeps serving. In place, the outcome is per node: dbt has already written the tested relation, so plain sources over it see the new
  data; the stored tables over the node keep serving and the node goes in `failed[]`, and an
  in-place run is outside this guarantee for plain sources over it. dbt unit tests run before the write, so
  they hold in both modes. A warning-severity failure reports `test-failed` with
  `upstream { tool: "dbt", id: "test.…" }` and binds.
- **D9. Importing dbt's test results (the dbt roadmap's S9) comes after native data runs (T2).**
  It is deprioritized, not dropped. Wiring test results to the agent once, through the native path,
  saves a deployment that writes its tests in dbt today from building to a bridge and then again to
  the native path. When S9 is built, [open question 15](#7-open-questions-for-reviewers)'s answer
  (a) stands.

### Already settled on main

These are shipped rules that apply to `#(test)` the moment it is read. This design cites them rather
than restating them.

- `test` is a reserved route today: nothing reads a bracketed `#(test)` note, so nothing on one is
  checked, and a bare `# test …` already fails the load as `test-invalid`
  ([reserved routes](annotation-reference.md#test)). `#(text)` is an alias, never taken for a
  misspelled `#(test)`.
- A note where its route does not attach is `<route>-invalid`, a payload that does not parse is
  `<route>-unparseable`, and a key the route does not take is `<route>-unknown-key`; each fails the
  load ([the rules](annotation-rules.md#the-rules-one-per-decision)). So a `#(test)` tag that does
  not parse can never pass by being skipped.
- A route note before a statement or include list that covers two or more fields fails the load
  (#2321). Every example below puts each field test above a one-field statement.
- Findings use the [check format](check-format.md): kebab-case codes, `error` or `warn`, 1-based
  printed positions, `why` and `fix`, and the `ExtractFinding` mapping.

## 1. Goal

A team should be able to test a Malloy package the way they test code: fast, in CI, with no
warehouse, and with the same tests able to run against real data on demand. The bar is parity with
every testing capability dbt offers and every practice of a current code test framework that
applies to a model, and better where Malloy's semantic model allows: measures, joins, access rules
and what an agent is told can be tested, not only tables.

**Principles**

1. **Hermetic by default.** A test's result depends only on files in the repository: no
   credentials, no network, no warehouse. Running against the warehouse is an explicit mode.
2. **Depend on declared shapes; inject the data.** A source written `shop.virtual('orders')::OrdersT`
   depends on the shape `OrdersT`, an interface, not on a warehouse relation. The shape names no
   producer; a provider's tag (`#(pipeline) dbt=` or `#(pipeline) dlt=`) sits on the injection point, the source. One
   resolver chooses the relation for each handle in the order [inputs](inputs.md#the-resolution-order)
   sets (a test fixture first, then the package's own provider, the environment's bindings, and last
   the runtime default, the handle read as a table path, for any handle no earlier step resolves,
   so no handle is ever unbound), and that choice injects
   the implementation: a fixture table in a unit
   test, generated rows in a property test, a captured sample, a pull request's schema, or the
   production relation when serving. The model never changes between them. This is dependency
   injection, or ports and adapters: depend on an abstraction and supply the concrete thing at the
   boundary. The same `orders.malloy` is bound to `tests/fixtures/small_shop` in a test and to
   `shop.orders` in production:

   ```
   handle 'orders' on connection 'shop'
     test run:  → the fixture table loaded from tests/fixtures/small_shop/shop.orders.csv
     serving:   → shop.orders
   ```

   It gives hermetic tests, the same test run against several implementations (`on="both"`), and
   a contract check of every binding against the shape
   ([below](#declared-shapes-and-what-malloy-does-today)). The first phase gets there with
   `conn.table()` handles: each fixture is a binding, compiled through the contract-backed
   connection ([3.2](#32-fixtures-the-hermetic-mechanism)); declared shapes (T3) add an interface
   the author writes.
3. **One declaration, several checks.** A declared shape (a Malloy `type:`) is what the model
   compiles against, what fixtures are checked against, and what the warehouse relation is checked
   against.
4. **Tests are Malloy.** A test is a query. No YAML dialect, no templating.
5. **One result format.** Every check (compile, unit, data, recency, contract, reconciliation)
   reports through the [shared check format](check-format.md); `--format github` and
   `--format junit` are renderings of it.
6. **A test result is a signal** (D1). `severity=` routes CI: fail where the model owner owns the
   fix, warn where the data owner does. In Publisher, nothing a test finds stops a load, a publish
   or a source serving. An `error` data test on a build's output may hold that new build from
   binding (D8), and no host gates a code version on results
   ([open question 17](#7-open-questions-for-reviewers)).
7. **Open source first.** The declaration surface, the runner and the checks land in Malloy and the
   open-source Publisher. A managed offering adds scheduling, history, alerting and UI.

## 2. What dbt offers

As dbt documents it in December 2026; re-verify with each dbt release.

| Capability | dbt | Needs the warehouse? |
|---|---|---|
| Generic data tests | `unique`, `not_null`, `accepted_values`, `relationships`; custom generic tests; test packages such as `dbt_utils` | yes |
| Singular data tests | a SQL file that must return zero rows | yes |
| Test configuration | `severity`, `warn_if` / `error_if`, `fail_calc`, `where`, `limit`, `store_failures` (`store_failures_as`), tags, `--warn-error` | yes |
| Unit tests | `given` / `expect` rows (dict, csv, sql, fixture files); overrides for macros, vars and env vars; `is_incremental` and `this`; per model version | yes (a local DuckDB mode is experimental, and for two warehouses only) |
| Empty builds | `--empty`: every model on zero rows | yes |
| Model contracts | `contract: enforced`, column `data_type`, constraints | yes (checked at build) |
| Model versions | versions, deprecation dates, breaking-change detection under `state:modified` | no (a manifest diff) |
| Source freshness | `loaded_at_field`, `warn_after` / `error_after` | yes |
| Selection and slim CI | `state:modified+`, `--defer`, `dbt clone`, tags, `result:fail` reruns | needs a production manifest |
| Static analysis | Fusion: column-level checks; `strict` mode downloads source schemas | yes, for types |
| Semantic layer | `mf validate-configs` (parse, semantic and warehouse validations); no fixture tests for metrics | yes, for data validation |
| Observability | third-party packages: anomaly tests, test-result history | yes |
| Docs coverage | third-party coverage and project-evaluator packages | no |

dbt's hermetic story is hermetic _data_ with non-hermetic _compute and schema_: fixtures are injected,
but the query runs in the warehouse and column types are read from live relations. The dbt roadmap's
[comparison](dbt-roadmap.md#against-dbts-testing-today) has the detail.

Current practice for severity-routed checks is SQLMesh's audits: a query that returns bad rows,
run after each model build, blocking by default and a warning when marked non-blocking. That is the
split `severity=` makes here, with one difference: under D1 neither level stops a load or a
publish, only a CI run or, for an `error` test on a build's output, that new build (D8).

## 2b. What modern test frameworks offer

As each project documents it in December 2026; re-verify before relying on a detail.
[Section 4](#4-parity-and-where-this-is-better) says where each lands here.

| Capability | Practice | What it offers | Needs the warehouse? |
|---|---|---|---|
| Parameterized cases | Go table tests, pytest `parametrize`, Vitest `test.each` | one test body run over a table of cases, each case named and reported on its own | no |
| Expected failures as assertions | `pytest.raises`; trybuild and `tsd`'s `expectError` for compile failures | a test that passes only when the code raises the expected error, or refuses to compile with the expected message | no |
| Controlled time | Jest fake timers, freezegun | the clock frozen or moved by the test, so code that reads the current time answers the same every run | no |
| Approximate comparison | `pytest.approx` | floating-point values compared within a relative or an absolute tolerance | no |
| Skips and expected failures | pytest `skip`, strict `xfail` | a known-broken test stays in the suite with a reason; under strict, one that starts passing fails the run, so a fix is noticed | no |
| Snapshots with review | Jest snapshots, insta | expected output written by the tool and reviewed as a diff; insta writes pending `.new` files that a review step accepts, does not write in CI by default, can rewrite an inline snapshot in the source, and can reject unreferenced snapshot files | no |
| Random order | pytest-randomly, `go test -shuffle` | tests run in a shuffled order, the seed printed so a failing order replays; hidden order dependence shows up as a failure | no |
| Readable failures | pytest assertion rewriting | a failing assertion shows both values and a diff of the structures, not only that it failed | no |
| Machine-readable results | JUnit XML | one result file every CI system reads, with each test passed, failed or skipped | no |
| Property tests | Hypothesis, fast-check | generated inputs checked against an invariant; a failure shrinks to a minimal example, which Hypothesis saves in its example database and replays first on the next run (fast-check replays from a printed seed and path) | no |
| Mutation testing | Stryker, mutmut | small changes made to the code under test; a change no test catches (a surviving mutant) is a gap that line coverage misses | no |
| Branch coverage | Istanbul | which branches of each condition ran, not only which lines | no |
| Doc tests | Rust doctests | examples in the documentation compiled and run as tests, so the documentation stays true | no |
| Fast loops | Vitest watch, pytest `--lf`, Vitest `--shard` | rerun only what a change affects; rerun the last failures; split one suite across CI machines | no |
| Dependency injection and test doubles | dependency injection; ports and adapters (hexagonal architecture); test doubles as Meszaros names them in _xUnit Test Patterns_ (stub, fake, mock, spy, dummy) | code depends on an interface, and the test supplies the implementation at the boundary: a stub with canned answers, a fake that works but is not production-grade; the code under test does not change | no |
| Test data builders | factory_boy, pytest fixtures | rows built from defaults plus the fields a test cares about; shared setup scoped per run, module or test | no |
| SQL audits and unit tests | SQLMesh | audits, as above; unit tests with input and expected rows, run by default on a local DuckDB connection with the SQL transpiled to its dialect | audits yes; unit tests no by default |
| Table diffs | keyed table diffs, as Datafold's open-source data-diff did (archived in 2024) | two tables compared by primary key: rows only in one, and the values that differ, column by column | yes |

Almost none of these needs a warehouse, because a code framework tests code. The
[fixture connection](#32-fixtures-the-hermetic-mechanism) is what lets a Malloy model take the same
practices: once the warehouse is replaced by in-process DuckDB, a test of a measure is as cheap as a
unit test of a function. The dependency-injection row is what makes that replacement possible
([principle 2](#1-goal)).

## 3. The design

### 3.1 Test kinds

| Kind | What it proves | Runs on | dbt equivalent |
|---|---|---|---|
| **Compile check** | every file, query, view and annotation compiles against declared shapes; what a load would refuse | nothing (compiler only, once shapes are declared) | `dbt parse` and Fusion static analysis, but offline |
| **Unit test** | given these rows, this query returns these rows | in-process DuckDB, fixtures | unit tests |
| **Data test** | a property holds on real data (unique, not null, a query returns nothing) | the warehouse, or fixtures | generic and singular data tests |
| **Contract check** | a shape has not changed in a breaking way, upstream (source against relation) and downstream (a view's output, an entry point's fields) | compiler and a manifest diff | contracts, versions |
| **Recency test** | the upstream data a source reads is newer than a bound | the warehouse | source freshness |
| **Reconciliation** | two definitions agree: a stored table against a live query, a Malloy measure against a MetricFlow metric, a rollup against its base | the warehouse, or fixtures | none |
| **Access test** | a caller with given values sees exactly these rows and fields, or is refused | in-process DuckDB, fixtures | none |
| **Property test** | an invariant of the model holds on generated rows (a sum is additive, a join does not fan out, a caller's rows are a subset of all rows) | in-process DuckDB, generated fixtures | none |
| **Mutation run** | the tests would notice a wrong model: each mutant of a measure, a filter or a join fails some test | in-process DuckDB, fixtures | none |
| **Eval set** | an agent answers the set's questions correctly: a blind answerer answers each case, and a judge scores the answer against the case's verified golden and which entities retrieval delivered, as the bundled `eval-loop` skill runs it. It tests the agent, its prompt and its model, not the package, so it is never a `#(test)` and never reports as a package warning (T10) | a served package (a fixture set in T10) | none |

### 3.2 Fixtures: the hermetic mechanism

A fixture is an injected implementation of a declared shape
([principle 2](#1-goal)). The shape is the interface the model is written against; a fixture set,
generated rows, a captured sample and the warehouse relation are each something a binding can
supply. Stub and fake are Meszaros's test-double terms; the other rows name the remaining
implementations a binding can supply:

| Implementation | Here | What it is for |
|---|---|---|
| stub | inline `fixture_rows=[…]`: fixed rows stated in the test | one case, stated where it is read |
| fake | a fixture set: files loaded into an in-process DuckDB table, a working relation that is not the warehouse | most unit, field and access tests |
| generated | `generate=N`, and property tests' generated rows (T8) | shape, null-handling and invariant tests over rows nobody wrote |
| captured sample | `test capture`: a bounded, masked sample of real data, kept as a fixture set | realistic data, reviewable in the pull request |
| the real thing | the warehouse relation, under `on="data"` | data tests, recency, reconciliation |

Mocks and spies, which record how they were called, have no counterpart: a test of a model checks
the rows it returns, not the queries it sent.

A fixture is a test-scope provider ([inputs](inputs.md#providers)):
it is named for the handle it provides, `<connection>.<handle>`, and in a test run it comes before
every other provider. It is never set on a request against a production environment. In T1, before
declared shapes, the handle of a `conn.table('x')` source is its table path `x`. A test run
loads the fixture files into a **fixture connection**, an in-process DuckDB connection, and binds
each fixture's handle to its table there: the contract-backed connection answers the handle's
schema with the fixture table's path and connection, so the compiled SQL reads the fixture
([inputs §8](inputs.md#8-how-publisher-builds-it), and §9 item 22). Fixtures are all or nothing
per tested source ([below](#32-fixtures-the-hermetic-mechanism)).

```
tests/
  fixtures/
    small_shop/            # a named fixture set
      shop.orders.csv      # <connection>.<handle>.csv  (or .parquet, .json)
      shop.customers.csv
      fixture-set.json     # optional: per-table defaults, now, timezone
revenue.test.malloy
```

- **Fixture sets.** A directory is one consistent set; a test names the set it runs in, and a
  package default set keeps most tests to one line.
- **Table defaults.** A set's `fixture-set.json` declares a default value per column per table
  (factory_boy's builders, in a file):

  ```json
  {
    "defaults": {
      "shop.orders": { "status": "complete", "region": "emea", "order_total": 10 }
    },
    "now": "2026-03-01T09:00:00Z",
    "timezone": "Europe/Berlin"
  }
  ```

  A column a fixture file or an inline row leaves out takes the default, and null when there is
  none. A default for a column the table does not have is a `test-fixture-*` finding.
- **Layering.** A test may replace tables of its set inline with
  `fixture_rows=[{ table="<name>" rows=[{…}] }, …]`, stating only the columns that matter; the rest
  come from the defaults. `#(test) fixture_rows=[{ table="shop.orders" rows=[{ order_total=-5 }] }]`
  is one complete order with a negative total. The table is a quoted string, named as its fixture
  file is (`<connection>.<handle>`), so a multi-part name (`shop.analytics.orders`) is not split
  into nested keys. The connection is the part before the first dot and the rest is the handle as
  written, so `shop.model.jaffle_shop.orders` is handle `model.jaffle_shop.orders` on `shop`
  ([open question 9](#7-open-questions-for-reviewers), answered).
- **Loaded once, isolated per test.** Each set is loaded once per run. Each test then sees the set
  as loaded plus its own inline rows, never another test's (a copy of the loaded database, or a
  transaction rolled back after the test; which is a runner detail).
- **Random order.** Tests run in a shuffled order, and the run prints its seed; `--seed=N` replays
  an order. With per-test state, a test that passes in one order and fails in another is an order
  dependence, and it is a failure. A fixture run never retries a test: fixtures make a flaky
  result a bug to fix, not a retry to hide.
- **Generated rows.** `generate=N` makes rows from a declared shape (with nulls, boundary values and
  duplicate keys where the shape allows them) for shape and null-handling tests; a seed makes it
  repeatable. Needs declared shapes (T3).
- **Captured sets.** A `test capture` command writes a fixture set from real data: a bounded sample
  per table, joined so keys line up, with classified columns masked by their
  [classification](classification.md). A reviewer sees the fixture in the pull request.
- **Checked.** A fixture column missing from the declared shape, or of the wrong type, is a
  `test-fixture-*` finding, never a silently passing test. Two checks, one each: `test-fixture-*` reports a
  fixture file checked against its type on its own, when it is captured or edited and by the
  static check; once a test run loads with it, the load's contract check reports `load-*`, as for
  any provider ([inputs](inputs.md#4-the-binding-check)).
- **All or nothing per tested source.** In a test run, either every table a tested source reads
  (its root and its joins) is bound to a fixture, or none is. A partial set is a test-setup error
  naming the missing fixtures; it never surfaces as Malloy's cross-connection join error
  ([inputs §3](inputs.md#the-resolution-order)).
- **Another dialect.** Rebinding to a fixture of another dialect (Snowflake to DuckDB, say) is
  unprobed ([inputs](inputs.md#appendix-d-publisher-work-and-malloy-asks), I15), and a source whose
  model uses dialect-specific SQL cannot run against a fixture of another dialect.
- **Extract readers.** A reader of an extract (`credible.table('orders')`) compiles to the extract's
  destination, so its fixture is named for the destination (`credible.orders.csv`).

**The first phase needs no new Malloy syntax.** A source written `shop.table('orders')` keeps its
text; in a test run its handle `orders` is bound to the fixture table, and the source compiles
against the version's stored contract through the contract-backed connection, so the fixture is
checked against the same contract as the warehouse table (a mismatch is a `load-*` finding). This
is injection, not a connection swap: each handle is bound on its own, within the all-or-nothing
rule per tested source. One limit comes with it. The fixture connection is DuckDB, so Malloy writes
DuckDB SQL for the source, and a warehouse-specific function or a `shop.sql(…)` source may not
compile or may answer differently (the dbt roadmap's [dialect fidelity](dbt-roadmap.md#limits));
rebinding across dialects is unprobed ([inputs](inputs.md#appendix-d-publisher-work-and-malloy-asks),
I15).

Declared shapes (T3) add what an inferred contract cannot: an interface the author writes and
reviews, which both sides are checked against, and an offline compile. The literal virtual form
(`conn.virtual('h')::T`) is needed only where a handle is not a table path.

A fixture run reads no stored table: nothing is bound, so a `#(materialize)` source, a persisted
view or query and a `#(rollup)` answer live over the fixtures. A stored table equals live by
contract, so the test proves the definition, not the build; checking the build is reconciliation
(T7).

#### Declared shapes, and what Malloy does today

```malloy
// contracts/shop.malloy (sketch: #(test) is reserved and unread on main)
##! experimental.virtual_source
type: OrdersT is {
  #(test) unique not_null
  order_id :: string,
  order_total :: number,
  ordered_at :: timestamp,
  region :: string
}
```

```malloy
// generated/dbt/orders.malloy (sketch; layout from semantic-interop.md §3)
##! experimental.virtual_source
import "../../contracts/shop.malloy"

#(pipeline) dbt="model.jaffle_shop.orders"
source: orders is shop.table('main.orders')::OrdersT extend {
  primary_key: order_id
  measure: revenue is order_total.sum()
}
```

What the compiler does today, probed on Malloy 0.0.442, the version main pins (the dbt roadmap's
[`virtual_source` assumption](dbt-roadmap.md#the-virtual_source-assumption)
reads the same code and has the same findings):

- **`type:` and `::` exist only behind `##! experimental.virtual_source`.** Without the flag a
  `type:` statement fails to compile. A shape's fields are separated by commas; a shape written one
  field per line with no commas fails to compile.
- **`conn.table('x')::T` is a check, not a substitute.** The compiler still reads `x`'s columns from
  the connection, and a table that does not exist fails the compile with the database's catalog
  error (`Table with name nope does not exist!`). A column the shape declares that the table lacks,
  or types differently, is a compile error (`user-type-field-missing`, `user-type-type-mismatch`). So this form pins columns but does not
  compile offline.
- **`conn.virtual('h')::T` compiles from the shape alone.** Generating SQL then needs a `virtualMap`
  entry for the handle on that connection; without one the query fails with "No virtual-map entry
  for virtual source 'h' on connection 'shop'". Mapping the handle to a fixture table runs the query
  against fixtures (probed with a DuckDB table), and mapping it to the warehouse relation serves it. This is the hermetic form, and the offline compile
  check depends on it.
- **The compiler does not check a binding against the shape.** A `virtualMap` entry is substituted
  into the generated SQL as it stands. Bound to a table that lacks a declared column, or types it
  differently, the query fails, or answers wrongly, in the database, never in the compiler
  (probed on Malloy 0.0.442). A missing column fails (DuckDB's `Binder Error: … does not have a
  column named "order_total"`), as does `sum()` over a column the binding types as text; but a
  plain `group_by:` on that column succeeds and returns null, a silent wrong answer. The check exists one form
  over: compiling `shop.table('<bound relation>')::OrdersT` reports `user-type-field-missing` and
  `user-type-type-mismatch`. So the contract test for each binding is Publisher's to run: the load
  worker's contract check ([inputs §4](inputs.md#4-the-binding-check)), which
  reports `load-virtual-source-bound-twice`, `load-table-missing`, `load-table-expired`,
  `load-type-field-missing`, `load-type-field-mismatch` and the warnings `load-type-field-widened`
  and `load-type-field-precision`, with `detail.provider` and, for a finding about one contract,
  `detail.contractOrigin`, for every provider, a fixture table included; and
  `load-virtual-source-unbound` only for an author's literal `conn.virtual()` handle whose binding
  could not be applied
  (T3).
- **A shape field's notes carry onto the source's field,** `#(test)` and `#(column)` included. The
  `#(test) unique not_null` on the shape's `order_id` reads back on the source's `order_id`, so it
  is read as a note on that field, and a shape field needs no placement of its own. Publisher's
  load check sees a carried note the same way: a `#(column) type="decimal(10,2)"` on the shape's
  `order_total` is reported as `column-unknown-key` on `orders.order_total` (probed), which is why
  row 1 writes no such tag.

So the offline compile check, fixtures checked against a declared shape, and generated rows wait
for declared shapes; a fixture is already checked against the stored contract before then. Literal
`virtual()` handles also wait on the work the dbt roadmap lists for them (a policy for the
experimental flag in generated files, merging handles into every `virtualMap` Publisher builds, the
load worker's contract check, and a fixture on another connection). The `conn.table()::T` form gives column pins sooner, with a
warehouse at compile time.

### 3.3 Writing a test

Where a test attaches decides what it may say (D2). Keys are proposed; the set is closed.

| Placement | Kind | Keys |
|---|---|---|
| a named query (`query:`) | unit or access test | an expectation: exactly one of `expect.rows=[{…}]`, `expect.file="<csv>"` or the bare flag `expect.empty`, or else a refusal, `expect.refused="<outcome>"` and/or `expect.error="<code>"`; `tolerance.abs=`, `tolerance.rel=`; `fixtures="<set>"`; `fixture_rows=[{ table="…" rows=[{…}] }]`; `givens.<NAME>=`; `cases=[{ id="…" … }, …]` |
| a dimension or measure | field test | the bare flags `unique` and `not_null`; `accepted_values=["a","b"]`; `relationships="<source>.<field>"`; `range.min=`, `range.max=` |
| a source | source test | `recency.field="<field>"` with its age bound; `rows.min=`, `rows.max=`; composite keys: `unique=["<field>","<field>"]` and `relationships.fields=["…","…"]` with `relationships.to=["<source>.<field>","<source>.<field>"]` |
| any of the four | custom test (D3) | `use="<view or named query>"`, which returns the failing rows |

Every test may also take `on="fixtures"`, `on="data"` or `on="both"`; `severity="error"` or
`severity="warn"`; `max_failures=N`, the failure threshold
([open question 1](#7-open-questions-for-reviewers), decided); `where="<Malloy filter>"`, which
narrows the rows checked; `tags=["nightly"]`, for selection; `now="<ISO timestamp>"` and
`timezone="<IANA zone>"`, which freeze the clock; `skip="<reason>"` or `xfail="<reason>"`;
`name="<name>"`, needed only for a second test of one kind on one subject (D4);
`description="<text>"`, what a failure means, which an agent reads to judge what it does to an
answer; `audience="readers"` or `audience="maintainers"` (D5); and `run_as="system"` or
`run_as="caller"` (D6). A recency bound is `recency.max_age=`. All of these parse today.

**Composite keys.** A grain is often two fields, a snapshot and an id, so single-field `unique` and
`relationships` rarely apply to it. On a source, `unique=["snapshot_date","order_id"]` checks that
the pair is unique, and `relationships.fields=["snapshot_date","customer_id"]` with
`relationships.to=["customers.snapshot_date","customers.customer_id"]` checks that every pair is
found in `customers`, the fields matched in the order written. Both lists must be the same length
and `relationships.to` must name one source, or the note is `test-invalid`. The single-field forms
stay on the field. Both composite notes parse with no log (probed with `@malloydata/malloy-tag`
0.0.436). A `#(test)` note above `primary_key:` is `test-invalid`, with a fix naming
`unique=[…]` on the source or `unique` on the key's field; `primary_key:` never implies a test.
Malloy drops that note today, so the load finds it with the note-placement scan that finds a note
before a multi-field statement.

A key at the wrong placement is `test-invalid`, and the message names where the key belongs. A view
or a join is not a placement: test a view as a named query (`query: t is orders -> by_region`), or
with `use="by_region"` on its source.

Unit and access tests are named queries, usually in a `*.test.malloy` file. Expectations are tag
properties or a sibling file, so tests parse with today's compiler.

```malloy
// revenue.test.malloy (sketch: #(test), fixture sets and the runner do not exist)
import "models/orders.malloy"

// unit test: literal expectation
#(test) fixtures="small_shop" expect.rows=[{ revenue=42.50 }]
query: revenue_counts_refunds is orders -> { aggregate: revenue }

// unit test: golden file, written by `--update`, reviewed in the pull request
#(test) fixtures="small_shop" expect.file="tests/expected/revenue_by_region.csv"
query: revenue_by_region is orders -> { group_by: region; aggregate: revenue }

// singular data test: must return no rows
#(test) expect.empty on="data" severity="error"
query: no_negative_totals is orders -> { where: order_total < 0; select: order_id }

// access test: run with given values, as a gateway would set them
#(test) fixtures="small_shop" givens.REGION="emea" expect.rows=[{ region="emea" }]
query: emea_sees_only_emea is orders -> { group_by: region }

// access test across roles: one query, one case per caller, each reported on its own
#|(test) fixtures="small_shop"
  cases=[
    { id="emea_analyst" givens.ROLE="analyst" givens.REGION="emea" expect.rows=[{ region="emea" }] },
    { id="admin" givens.ROLE="admin" expect.rows=[{ region="amer" }, { region="apac" }, { region="emea" }] },
    { id="no_role" expect.refused="denied_lock" }
  ]
|#
query: regions_by_role is governed_orders -> { group_by: region }

// expected refusal: the lock must refuse a caller with no role
#(test) fixtures="small_shop" expect.refused="denied_lock"
query: anonymous_is_refused is governed_orders -> { aggregate: revenue }

// frozen clock: "last 7 days" means the same days on every run
#|(test) fixtures="small_shop" now="2026-03-01T09:00:00Z" timezone="Europe/Berlin"
  expect.rows=[{ orders_last_week=3 }]
|#
query: recent_orders is orders -> {
  where: ordered_at ? now - 7 days to now
  aggregate: orders_last_week is count()
}

// tolerance, and a known bug kept in the suite with a reason
#|(test) fixtures="small_shop" expect.rows=[{ avg_basket=33.33 }] tolerance.abs=0.005
  xfail="refunds are not netted out of the basket yet"
|#
query: avg_basket_nets_refunds is orders -> { aggregate: avg_basket is order_total.avg() }
```

`governed_orders` stands for `orders` extended with an `#(authorize)` lock on `$ROLE`.

- **Parameterized cases.** `cases=[…]` runs one named query once per case. Each case is a tag object
  with a required `id`, unique within the query, and any of `givens.*`, `expect.*`, `tolerance.*`,
  `fixtures`, `fixture_rows`, `now`, `timezone`, `skip` and `xfail`. A key written beside `cases`
  is the default for every case, and a case's own key replaces it. Each case is reported on its own
  as `<query>[<id>]`, so a CI annotation names the role that failed. A long list is written as a
  `#|(test) … |#` block; its elements need commas between them (see the parse results below), and
  the `test-unparseable` message for a `cases=` note says so. Cases run and report in the order
  written, and a repeated `id` is `test-invalid` ([open question 18](#7-open-questions-for-reviewers),
  decided).
- **Expected refusals.** `expect.refused="<outcome>"` passes only when the query is refused with
  that outcome, named as the [access record](access-record.md) names it: `denied_lock` (an
  `#(authorize)` lock refused the caller), `denied_filter` or `refused_surface`.
  `expect.error="<code>"` passes only when the query fails at run time with that error code.
  It does not cover a query that must not compile: a test file is one Malloy compile, and a compile
  error fails the whole file, taking every test in it down, so a deliberate compile error cannot be
  told apart from a broken one. The alternative, a must-not-compile test alone in its own file,
  works only while nobody adds a second test to that file. Recommended: run-time errors and
  refusals only, so every test file compiles, and check mode, `compile_model` and editors treat test
  files like any other. A test may write both when it pins a refusal's
  outcome and its code. They are exclusive with `expect.rows`, `expect.file` and `expect.empty`: a
  test that writes a refusal key and a result key is `test-invalid`. A refusal with a different
  outcome, or a success, fails the test, and the message says what happened instead.
- **A frozen clock and zone.** `now="<ISO timestamp>"` fixes Malloy's own `now`, and
  `timezone="<IANA zone>"` sets the run's default time zone, per test or per case, with a default
  in the set's `fixture-set.json`. It covers `now`-relative filters (`f'last 7 days'`,
  `? now - 7 days to now`), recency tests, and any Malloy expression over `now`, which otherwise
  answers differently every day. Probed on 0.0.442: on DuckDB Malloy compiles `now` to
  `LOCALTIMESTAMP`, and a session macro `current_localtimestamp()` that returns a fixed timestamp
  pins it (`now`, `now.day` and `? now - 7 days to now` all read the pinned time). That overrides a
  DuckDB built-in, which is not a documented interface, so the runner needs a test that catches a
  DuckDB upgrade breaking it.
  - **The limit:** the macro pins only what Malloy writes as `LOCALTIMESTAMP`. A `now()` or a
    `current_timestamp` written inside a `.sql()` source is not pinned. Such a test is reported as
    `test-not-run`, never run silently unpinned, but finding it means scanning hand-written SQL
    text, which can miss a call made through a view or a macro, so the detection is best effort.
  - **No `now=`:** a test whose compiled SQL reads Malloy's `now` (`LOCALTIMESTAMP`) and has no
    `now=` on it, its case or its fixture set is reported as `test-not-run`, naming `now=` as the
    fix, and is not run until one is set ([open question 19](#7-open-questions-for-reviewers),
    decided).
  - **Zones:** a query's own `timezone:` statement wins over `timezone=`, as it does when the query
    is served; the key sets only the zone a query with no `timezone:` runs in.
- **Tolerance.** `tolerance.abs=` and `tolerance.rel=` set how far a number may be from its
  expected value; a value within either bound passes, as with `pytest.approx`. With neither, the
  defaults in [open question 12](#7-open-questions-for-reviewers) apply. Strings, integers, dates
  and timestamps always compare exactly, and null equals null.
- **`skip` and strict `xfail`.** Both take a reason, and a bare `skip` or `xfail` with no reason
  is `test-invalid`. A skipped test does not run and reports `test-skipped`. An `xfail` test runs:
  failing is expected and reported as `test-xfailed`, and passing fails CI as
  `test-xpassed`, so a fix is noticed and the marker removed. Neither is a pass in the coverage
  count.
- **Rows compare as a multiset** unless the query writes an `order_by:`; Malloy's default ordering
  does not count. With an `order_by:`, order is part of the expectation.

**Golden files.** `expect.file` names a CSV the runner compares against, written by `--update`.

- `--update` never overwrites a golden file: it writes `<file>.new` beside each one that differs or
  is missing. A `review` step (`malloy-pub test review`, a sketch) shows each pending diff and
  accepts it by replacing the golden file, or rejects it by deleting the `.new` file.
- For an inline `expect.rows=[…]`, `--update` rewrites the value in place in the `.malloy` file,
  and the pull request's diff is the review.
- In CI (when `CI` is set) `--update` is refused, and a leftover `.new` file fails CI: an
  expectation is never accepted by the run that checks it.
- A golden file under `tests/expected/` that no test names is an orphan and fails CI, so a
  renamed test cannot leave a stale expectation behind.

Field and source tests sit on the model, where the author already documents the field (dbt's
generic tests):

```malloy
// models/orders.malloy (sketch: each #(test) line is one test, open question 2;
// use= names a view of the source, open question 14)
#|(test) recency.field="loaded_at" recency.max_age="24h" severity="warn" audience="readers"
  description="Orders load hourly; older data means today's figures are incomplete"
|#
#(test) rows.min=1
#(test) use="negative_totals" max_failures=0
source: orders is shop.table('orders')::OrdersT extend {
  primary_key: order_id                    // a #(test) note here is test-invalid; key tests go on the shape or the source
  #(test) accepted_values=["emea","amer","apac"] severity="warn"
  dimension: region_code is region
  #(test) relationships="customers.customer_id" max_failures=10
  dimension: customer is customer_id       // customer_id must be in OrdersT for the virtual form
  #(test) range.min=0
  measure: revenue is order_total.sum()

  // the custom test's view: it returns the failing rows
  view: negative_totals is { where: order_total < 0; select: order_id, order_total }
}
```

- **Recency** is dbt's source freshness, and it is a test on a source, not a freshness setting.
  There is no `#(freshness)` tag: "freshness" means only a stored table's age, set by the
  `freshness.*` keys on the tag that stores it.
- **`on=`.** `on="fixtures"` is the default on a named query and `on="both"` on a field or source
  test. That way a field or source test runs on fixtures in CI and against the warehouse without
  writing `on=` at all. A defaulted test runs on fixtures only where fixtures can judge it - the
  package has a fixture set and, for `recency`, a frozen clock (`now=`). Otherwise it runs on data
  only. A written `on=` always runs where it says. The build started with `on="data"` as the
  default, and no field test ran in CI unless it said `on="both"`.
- **Extract targets are testable directly.** `#(extract) into=` annotates a query-shaped target: a
  named query, a view, or a query-shaped source ([extracts](extracts.md#targets-and-running-them)).
  Running the target answers from its stored copy, never live. A fixture run is not serving and has
  no copy, so it runs the target's query live over the fixtures: a unit test of an extract target
  proves the query the build would copy. A data test (`on="data"`) reads the copy, as every other
  reader does ([open question 8](#7-open-questions-for-reviewers) covers a copy that cannot answer).

#### What Malloy does with `#(test)` notes today

Probed on Malloy 0.0.442, the version main pins, by compiling each note and reading it back with
`annotationToTag(…, "test")`:

- **These parse, with no parse log:** every key form this document writes. That is
  `expect.rows=[{ revenue=42.50 }]` and several rows with strings (`[{a=1 b="x"}, {a=2 b="y"}]`),
  `expect.file="…"`, `expect.empty` (a bare flag), `fixtures="…"`, `givens.REGION="emea"` (and
  `givens: { REGION="emea" }`), `on="both"`, `severity="error"`, `tags=["nightly","finance"]`,
  `unique not_null`, `accepted_values=[…]`, `relationships="…"`, `range.min=0`,
  `recency.field="loaded_at" recency.max_age="24h"`, `rows.min=1`, `max_failures=5`, `use="neg"`,
  `where="region = 'emea'"` and `warn_if=">10"`. `expect.rows` and `expect.empty` together also
  parse, so "exactly one" is a reader rule. The T1 additions parse too: `cases=[{ id="emea"
  givens.REGION="emea" expect.rows=[{ region="emea" }] }, { id="no_role"
  expect.refused="denied_lock" }]` (each element reads back as a tag object with its dotted keys
  nested), `expect.refused="…"`, `expect.error="…"`, `now="2026-03-01T09:00:00Z"`,
  `timezone="Europe/Berlin"`, `tolerance.abs=0.005`, `tolerance.rel=1e-9` (read back as the number
  `1e-9`), `skip="…"`, `xfail="…"` and `fixture_rows=[{ table="shop.analytics.orders"
  rows=[{ order_total=-5 }] }]`. A
  `#|(test) … |#` block note parses the same as one line. The `revenue.test.malloy` example
  above, with stub sources in place of its import, compiles and every note reads back with no parse
  log.
- **These do not:** `expect.rows=[{ revenue: 42.50 }]` (a colon inside a row) logs
  `Expected '{', found '4'` and the whole tag reads back empty, and `givens={ REGION="emea" }` fails
  too. A list of cases with no commas between its elements (`cases=[{ id="a" } { id="b" }]`, the
  natural way to write one case per line in a block) logs `Expected ',' or ']' in array` and reads
  back empty. Today, on a reserved route, all three load silently. From T1 they fail as
  `test-unparseable`.
- **`42.50` reads back as the number `42.5`,** so decimal precision is a runner rule, set by the
  `tolerance.*` keys ([open question 12](#7-open-questions-for-reviewers), resolved).
- **Several `#(test)` lines on one object merge into one tag,** and a later key overwrites an
  earlier one. `#(test) unique severity="error"` above `#(test) accepted_values=["emea"]
  severity="warn"` reads back as one tag with `severity="warn"`, and nothing reports the lost
  `error`. From T1 each line is read as its own test ([open question 2](#7-open-questions-for-reviewers),
  decided).
- **`extend` inherits tests.** `source: b is a extend {…}` carries `a`'s source-level `#(test)`
  notes, and `b`'s fields carry those of `a`'s fields. A runner that reads every note on every
  source runs each test once per source in the chain
  ([open question 3](#7-open-questions-for-reviewers)).
- **A note above `primary_key:` is dropped,** for every route, not only `#(test)`: no source or
  field carries it, and the compile reports nothing. From T1 a `#(test)` note there is
  `test-invalid` ([open question 14](#7-open-questions-for-reviewers)). Write a key test on the
  shape's field, on the dimension the key names, or as `unique=[…]` on the source.
- **A note on `rename:` lands on the renamed field.** `#(test) unique` above
  `rename: oid is order_id` reads back on `oid`. Renaming a dimension keeps the dimension's own
  notes too: a `#(test) not_null` above `rename: rc2 is region_code` reads back on `rc2` merged with
  `region_code`'s `accepted_values`.

**Test files and the loader today.** Publisher compiles every `.malloy` and `.malloynb` file in a
package at load (it walks the whole package tree, skipping only dot-files and dot-directories), and
with no `index.malloy` and no `explores` every one of them is published, listed and queryable. A
`*.test.malloy` file would be compiled on every load, so one that does not compile would fail the
whole package's load, and in an uncurated package its queries would show up in discovery. The
per-package `duckdb` sandbox reads data files by path, and the package lists its `.csv`, `.parquet`
and `.xlsx` files as database paths (`search_database_schema` reads that list), so fixture files
would show up there too. T1 therefore includes a loader rule, the **skip rule**: the load skips
every `*.test.malloy` file and the `tests/` directory, as the dbt roadmap's S1 does for `dbt/`
([open question 4](#7-open-questions-for-reviewers)). Since a server loads no test file, a server
data run cannot run the tests in one: it reports each such file that holds a `#(test)` note as
`test-file-not-run` (`warn`), so its tests are never left out without a word, and they run in CI
and from the CLI.

### 3.4 Configuration: parity with dbt's data-test configs and test-framework practice

| dbt | Here (sketch) |
|---|---|
| `severity`, `warn_if`, `error_if` | `severity="error"` or `"warn"` on the test, which routes CI (D1) and, on a build's output, holds the new build (D8), plus `max_failures=N` ([open question 1](#7-open-questions-for-reviewers)); defaults in a `publisher.json` `tests` block, per directory or tag, and per-test overrides by name, `tests.overrides["<name>"].severity` and `.max_failures` (D4), so a deployment changes a shared package's levels without editing the model. SQLMesh's blocking and non-blocking audits are the same split |
| `fail_calc` | the test is a query; the failure measure is whatever it aggregates |
| `where` | a `where:` in the query, or `where="…"` on a field test (`#(test) unique where="status = 'complete'"`) |
| `limit` | `limit=` on the failing rows returned |
| `store_failures` | held (see the [held list](#7-open-questions-for-reviewers)): it would write a new kind of stored table, which has to fit the materialization model before it is designed. It belongs with T9 when it is taken up |
| tags, selectors | `tags=["nightly","finance"]`; `--select tag:`, `path:`, `source:`, `changed` ([3.6](#36-selection-and-ci)) |
| `--warn-error` | `--check-fail-on-warnings`, as check mode spells it today |
| overrides (vars, env vars, macros) | [givens](givens.md): `givens.<NAME>=` sets a given for the test; default givens for data tests in `publisher.json`, and givens on a `test-runs` request (D6); there is no templating to override |
| custom generic tests | `use="<view or named query>"` (D3); the standard keys cover dbt's four core tests and row-count bounds |
| `is_incremental` and `this` | incremental tests: a fixture set provides the stored table's prior state (`<table>.prior.csv`); the test asserts the table after the delta |

dbt has no counterpart for the rest; current test frameworks do
([2b](#2b-what-modern-test-frameworks-offer)).

| Practice | Here (sketch) |
|---|---|
| parameterized cases (`parametrize`, `test.each`, table tests) | `cases=[{ id="…" … }, …]` on a named query, each case reported as `<query>[<id>]` |
| `pytest.raises`, compile-fail tests | `expect.refused="<outcome>"` and `expect.error="<code>"` |
| fake timers, freezegun | `now=` and `timezone=` on a test, a case or a fixture set |
| `pytest.approx` | `tolerance.abs=` and `tolerance.rel=` |
| `skip`, strict `xfail` | `skip="<reason>"` and `xfail="<reason>"`; an `xfail` that passes fails CI |
| snapshots with review | `expect.file` golden files: `--update` writes `.new` files, `review` accepts them, CI refuses `--update`, orphans fail; inline `expect.rows` is rewritten in place |
| random order | a shuffled order with a printed seed, per-test isolated DuckDB state, no retries |
| assertion diffs | key-aligned row diffs ([3.7](#37-where-results-go)) |
| JUnit XML | `--format junit` ([3.7](#37-where-results-go)) |
| factory_boy, pytest fixtures | per-table defaults in `fixture-set.json`, and `fixture_rows=` for inline rows; a set loaded once per run, isolated per test |

### 3.5 Checks that need no rows

What exists today: `publisher --check` loads and compiles every package a config names and exits
0 / 1 / 2 ([check mode](configuration.md#check-mode-for-ci)); `compile_model` at `package` scope
dry-runs every file. Both compile against the connections' real schemas, so neither runs without the
warehouse. The checks below are proposed.

- **Offline compile check.** Once shapes are declared (T3), the check compiles every file against
  them with no connection (the virtual form), including what a load would refuse (materialization
  annotations, `#(authorize)`, classification). It runs in the server's check mode; where the CLI
  fits is [open question 7](#7-open-questions-for-reviewers).
- **Upstream contract.** The shape against the warehouse relation: at load and in
  `check --against <connection>`; for a dbt binding, the shape against `manifest.json` contracts,
  offline (`malloy-pub dbt check`).
- **Downstream contract.** `#(contract)` on a view, source or entry point freezes its output space
  (field names, types, grain). A change is classified `contract-additive`, `contract-breaking` or
  `contract-renamed`; a breaking change fails the check (in CI) unless the package version's major is bumped; it never
  stops a publish or a load. This is
  dbt's contracts plus versions, for the layer reports and agents actually consume.
  [`#(carries)`](classification.md#carries-the-classes-an-entry-point-may-expose) is already a
  downstream contract in policy terms.
- **Docs and coverage.** `check --coverage` reports fields without `#(doc)`, entry points without a
  test, and sources without a key test; thresholds fail CI.
- **Join integrity.** For every join the compiler knows the declared relationship; a generated test
  asserts it on fixtures and, optionally, on data: no fan-out past the declared key, and each
  measure over the joined source equals the same measure on its base.

### 3.6 Selection and CI

- **Changed-only runs.** Every test has a content address: the hash of its query text, the model
  text it reaches, its fixture set and the runner version. `--select changed` runs the tests whose
  address differs from the last green run on the base branch, and results are reusable by address.
  This is dbt's `state:modified+` without a production manifest or a warehouse. The last green run
  is a state file the run writes (`--check-tests-state`), and CI keeps the main branch's copy in its
  cache. There is no server-side manifest to read.
- **Data tests in CI** run in the pull request's own schema, deferring to the serving schema for
  relations it did not rebuild: dbt's `--defer`, and the dbt roadmap's
  [S10](dbt-roadmap.md#code-moves-forward-data-stays-put). When Publisher runs dbt in its
  [dbt child](dbt.md#3-where-the-data-lands), it uses deferral only in generations mode (opt-in),
  where it owns `state:` and `--defer`. In place, the default, the child passes neither, since its
  selection is generated; a customer's own deferral applies to the customer's own invocations (an
  external run), not to the child.
- **One pull-request check:** the check and fixture tests (`publisher --check --check-tests`), then
  optionally a data run against the pull request's schema, then reconciliation.
- **Dialect confidence.** `--warehouse` reruns fixture tests in the warehouse with fixtures injected
  as literal CTEs (dbt's mechanism). The fixture run marks each test that used a dialect-specific
  function or a `connection.sql()` source, so CI can require the warehouse run for exactly those.
- **Watch, last failed and shards.** In a watch-mode environment (`--watch-env`), a save reruns the
  tests whose content address the save changed, and only those. `--last-failed` reruns the tests
  that failed in the previous run. `--shard i/n` runs the i-th of n slices of the selected tests,
  split by content address so each test lands in the same slice on every machine.

### 3.7 Where results go

- **CLI and CI:** the [shared check format](check-format.md); `--format github` annotates the pull
  request at the query and the fixture row that differ, with a row-level diff; `--format junit`
  writes JUnit XML beside either, one test case per test and per case of a `cases=` test, with
  `skip` and `xfail` reported as skipped.
- **Key-aligned row diffs.** A failing row comparison matches expected and actual rows by the
  query's `group_by:` columns, or by the source's primary key for a `select:`, and shows each
  missing row, each extra row, and for a matched row only the columns that differ, with both
  values. A query with neither falls back to a multiset diff of whole rows. A 5,000-row golden file
  that differs in one cell reports one cell.
- **Publisher API:** `POST /api/v0/…/packages/{pkg}/test-runs` (a job, 201 with the run
  `running`, the version in the body's `versionId`, like a materialization), `GET …/test-runs`
  (a list, with `limit`, `offset`, `versionId` and `status`) and `GET …/test-runs/{id}`, and an
  MCP `run_tests` tool. A run's `status` is its lifecycle (`running`, `completed`, `failed`, the
  last meaning the run itself could not finish) and `passed` is a completed run's verdict. One
  run at a time per version: 409 `TEST_RUN_ACTIVE` while one is in progress; an archived
  version is 410. These sit under v0 with every other route. Publisher has no v1 prefix yet, so
  they move with the rest when one exists, under `…/versions/{versionId}/…` for the per-version
  read ([publisher-v1.md](publisher-v1.md) A19); the v1 name of `runs` is open. Runs live in one
  server's memory and results in its root: single replica for now (open question 6). A publish
  runs no tests and never waits on one (D1).
- **Run all.** A `test-runs` request with no selection runs every `on="data"` test in the package
  version, as the same pollable job (201). A selection that picks no test fails the run
  (`test-selection-empty`), as the check format treats an empty selection as could not check. An orchestrator that transforms outside Publisher calls
  it when a transform finishes, and again after a new version is activated. Starting the tests of
  the affected sources from "new data arrived" (row 6 of the
  [appendix](#appendix-consistency-across-dbt-extracts-and-testing), emitted through the dbt
  roadmap's S6 core) is a follow-up, pending the annotation pass on freshness and schedules.
- **A build's tests.** When an extract or a stored table builds, its `error`-severity data tests run
  on the new output before it binds. A failure keeps the previous generation serving and reports
  `test-failed` with the build's refusal (D8): `SourceFailure.code` `tests_failed`, with
  `failedTests` naming each test with its counts. A run that rebuilds a source anyway
  (`forceRefresh`, or a table stored as of its build) carries the source's previous entry
  forward, so the gate never sends a source live, and so does a host's orchestrated run, into the
  manifest it hands the host. The kept entry is held to freshness and the other serving checks as
  before, so one past its window with a live fallback answers live as it would anyway. A run in which every source fails builds nothing and fails whole,
  so the manifest bound before stands. A source with no previous entry at its address (its first
  build, or a definition change that moved its address) has nothing to carry: it is refused, and
  answers by its tier's rule for a table not built. A `warn` test on the output runs and reports,
  and never holds the build. A materialization request may set `skipTestGate` to build past the
  gate for that run, which its metadata records (`testGateSkipped`), as does each manifest entry
  it built past the gate, which the package warns about while bound; it is an operator's switch,
  as the route is. The new table isn't bound to a model yet, so the gate runs SQL over the
  table's own columns. That covers the checks a table can answer on its own - `unique`,
  `not_null`, `accepted_values`, `range`, `rows` and `recency`. A check that reads another source
  (`relationships`, `use=`), uses a Malloy `where=`, or sits on a measure isn't gated, and the next
  data run covers it. An incremental build gates its delta before the delta reaches the serving
  table. An extract's delta is checked inside its own transaction. A stored table's delta gets the
  row-local checks only (`not_null`, `accepted_values`, `range`), since `unique` and `rows` need the
  whole table. Gates are keyed by source and model, so two sources with the same name in two files
  gate separately.
- **The latest result per test (sketch):** `GET /api/v1/…/packages/{pkg}/test-results` returns the
  latest result of every test in the package version, one record per test: its name (D4), subject
  (a source, a field or a named query), `severity`, failure count, `max_failures`, `description`,
  `audience` (D5), run time, `dataAsOf` and the id of the run that produced it. It carries no row
  values. Instead it carries what a reader needs to judge a failure without seeing rows -
  `expected`, the value the test allows (`0`, `≤ 5`, `≥ 1`, `≤ 24h`), `actual`, the count or age
  the run found, and any settings the test's name doesn't already say (`Columns order_id` for a
  source-level `unique`, `Allowed amer, emea, apac` for `accepted_values`). A record also has an
  `affects` field, listing the fields, views and named queries a failure affects. Publisher fills it
  today by walking the compiled model's field usage, and Malloy's field lineage can replace that
  walk once Malloy exposes it. `measure` says what `expected` and `actual` hold: `failures`, the
  failing rows or values that `max_failures=` bounds; `value`, the row count or the newest row's
  age itself, for a `rows` or `recency` test with no `max_failures=` (with it set, they hold the
  failure, 0 or 1); or `outcome`, a refusal an access test expects. A test that did not run says
  why in `reason`, lower_snake (`no_bypass`, `clock`, `fixture_set_incomplete`, or a refused
  query's access outcome such as `denied_lock`). A source gated by `#(authorize)` or
  `#(access_filter)` shows its counts (`failures`, `actual`, the counts in the message) here only
  to a request with the bypass header, so every other reader reads the result with `withheld`
  set, even one whose givens would pass the gate: a GET carries no givens to judge. A test on an
  object outside the published set is not listed here, as discovery hides the object; it is
  `test-not-applicable` in the run's own detail (D7). Results are per package version, never mixed
  across packages or versions.
- **Package warnings.** `test-failed` (the failing rows exceed the threshold, or the rows differ
  from the expected ones) and `test-not-run` (the run was refused, timed out or did not compile)
  appear where warnings already do: `/status`, `get_status` and the Console's package warnings,
  every result whatever its audience. `get_context` carries only the results whose `audience` is
  `readers` (D5), where an agent retrieves the source, with the test's description ("failed
  `unique` on `order_key`, 2h ago: …"). They come from the latest run on that version; a new
  version starts with none. A run also reports `test-skipped` (a `skip=` test, not run),
  `test-xfailed` (an `xfail=` test that failed, as expected) and `test-xpassed` (an `xfail=` test
  that passed, which fails CI under strict `xfail`). These are results of a run, like
  `test-failed`: under D1 none of them touches a load, a publish or serving. `test-not-applicable`
  (D7) is in the run's detail, never a package warning. A run's problems outside any one test
  carry the check format's severities (`error`, `warn`): `test-file-not-run` (a test file a server
  run cannot run, since a server loads no test file; its tests run in CI and the CLI),
  `test-selection-empty`, `test-fixture-set-incomplete` and `test-override-unmatched`.
- **No row values in a warning or a result record.** A warning is visible to anyone who can read
  `/status`, so it carries counts and the test's name. Failing rows go back only to the caller who
  started the run.
- **A managed offering:** scheduled data-test runs per environment, result history, alerts routed by
  severity and owner, a test tab per package, and failing rows as a governed stored table (T9).

### 3.8 Properties, and tests of the tests

Later phases, all on fixtures, none needing a warehouse.

- **Property tests (T8).** The runner derives invariants from the model and checks them on
  generated rows, as Hypothesis and fast-check do for code:
  - **measure additivity:** an additive measure (a `sum` or a `count`) summed over the groups of any
    dimension equals its total;
  - **filter monotonicity:** adding a `where:` never adds rows and never raises a `count`;
  - **join no-fanout:** a `join_one` reaches at most one row per base row, so a measure of the base
    is the same with the join as without it;
  - **access subset:** the rows a caller sees, under any givens the property generates, are a
    subset of the rows an unrestricted run sees;
  - **stored equals live:** a `#(materialize)` source or a `#(rollup)` built over the generated
    rows answers each query the same as the live definition.

  The generator draws rows from the declared shape, with nulls, boundary values and duplicate keys
  where the shape allows them, so it needs declared shapes (T3). A failure shrinks to a minimal set
  of rows that still fails, and the runner writes it as a fixture set of CSV files under
  `tests/fixtures/`, named for the property and its seed. A reviewer reads it in the pull request,
  and committing it with a unit test turns the failure into a regression test. Every run prints its
  seed, and `--seed=N` reproduces a failure exactly. Join no-fanout is also T5's join-integrity
  test; T5 runs it on the fixture set, T8 on generated rows.
- **Logic coverage (T4).** Line coverage means little in a model, so coverage counts logic instead:
  which arms of each `pick` and `case` some fixture test reached, and which filter predicates some
  test saw both true and false for (Istanbul's branch coverage, for Malloy expressions). An arm no
  test reaches is reported with its position.
- **Mutation testing (T4).** `--mutate` makes small changes to the model, one at a time, and reruns
  the fixture tests that reach it: a measure changed (`sum` to `avg`, a term dropped), a `where:`
  dropped, a comparison or `and`/`or` flipped, a join flipped (`join_one` to `join_many`, its key
  swapped for another), and an `#(authorize)` or `#(access_filter)` line deleted. The access
  mutant turned out to be the most useful one. If deleting a gate line fails no test, nothing tests
  that gate. A mutant no test
  fails is a surviving mutant, reported with the change, as a warning: the model could be wrong in
  that way and the tests would pass. The runner mutates Malloy text and recompiles, never the
  compiled model.
- **Doc tests (T4).** An example in a `#(doc)` note, written as a fenced `malloy` query followed
  by its expected rows, runs as a fixture test against the package's default set, so a documented
  answer stays true. `#(doc)` takes free text, so this needs no new key.

## 4. Parity, and where this is better

Parity is claimed against both tables: dbt's ([section 2](#2-what-dbt-offers)) and current test
frameworks' ([2b](#2b-what-modern-test-frameworks-offer)).

| dbt capability | Parity | Better because |
|---|---|---|
| Unit tests | yes | no warehouse; fixtures checked against a declared shape; tests measures, views and joins, not only models; the interface is explicit (see below) |
| Generic data tests | yes | declared on the field beside its docs; the same test runs on fixtures and on data |
| Singular data tests | yes | written in Malloy against the semantic model, so they reuse measures and joins |
| Test configs | yes | a closed key set checked per placement, so a misspelled or misplaced key fails the load instead of checking nothing |
| Contracts | yes | checked offline; both edges (upstream relation and downstream view) |
| Versions and breaking changes | yes | classified from the compiled output space, not from YAML |
| Source freshness | yes, as recency | a recency test (`#(test) recency.*`) declared on the source it guards, beside its docs; "freshness" keeps one meaning, a stored table's age |
| Slim CI | yes | content-addressed; needs no production manifest |
| `--empty` | superseded | the offline compile check proves shapes with no query at all |
| Static analysis | yes | fully offline against declared shapes |
| Semantic-layer validation | yes | metrics are unit-testable; reconciliation against MetricFlow numbers |
| Observability packages | later phase | results land where agents and reports read, not only in a report of their own |
| — | new | access tests, join-integrity tests, stored-equals-live reconciliation, generated and captured fixtures |

**Explicit interfaces.** dbt's model contracts (`contract: enforced`) do declare column names and
types, but they check a built model's output. A unit test's inputs are still typed from the live
relations, so a unit test needs the warehouse to know what its own fixture means, and nothing
written down says what the model requires of its inputs.
Here the interface is the declared shape ([principle 2](#1-goal)). It is in the repository, the
model compiles against it with no warehouse, and every implementation bound to it, a fixture set,
generated rows, a captured sample or the production relation, is checked against it the same way.

The T1 and T1b practices map one to one onto keys and flags in
[3.4](#34-configuration-parity-with-dbts-data-test-configs-and-test-framework-practice), at parity.
The rest land later:

| Test-framework capability | Parity | Here, and the phase |
|---|---|---|
| Property tests | yes | invariants derived from the model (additivity, monotonicity, no fan-out, access subset, stored equals live), shrunk to a reviewable fixture set (T8) |
| Mutation testing | yes | mutants of measures, filters and joins (T4) |
| Branch coverage | yes | `pick` and `case` arms and filter predicates reached (T4) |
| Doc tests | yes | examples in `#(doc)` run against fixtures (T4) |
| Fast loops | yes | watch-mode reruns by content address, `--last-failed`, `--shard i/n` (T6) |
| SQL audits and unit tests | yes | `severity=` routes like blocking and non-blocking audits; unit tests run in-process with no transpiling step, because Malloy writes the DuckDB SQL itself (T1) |
| Table diffs | yes | reconciliation reports a keyed diff, not only pass or fail (T7) |

## 5. Ownership

| Piece | Malloy | Publisher (open source) | Managed offering |
|---|---|---|---|
| `type:` and reading a relation as a shape | language, compiler (exists, experimental) | | |
| Offline compile against shapes | compiler (`conn.virtual()`, exists, experimental) | check mode, the virtual map | |
| `#(test)` tags | tag parsing (exists today) | the route, its keys and their semantics | |
| Fixture connection, sets, generation, capture | | runner | |
| The runner, results and API | | yes, in the server; the CLI wraps it | |
| Contract diff and classification | compiled output space | check mode | |
| Scheduling, history, alerts, UI (and `store_failures`, held) | | | yes |

## 6. Phases and dependencies

| Phase | Contents | Depends on | Breaks |
|---|---|---|---|
| **T1 the route and the hermetic runner** | `test` un-reserved: attaches to source, named query, dimension and measure, keys checked per placement, sub-keys (`expect.*`, `range.*`, `recency.*`, `rows.*`, `givens.*`, `tolerance.*`) and the keys `cases`, `fixture_rows`, `skip`, `xfail`, `now`, `timezone`, `max_failures`, `description`, `name`, `audience` and `run_as` checked too; each `#(test)` line read as its own test; derived test names, a duplicate name `test-invalid` (D4); composite `unique=[…]` and `relationships.fields`/`relationships.to` on a source; a `#(test)` note above `primary_key:` `test-invalid`; a `#(secure)` given on a `run_as="system"` test `test-invalid` (D6); the fixture connection and sets, all or nothing per tested source (a partial set is a test-setup error naming the missing fixtures); unit, field, source, `use=` and access tests **on fixtures**; the skip rule (`*.test.malloy` and `tests/`); check mode's `--check-tests`; the check format's JSON document; a fixture run runs an extract target's query live; `cases=` as a list of tag objects, each with an `id`, run and reported in the order written (a repeated `id` is `test-invalid`; the `test-unparseable` message for a `cases=` note says list elements need commas); `expect.refused` and `expect.error` (run-time only); `now=` and `timezone=`, and a test that reads the clock without `now=` reported as `test-not-run` naming `now=` (Malloy's `now` found in the compiled SQL, a `.sql()` source's current-time call best effort); `tolerance.*`; `skip=` and strict `xfail=`; `fixture_rows=` | the hosted service's scan of its deployed packages; open questions 4 and 7; the check format's JSON document | **yes**: a deployed `#(test)` note that is misplaced, does not parse, has an unknown key or covers two or more fields stops loading; so does a near miss such as `#(tests)`, if open question 10 is accepted. Scan first |
| **T1b runner practices** | random order with a printed seed and per-test isolated state, no retries; key-aligned row diffs; `--format junit`; golden-file review (`--update` writing `.new` files, `review`, `--update` refused in CI, orphans failing, inline rewrite of `expect.rows`); `fixture-set.json` table defaults, each set loaded once per run | T1's fixture connection and runner only: not the route's load checks, so not the hosted scan | nothing: runner behaviour, no load check |
| **T2 data runs and surfacing** | `on="data"` through the serve path, run as `run_as=` says, with default givens from `publisher.json`, and the request's givens for caller tests only (D6); the run identity; `test-runs`, its run-all form, and MCP `run_tests`; the results read, `test-results`, per package version, with `affects` reserved; `test-failed` and `test-not-run` as package warnings, and on `get_context` for reader-facing results only (D5); `test-not-applicable` in the run's detail, never in the results read or a warning (D7); per-test overrides in `publisher.json` (D4); tests in the access record; the results channel for hosted deployments | T1; open questions 6 and 8 | nothing: new warning codes only |
| **T2b the build gate** | an `error`-severity data test on an extract's or a stored table's output runs after the build and before the bind; a failure keeps the previous generation serving and reports `test-failed` with the build's refusal (D8) | T2; the extract and stored-table build path (on main) | nothing: a build that fails its tests is refused as a build is today, and the serving table stays |
| **T3 declared shapes** | declared shapes for sources, each source's implementation injected on its own: a `conn.table()` handle by a fixture binding, resolved first and compiled through the contract-backed connection ([inputs §8](inputs.md#8-how-publisher-builds-it)), and only a literal `conn.virtual('h')::T` handle through the virtual form; the resolver, with all four steps of [inputs](inputs.md#the-resolution-order) (test fixture, the package's own provider, environment binding, identity default); every binding (fixture table, warehouse relation, ingested or dbt table) checked by the load worker's contract check ([inputs §4](inputs.md#4-the-binding-check)), with its `load-*` codes; fixtures checked against shapes (`test-fixture-*`); the offline compile check | for literal `virtual()` handles only, the virtual form and the four items the dbt roadmap lists for it; shared with the declared types the importer writes from P2 ([semantic-interop proposal 10](semantic-interop.md#12-decided-proposed-and-open)) | nothing |
| **T4 contracts and coverage** | `#(contract)` downstream contracts, breaking-change classes, docs and test coverage; logic coverage (`pick` and `case` arms, filter predicates); mutation testing; doc tests from `#(doc)` examples | T3 for contracts; T1 alone for logic coverage, mutation testing and doc tests | `contract` un-reserved: the same scan as T1 |
| **T5 join integrity** | generated join-integrity tests on the fixture set (no fan-out past the declared key) | T1 | nothing |
| **T6 CI selection** | content-addressed results, `--select changed`, pull-request-schema data tests with deferral, `--warehouse`; watch-mode reruns of the tests a save changed, `--last-failed`, `--shard i/n` | T1, T2; the dbt roadmap's S10; watch mode (exists) | nothing |
| **T7 reconciliation** | stored-equals-live, rollup against base, MetricFlow reconciliation; each reports a keyed diff (rows only on one side, and the cells that differ), as keyed table-diff tools do, not only pass or fail, on a fixture or local run; on data, counts per diff class plus the reproducing query, with no row values ([semantic-interop §5](semantic-interop.md#5-every-import-ships-reconciliation-tests)); and what [semantic-interop §5](semantic-interop.md#5-every-import-ships-reconciliation-tests) assigns here: `expect.sql=`, the per-run expected directory, one snapshot for both sides of an `expect.sql=` test (a MetricFlow file captured outside Publisher is as of its capture and cannot be pinned; where the warehouse has no time travel, a mismatch is re-run once), a reconciliation tolerance default, and the cap on sampled dimensions | T2; the dbt roadmap's reconciliation harness (P1) | nothing |
| **T8 fixtures at scale** | generated rows, `test capture` with classification masking; property tests with shrinking (additivity, filter monotonicity, join no-fanout, access subset, stored equals live), each failure written as a reviewable fixture set and reproducible from its printed seed | T3; [classification](classification.md) (exists); T5 for join no-fanout on generated rows | nothing |
| **T9 managed surfaces** | scheduled runs, history, alerts, UI; `store_failures`, which is held | T2; the [freshness and scheduling](freshness.md) pass | nothing |
| **T10 eval sets and anomaly tests** | eval sets that may reuse a fixture set: the bundled `eval-loop` skill's cases, goldens, blind answerer and judge, with the server swapped for fixture connections. An eval set tests the agent, not the package: it never reports through the `#(test)` route or as a package warning, and a fixture set is the only piece it shares; distribution and volume anomaly tests, which need T9's history | T1; T9 for anomaly tests | nothing |

Only T1's load checks on the route need the hosted scan; its fixture connection and runner do not,
so T1b can ship as soon as the runner exists, without waiting on the scan. T1 and T2 alone reach
parity with dbt's unit and data tests, and are hermetic over the
`conn.table()` form: each fixture is a binding, compiled through the contract-backed connection and
checked against the stored contract. T3 adds a declared shape the model depends on, so each binding
is checked against an interface the author wrote. It also makes the compile offline and ties testing to the dbt binding.
The `#(test)` notes and fixture sets written in T1 carry over unchanged; the sources move to the
virtual form, and a fixture set becomes what a handle is bound to instead of what a connection is
replaced by.

## 7. Open questions for reviewers

Each question gives the options and a recommendation, or the decision once one is made. Questions
4 and 7 block T1 (question 7 decides how check mode's `--check-tests` is built); questions 6 and
8 block T2. Question 12 is resolved, question 9 is answered, and questions 1, 2, 3, 5, 14, 15, 17, 18 and 19
are decided.

1. **The threshold spelling** (decided).
   - (a) dbt's `warn_if=">10"` and `error_if=">100"`: two levels on one test, but an expression
     grammar inside a string, and under D1 both levels only route CI.
   - (b) `max_failures=N` (an unquoted number, default 0) plus `severity=`. Two levels are two
     lines. Recency becomes `recency.max_age="24h"`.
   - (c) Both.

   **Decided: (b),** one spelling per concept and no mini-grammar. dbt's `error_if: ">N"` imports
   as `max_failures=N`, and any other dbt expression becomes an importer finding. A ratio
   (`max_failure_ratio=`) can be added later. Nothing has shipped, so the earlier `recency.warn` and
   `recency.error` sketch changes for free. A shared package's tests need their levels changed per
   deployment without editing the model, so `publisher.json` sets `severity` and `max_failures`
   per directory, per tag, and per test by name, `tests.overrides["<name>"]` (D4):

   ```json
   {
     "tests": {
       "overrides": {
         "orders.order_key.unique": { "severity": "warn", "max_failures": 10 }
       }
     }
   }
   ```

2. **Several tests on one object** (decided). Malloy merges every `#(test)` line on an object into one tag,
   and the last `severity` wins.
   - (a) Each `#(test)` line is one group, parsed on its own.
   - (b) One `#(test)` note per object; a second is `test-invalid`.
   - (c) Nested config per test (`unique.severity="warn"`).

   **Decided: (a).** It reads naturally, and it is the only option in which two thresholds on one
   field work. It needs a `test` reader that parses each note separately instead of the merged tag.
   Each test also has a stable name, derived or set with `name=` (D4), and may carry
   `description=`.

3. **Inherited tests** (decided). A source that `extend`s another carries its tests.
   - (a) A test runs once, on the object whose own note declares it; its result shows on every
     entry point that extends it.
   - (b) A test runs once per entry point.

   **Decided: (a):** no duplicate runs, and one subject per result. A test meant to hold per entry
   point (under a different gate, say) is written on that entry point. A test whose object is not
   in the package version's published set is `test-not-applicable`, never `test-not-run` and never
   a warning (D7).

4. **Test files and the load.**
   - (a) The load skips `*.test.malloy` and `tests/`. The runner applies the same `test-*` codes
     to their notes, so a malformed note there fails the test run and CI, not the load.
   - (b) Load test files but hide them from discovery and queries. Then a test file broken by a
     model rename fails the package's load, so a test can take production down.

   **Recommend (a).** A `#(test)` on a named query in a model file is still load-checked: placement
   goes by object, not by file name.

5. **Who a data test runs as** (decided), given `#(authorize)` and `#(access_filter)`.
   - (a) Always as a caller with default givens. `unique` then passes for one tenant and misses
     duplicates across tenants, and a gated source answers 403.
   - (b) Always as the system, gates skipped. Access tests then cannot test gates.
   - (c) Two kinds: a data-quality test (field, source or `use=`, with no `givens.*`) runs as the
     system, through the mechanism of the
     [data-management bypass](authorize.md#authorize-bypass-for-trusted-data-management-callers),
     invoked by the runner; a test with `givens.*` runs as a caller with those givens, gates
     enforced.

   **Decided: neither as written; an explicit `run_as=` (D6).** (c)'s intent stands: a data-quality
   test does not run as an end user, and access givens belong to access tests. But (c) switched on
   whether a test sets givens, and many givens are not about access: a snapshot, an as-of date,
   deployment configuration that changes what a measure computes. A data-quality test needs those
   to check the right rows and the right definition. So `run_as="system"` or `"caller"` is its own
   key; a non-access given is allowed in either mode, a `#(secure)` given only with `caller`; and
   default givens for data tests come from `publisher.json`, and the `test-runs` request's givens
   reach caller tests only. The consequences of (c) are kept: messages never carry row values;
   `test-runs`, its `givens` and MCP `run_tests` join the list of requests a gateway must
   restrict, like the bypass header
   ([operating model](security-posture.md#operating-model-a-microservice-behind-your-gateway)); MCP
   accepts no bypass, so `run_tests` over MCP runs no system test on a gated source and no test
   that sets a `#(secure)` given; and the access record marks a test's queries, a system run as
   bypassed. A version of this rule tried while building T2 (a run grants nothing its request does
   not carry, so `test-runs` needs no gateway rule) was dropped: request givens reached system
   tests, and results of a bypassed run reached every reader.

6. **Where results live, given several replicas.** In a hosted deployment, a result held in one
   worker's memory makes `get_context` answer differently depending on which replica serves it.
   - (a) Per-replica memory.
   - (b) The server's own storage when it runs standalone, plus a results location the host writes
     and every replica reads, as the build manifest is today.
   - (c) No server-side results: the host owns surfacing.

   **Recommend (b).** `get_context` and `/status` agree across replicas; results that differed by
   replica would make an agent's context depend on which replica answered. It is a new host
   contract in T2, the one place testing needs host work before T9. Option (c) takes the signal
   away from open-source users and agents. Under any option, results are kept per package version:
   a package's results never mix with another package's, nor one version's with another's, so a
   deployment that serves one package per tenant never shows one tenant's results to another.

7. **Where the runner lives.** `malloy-pub` is a REST client (#2062): it has no compiler and no
   loader, so it cannot compile or run tests by itself, offline or not.

   **Recommend the server package.** Check mode runs it as `publisher --check --check-tests` (a new
   setting, `checkTests`), with fixture connections in place of the real ones and no credentials;
   this is the CI entry point. The REST and MCP runs call the same module. `malloy-pub check` and
   `malloy-pub test` stay as the names people type, as thin wrappers: fixture runs shell out to check
   mode, data runs call a server's `test-runs`. One loader means the skip rule and the note checks
   are shared. The check is offline only once shapes are declared (T3); before that it compiles
   against the fixture tables.

8. **Tests over extracts, on data.**
   - A data run reads the copy through the serve path; a pipeline over the target (`daily -> {…}`)
     is allowed, a refinement of it may be refused.
   - Every `EXTRACT_*` refusal (not built, refused, expired) becomes `test-not-run`, with the
     reason in its detail, never a pass and never the test's fault.
   - Recency on an extract measures the newest row in the copy; `freshness.max` measures the
     build's `dataAsOf`. They are different questions, and the result records `dataAsOf`.
   - A source field's `#(test)` carries onto the copy's output, and question 3's rule stops it
     running twice. An extract's output column is not a placement; test it with `use=` or a named
     query over the target.

   **Recommend as written.** A copy that is not built, refused or expired is never green.

9. **Fixture file naming** (answered by [inputs](inputs.md#providers)).
   A fixture is a test-scope provider named for the handle it provides:
   `tests/fixtures/<set>/<connection>.<handle>.<ext>`. In T1 the handle of a `conn.table('x')`
   source is `x`, so the name covers `conn.table()` sources, extract destinations and `.table()`
   readers now, and `virtual()` handles at T3 with no rename. The connection is the part before the
   first dot; the rest is the handle as written, dots included, so a multi-part name needs no
   escaping. The dbt roadmap matches.

10. **A near miss of `#(test)`: warn or fail?** Today `#(tests)` warns (`annotation-near-miss`), as a
    near miss of any non-materialization route does.
    - (a) Keep the warning. Nothing breaks, but a misspelled test checks nothing and loads.
    - (b) Fail the load, as a near miss of a materialization route does.

    **Recommend (b):** a misspelled test's silence reads as a pass. Consequence: it is breaking, so
    it joins the T1 scan and T1's "Breaks".

11. **Does a load run fixture tests?**
    - (a) No: tests run in CI or on demand.
    - (b) Yes, on every load.

    **Recommend (a).** Loads stay deterministic and fast, and a slow or broken test cannot delay
    serving. Consequence: a version's warnings come only from runs, so a new version has none until
    something runs its tests.

12. **Expectation precision. Resolved by the `tolerance.*` keys.** `42.50` reads back as the
    number `42.5`, and float sums differ by engine, so exact comparison everywhere would make golden
    files unstable. The rule: strings, integers, dates and timestamps compare exactly; floating-point
    and decimal values compare within a relative tolerance of `1e-9` by default, and a test, a case
    or a `publisher.json` `tests` default overrides it with `tolerance.abs=` or `tolerance.rel=`
    (a value within either bound passes); null equals null; rows are a multiset unless the query
    writes an `order_by:`. Pinning the clock, which this question also covered, is now `now=` and
    `timezone=` ([3.3](#33-writing-a-test)).

13. **The dialect gap.** A fixture run writes DuckDB SQL, so a `.sql()` source or a dialect function
    may fail or answer differently.
    - (a) The fixture run flags those tests, and `--warehouse` (T6) is required for them.
    - (b) An emulation layer for the most used dialect functions.

    **Recommend (a).** Consequence: some tests are warehouse-only until T6, and no emulation layer
    has to track each warehouse.

14. **`use=` details** (decided).
    - (a) On a source or field, `use=` names a view of that source; on a named query, a named query.
      No arguments in v1 (parameterize through `givens.*`). On a field, the field is only the
      result's subject.
    - (b) `use=` takes arguments, as dbt's generic tests do.

    **Decided: (a).** Consequence: no package-declared names, so the key set stays closed (D3), at
    the cost of a little wordiness against dbt's generic tests. The tests used most often should not
    need a `use=` view, so the closed set gains composite keys on a source: `unique=["a","b"]` and
    `relationships.fields=[…]` with `relationships.to=[…]` ([3.3](#33-writing-a-test)). A `#(test)`
    note above `primary_key:`, which Malloy drops silently today, is `test-invalid`, with a fix
    naming the source-level `unique=[…]`; `primary_key:` never implies a test.

15. **dbt's own test results** (decided; the dbt roadmap's S9 reads them from `run_results.json`).
    - (a) The same `test-failed` code with `upstream { tool: "dbt", id }` set.
    - (b) A separate `dbt-test-*` family.

    **Decided: (a), when S9 is built:** an agent sees one stream. S9 itself comes after native data
    runs (D9). Consequences: the dbt importer does not copy dbt's data tests into `#(test)` notes,
    because dbt already runs them, so each runs once. That one stream holds package tests only:
    agent evals (T10) test the agent, its prompt and its model, are nondeterministic and cost model
    calls, so they never report through the `#(test)` route or as package warnings. An eval set may
    reuse a fixture set, and shares nothing else.

16. **A note on `rename:`.** D2's placements are source, named query, dimension and measure. Probed
    on 0.0.442, Malloy carries a note on `rename:` onto the renamed field, merged with the notes the
    field already had.
    - (a) Read it as a note on the renamed field, a dimension placement.
    - (b) Refuse it as `test-invalid`, and write the test on a `dimension:`.

    **Recommend (a).** Consequence: authors test a field where they rename it, and the merge means a
    renamed dimension keeps its own tests, which question 2's per-line rule keeps apart.

17. **A host gate on test results** (decided). D1 says a test never fails a load, a publish or serving in
    Publisher. Activating a new version is host lifecycle, which D1 does not literally cover.
    - (a) No host gates activation on test results either.
    - (b) A host may gate activation on results as its own policy.

    **Decided: (a) for code versions.** Under (a), a hosted deployment and a standalone one serve the same versions,
    and a flaky data test cannot hold back a release; the cost is that an operator who wants a hard
    gate has to build it outside the host. Under (b), a hosted deployment can refuse a version that
    fails its tests, but hosted and standalone then diverge, and a host gate recreates the
    `publish.requireTests` that D1 dropped. Builds are different: once Publisher builds tables
    (extracts and stored tables), an `error` data test on a build's output holds the new generation
    from binding and the previous one keeps serving (D8, T2b). That is Publisher's own rule, the
    same in hosted and standalone deployments, and it never takes a serving table away.

18. **The shape of `cases=`** (decided). Both forms parse on 0.0.442.
    - (a) A list of tag objects, each with an `id`: `cases=[{ id="emea" givens.REGION="emea" … },
      { id="no_role" expect.refused="denied_lock" }]`.
    - (b) A map keyed by the case's id: `cases.emea { givens.REGION="emea" … }` (or
      `cases.emea.givens.REGION="emea"`).

    **Decided: (a).** Cases run and report in the order written, as table tests and `parametrize`
    do, and a repeated `id` is visible to the reader, which reports it as `test-invalid`. Under (b)
    a repeated id merges silently, as repeated keys do today, and a typo in one key's id path makes
    a new case. The cost of (a): a list needs commas between its elements, and a block written one
    case per line without them does not parse (`Expected ',' or ']' in array`), so the
    `test-unparseable` message for a `cases=` note says that list elements need commas.

19. **A test that reads the clock without `now=`** (decided). Only a run can see it, so it is a run
    result, never a load code.
    - (a) It reads the real clock, and its answer can change from day to day.
    - (b) Every fixture run pins one fixed default instant.
    - (c) It is reported as `test-not-run`, naming `now=` as the fix: the runner sees Malloy's
      `now` (`LOCALTIMESTAMP`) in the compiled SQL and does not run the test until `now=` is set
      on it, its case or its fixture set.

    **Decided: (c).** A default instant (b) hides the dependence and makes "last 7 days" mean an
    arbitrary week; (a) brings back the failures a frozen clock exists to remove. Malloy's own
    `now` is found reliably, because Malloy writes it. A current-time call inside a `.sql()`
    source cannot be pinned even with `now=`; the runner reports it the same way, as
    `test-not-run`, when its scan of the SQL text finds one, and the scan is best effort ([3.3](#33-writing-a-test)).

**Held, not for now:** where data-test schedules live (the package or the environment); "new data
arrived" as the trigger for data tests; `freshness.max` on stored tables; `store_failures`; and
which pieces go to the Malloy project itself (the `type:` binding, a tag namespace). The first
three wait for the [freshness and scheduling](freshness.md) pass, now proposed there.


## 8. Extensions

Ideas that came out of building T1 to T6. None of these are decided, and each one names what it
builds on.

1. **Access coverage.** Coverage could list each gated source (`#(authorize)`, `#(access_filter)`)
   that no `run_as="caller"` test reaches, next to field and source coverage. A system test on a
   gated source doesn't count, since it checks the data and not the gate. The worked example hit
   exactly this - a `rows.min=1` test on `governed_orders` ran as the system and passed without
   touching either gate. T4's access mutant is the stricter version of the same check.
2. **Suggested tests.** Publisher could profile a source's columns (distinct ratio, null rate,
   small value sets, how far a timestamp lags) and propose `#(test)` lines for review, e.g.
   `unique` on a column with no repeats, `accepted_values` on a column with a handful of values,
   `recency` on a load timestamp. A bundled skill could do the same for an agent building a model,
   so a new model starts with the obvious tests.
3. **Failures as regression tests.** A failing data test could capture its failing rows into a
   fixture set, masked by [classification](classification.md), along with a unit test that fails
   on them. That turns a production bug into a CI test that keeps it fixed. Builds on T8's capture.
4. **One scan per table.** Today a data run and the build gate run one query per test. The table
   checks on one table (`unique`, `not_null`, `accepted_values`, `range`, `rows`) could fold into
   one query with one aggregate per check, so the gate scans a new table once instead of once per
   test.
5. **Cost on data runs.** Each data test could report its run time and, where the warehouse
   reports it, bytes read. A run could also take a budget and report `test-not-run` for the tests
   past it. `where=` already narrows a check on a large table, but nothing shows what a run costs
   before it runs.
6. **Caveats on answers.** `get_context` carries reader-facing failures today. `execute_query`
   could carry the same note when a query reads a field a failing test affects, so the caveat shows
   up next to the number an agent quotes, not just in the search that found the source.
7. **Stale results.** A result describes the data it ran on. Once "new data arrived"
   ([appendix](#appendix-consistency-across-dbt-extracts-and-testing), row 6) reaches the tests, a
   result older than its source's latest data could read as stale instead of current.
8. **A pull-request summary.** GitHub annotations mark each failing note. A job summary table could
   sit alongside them, one row per failed, warned or newly passing test with its expected and
   actual values, so a reviewer sees the whole run in one place.

## Appendix: consistency across dbt, extracts and testing

Three designs meet at the same seams: the [dbt roadmap](dbt-roadmap.md) (#2063, merged), the
[extracts](extracts.md) (#2198, now built and on main), and this one. Each row below is a single
answer, compared with what #2063 said before the [edits below](#edits-to-the-other-designs) (it
keeps P2's bindings plain `conn.table()` sources and moves declared shapes to P4's proposed column
pins), and with what extracts do on main, as [extracts](extracts.md) states it. Rows 1, 2 and 4
are decided; row 2 was reversed when the designs adopted [inputs](inputs.md). Rows 3 and 5 to 8 stand as the verdicts below, with row 8's name left to #2063's S10.
The edits #2063 takes for rows 1, 2, 4 and 8 are applied there.

| # | Seam | Proposed single answer | What #2063 said before the edits below, and what extracts do on main | Verdict |
|---|---|---|---|---|
| 1 | **A column's physical type** (decided) | not declared in the model yet. Malloy's `type:` and casts are logical (`number`), so a physical-type tag would be a Publisher side channel standing in for Malloy. `#(column)` keeps only `compare=`, and `type=` stays `column-unknown-key` until Malloy can declare a bigint in a `type:` ([malloydata/malloy#3216](https://github.com/malloydata/malloy/issues/3216)) and read and declare DECIMAL precision and scale ([malloydata/malloy#3330](https://github.com/malloydata/malloy/issues/3330)); then the declared `type:` carries the kind. Neither `dbt import` nor a provider writes one. dlt column hints come from Malloy types alone, and in a type an ingest lands, an id that may exceed 2^53 or an exact money amount is declared `string` ([inputs](inputs.md#9-decided-and-open)). `#(pipeline)` names a dbt node only by `dbt=` (formerly the dbt route's `unique_id`) | #2063: "a column's physical type has one name, `#(dbt) type="…"`", and a managed offering's tag "should reuse it rather than add a second name"; a later draft of this design chose `#(column) type=`. Extracts: no declared physical type; an extract reads its types from the origin and "never falls back to Malloy's own types", and type problems are origin-state findings (`extract-type-unmapped`, `extract-numeric-unconstrained`) with cast fixes. `#(column)` is checked on any field and takes one key, `compare="exact"` | **DISAGREE** with both the dbt route's `type=` and this design's earlier `#(column) type=`: decided for no tag until Malloy declares number kinds, applied in #2063. AGREE with extracts, which declare no physical type either. The per-dialect mapping is still shared once Malloy carries the kinds |
| 2 | **Who carries the producer tag** (decided, reversed) | the provider tag sits on the injection point, the source that reads the type: `#(pipeline) dbt=…` or `#(pipeline) dlt=` on the source, or nothing (a plain relation). A type never names a producer, so two syncs, a dbt model and a fixture can each implement one type ([inputs](inputs.md#1-the-rule-and-its-terms)). Fixtures are never declared in the model; they are test-scope providers named `<connection>.<handle>` | #2063: `#(pipeline) dbt="…"` on the **source**; in the virtual form the `unique_id` is the handle itself (`shop.virtual('model.jaffle_shop.orders')`); its fixtures live in `fixtures/<set>/<shape>.csv` and are named by `#(test) fixtures=`, so (by inference; it does not say so) never in the model. Extracts: `#(extract) into=` annotates a query-shaped target (a named query, a view, or a query-shaped source); running the target answers from its copy, and readers may also write `<connection>.table('<name>')`, with no shape | **AGREE** with #2063's original placement on the source. This row first decided for the shape; that is reversed, because a type that names its producer cannot have a second one. Applied in #2063. Fixtures: #2063 now names them for their handle. Extracts: an extract's producer is a query-shaped target, and its tag stays there |
| 3 | **The finding shape** | one shape for every family (`dbt-*`, `extract-*`, `ingest-*`, `load-type-*`, `test-fixture-*`, `test-*`, `contract-*`, and `load-*` for bindings). A binding checked at load reports `load-virtual-source-bound-twice` (a package's provider and an environment binding on one handle, a load error), `load-table-missing`, `load-table-expired`, `load-type-field-missing` or `load-type-field-mismatch`, or the warning `load-type-field-widened` or `load-type-field-precision`, each with `detail.provider`, and `detail.contractOrigin` on a finding about one contract, whatever its provider; `load-virtual-source-unbound` only for an author's literal `conn.virtual()` handle whose binding could not be applied ([inputs Appendix A](inputs.md#appendix-a-codes-and-warnings)); provider families cover only a provider's own declaration and build failures, and `test-fixture-*` a fixture's own check ([inputs](inputs.md#4-the-binding-check)) | — | **Done** on main for the format: the [check format](check-format.md) carries `why` and `fix` and maps an `ExtractFinding` onto a problem, with no rename in extracts. The `load-*` family is proposed; #2063 adopts it for dbt in place of `dbt-column-*` at load |
| 4 | **The static check command** (decided) | one front door, `malloy-pub check`: every static family that applies (dbt drift when a `dbt` block exists, extract declarations, contracts, coverage), offline once shapes are declared. `dbt check` stays the narrow name for the same code path. `malloy-pub test` runs tests. No `lint` | #2063: `malloy-pub dbt check` is "the one check"; `publisher --check` exists (#1934 has merged); contracts "start in `malloy-pub lint`", and the format serves "later `malloy-pub lint`". Extracts: no command; their declaration findings fail the load, so `publisher --check` reports them | **DISAGREE** with #2063 as it stood on `lint`; decided for no `lint`, applied in #2063. AGREE with `dbt check` as the narrow, dbt-only form. The names stand; the check itself runs in the server's check mode, and `malloy-pub` wraps it ([open question 7](#7-open-questions-for-reviewers)) |
| 5 | **Freshness words** | on an extract (on main): `freshness.window`, past which a refresh is due; `freshness.max`, past which the answer is an error, optional with no default; `freshness.fallback` refused. On a stored table (on main): `freshness.window` and `freshness.fallback`, `live` or `stale_ok` (`fail` is retired). These keys say only how old a stored copy may be. The age of upstream data is not freshness but recency, a test on a source. There is no `#(freshness)` tag | Extracts: window "a signal that a refresh is due, never a refusal"; `freshness.max` gives `EXTRACT_EXPIRED`, "there is never a default", and `max` shorter than `window` is `extract-invalid`; a `freshness.fallback=` written on `#(extract)` is `extract-unknown-key`, and one inherited from the model file or the package is ignored. #2063: no freshness vocabulary of its own (S7 serves the last good table or answers live with `upstream_rebuilding`) | **AGREE** with extracts, and no conflict with #2063. Under [inputs](inputs.md#5-serving-and-refusal) (proposed), a warehouse-backed source under `freshness.fallback="live"` answers live only when no stored table satisfies its contract and its upstream is healthy, never over a broken upstream; an extract or ingest source is refused instead. Whether stored tables gain a `freshness.max` belongs to the [freshness](freshness.md) pass, not to this design |
| 6 | **"New data arrived"** | one event, emitted once per run as the batch [inputs §6](inputs.md#6-drift-and-recovery) defines. Every producer calls one core, #2063 S6's `table-changes` core: dbt at a run's end, ingest at a run's end, an extract when a generation binds, the host when an environment rebinds. The producer can be Publisher's own run: an ingest, or a run of its [dbt child](dbt.md#4-plan-run-and-manifest), which sends both batch lists by its outcome mapping: `changed[]` for the relations its succeeded nodes wrote (a `no-op` excluded), and `failed[]` for its failed nodes, a failing error-severity test failing its tested model (proposed; [dbt §4](dbt.md#4-plan-run-and-manifest)). On the route, `asOf` is the run's start: from `invocation_started_at` in the run results, or `runStartedAt` on the body, which a caller that is not dbt must send; without either the call is refused. The version does not change; the affected bindings are re-checked and the stored tables that read the relations in `changed[]` rebuild, as inputs §6 says (a relation in `failed[]` is only re-checked: the stored tables over it are not rebuilt and keep serving), except for a new extract generation, which rebuilds nothing: its readers answer from it. `on="data"` tests and dependent stored tables subscribe to it. "Upstream rebuilding" and "the last good table serves" are one verdict | #2063 S6: `POST …/packages/{pkg}/table-changes` with `{changedTables[], failedTables[]}`, already "dbt-agnostic", callable by any orchestrator; S7: mid-run, a stored table keeps its last good table or answers live with `upstream_rebuilding`. Extracts: a new generation binds when the host's manifest names it; a lagging replica "keeps serving the one it has" (`bound`, `manifestGeneration` ahead); there is no event | **AGREE**: S6's core is producer-neutral and is now named as the one implementation, applied in #2063. The per-run batch closes the window where a reader joining two tables rebuilds between them. Unifying the verdicts is additive: an extract's state lives on `/status` extracts, not on a serve verdict. Subscribers, data tests included, are pending the annotation pass on freshness and schedules |
| 7 | **What a broken binding does** | under [inputs](inputs.md#5-serving-and-refusal) (proposed), every source, in every form, follows inputs §5's serving rule; an **extract**'s own findings, an origin-state finding included, follow the extracts [outcome rule](extracts.md#findings) | Main today: a stored table whose bound table no longer matches its contract (`incompatible`, `contract_missing`) is left out and answers live until a rebuild, and past its window answers per its `freshness.fallback`. Extracts: the outcome rule above. #2063: "refuses that source and everything that depends on it", for the `conn.table()::T` form too, through the contract-backed connection | **DISAGREE** with main for stored tables over a broken upstream: under [inputs](inputs.md#5-serving-and-refusal) (proposed), the table serves within its bound, and live is answered only by a warehouse-backed source under `live` with a healthy upstream once no stored table satisfies the contract; the stale-rollup skip would be replaced. **AGREE** with extracts' outcome rule for their own findings, and with #2063 |
| 8 | **Environments** | one concept, named later in #2063's S10, for where a package's shapes resolve for this run (`local`, `pr-123`, `prod`): dbt relations, extract tables and fixture sets all resolve through it; a test run is the one whose relations are fixtures; unchanged things defer to the serving one everywhere | #2063 S10: a schema per version or pull request, deferring to the serving schema; "the mechanism's name waits for its design". Extracts: they are scoped to a package, and an unchanged extract's table is reused by a later version | **AGREE** on the concept; its name is chosen in #2063's S10, applied there. The name must not collide with a word #2063 or extracts already use |

**The test sketch, one syntax for both documents.** #2063's tests sketch and this one differed;
the settled form below follows the `#(test)` route rule and the
[key and value style](annotation-rules.md#3-keys-and-values) (snake_case keys, dotted groups,
quoted strings and enums, `["a","b"]` lists, unquoted numbers, a bare flag for true). The dbt
roadmap's sketch is now a link to this document.

| Item | #2063's tests sketch | Settled, in both documents |
|---|---|---|
| Test files | `tests/*.malloy` | `*.test.malloy`, so a test sits beside its model; both need the skip rule |
| Fixture set | `fixtures="two_orders"` | `fixtures="<set>"` |
| Expected rows | `expect=[{ revenue=42.50 }]` | `expect.rows=[{ revenue=42.50 }]`, so `expect` also carries `expect.file="<path>"` and the bare flag `expect.empty` |
| Where it runs | not written | `on="fixtures"`, `on="data"` or `on="both"` |
| Severity | not written | `severity="error"` or `severity="warn"`, which routes CI (D1) and may hold a new build (D8) |
| Givens | `givens={ REGION="emea" }`, which does not parse | `givens.REGION="emea"`, applied in #2063 |
| Field tests | not written | `#(test) unique not_null`, `#(test) accepted_values=["emea","amer"] severity="warn"`, `#(test) relationships="customers.customer_id"`, `#(test) range.min=0`; never `# test.*` |
| Custom tests | not written | `#(test) use="<view or named query>"` (D3) |
| Recency | not written | `#(test) recency.field="loaded_at" recency.max_age="24h"` on a source ([open question 1](#7-open-questions-for-reviewers), decided) |
| Warehouse rerun | `--warehouse` | `--warehouse` |
| Fixture files | `fixtures/<set>/<shape>.csv` | `tests/fixtures/<set>/<connection>.<handle>.csv` ([open question 9](#7-open-questions-for-reviewers), answered) |

Every form above parses on Malloy 0.0.442 with no tag-parse log, read back with
`annotationToTag(…, "test")` ([3.3](#what-malloy-does-with-test-notes-today) lists them).

### Row 1 against extracts

Extracts are built and on main, so a rename there is an API change. Row 1 needs none. An extract
declares no physical types: it reads them from the origin and refuses what it cannot hold exactly,
offering a cast as the fix. `#(column)` keeps its one key, `compare`, and gains no `type=`. The
shared piece, once Malloy can declare number kinds and decimal precision, is the per-dialect mapping
(numeric scale, collation, unconstrained numerics), which the extract findings already encode and
which can be extracted from them. Row 1 is decided as no tag until then, and #2063 takes the change.

### Freshness is held

The freshness and schedule rework is now the proposed [freshness and scheduling](freshness.md)
pass. This design depends on it only for scheduled data runs, "new data arrived" as a trigger, and any `freshness.max`
on stored tables. Recency does not wait: it is a test, written with the shipped duration grammar.
0.19.1 retired `freshness.fallback="fail"`
([materialization](materialization.md#freshness-a-window-and-a-fallback)), so a stored table takes
only `live` or `stale_ok`.

### Edits to the other designs

This document changes neither of them. Each item says whether it is applied there, built, or
still a proposal.

- **dbt roadmap (#2063, merged), applied there:**
  - row 1: no physical-type tag (the reserved dbt route's `type=` is gone, and `#(pipeline)` has no physical-type key, and `#(column)` keeps only `compare=`)
    until Malloy declares number kinds and decimal precision; `#(pipeline)` names a dbt node only by `dbt=` (formerly the dbt route's `unique_id`);
  - row 2: `#(pipeline) dbt=` stays on the source, the injection point, in every form, and the
    declared shape names no producer (this reverses the earlier edit that moved it to the shape);
  - row 3: at load a dbt binding reports the `load-*` codes with `detail.provider: "dbt"`, not
    `dbt-column-*`;
  - `#(pipeline) dlt=` sits on a `virtual()` source, with no `into=` and no `except:` field selection;
  - row 6: S6's core is the one "new data arrived" implementation, batched per run;
  - fixtures are named `<connection>.<handle>` (open question 9);
  - row 4: `malloy-pub check` is the front door, `dbt check` its narrow dbt-only form, and
    "`malloy-pub lint`" becomes `malloy-pub check` and `malloy-pub test`;
  - row 8: one environment concept, its name chosen in S10;
  - the tests sketch's `givens={ … }` becomes `givens.<NAME>=`, and #1934 is shown as shipped.
- **dbt roadmap, applied:** the tests sketch is a link to this document
  ([above](#appendix-consistency-across-dbt-extracts-and-testing)), so the
  threshold answer (open question 1) lands in one place.
- **Extracts, built on main:** no rename. Running an extract's target answers from its copy, so a
  test can run it directly.

### The one loop

```
declare      type: OrdersT …            written by `dbt import` or by hand; names no producer
model        source: orders is shop.virtual('orders')::OrdersT extend { … }
                                        the injection point; a provider tag, if any, sits here
check        publisher --check          compile (offline once shapes are declared), drift against
                                        dbt, contracts, coverage; `malloy-pub check` wraps it
test         --check-tests              fixture sets on in-process DuckDB; `malloy-pub test` wraps it
resolve      publish / load             each handle resolved in the inputs order and checked in
                                        the load worker; a broken binding follows its kind's
                                        rule (row 7)
serve        queries, agents            stored tables, extracts and live sources by one verdict
watch        data runs                  data and recency tests, reconciliation, as warnings, never
                                        a gate on serving (D1); an error test holds a new build
                                        (D8); scheduling is held
```

The same model file runs in every row. Only what fills each shape changes between a laptop, CI, a
pull-request environment and production, and between dbt marts, ingested data and fixtures.
