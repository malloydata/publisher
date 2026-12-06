<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Testing for Malloy and Publisher (design)

> **A design proposal. Nothing in it ships yet.** Every tag, file layout, command, endpoint and code
> below is a sketch until it is built, unless the text says it exists today. Phases and dependencies
> only, no estimates. It builds on the [dbt roadmap](dbt-roadmap.md), whose
> [declared shapes](dbt-roadmap.md#declared-shapes-the-binding-to-dbt-and-hermetic-tests) section
> this extends, and on [extracts](extracts.md), which is on main. [Section 8](#8-one-developer-experience-consistency-across-dbt-extracts-and-testing)
> lines the three up. Links into the dbt roadmap point at the version under review in #2063, and
> resolve once it merges. Every finding and result is reported in the
> [shared check format](check-format.md), and every tag follows its key and value style.
>
> **Decided:** tags come first; a `test:` statement in the language comes later, only if tags prove
> awkward. Every test, field tests included, is written on the `#(test)` route, never as a bare
> `# test.*` ([3.3](#33-writing-a-test)). In [section 8](#8-one-developer-experience-consistency-across-dbt-extracts-and-testing),
> rows 1, 2, 4 and 5 are decided, and rows 3 and 6 to 8 stand as the verdicts given there.
> **Open:** whether a failing `error`-severity data test stops a source serving
> ([open questions](#7-open-questions)).

## 1. Goal

A team should be able to test a Malloy package the way they test code: fast, in CI, with no
warehouse, and with the same tests able to run against real data on a schedule. The bar is parity
with every testing capability dbt offers, and better where Malloy's semantic model allows: measures,
joins, access rules and what an agent is told can be tested, not only tables.

**Principles**

1. **Hermetic by default.** A test's result depends only on files in the repository: no
   credentials, no network, no warehouse. Running against the warehouse is an explicit mode.
2. **One declaration, several checks.** A declared shape (a Malloy `type:`) is what the model
   compiles against, what fixtures are checked against, and what the warehouse relation is checked
   against.
3. **Tests are Malloy.** A test is a query. No YAML dialect, no templating.
4. **One result format.** Every check (compile, unit, data, recency, contract, reconciliation)
   reports through the [shared check format](check-format.md): stable kebab-case codes, a severity
   (`error` or `warn`), a subject, exit codes 0 / 1 / 2, `--format text|github|json`. A position in
   an API object is 0-based; a position a tool prints is 1-based.
5. **Severity is routing.** Fail where the model owner owns the fix; warn where the data owner does.
   A gate that is always red stops being read.
6. **Open source first.** The declaration surface, the runner and the checks land in Malloy and the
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
| **Access test** | a caller with given values sees exactly these rows and fields | in-process DuckDB, fixtures | none |
| **Agent eval** | a question, asked of an agent over a fixture set, gets this answer | in-process DuckDB, fixtures | none |

### 3.2 Fixtures: the hermetic mechanism

A test run replaces each connection the package reads with a **fixture connection**: an in-process
DuckDB connection of the same name whose tables are loaded from fixture files.

```
tests/
  fixtures/
    small_shop/            # a named fixture set
      shop.orders.csv      # <connection>.<table>.csv  (or .parquet, .json)
      shop.customers.csv
revenue.test.malloy
```

- **Fixture sets.** A directory is one consistent set; a test names the set it runs in, and a
  package default set keeps most tests to one line.
- **Layering.** A test may override individual tables or rows of a set inline, so it states only
  the rows that matter to it.
- **Generated rows.** `generate=N` makes rows from a declared shape (with nulls, boundary values and
  duplicate keys where the shape allows them) for shape and null-handling tests; a seed makes it
  repeatable. Needs declared shapes (T3).
- **Captured sets.** `malloy-pub test capture` writes a fixture set from real data: a bounded sample
  per table, joined so keys line up, with classified columns masked by their
  [classification](classification.md). A reviewer sees the fixture in the pull request.
- **Checked.** A fixture column missing from the declared shape, or of the wrong type, is a
  `fixture-*` finding, never a silently passing test.

**The first phase needs no new Malloy syntax.** The swap happens at the connection layer: a source
written `shop.table('orders')` compiles against whatever connection is registered as `shop`, so a
DuckDB connection of that name holding an `orders` table stands in for the warehouse. Two limits come
with it. Malloy then writes DuckDB SQL, so a warehouse-specific function or a `shop.sql(…)` source
may not compile or may answer differently (the dbt roadmap's
[connection swap and dialect fidelity](dbt-roadmap.md#limits)); and every compile under this form
still reads the fixture tables' columns, so it is hermetic but does not prove the model against a
declared shape. Declared shapes (T3) add that.

#### Declared shapes, and what Malloy does today

```malloy
// bindings/orders.malloy (sketch: #(test) is not built; #(column) type= is decided in
// section 8, row 1, and not read yet, so it fails the load until something reads it)
##! experimental.virtual_source
type: OrdersT is {
  #(test) unique not_null
  order_id :: string,
  #(column) type="decimal(10,2)"
  order_total :: number,
  ordered_at :: timestamp,
  region :: string
}
source: orders is shop.table('orders')::OrdersT extend {
  primary_key: order_id
  measure: revenue is order_total.sum()
}
```

What the compiler does today (probed on Malloy 0.0.436; the dbt roadmap's
[`virtual_source` assumption](dbt-roadmap.md#the-virtual_source-assumption), which reads the same code
through 0.0.441, has the same findings):

- **`type:` and `::` exist only behind `##! experimental.virtual_source`.** Without the flag a
  `type:` statement fails to compile. A shape's fields are separated by commas; a shape written one
  field per line with no commas fails to compile.
- **`conn.table('x')::T` is a check, not a substitute.** The compiler still reads `x`'s columns from
  the connection, and a table that does not exist fails the compile with the database's catalog
  error. A column the shape declares that the table lacks, or types differently, is a compile error
  (`user-type-field-missing`, `user-type-type-mismatch`). So this form pins columns but does not
  compile offline.
- **`conn.virtual('h')::T` compiles from the shape alone.** Generating SQL then needs a `virtualMap`
  entry for the handle on that connection; without one the query fails with "No virtual-map entry
  for virtual source". Mapping the handle to a fixture table runs the query against fixtures, and
  mapping it to the warehouse relation serves it. This is the hermetic form, and the offline compile
  check depends on it.
- **A shape field's annotations carry onto the source's column.** A note on `order_id` in the
  shape above reads back on the source's `order_id` field. This was probed with a bare `#` note;
  a note carries its text whatever route it names, so `#(test) unique` is expected to carry the
  same way *(inferred, not re-probed)*.

So the offline compile check, fixtures checked against a shape, and generated rows wait for the
virtual form and the work the dbt roadmap lists for it (a policy for the experimental flag in
generated files, merging handles into every `virtualMap` Publisher builds, a load check Publisher
owns, and the connection swap). The `conn.table()::T` form gives column pins sooner, with a
warehouse at compile time.

### 3.3 Writing a test

A test is a named query in a `*.test.malloy` file, tagged `#(test)`. Expectations are tag properties
or a sibling file, so tests parse with today's compiler.

```malloy
// revenue.test.malloy (sketch: #(test), fixture sets and malloy-pub test do not exist)
import "models/orders.malloy"

// unit test: literal expectation
#(test) fixtures="small_shop" expect.rows=[{ revenue=42.50 }]
query: revenue_counts_refunds is orders -> { aggregate: revenue }

// unit test: golden file, written by `malloy-pub test --update`, reviewed in the pull request
#(test) fixtures="small_shop" expect.file="expected/revenue_by_region.csv"
query: revenue_by_region is orders -> { group_by: region; aggregate: revenue }

// singular data test: must return no rows
#(test) expect.empty on="data" severity="error"
query: no_negative_totals is orders -> { where: order_total < 0; select: order_id }

// access test: run with given values, as a gateway would set them
#(test) fixtures="small_shop" givens.REGION="emea" expect.rows=[{ region="emea" }]
query: emea_sees_only_emea is orders -> { group_by: region }
```

**What parses today.** Probed against Malloy 0.0.436 by compiling each annotation on a `query:` and
reading it back with `annotationToTag(…, "test")`:

- `#(test) expect.rows=[{a=1}]` parses: `expect.rows` is an array of one tag whose `a` is the
  number `1`. Several rows (`[{a=1 b="x"}, {a=2 b="y"}]`), strings, `expect.empty on="data"
  severity="error"` (`expect.empty` reads back as a property with no value, a bare flag),
  `givens.REGION="emea"` and `givens: { REGION="emea" }` all parse. So do the field-test forms
  below: `unique not_null`, `accepted_values=["emea","amer","apac"] severity="warn"`,
  `relationships="customers.customer_id"`, `range.min=0`, a bare `store_failures`, and
  `recency.field="loaded_at" recency.warn="6h" recency.error="24h"`, each with no parse log.
- **A colon inside a row does not parse.** `expect.rows=[{ revenue: 42.50 }]` logs
  `Expected '{', found '4'` and the **whole** `#(test)` tag reads back empty, while the model still
  compiles with no problem reported. So the runner must treat any tag-parse log on a `#(test)` route
  as a failing `test-*` finding; a test whose tag does not parse must never pass by being skipped.
- `givens={ REGION="emea" }` does not parse (`'=' requires a value; use ': { ... }' to replace
  properties`).
- `42.50` reads back as the number `42.5`: the tag holds a JavaScript number, so decimal precision
  in an expectation is a runner rule ([open question 2](#7-open-questions)).

Field-level data tests are `#(test)` annotations on the model, where the author already documents
the field (dbt's generic tests):

```malloy
source: orders is shop.table('orders')::OrdersT extend {
  primary_key: order_id                    // its tests sit on the shape's order_id field
  #(test) accepted_values=["emea","amer","apac"] severity="warn"
  rename: region_code is region
  #(test) relationships="customers.customer_id"
  dimension: customer is customer_id       // customer_id must be in OrdersT for the virtual form
  #(test) range.min=0
  measure: revenue is order_total.sum()
}
```

- **The route** (decided). A field test is written `#(test) unique not_null`, never as a bare
  `# test.unique`. A bare `#` note lands on the default route, which has no key set and which
  Malloy's renderer also reads, so Publisher would accept a misspelled test there and check
  nothing. `#(test)` is Publisher's own route: its key set is closed, and an unknown or misplaced
  key is a load finding, as on `#(materialize)`. Reserving `test` in the route registry also makes
  a route one edit away (`#(tests)`, `#(text)`) a near miss, so deployed packages are scanned for
  those before it is reserved.
- **Where a field test can sit.** An annotation on a `dimension:`, `measure:`, `rename:` or a
  shape's field is kept on the field. An annotation written above `primary_key:` is **dropped
  silently**: no field carries it and the compile reports nothing. Key tests therefore go on the
  shape's field or on the dimension the key names, and a `#(test)` note no field carries is a load
  finding, as an `#(extract)` note nothing can bind is (`extract-invalid`).
- **Recency** (decided) is dbt's source freshness, and it is a test on a source, not a freshness
  setting: `#(test) recency.field="loaded_at" recency.warn="6h" recency.error="24h"` warns when the
  newest `loaded_at` is older than 6 hours and fails past 24. There is no `#(freshness)` tag:
  "freshness" means only a stored table's age, set by the `freshness.*` keys on the tag that stores
  it ([row 5](#8-one-developer-experience-consistency-across-dbt-extracts-and-testing)). The tag
  parses today on a `source:`: it reads back as `recency { field = loaded_at warn = "6h" error =
  "24h" }`, with no parse log and no compile problem.
- `on="fixtures"` (the default for `*.test.malloy` queries), `on="data"` (the default for field
  tests), or `on="both"`: the same test runs hermetically in CI and against the warehouse on a
  schedule.
- **Extract targets are testable directly.** `#(extract) into=` annotates a query-shaped target: a
  named query, a view, or a query-shaped source ([extracts](extracts.md#targets-and-running-them)).
  Running the target answers from its stored copy, never live. A fixture run has no copy, so it
  runs the target's query live over the fixtures: a unit test of an extract target proves the
  query the build would copy. A data test (`on="data"`) reads the copy, as every other reader
  does. T1 states this rule.
- **Custom generic tests** are parameterized queries in a package (`#(test) <name>` resolves to a
  query template taking the source and field), so packages can ship test libraries. The closed key
  set is the standard library plus the test names the package declares. The standard library
  covers dbt's four core tests plus the common `dbt_utils` set (expression is true, row-count
  bounds, compound uniqueness, distribution bounds); recency is the built-in test above.

**Test files and the loader today.** Publisher compiles every `.malloy` and `.malloynb` file in a
package at load (it walks the whole package tree, skipping only dot-files and dot-directories), and
with no `index.malloy` and no `explores` every one of them is published, listed and queryable. A
`*.test.malloy` file would be compiled on every load, so one that does not compile would fail the
whole package's load, and in an uncurated package its queries would show up in discovery. The
per-package `duckdb` sandbox reads data files by path, and the package lists its `.csv`, `.parquet`
and `.xlsx` files as database paths (`search_database_schema` reads that list), so fixture files
would show up there too. T1 therefore includes a loader rule that skips
`*.test.malloy` files and the fixture directory, as the dbt roadmap's S1 does for `dbt/`.

### 3.4 Configuration: parity with dbt's data-test configs

| dbt | Here (sketch) |
|---|---|
| `severity`, `warn_if`, `error_if` | `severity="error"` or `"warn"`, `warn_if=`, `error_if=` on the test; defaults in a `publisher.json` `tests` block, per directory or tag |
| `fail_calc` | the test is a query; the failure measure is whatever it aggregates |
| `where` | a `where:` in the query, or `where="…"` on a field test (`#(test) unique where="status = 'complete'"`) |
| `limit` | `limit=` on the failing rows returned |
| `store_failures` | a bare `store_failures` writes failing rows through the [materialization](materialization.md) path (a stored table with an owner, a contract and reclaim), not an unmanaged audit schema |
| tags, selectors | `tags=["nightly","finance"]`; `--select tag:`, `path:`, `source:`, `changed` ([3.6](#36-selection-and-ci)) |
| `--warn-error` | `--fail-on-warnings`, as the shared check format spells it |
| overrides (vars, env vars, macros) | [givens](givens.md): `givens.<NAME>=` sets a given for the test; there is no templating to override |
| `is_incremental` and `this` | incremental tests: a fixture set provides the stored table's prior state (`<table>.prior.csv`); the test asserts the table after the delta |

### 3.5 Checks that need no rows

What exists today: `publisher --check` loads and compiles every package a config names and exits
0 / 1 / 2 ([check mode](configuration.md#check-mode-for-ci)); `compile_model` at `package` scope
dry-runs every file. Both compile against the connections' real schemas, so neither runs without the
warehouse. The checks below are proposed.

- **Offline compile check.** `malloy-pub check` compiles every file against declared shapes with no
  connection (the virtual form), including what a load would refuse (materialization annotations,
  `#(authorize)`, classification).
- **Upstream contract.** The shape against the warehouse relation: at load and in
  `check --against <connection>`; for a dbt binding, the shape against `manifest.json` contracts,
  offline (`malloy-pub dbt check`).
- **Downstream contract.** `#(contract)` on a view, source or entry point freezes its output space
  (field names, types, grain). A change is classified `contract-additive`, `contract-breaking` or
  `contract-renamed`; a breaking change fails unless the package version's major is bumped. This is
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
  This is dbt's `state:modified+` without a production manifest or a warehouse.
- **Data tests in CI** run in the pull request's own schema, deferring to the serving schema for
  relations it did not rebuild: dbt's `--defer`, and the dbt roadmap's
  [S10](dbt-roadmap.md#code-moves-forward-data-stays-put).
- **One pull-request check:** `malloy-pub check`, then `malloy-pub test` (fixtures), then optionally
  `malloy-pub test --on data` against the pull request's schema, then reconciliation.
- **Dialect confidence.** `malloy-pub test --warehouse` reruns fixture tests in the warehouse with
  fixtures injected as literal CTEs (dbt's mechanism). The fixture run marks each test that used a
  dialect-specific function or a `connection.sql()` source, so CI can require the warehouse run for
  exactly those.

### 3.7 Where results go

- **CLI and CI:** the [shared check format](check-format.md); `--format github` annotates the pull request at the
  query and the fixture row that differ, with a row-level diff.
- **Publisher API (sketch):** `POST …/packages/{pkg}/test-runs` (a job, 202) and
  `GET …/test-runs/{id}`; a publish or a `dryRun` publish can require a green hermetic run
  (`publish.requireTests`).
- **The warn stream.** A failing data test is a package warning with a stable code and subject, on
  `get_context` and the serve verdict, so an agent sees "this source failed `#(test) unique`
  on `order_id` an hour ago" where it retrieves the source.
- **A managed offering:** scheduled data-test runs per environment, result history, alerts routed by
  severity and owner, a test tab per package, and failing rows as a governed stored table.

## 4. Parity, and where this is better

| dbt capability | Parity | Better because |
|---|---|---|
| Unit tests | yes | no warehouse; fixtures checked against a declared shape; tests measures, views and joins, not only models |
| Generic data tests | yes | declared on the field beside its docs; the same test runs on fixtures and on data |
| Singular data tests | yes | written in Malloy against the semantic model, so they reuse measures and joins |
| Test configs | yes | failing rows are a managed, governed table |
| Contracts | yes | checked offline; both edges (upstream relation and downstream view) |
| Versions and breaking changes | yes | classified from the compiled output space, not from YAML |
| Source freshness | yes, as recency | a recency test (`#(test) recency.*`) declared on the source it guards, beside its docs; "freshness" keeps one meaning, a stored table's age ([row 5](#8-one-developer-experience-consistency-across-dbt-extracts-and-testing)) |
| Slim CI | yes | content-addressed; needs no production manifest |
| `--empty` | superseded | the offline compile check proves shapes with no query at all |
| Static analysis | yes | fully offline against declared shapes |
| Semantic-layer validation | yes | metrics are unit-testable; reconciliation against MetricFlow numbers |
| Observability packages | later phase | results land where agents and reports read, not only in a report of their own |
| — | new | access tests, join-integrity tests, stored-equals-live reconciliation, agent evals, generated and captured fixtures |

## 5. Ownership

| Piece | Malloy | Publisher (open source) | Managed offering |
|---|---|---|---|
| `type:` and reading a relation as a shape | language, compiler (exists, experimental) | | |
| Offline compile against shapes | compiler (`conn.virtual()`, exists, experimental) | `check`, the virtual map | |
| `#(test)` tags | tag parsing (exists today) | semantics, standard library | |
| Fixture connection, sets, generation, capture | | runner | |
| `malloy-pub test`, results, API, publish gate | | yes | |
| Contract diff and classification | compiled output space | `check` | |
| Scheduling, history, alerts, UI | | | yes |

## 6. Phases and dependencies

| Phase | Contents | Depends on |
|---|---|---|
| **T1 hermetic runner** | the fixture connection and sets; `#(test)` queries with `expect.rows` / `expect.file` / `expect.empty`; a tag that does not parse is a failing finding; the loader skips `*.test.malloy` and fixtures; `malloy-pub test`; the shared check format; `--update`; the rule that a fixture run runs an extract target's query live | in-process DuckDB (exists); the [shared check format](check-format.md)'s JSON document; `test` reserved in the route registry |
| **T2 field data tests** | `#(test) unique`, `not_null`, `accepted_values`, `relationships`, `range.*`, with a closed key set; `on="data"`; severity and thresholds; warn-stream codes; `store_failures`; recency tests on sources | T1 |
| **T3 declared shapes** | shapes for sources; fixtures checked against shapes; the offline `check`; the upstream contract at load | the virtual form and the four items the dbt roadmap lists for it; shared with the dbt roadmap's P4 column pins |
| **T4 contracts and coverage** | `#(contract)` downstream contracts, breaking-change classes, docs and test coverage | T3 |
| **T5 access and join tests** | `givens.*` in tests; generated join-integrity tests | T1 |
| **T6 CI selection** | content-addressed results, `--select changed`, pull-request-schema data tests with deferral, `--warehouse` | T1, T2; the dbt roadmap's S10 |
| **T7 reconciliation** | stored-equals-live, rollup against base, MetricFlow reconciliation | T2; the dbt roadmap's reconciliation harness (P1) |
| **T8 fixtures at scale** | generated rows, `test capture` with classification masking | T3; [classification](classification.md) (exists) |
| **T9 managed surfaces** | scheduled runs, history, alerts, UI; a view over stored failures (the `store_failures` write itself is open source, through materialization, in T2) | T2 |
| **T10 agent evals and anomaly tests** | question-and-answer evals over a fixture set, building on the bundled `eval-loop` skill; distribution and volume anomaly tests, which need T9's history | T1; T9 for anomaly tests |

T1 and T2 alone reach parity with dbt's unit and data tests, and are hermetic over the
`conn.table()` form. T3 is what makes the compile offline and ties testing to the dbt binding.

## 7. Open questions

1. **Syntax** (decided for now): tags on named queries, which parse today. A `test:` statement in
   the language is clearer and needs language work; it comes later only if tags prove awkward.
2. **Expectation precision.** Float tolerance (an expectation's `42.50` reads as the number `42.5`),
   row order (unordered unless the query orders), null equality, time zones: defaults and overrides.
3. **The dialect gap.** Is "the fixture run flags dialect-specific tests, and the warehouse run is
   required for those" enough, or does the runner need a per-dialect emulation layer for the most
   used functions?
4. **Fixture file naming.** `<connection>.<table>.csv` suits the `conn.table()` form; the dbt
   roadmap's `fixtures/<set>/<shape>.csv` suits declared shapes. Which wins once T3 lands, and how
   multi-part names (`db.schema.table`) and stored tables are spelled.
5. **Where data-test schedules live:** the package (`publisher.json`) or the environment.
6. **Does a failing `error`-severity data test stop a source serving** (dbt cannot do this; Publisher
   could, through the serve verdict), or only warn? **Open.**
7. **Malloy upstream.** Which pieces go to the Malloy project itself (the `type:` binding, a tag
   namespace) and which stay Publisher conventions.
8. **The route for field tests** (decided): `#(test) unique not_null`, on the route Publisher owns,
   with a closed key set and near-miss findings; never a bare `# test.unique`
   ([3.3](#33-writing-a-test)).

## 8. One developer experience: consistency across dbt, extracts and testing

Three designs meet at the same seams: the [dbt roadmap](dbt-roadmap.md) (#2063), the
[extracts](extracts.md) (#2198, now built and on main), and this one. A managed ingestion design
outside this repository touches rows 1 and 2. Each row below is a single answer, compared with
what #2063 (at `cdc8e0aa1`, which keeps P2's bindings plain `conn.table()` sources and moves
declared shapes to P4's proposed column pins) said when this pass was made, and with what
extracts do on main, as [extracts](extracts.md) states it. Rows 1, 2, 4
and 5 are decided. Rows 3, 6, 7 and 8 stand as the verdicts below, with row 8's name left to
#2063's S10. The edits #2063 takes for rows 1, 2, 4 and 8 are applied there
([below](#edits-to-the-other-designs)).

| # | Seam | Proposed single answer | What #2063 said at its pinned commit, and what extracts do on main | Verdict |
|---|---|---|---|---|
| 1 | **A column's physical type** (decided) | one producer-neutral tag on a shape's field, `#(column) type="decimal(10,2)"`, written by `dbt import` and by ingestion alike, with one per-dialect mapping table. `#(dbt)` keeps only `unique_id` | #2063: "a column's physical type has one name, `#(dbt) type="…"`", and a managed offering's tag "should reuse it rather than add a second name". Extracts: no declared physical type; an extract reads its types from the origin and "never falls back to Malloy's own types", and type problems are origin-state findings (`extract-type-unmapped`, `extract-numeric-unconstrained`) with cast fixes. `#(column)` exists for extracts with one key, `compare="exact"` | **DISAGREE** with #2063 as it stood, which picked `#(dbt) type=`; decided for `#(column) type=`, applied in #2063. No conflict with extracts: `type=` is a new key on the `#(column)` route, whose key set is `compare` only, so `type=` fails the load until something reads it. Both agree on one shared per-dialect mapping |
| 2 | **Who carries the producer tag** (decided) | the producer tag sits on the declared shape (`type:`), not the source: `#(dbt) unique_id=…`, an ingestion tag, or nothing (a plain relation). Fixtures are never declared in the model; a test run supplies them | #2063: `#(dbt) unique_id="…"` on the **source**; in the virtual form the `unique_id` is the handle itself (`shop.virtual('model.jaffle_shop.orders')`); its fixtures live in `fixtures/<set>/<shape>.csv` and are named by `#(test) fixtures=`, so (by inference; it does not say so) never in the model. Extracts: `#(extract) into=` annotates a query-shaped target (a named query, a view, or a query-shaped source); running the target answers from its copy, and readers may also write `<connection>.table('<name>')`, with no shape | **DISAGREE** with #2063 as it stood, which put `unique_id` on the source; decided for the shape, applied in #2063. AGREE on fixtures. Not applicable to extracts: an extract's producer is a query-shaped target, not a shape |
| 3 | **The finding shape** | one shape: the shared check format plus `why` and `fix[]` (ordered alternatives, each an ordered list of edits, flagged `requiresConfirmation` when it changes answers). Every family uses it: `dbt-*`, `extract-*`, `type-*`, `fixture-*`, `test-*`, `contract-*` | #2063's check format: `problems[]` of `severity` (`error`/`warn`), `code`, `message`, `file`, `line`, `column`, `endLine`, `endColumn` (1-based positions), `environment`, `package`, `model`, `subject`, `upstream`, `detail`; no `why`, no `fix`. `ExtractFinding` on main: `code`, `severity` (`error` only), `location { file, line, queryName, sourceName, viewName, column }` with a 0-based `line`, the target named as `queryName` (a named query), `sourceName` with `viewName` (a view) or `sourceName` alone (a query-shaped source), and `column` an **output column name** or a path into it; `message`, `why`, `fix[]` (each fix `{ requiresConfirmation, edits }`, at least one edit). Declaration findings are load-error lines `<file>:<line>: [<code>] <message>`, 1-based | **Line base settled**: a position in an API object is 0-based, and a position a tool prints, the check format's JSON document included, is 1-based; severity is `error` or `warn`. The two still differ in `why`/`fix`, and `column` means a position in one and a column name in the other. Resolved by rendering, with no rename in extracts ([below](#rows-1-and-3-against-extracts)) |
| 4 | **The static check command** (decided) | one front door, `malloy-pub check`: compile offline, then every static family that applies (dbt drift when a `dbt` block exists, extract declarations, contracts, coverage). `dbt check` stays the narrow name for the same code path. `malloy-pub test` runs tests. No `lint` | #2063: `malloy-pub dbt check` is "the one check"; `publisher --check` exists (#1934 has merged); contracts "start in `malloy-pub lint`", and the format serves "later `malloy-pub lint`". Extracts: no command; their declaration findings fail the load, so `publisher --check` reports them on a build that includes extracts (no release does yet) | **DISAGREE** with #2063 as it stood on `lint`; decided for no `lint`, applied in #2063. AGREE with `dbt check` as the narrow, dbt-only form. `malloy-pub check` must also say how it relates to the shipped `publisher --check`, which compiles against real connections |
| 5 | **Freshness words** (decided) | `freshness.window`: past it the data is late, and that is signalled everywhere. `freshness.max`: past it the answer is an error everywhere; optional, no default. `freshness.fallback` stays, on stored tables only: it chooses what answers between window and max (`live`, or the stale table with `stale_ok`). On an extract it is refused with a finding. Stored tables gain an optional `freshness.max` with the same meaning. These keys say only how old a stored table may be. The age of upstream data is not freshness but recency, a test: `#(test) recency.field=… recency.warn=… recency.error=…` on a source (decided). There is no `#(freshness)` tag | Extracts: window "a signal that a refresh is due, never a refusal"; `freshness.max` gives `EXTRACT_EXPIRED`, "there is never a default", and `max` shorter than `window` is `extract-invalid`. The max is on the plan entry (v0 `PersistSourcePlan.freshnessMaxSeconds`, v1 `freshness.maxSeconds`), and "stored tables may later declare their own `freshness.max` there". On `fallback`: "a `freshness.fallback=` written on `#(extract)` is refused (`extract-unknown-key`, which fails the load); one inherited from the model file or the package is ignored". #2063: no freshness vocabulary of its own (S7 serves the last good table or answers live with `upstream_rebuilding`) | **AGREE** with extracts on `window`, `max` and `fallback` ("refused with a finding" is their `extract-unknown-key` on a declared fallback; an inherited default is ignored). No conflict with #2063. The stored-table side is new work (below) |
| 6 | **"New data arrived"** | one event with one payload (tables changed, tables failed, as of). Every producer emits it; `on="data"` tests and dependent stored tables subscribe to it. "Upstream rebuilding" and "the last good table serves" are one verdict | #2063 S6: `POST …/packages/{pkg}/table-changes` with `{changedTables[], failedTables[]}`, already "dbt-agnostic", callable by any orchestrator; S7: mid-run, a stored table keeps its last good table or answers live with `upstream_rebuilding`. Extracts: a new generation binds when the host's manifest names it; a lagging replica "keeps serving the one it has" (`bound`, `manifestGeneration` ahead); there is no event | **AGREE**: `table-changes` is already producer-neutral, and extracts contradict nothing. Unifying the verdicts is additive: an extract's state lives on `/status` extracts, not on a serve verdict |
| 7 | **What a broken binding does** | each kind keeps the rule main already gives it, and nothing answers in a way the author did not declare. A **stored table** whose bound table no longer matches its contract (`incompatible`, `contract_missing`) is left out and answers live until a rebuild; past its window, or on a failed stored read, it answers per its `freshness.fallback` (`live` answers live, `stale_ok` keeps reading it), except the cases [materialization](materialization.md#freshness-a-window-and-a-fallback) lists that answer live whatever the fallback says. An **extract** follows the [outcome rule](extracts.md#findings): a declaration finding, or an author's or configuration's finding, fails the package's load; an origin-state finding fails the load with nothing bound and holds a bound generation; only `extract-origin-unreachable` (with nothing bound) and `extract-upstream-refused` refuse that extract alone. A **declared shape** in the virtual form refuses that source alone | Extracts: the outcome rule above. #2063: in the `conn.table()::T` form a mismatch is Malloy's compile error, which "fail[s] the binding file and every file that imports it"; in the virtual form Publisher's check "refuses that source alone"; S4 "refuses or warns" at publish; drift "never blocks serving on its own" | **AGREE** with main's rules for stored tables and extracts, and with #2063's virtual form. **DISAGREE** with #2063's `conn.table()::T` form, where failing alone is not possible: a compile error takes the file and its importers with it |
| 8 | **Environments** | one concept, named later in #2063's S10, for where a package's shapes resolve for this run (`local`, `pr-123`, `prod`): dbt relations, extract tables and fixture sets all resolve through it; a test run is the one whose relations are fixtures; unchanged things defer to the serving one everywhere | #2063 S10: a schema per version or pull request, deferring to the serving schema; "the mechanism's name waits for its design". Extracts: they are scoped to a package, and an unchanged extract's table is reused by a later version | **AGREE** on the concept; its name is chosen in #2063's S10, applied there. The name must not collide with a word #2063 or extracts already use |

**The test sketch, one syntax for both documents.** #2063's tests sketch and this one differed;
the settled form below follows the `#(test)` route rule and the
[key and value style](check-format.md) (snake_case keys, dotted groups, quoted strings and enums,
`["a","b"]` lists, a bare flag for true), and #2063 takes it unchanged.

| Item | #2063's tests sketch | Settled, in both documents |
|---|---|---|
| Test files | `tests/*.malloy` | `*.test.malloy`, so a test sits beside its model; both need the loader rule |
| Fixture set | `fixtures="two_orders"` | `fixtures="<set>"` |
| Expected rows | `expect=[{ revenue=42.50 }]` | `expect.rows=[{ revenue=42.50 }]`, so `expect` also carries `expect.file="<path>"` and the bare flag `expect.empty` |
| Where it runs | not written | `on="fixtures"`, `on="data"` or `on="both"` |
| Severity | not written | `severity="error"` or `severity="warn"` |
| Givens | `givens={ REGION="emea" }`, which does not parse | `givens.REGION="emea"`, applied in #2063 |
| Field tests | not written | `#(test) unique not_null`, `#(test) accepted_values=["emea","amer"] severity="warn"`, `#(test) relationships="customers.customer_id"`, `#(test) range.min=0`; never `# test.*` |
| Flags | not written | bare: `#(test) store_failures`, never `store_failures=true` |
| Recency | not written | `#(test) recency.field="loaded_at" recency.warn="6h" recency.error="24h"` on a source |
| Warehouse rerun | `--warehouse` | `--warehouse` |
| Fixture files | `fixtures/<set>/<shape>.csv` | open: this design writes `tests/fixtures/<set>/<connection>.<table>.csv` ([open question 4](#7-open-questions)) |

Every form above parses on Malloy 0.0.436 with no tag-parse log, read back with
`annotationToTag(…, "test")`.

### Rows 1 and 3 against extracts

Extracts are built and on main, so a rename there is an API change. Neither row needs one.

- **Row 1 needs nothing from extracts.** An extract declares no physical types: it reads them from
  the origin and refuses what it cannot hold exactly, offering a cast as the fix. `#(column)` is
  already read for extracts with one key, `compare`; `type=` would be a new key on it, not a
  rename, and until something reads it `type=` fails the load like any key outside the route's
  closed set. The shared piece is the per-dialect mapping (numeric scale, collation, unconstrained
  numerics), which the extract findings already encode and which can be extracted from them. Row 1
  is decided as `#(column) type=`, and #2063 takes the change.
- **Row 3 converges on the [check format](check-format.md), not on `ExtractFinding`.**
  `ExtractFinding` is an API object with an enum of codes and a `location` keyed to an extract's
  target; renaming its fields is unnecessary. The check format can grow optional `why` and `fix`
  fields that carry `ExtractFix` unchanged, and render an `ExtractFinding` into a problem:
  `location.file` to `file`; `location.line + 1` to `line`, since an API object's line is 0-based
  and a printed one 1-based (as the load-error lines already do); the target to `subject`, rendered
  `queryName` for a named query, `sourceName.viewName` for a view and `sourceName` for a
  query-shaped source, as the load-error lines render it; and `location.column` into `detail`,
  never into the positional `column`. Severity carries over: an `ExtractFinding` is always
  `error`, and a notice arrives as a load-warning line, `warn` in the check format. Every other
  family then emits that one shape.

### The freshness delta for stored tables

What [materialization](materialization.md#freshness-a-window-and-a-fallback) and the code do today:

- Two keys, `freshness.window` and `freshness.fallback`, on every mechanism (`#(materialize)`,
  `#(rollup)`, `#@ persist`), resolved most specific first: the source, then the model file, then
  `materialization.freshness` in `publisher.json`. A table with no window is never stale.
- `freshness.fallback` takes `live`, `stale_ok` or `fail`. Past the window, **`fail` answers live
  as `live` does**; with no fallback anywhere, a stale table answers live. On a stored read that
  fails at run time, only `live` answers live, and any other fallback returns the error (a table
  changed since its bind, a missing DuckLake catalog and a rollup's read answer live whatever the
  fallback says).
- The freshness key set is closed (`window`, `fallback`), so `freshness.max=` today is an unknown
  key (`materialize-unknown-key`, `persist-unknown-key`, `rollup-unknown-key`), which fails the
  publish and the load.
- The build plan entry carries the resolved declaration as `freshness` (a `Freshness` object); each
  manifest entry carries `freshnessWindowSeconds`, `freshnessFallback` and `dataAsOf`.

What the decided row 5 adds:

- `max` joins the key set on every mechanism and resolves like the other two.
- Past `max` a stored table's query is an error whatever its fallback says, `live` included
  (decided): a source that should keep answering live indefinitely declares no `max`. The error needs a reason
  code of its own, as `EXTRACT_EXPIRED` is for extracts.
- `max` shorter than `window` is refused, as `extract-invalid` refuses it for extracts.
- The max goes where extracts put theirs: on the plan entry, v0
  `PersistSourcePlan.freshnessMaxSeconds` and v1 `freshness.maxSeconds`. Stored tables reuse those
  fields; [extracts](extracts.md) already says stored tables "may later declare their own
  `freshness.max` there".
- `fail` stays as it is (past the window it answers live, as `live` does); whether `max` makes it
  redundant is a follow-up.

### Edits to the other designs

This document changes neither of them. Each item says whether it is applied there, built, or
still a proposal.

- **dbt roadmap (#2063), applied in #2063:**
  - row 1: `#(column) type=` replaces `#(dbt) type=`, and `#(dbt)` keeps only `unique_id`;
  - row 2: `#(dbt) unique_id` moves from the source to the declared shape;
  - row 4: `malloy-pub check` is the front door, `dbt check` its narrow dbt-only form, and
    "`malloy-pub lint`" becomes `malloy-pub check` and `malloy-pub test`;
  - row 8: one environment concept, its name chosen in S10;
  - the tests sketch's `givens={ … }` becomes `givens.<NAME>=`, and #1934 is shown as shipped.
- **dbt roadmap (#2063), to apply:** the tests sketch takes the settled syntax
  ([above](#8-one-developer-experience-consistency-across-dbt-extracts-and-testing)): `#(test)`
  field tests, `expect.rows=`, `*.test.malloy`, and quoted strings and enums.
- **dbt roadmap (#2063), still proposed:** `table-changes` as the one "new data arrived" event
  (row 6).
- **Extracts, built on main:** no rename; its fallback wording; the max on the plan entry (v0
  `PersistSourcePlan.freshnessMaxSeconds`, v1 `freshness.maxSeconds`). Running an extract's target
  answers from its copy, so a test can run it directly.
- **Stored tables (`#(materialize)`, `#@ persist`), proposed future work:** an optional
  `freshness.max`, as above; `freshness.fallback` is unchanged and remains theirs alone.

### The one loop

```
declare      type: OrdersT …            written by `dbt import`, by hand, or for ingestion
model        source: orders is shop.table('orders')::OrdersT extend { … }
check        malloy-pub check           offline: compile, drift against dbt, contracts, coverage
test         malloy-pub test            offline: fixture sets on DuckDB
resolve      publish / load             each shape resolved to the relation that fills it; a
                                        broken binding follows its kind's rule (row 7)
serve        queries, agents            stored tables, extracts and live sources by one verdict
watch        on "new data arrived"      data and recency tests, reconciliation into the warn stream
```

The same model file runs in every row. Only what fills each shape changes between a laptop, CI, a
pull-request environment and production, and between dbt marts, ingested data and fixtures.
