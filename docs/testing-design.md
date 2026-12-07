<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Testing for Malloy and Publisher (design)

> **A design proposal. Nothing in it ships yet.** Every tag, file layout, command, endpoint and code
> below is a sketch until it is built, unless the text says it exists today. Phases and dependencies
> only, no estimates. It builds on the [dbt roadmap](dbt-roadmap.md), whose
> [declared shapes](https://github.com/malloydata/publisher/blob/docs/dbt-roadmap-refresh/docs/dbt-roadmap.md#declared-shapes-the-binding-to-dbt-and-hermetic-tests) section
> this extends, and on [extracts](extracts.md), which is on main. The
> [appendix](#appendix-consistency-across-dbt-extracts-and-testing) lines the three up. Links into
> sections of the dbt roadmap point at the version under review in #2063. Every finding and result is reported in the
> [shared check format](check-format.md), and every tag follows the
> [annotation rules](annotation-rules.md).
>
> **Decided:** tags come first; a `test:` statement in the language comes later, only if tags prove
> awkward. Every test is written on the `#(test)` route, never as a bare `# test.*`. D1 to D3
> [below](#decided) settle what a failing test does, where `#(test)`
> attaches, and how custom tests are written. In the
> [appendix](#appendix-consistency-across-dbt-extracts-and-testing), rows 1, 2 and 4 are decided,
> and rows 3 and 5 to 8 stand as the verdicts given there.
> **Open:** the questions in [section 7](#7-open-questions-for-reviewers), each with a
> recommendation. Feedback is most useful there.

## Decided

- **D1. A failing test only warns.** It reports `test-failed` and never fails a load, a publish or
  serving. There is no `publish.requireTests`. `severity=` decides only whether a CI run fails. A
  malformed `#(test)` note is different: it is an error in the model, and it still fails the load.
- **D2. `#(test)` becomes a real route in T1.** It attaches to a source, a named query, a dimension
  and a measure, and its keys are checked per placement. A misplaced note, one that does not parse
  and an unknown key each fail the load, with the codes every owned route uses: `test-invalid`,
  `test-unparseable` and `test-unknown-key`. Turning the checks on is a breaking change for any
  deployed package that already writes `#(test)`, so before T1 ships, the hosted service scans its
  deployed packages for `#(test)` notes the new checks would refuse.
- **D3. The key set is closed.** A package cannot declare test names of its own. A custom test is
  written `use="<view or named query>"`, naming a view or query that returns the failing rows.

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
every testing capability dbt offers, and better where Malloy's semantic model allows: measures,
joins, access rules and what an agent is told can be tested, not only tables.

**Principles**

1. **Hermetic by default.** A test's result depends only on files in the repository: no
   credentials, no network, no warehouse. Running against the warehouse is an explicit mode.
2. **One declaration, several checks.** A declared shape (a Malloy `type:`) is what the model
   compiles against, what fixtures are checked against, and what the warehouse relation is checked
   against.
3. **Tests are Malloy.** A test is a query. No YAML dialect, no templating.
4. **One result format.** Every check (compile, unit, data, recency, contract, reconciliation)
   reports through the [shared check format](check-format.md).
5. **A test result is a signal** (D1). `severity=` routes CI: fail where the model owner owns the
   fix, warn where the data owner does. In Publisher, nothing a test finds stops a load, a publish
   or a source serving; whether a host may gate on results is
   [open question 17](#7-open-questions-for-reviewers).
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
[comparison](https://github.com/malloydata/publisher/blob/docs/dbt-roadmap-refresh/docs/dbt-roadmap.md#against-dbts-testing-today) has the detail.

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
- **Captured sets.** A `test capture` command writes a fixture set from real data: a bounded sample
  per table, joined so keys line up, with classified columns masked by their
  [classification](classification.md). A reviewer sees the fixture in the pull request.
- **Checked.** A fixture column missing from the declared shape, or of the wrong type, is a
  `fixture-*` finding, never a silently passing test.
- **Extract readers.** A reader of an extract (`credible.table('orders')`) compiles to the extract's
  destination, so its fixture is named for the destination (`credible.orders.csv`).

**The first phase needs no new Malloy syntax.** The swap happens at the connection layer: a source
written `shop.table('orders')` compiles against whatever connection is registered as `shop`, so a
DuckDB connection of that name holding an `orders` table stands in for the warehouse. Two limits come
with it. Malloy then writes DuckDB SQL, so a warehouse-specific function or a `shop.sql(…)` source
may not compile or may answer differently (the dbt roadmap's
[connection swap and dialect fidelity](https://github.com/malloydata/publisher/blob/docs/dbt-roadmap-refresh/docs/dbt-roadmap.md#limits)); and every compile under this form
still reads the fixture tables' columns, so it is hermetic but does not prove the model against a
declared shape. Declared shapes (T3) add that.

A fixture run reads no stored table: nothing is bound, so a `#(materialize)` source, a persisted
view or query and a `#(rollup)` answer live over the fixtures. A stored table equals live by
contract, so the test proves the definition, not the build; checking the build is reconciliation
(T7).

#### Declared shapes, and what Malloy does today

```malloy
// bindings/orders.malloy (sketch: #(test) is reserved and unread on main. #(column) type= is
// decided in the appendix, row 1, but not read yet: on main this note fails the load as
// column-unknown-key on orders.order_total, the field it carries onto)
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

What the compiler does today, probed on Malloy 0.0.442, the version main pins (the dbt roadmap's
[`virtual_source` assumption](https://github.com/malloydata/publisher/blob/docs/dbt-roadmap-refresh/docs/dbt-roadmap.md#the-virtual_source-assumption)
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
- **A shape field's notes carry onto the source's field,** `#(test)` and `#(column)` included. The
  `#(test) unique not_null` on the shape's `order_id` reads back on the source's `order_id`, so it
  is read as a note on that field, and a shape field needs no placement of its own. Publisher's
  load check sees the carried note the same way: it reports the `#(column) type=` above as
  `column-unknown-key` on `orders.order_total`.

So the offline compile check, fixtures checked against a shape, and generated rows wait for the
virtual form and the work the dbt roadmap lists for it (a policy for the experimental flag in
generated files, merging handles into every `virtualMap` Publisher builds, a load check Publisher
owns, and the connection swap). The `conn.table()::T` form gives column pins sooner, with a
warehouse at compile time.

### 3.3 Writing a test

Where a test attaches decides what it may say (D2). Keys are proposed; the set is closed.

| Placement | Kind | Keys |
|---|---|---|
| a named query (`query:`) | unit or access test | exactly one of `expect.rows=[{…}]`, `expect.file="<csv>"` or the bare flag `expect.empty`; `fixtures="<set>"`; `givens.<NAME>=` |
| a dimension or measure | field test | the bare flags `unique` and `not_null`; `accepted_values=["a","b"]`; `relationships="<source>.<field>"`; `range.min=`, `range.max=` |
| a source | source test | `recency.field="<field>"` with its age bound; `rows.min=`, `rows.max=` |
| any of the four | custom test (D3) | `use="<view or named query>"`, which returns the failing rows |

Every test may also take `on="fixtures"`, `on="data"` or `on="both"`; `severity="error"` or
`severity="warn"`; `where="<Malloy filter>"`, which narrows the rows checked; `tags=["nightly"]`,
for selection; and a failure threshold, whose spelling is
[open question 1](#7-open-questions-for-reviewers). The examples use the recommended spelling,
`max_failures=N` and `recency.max_age=`; both parse today.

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
```

Field and source tests sit on the model, where the author already documents the field (dbt's
generic tests):

```malloy
// models/orders.malloy (sketch: three #(test) lines on one source assume open question 2(a),
// one test group per line; use= naming a view of the source is open question 14)
#(test) recency.field="loaded_at" recency.max_age="24h" severity="warn"
#(test) rows.min=1
#(test) use="negative_totals" max_failures=0
source: orders is shop.table('orders')::OrdersT extend {
  primary_key: order_id                    // a note here is dropped: order_id's tests are on the shape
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
- **`on=`.** `on="fixtures"` is the default on a named query and `on="data"` on a field or source
  test; `on="both"` runs the same test hermetically in CI and against the warehouse.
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
  parse, so "exactly one" is a reader rule.
- **These do not:** `expect.rows=[{ revenue: 42.50 }]` (a colon inside a row) logs
  `Expected '{', found '4'` and the whole tag reads back empty, and `givens={ REGION="emea" }` fails
  too. Today, on a reserved route, both load silently. From T1 they fail as `test-unparseable`.
- **`42.50` reads back as the number `42.5`,** so decimal precision is a runner rule
  ([open question 12](#7-open-questions-for-reviewers)).
- **Several `#(test)` lines on one object merge into one tag,** and a later key overwrites an
  earlier one. `#(test) unique severity="error"` above `#(test) accepted_values=["emea"]
  severity="warn"` reads back as one tag with `severity="warn"`, and nothing reports the lost
  `error` ([open question 2](#7-open-questions-for-reviewers)).
- **`extend` inherits tests.** `source: b is a extend {…}` carries `a`'s source-level `#(test)`
  notes, and `b`'s fields carry those of `a`'s fields. A runner that reads every note on every
  source runs each test once per source in the chain
  ([open question 3](#7-open-questions-for-reviewers)).
- **A note above `primary_key:` is dropped,** for every route, not only `#(test)`: no source or
  field carries it, and the compile reports nothing. Write a key test on the shape's field or on
  the dimension the key names.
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
([open question 4](#7-open-questions-for-reviewers)).

### 3.4 Configuration: parity with dbt's data-test configs

| dbt | Here (sketch) |
|---|---|
| `severity`, `warn_if`, `error_if` | `severity="error"` or `"warn"` on the test, which routes CI only (D1), plus a threshold ([open question 1](#7-open-questions-for-reviewers)); defaults in a `publisher.json` `tests` block, per directory or tag |
| `fail_calc` | the test is a query; the failure measure is whatever it aggregates |
| `where` | a `where:` in the query, or `where="…"` on a field test (`#(test) unique where="status = 'complete'"`) |
| `limit` | `limit=` on the failing rows returned |
| `store_failures` | held (see the [held list](#7-open-questions-for-reviewers)): it would write a new kind of stored table, which has to fit the materialization model before it is designed. It belongs with T9 when it is taken up |
| tags, selectors | `tags=["nightly","finance"]`; `--select tag:`, `path:`, `source:`, `changed` ([3.6](#36-selection-and-ci)) |
| `--warn-error` | `--check-fail-on-warnings`, as check mode spells it today |
| overrides (vars, env vars, macros) | [givens](givens.md): `givens.<NAME>=` sets a given for the test; there is no templating to override |
| custom generic tests | `use="<view or named query>"` (D3); the standard keys cover dbt's four core tests and row-count bounds |
| `is_incremental` and `this` | incremental tests: a fixture set provides the stored table's prior state (`<table>.prior.csv`); the test asserts the table after the delta |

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
  This is dbt's `state:modified+` without a production manifest or a warehouse.
- **Data tests in CI** run in the pull request's own schema, deferring to the serving schema for
  relations it did not rebuild: dbt's `--defer`, and the dbt roadmap's
  [S10](https://github.com/malloydata/publisher/blob/docs/dbt-roadmap-refresh/docs/dbt-roadmap.md#code-moves-forward-data-stays-put).
- **One pull-request check:** the check and fixture tests (`publisher --check --check-tests`), then
  optionally a data run against the pull request's schema, then reconciliation.
- **Dialect confidence.** `--warehouse` reruns fixture tests in the warehouse with fixtures injected
  as literal CTEs (dbt's mechanism). The fixture run marks each test that used a dialect-specific
  function or a `connection.sql()` source, so CI can require the warehouse run for exactly those.

### 3.7 Where results go

- **CLI and CI:** the [shared check format](check-format.md); `--format github` annotates the pull
  request at the query and the fixture row that differ, with a row-level diff.
- **Publisher API (sketch):** a v1 resource, `POST /api/v1/…/packages/{pkg}/test-runs` (a job, 202)
  and `GET /api/v1/…/test-runs/{id}`, and an MCP `run_tests` tool. A publish runs no tests and
  never waits on one (D1).
- **Package warnings.** `test-failed` (the failing rows exceed the threshold, or the rows differ
  from the expected ones) and `test-not-run` (the run was refused, timed out or did not compile)
  appear where warnings already do: `/status`, `get_status`, the Console's package warnings, and on
  `get_context` where an agent retrieves the source ("failed `unique` on `order_key`, 2h ago").
  They come from the latest run on that version; a new version starts with none.
- **No row values in a warning.** A warning is visible to anyone who can read `/status`, so it
  carries counts and the test's name. Failing rows go back only to the caller who started the run.
- **A managed offering:** scheduled data-test runs per environment, result history, alerts routed by
  severity and owner, a test tab per package, and failing rows as a governed stored table (T9).

## 4. Parity, and where this is better

| dbt capability | Parity | Better because |
|---|---|---|
| Unit tests | yes | no warehouse; fixtures checked against a declared shape; tests measures, views and joins, not only models |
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
| — | new | access tests, join-integrity tests, stored-equals-live reconciliation, agent evals, generated and captured fixtures |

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
| **T1 the route and the hermetic runner** | `test` un-reserved: attaches to source, named query, dimension and measure, keys checked per placement, sub-keys (`expect.*`, `range.*`, `recency.*`, `rows.*`, `givens.*`) checked too; the fixture connection and sets; unit, field, source, `use=` and access tests **on fixtures**; the skip rule (`*.test.malloy` and `tests/`); check mode's `--check-tests`; the check format's JSON document; `--update`; a fixture run runs an extract target's query live | the hosted service's scan of its deployed packages; open questions 1 to 4, 7 and 9; the check format's JSON document | **yes**: a deployed `#(test)` note that is misplaced, does not parse, has an unknown key or covers two or more fields stops loading; so does a near miss such as `#(tests)`, if open question 10 is accepted. Scan first |
| **T2 data runs and surfacing** | `on="data"` through the serve path; the run identity; `test-runs` (v1) and MCP `run_tests`; `test-failed` and `test-not-run` as package warnings and on `get_context`; tests in the access record; the results channel for hosted deployments | T1; open questions 5, 6 and 8 | nothing: new warning codes only |
| **T3 declared shapes** | shapes for sources; fixtures checked against shapes; the offline compile check; the upstream contract at load; `#(column) type=` read | the virtual form and the four items the dbt roadmap lists for it; shared with the dbt roadmap's P4 column pins | nothing: `#(column) type=` goes from a load failure to read |
| **T4 contracts and coverage** | `#(contract)` downstream contracts, breaking-change classes, docs and test coverage | T3 | `contract` un-reserved: the same scan as T1 |
| **T5 join integrity** | generated join-integrity tests | T1 | nothing |
| **T6 CI selection** | content-addressed results, `--select changed`, pull-request-schema data tests with deferral, `--warehouse` | T1, T2; the dbt roadmap's S10 | nothing |
| **T7 reconciliation** | stored-equals-live, rollup against base, MetricFlow reconciliation | T2; the dbt roadmap's reconciliation harness (P1) | nothing |
| **T8 fixtures at scale** | generated rows, `test capture` with classification masking | T3; [classification](classification.md) (exists) | nothing |
| **T9 managed surfaces** | scheduled runs, history, alerts, UI; `store_failures`, which is held | T2; the held freshness and schedule rework | nothing |
| **T10 agent evals and anomaly tests** | question-and-answer evals over a fixture set, building on the bundled `eval-loop` skill; distribution and volume anomaly tests, which need T9's history | T1; T9 for anomaly tests | nothing |

T1 and T2 alone reach parity with dbt's unit and data tests, and are hermetic over the
`conn.table()` form. T3 is what makes the compile offline and ties testing to the dbt binding.

## 7. Open questions for reviewers

Each question gives the options and a recommendation. Questions 1 to 4, 7 and 9 block T1
(question 7 decides how check mode's `--check-tests` is built); questions 5, 6 and 8 block T2.

1. **The threshold spelling.**
   - (a) dbt's `warn_if=">10"` and `error_if=">100"`: two levels on one test, but an expression
     grammar inside a string, and under D1 both levels only route CI.
   - (b) `max_failures=N` (an unquoted number, default 0) plus `severity=`. Two levels are two
     lines. Recency becomes `recency.max_age="24h"`.
   - (c) Both.

   **Recommend (b):** one spelling per concept and no mini-grammar. dbt's `error_if: ">N"` imports
   as `max_failures=N`, and any other dbt expression becomes an importer finding. A ratio
   (`max_failure_ratio=`) can be added later. Nothing has shipped, so the earlier `recency.warn` and
   `recency.error` sketch changes for free.

2. **Several tests on one object.** Malloy merges every `#(test)` line on an object into one tag,
   and the last `severity` wins.
   - (a) Each `#(test)` line is one group, parsed on its own.
   - (b) One `#(test)` note per object; a second is `test-invalid`.
   - (c) Nested config per test (`unique.severity="warn"`).

   **Recommend (a).** It reads naturally, and it is the only option in which two thresholds on one
   field work. It needs a `test` reader that parses each note separately instead of the merged tag.

3. **Inherited tests.** A source that `extend`s another carries its tests.
   - (a) A test runs once, on the object whose own note declares it; its result shows on every
     entry point that extends it.
   - (b) A test runs once per entry point.

   **Recommend (a):** no duplicate runs, and one subject per result. A test meant to hold per entry
   point (under a different gate, say) is written on that entry point.

4. **Test files and the load.**
   - (a) The load skips `*.test.malloy` and `tests/`. The runner applies the same `test-*` codes
     to their notes, so a malformed note there fails the test run and CI, not the load.
   - (b) Load test files but hide them from discovery and queries. Then a test file broken by a
     model rename fails the package's load, so a test can take production down.

   **Recommend (a).** A `#(test)` on a named query in a model file is still load-checked: placement
   goes by object, not by file name.

5. **Who a data test runs as**, given `#(authorize)` and `#(access_filter)`.
   - (a) Always as a caller with default givens. `unique` then passes for one tenant and misses
     duplicates across tenants, and a gated source answers 403.
   - (b) Always as the system, gates skipped. Access tests then cannot test gates.
   - (c) Two kinds: a data-quality test (field, source or `use=`, with no `givens.*`) runs as the
     system, through the mechanism of the
     [data-management bypass](authorize.md#authorize-bypass-for-trusted-data-management-callers),
     invoked by the runner; a test with `givens.*` runs as a caller with those givens, gates
     enforced.

   **Recommend (c).** Consequences: messages never carry row values; `test-runs` joins the list of
   requests a gateway must restrict, like the bypass header
   ([operating model](security-posture.md#operating-model-a-microservice-behind-your-gateway)); MCP
   accepts no bypass, so `run_tests` over MCP runs fixture and access tests only; and the access
   record marks a test's queries, a system run as bypassed.

6. **Where results live, given several replicas.** In a hosted deployment, a result held in one
   worker's memory makes `get_context` answer differently depending on which replica serves it.
   - (a) Per-replica memory.
   - (b) The server's own storage when it runs standalone, plus a results location the host writes
     and every replica reads, as the build manifest is today.
   - (c) No server-side results: the host owns surfacing.

   **Recommend (b).** `get_context` and `/status` agree across replicas. It is a new host contract
   in T2, the one place testing needs host work before T9. Option (c) takes the signal away from
   open-source users and agents.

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

9. **Fixture file naming.** This design writes `tests/fixtures/<set>/<connection>.<table>.<ext>`;
   the dbt roadmap writes `fixtures/<set>/<shape>.csv` with a `default/` fallback.

   **Recommend `<connection>.<table>` now.** It covers `conn.table()` sources, extract destinations
   and `.table()` readers. At T3 a shape-named file resolves through its binding, and multi-part
   names (`db.schema.table`) need an escaping rule. The dbt roadmap changes to match.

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

12. **Expectation precision and determinism.**
    - (a) Exact comparison everywhere.
    - (b) Exact for strings and integers; a relative tolerance of `1e-9` for floating-point and
      decimal values, overridable with `tolerance=`; unordered rows unless the query orders them;
      null equal to null.

    **Recommend (b),** because `42.50` reads back as the number `42.5` and float sums differ by
    engine. Consequence: one more key, and golden files stay stable. A fixture run also pins the
    clock, so a test over `now` or `f'last 7 days'` gives the same answer every day. Probed on
    0.0.442: on DuckDB Malloy compiles `now` to `LOCALTIMESTAMP`, and a session macro
    `current_localtimestamp()` that returns a fixed timestamp pins it (`now`, `now.day` and
    `? now - 7 days to now` all read the pinned time). That overrides a DuckDB built-in, which is
    not a documented interface, so the runner needs a test that catches a DuckDB upgrade breaking it.

13. **The dialect gap.** A fixture run writes DuckDB SQL, so a `.sql()` source or a dialect function
    may fail or answer differently.
    - (a) The fixture run flags those tests, and `--warehouse` (T6) is required for them.
    - (b) An emulation layer for the most used dialect functions.

    **Recommend (a).** Consequence: some tests are warehouse-only until T6, and no emulation layer
    has to track each warehouse.

14. **`use=` details.**
    - (a) On a source or field, `use=` names a view of that source; on a named query, a named query.
      No arguments in v1 (parameterize through `givens.*`). On a field, the field is only the
      result's subject.
    - (b) `use=` takes arguments, as dbt's generic tests do.

    **Recommend (a).** Consequence: no package-declared names, so the key set stays closed (D3), at
    the cost of a little wordiness against dbt's generic tests.

15. **dbt's own test results** (the dbt roadmap's S9 reads them from `run_results.json`).
    - (a) The same `test-failed` code with `upstream { tool: "dbt", id }` set.
    - (b) A separate `dbt-test-*` family.

    **Recommend (a):** an agent sees one stream. Consequence: the dbt importer does not copy dbt's
    data tests into `#(test)` notes, because dbt already runs them, so each runs once.

16. **A note on `rename:`.** D2's placements are source, named query, dimension and measure. Probed
    on 0.0.442, Malloy carries a note on `rename:` onto the renamed field, merged with the notes the
    field already had.
    - (a) Read it as a note on the renamed field, a dimension placement.
    - (b) Refuse it as `test-invalid`, and write the test on a `dimension:`.

    **Recommend (a).** Consequence: authors test a field where they rename it, and the merge means a
    renamed dimension keeps its own tests, which question 2's per-line rule keeps apart.

17. **A host gate on test results.** D1 says a test never fails a load, a publish or serving in
    Publisher. Activating a new version is host lifecycle, which D1 does not literally cover.
    - (a) No host gates activation on test results either.
    - (b) A host may gate activation on results as its own policy.

    **Recommend (a).** Under (a), a hosted deployment and a standalone one serve the same versions,
    and a flaky data test cannot hold back a release; the cost is that an operator who wants a hard
    gate has to build it outside the host. Under (b), a hosted deployment can refuse a version that
    fails its tests, but hosted and standalone then diverge, and a host gate recreates the
    `publish.requireTests` that D1 dropped.

**Held, not for now:** where data-test schedules live (the package or the environment); "new data
arrived" as the trigger for data tests; `freshness.max` on stored tables; `store_failures`; and
which pieces go to the Malloy project itself (the `type:` binding, a tag namespace). The first
three wait for the freshness and schedule rework, which is held until the extract work lands.

## Appendix: consistency across dbt, extracts and testing

Three designs meet at the same seams: the [dbt roadmap](dbt-roadmap.md) (#2063), the
[extracts](extracts.md) (#2198, now built and on main), and this one. Each row below is a single
answer, compared with what #2063 said before the [edits below](#edits-to-the-other-designs) (it
keeps P2's bindings plain `conn.table()` sources and moves declared shapes to P4's proposed column
pins), and with what extracts do on main, as [extracts](extracts.md) states it. Rows 1, 2 and 4
are decided. Rows 3 and 5 to 8 stand as the verdicts below, with row 8's name left to #2063's S10.
The edits #2063 takes for rows 1, 2, 4 and 8 are applied there.

| # | Seam | Proposed single answer | What #2063 said before the edits below, and what extracts do on main | Verdict |
|---|---|---|---|---|
| 1 | **A column's physical type** (decided) | one producer-neutral tag on a shape's field, `#(column) type="decimal(10,2)"`, written by `dbt import` and by ingestion alike, with one per-dialect mapping table. `#(dbt)` keeps only `unique_id` | #2063: "a column's physical type has one name, `#(dbt) type="…"`", and a managed offering's tag "should reuse it rather than add a second name". Extracts: no declared physical type; an extract reads its types from the origin and "never falls back to Malloy's own types", and type problems are origin-state findings (`extract-type-unmapped`, `extract-numeric-unconstrained`) with cast fixes. `#(column)` is checked on any field and takes one key, `compare="exact"` | **DISAGREE** with #2063 as it stood, which picked `#(dbt) type=`; decided for `#(column) type=`, applied in #2063. No conflict with extracts: `type=` is a new key on the `#(column)` route, so it fails the load as `column-unknown-key` until something reads it. Both agree on one shared per-dialect mapping |
| 2 | **Who carries the producer tag** (decided) | the producer tag sits on the declared shape (`type:`), not the source: `#(dbt) unique_id=…`, an ingestion tag, or nothing (a plain relation). Fixtures are never declared in the model; a test run supplies them | #2063: `#(dbt) unique_id="…"` on the **source**; in the virtual form the `unique_id` is the handle itself (`shop.virtual('model.jaffle_shop.orders')`); its fixtures live in `fixtures/<set>/<shape>.csv` and are named by `#(test) fixtures=`, so (by inference; it does not say so) never in the model. Extracts: `#(extract) into=` annotates a query-shaped target (a named query, a view, or a query-shaped source); running the target answers from its copy, and readers may also write `<connection>.table('<name>')`, with no shape | **DISAGREE** with #2063 as it stood, which put `unique_id` on the source; decided for the shape, applied in #2063. AGREE on fixtures. Not applicable to extracts: an extract's producer is a query-shaped target, not a shape |
| 3 | **The finding shape** | one shape for every family (`dbt-*`, `extract-*`, `type-*`, `fixture-*`, `test-*`, `contract-*`) | — | **Done** on main: the [check format](check-format.md) carries `why` and `fix` and maps an `ExtractFinding` onto a problem, with no rename in extracts |
| 4 | **The static check command** (decided) | one front door, `malloy-pub check`: every static family that applies (dbt drift when a `dbt` block exists, extract declarations, contracts, coverage), offline once shapes are declared. `dbt check` stays the narrow name for the same code path. `malloy-pub test` runs tests. No `lint` | #2063: `malloy-pub dbt check` is "the one check"; `publisher --check` exists (#1934 has merged); contracts "start in `malloy-pub lint`", and the format serves "later `malloy-pub lint`". Extracts: no command; their declaration findings fail the load, so `publisher --check` reports them | **DISAGREE** with #2063 as it stood on `lint`; decided for no `lint`, applied in #2063. AGREE with `dbt check` as the narrow, dbt-only form. The names stand; the check itself runs in the server's check mode, and `malloy-pub` wraps it ([open question 7](#7-open-questions-for-reviewers)) |
| 5 | **Freshness words** | on an extract (on main): `freshness.window`, past which a refresh is due; `freshness.max`, past which the answer is an error, optional with no default; `freshness.fallback` refused. On a stored table (on main): `freshness.window` and `freshness.fallback`, `live` or `stale_ok` (`fail` is retired). These keys say only how old a stored copy may be. The age of upstream data is not freshness but recency, a test on a source. There is no `#(freshness)` tag | Extracts: window "a signal that a refresh is due, never a refusal"; `freshness.max` gives `EXTRACT_EXPIRED`, "there is never a default", and `max` shorter than `window` is `extract-invalid`; a `freshness.fallback=` written on `#(extract)` is `extract-unknown-key`, and one inherited from the model file or the package is ignored. #2063: no freshness vocabulary of its own (S7 serves the last good table or answers live with `upstream_rebuilding`) | **AGREE** with extracts, and no conflict with #2063. Whether stored tables gain a `freshness.max` belongs to the held freshness and schedule rework, not to this design |
| 6 | **"New data arrived"** | one event with one payload (tables changed, tables failed, as of). Every producer emits it; `on="data"` tests and dependent stored tables subscribe to it. "Upstream rebuilding" and "the last good table serves" are one verdict | #2063 S6: `POST …/packages/{pkg}/table-changes` with `{changedTables[], failedTables[]}`, already "dbt-agnostic", callable by any orchestrator; S7: mid-run, a stored table keeps its last good table or answers live with `upstream_rebuilding`. Extracts: a new generation binds when the host's manifest names it; a lagging replica "keeps serving the one it has" (`bound`, `manifestGeneration` ahead); there is no event | **AGREE**: `table-changes` is already producer-neutral, and extracts contradict nothing. Unifying the verdicts is additive: an extract's state lives on `/status` extracts, not on a serve verdict. Using it as the trigger for data tests is held with the schedule rework |
| 7 | **What a broken binding does** | each kind keeps the rule main already gives it, and nothing answers in a way the author did not declare. A **stored table** whose bound table no longer matches its contract (`incompatible`, `contract_missing`) is left out and answers live until a rebuild; past its window, or on a failed stored read, it answers per its `freshness.fallback` (`live` answers live, `stale_ok` keeps reading it), except the cases [materialization](materialization.md#freshness-a-window-and-a-fallback) lists that answer live whatever the fallback says. An **extract** follows the [outcome rule](extracts.md#findings): a declaration finding, or an author's or configuration's finding, fails the package's load; an origin-state finding fails the load with nothing bound and holds a bound generation; only `extract-origin-unreachable` (with nothing bound) and `extract-upstream-refused` refuse that extract alone. A **declared shape** in the virtual form refuses that source alone | Extracts: the outcome rule above. #2063: in the `conn.table()::T` form a mismatch is Malloy's compile error, which "fail[s] the binding file and every file that imports it"; in the virtual form Publisher's check "refuses that source alone"; S4 "refuses or warns" at publish; drift "never blocks serving on its own" | **AGREE** with main's rules for stored tables and extracts, and with #2063's virtual form. **DISAGREE** with #2063's `conn.table()::T` form, where failing alone is not possible: a compile error takes the file and its importers with it |
| 8 | **Environments** | one concept, named later in #2063's S10, for where a package's shapes resolve for this run (`local`, `pr-123`, `prod`): dbt relations, extract tables and fixture sets all resolve through it; a test run is the one whose relations are fixtures; unchanged things defer to the serving one everywhere | #2063 S10: a schema per version or pull request, deferring to the serving schema; "the mechanism's name waits for its design". Extracts: they are scoped to a package, and an unchanged extract's table is reused by a later version | **AGREE** on the concept; its name is chosen in #2063's S10, applied there. The name must not collide with a word #2063 or extracts already use |

**The test sketch, one syntax for both documents.** #2063's tests sketch and this one differed;
the settled form below follows the `#(test)` route rule and the
[key and value style](annotation-rules.md#3-keys-and-values) (snake_case keys, dotted groups,
quoted strings and enums, `["a","b"]` lists, unquoted numbers, a bare flag for true). The dbt
roadmap's sketch should become a link to this document.

| Item | #2063's tests sketch | Settled, in both documents |
|---|---|---|
| Test files | `tests/*.malloy` | `*.test.malloy`, so a test sits beside its model; both need the skip rule |
| Fixture set | `fixtures="two_orders"` | `fixtures="<set>"` |
| Expected rows | `expect=[{ revenue=42.50 }]` | `expect.rows=[{ revenue=42.50 }]`, so `expect` also carries `expect.file="<path>"` and the bare flag `expect.empty` |
| Where it runs | not written | `on="fixtures"`, `on="data"` or `on="both"` |
| Severity | not written | `severity="error"` or `severity="warn"`, which routes CI only (D1) |
| Givens | `givens={ REGION="emea" }`, which does not parse | `givens.REGION="emea"`, applied in #2063 |
| Field tests | not written | `#(test) unique not_null`, `#(test) accepted_values=["emea","amer"] severity="warn"`, `#(test) relationships="customers.customer_id"`, `#(test) range.min=0`; never `# test.*` |
| Custom tests | not written | `#(test) use="<view or named query>"` (D3) |
| Recency | not written | `#(test) recency.field="loaded_at"` on a source, with its bound spelled per [open question 1](#7-open-questions-for-reviewers) |
| Warehouse rerun | `--warehouse` | `--warehouse` |
| Fixture files | `fixtures/<set>/<shape>.csv` | open: this design writes `tests/fixtures/<set>/<connection>.<table>.csv` ([open question 9](#7-open-questions-for-reviewers)) |

Every form above parses on Malloy 0.0.442 with no tag-parse log, read back with
`annotationToTag(…, "test")` ([3.3](#what-malloy-does-with-test-notes-today) lists them).

### Row 1 against extracts

Extracts are built and on main, so a rename there is an API change. Row 1 needs none. An extract
declares no physical types: it reads them from the origin and refuses what it cannot hold exactly,
offering a cast as the fix. `#(column)` already takes one key, `compare`; `type=` would be a new key
on it, not a rename, and until something reads it `type=` fails the load like any key outside the
route's closed set. The shared piece is the per-dialect mapping (numeric scale, collation,
unconstrained numerics), which the extract findings already encode and which can be extracted from
them. Row 1 is decided as `#(column) type=`, and #2063 takes the change.

### Freshness is held

The freshness and schedule rework is held until the extract work lands. Until then this design
depends on it only for scheduled data runs, "new data arrived" as a trigger, and any `freshness.max`
on stored tables. Recency does not wait: it is a test, written with the shipped duration grammar.
0.19.1 retired `freshness.fallback="fail"`
([materialization](materialization.md#freshness-a-window-and-a-fallback)), so a stored table takes
only `live` or `stale_ok`.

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
- **dbt roadmap (#2063), to apply:** the tests sketch becomes a link to this document
  ([above](#appendix-consistency-across-dbt-extracts-and-testing)), so the
  threshold and fixture-naming answers (open questions 1 and 9) land in one place.
- **dbt roadmap (#2063), still proposed:** `table-changes` as the one "new data arrived" event
  (row 6).
- **Extracts, built on main:** no rename. Running an extract's target answers from its copy, so a
  test can run it directly.

### The one loop

```
declare      type: OrdersT …            written by `dbt import`, by hand, or for ingestion
model        source: orders is shop.table('orders')::OrdersT extend { … }
check        publisher --check          compile (offline once shapes are declared), drift against
                                        dbt, contracts, coverage; `malloy-pub check` wraps it
test         --check-tests              fixture sets on in-process DuckDB; `malloy-pub test` wraps it
resolve      publish / load             each shape resolved to the relation that fills it; a
                                        broken binding follows its kind's rule (row 7)
serve        queries, agents            stored tables, extracts and live sources by one verdict
watch        data runs                  data and recency tests, reconciliation, as warnings, never
                                        a gate (D1); scheduling is held
```

The same model file runs in every row. Only what fills each shape changes between a laptop, CI, a
pull-request environment and production, and between dbt marts, ingested data and fixtures.
