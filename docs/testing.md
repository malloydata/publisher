<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Testing a Malloy package

A package's tests live beside its model, as `#(test)` notes, and run with
check mode:

```bash
publisher --check --check-tests --config publisher.config.json
```

The run is hermetic by default. Every connection the config names is replaced
by an in-process DuckDB connection of the same name, loaded from the package's
fixture files, so CI needs no credentials and no warehouse. That connection
swap is interim: the design binds each fixture to one `conn.table()` handle
([Fixtures](#fixtures)). The same tests can
run against real data with `--check-tests-on data`, or on a serving server
with `POST …/test-runs` and MCP `run_tests` ([On a server](#on-a-server)). A
table a build writes is tested before it serves ([The build
gate](#the-build-gate)).

This page is the reference. [testing-design.md](testing-design.md) is the
design it implements, and [What is built](#what-is-built-and-what-is-not)
says how far. [`examples/tested-shop`](../examples/tested-shop) is a worked
package with every kind of test.

## A first test

```malloy
// orders.test.malloy
import "models/orders.malloy"

#(test) expect.rows=[{ revenue=490.75 order_count=6 }]
query: gross_revenue is orders -> { aggregate: revenue, order_count }
```

```
tests/fixtures/small_shop/shop.orders.csv      <- stands in for shop.table('orders')
```

```bash
publisher --check --check-tests --config ci/publisher.config.json
```

```
  shop/tested-shop
    orders.test.malloy
      ✓ gross_revenue 4ms

  PASS  1 passed  (1 tests, 0.0s, on fixtures, seed 482113)
```

## Where a test goes

Each `#(test)` line (or `#|(test) … |#` block) is one test. Where it is
written decides what it may say.

| On | Kind | Keys |
|---|---|---|
| a named query (`query:`) | unit or access test | one expectation: `expect.rows=[{…}]`, `expect.file="<csv>"`, the flag `expect.empty`, or a refusal, `expect.refused="<outcome>"` and/or `expect.error="<code>"`; `tolerance.abs=`, `tolerance.rel=`; `cases=[{ id="…" … }, …]` |
| a dimension or measure | field test | the flags `unique` and `not_null`; `accepted_values=["a","b"]`; `relationships="<source>.<field>"`; `range.min=`, `range.max=`; `where="<filter>"` |
| a source | source test | `unique=["<field>", …]` (a composite key); `not_null=["<column>", …]`; `relationships.fields=[…]` with `relationships.to=["<source>.<field>", …]`; `rows.min=`, `rows.max=`; `recency.field="<field>"` with `recency.max_age="24h"`; `where=` |
| any of the four | custom test | `use="<view>"` (on a source or field) or `use="<named query>"` (on a named query): the query returns the failing rows |

`unique`, `accepted_values` and `relationships` check a dimension's values, so
they are refused on a measure. A view or a join is not a placement: test a view
as a named query (`query: t is orders -> by_region`), or with `use=` on its
source.

Every test may also take:

| Key | Meaning | Default |
|---|---|---|
| `on=` | `"fixtures"`, `"data"` or `"both"` | `fixtures` on a named query, `both` elsewhere |
| `severity=` | `"error"` fails CI, `"warn"` reports | `error` |
| `max_failures=` | failing rows allowed before the test fails | `0` |
| `name=` | a second test of one kind on one subject | derived (below) |
| `description=` | what a failure means, for the people and agents reading results | |
| `audience=` | `"readers"` or `"maintainers"` | `readers` for an error, `maintainers` for a warning, after any override |
| `run_as=` | `"system"` (authorize gates skipped) or `"caller"` (every gate) | `caller` when the test expects a refusal, `system` otherwise |
| `givens.<NAME>=` | a given's value for the test | |
| `fixtures=` | the fixture set to run in | the package's (below) |
| `fixture_rows=[{ table="<conn>.<table>" rows=[{…}] }]` | rows that replace a fixture table for this test alone | |
| `now=`, `timezone=` | a frozen clock and zone | the fixture set's |
| `skip="<why>"`, `xfail="<why>"` | not run; expected to fail | |
| `tags=["nightly"]` | for `--check-tests-select tag:nightly` | |
| `limit=` | failing rows shown on a fixture failure | `10` |

A test's name is stable, for overrides and history: `orders.order_id.unique`
on a field, `orders.recency` on a source, `orders.negative_totals` for a
`use=` test, the query's name for a named query, and `regions_by_role[no_role]`
for a case. Two tests with one name, in one model file or two, are
`test-invalid`, and fail the load.

### Named queries: unit and access tests

```malloy
// A golden file, written by --check-tests-update as a .new file for review.
#(test) expect.file="tests/expected/revenue_by_region.csv"
query: revenue_by_region is orders -> by_region + { order_by: region_code }

// Access tests: one query, a case per caller.
#|(test) run_as="caller"
  cases=[
    { id="emea_analyst" givens.ROLE="analyst" givens.REGIONS=["emea"] expect.rows=[{ region_code="emea" }] },
    { id="no_role" givens.REGIONS=["emea"] expect.refused="denied_lock" }
  ]
|#
query: regions_by_role is governed_orders -> { group_by: region_code }

// A frozen clock.
#(test) now="2026-03-01T09:00:00Z" timezone="Europe/Berlin" expect.rows=[{ orders_last_week=5 }]
query: recent_orders is orders -> {
  where: ordered_at ? now - 7 days to now
  aggregate: orders_last_week is count()
}
```

How rows compare:

- An expectation names the columns it checks. A result column it does not
  name is not compared.
- Strings, dates and timestamps compare exactly, and so do integers unless
  the test sets a tolerance. Other numbers, and integers under a tolerance,
  compare within `tolerance.abs=` or `tolerance.rel=`; without either they
  compare within a relative `1e-9`, and setting only `tolerance.abs=` drops
  that default. Null equals null. A nested cell (a nested view's rows)
  compares as its JSON, and a golden file stores it so.
- Rows are a multiset unless the query writes its own `order_by:`.
- A difference is key-aligned on the query's dimensions: each missing and
  extra row, and for a matched row only the cells that differ.

A refusal is named as the [access record](access-record.md) names it:
`denied_lock` (an `#(authorize)` lock), `denied_filter` or `refused_surface`.
A test that writes `#(secure)` givens must run as a caller: one that writes
`run_as="system"` beside them is `test-invalid`, and fails the load. On a server
it needs the data-management bypass ([Who a test runs as](#on-a-server)), so
an access test like `regions_by_role` runs in CI, from the CLI or over REST
with the bypass header, never over MCP.

### Fields and sources: data-quality tests

```malloy
#|(test) recency.field="loaded_at" recency.max_age="24h"
  description="Orders load hourly; older data means today's figures are incomplete"
|#
#(test) unique=["order_id"]
#(test) use="negative_totals"
source: orders is shop.table('orders') extend {
  #(test) accepted_values=["amer", "emea", "apac"] severity="warn"
  #(test) not_null
  dimension: region_code is lower(region)

  #(test) relationships="customers.customer_id"
  dimension: customer_ref is customer_id

  #(test) range.min=0
  measure: revenue is order_total.sum()

  view: negative_totals is { where: order_total < 0; select: order_id, order_total }
}
```

These run on fixtures and on real data by default: a key, a null or an allowed
value is a fact about every dataset. A fixture run leaves out a check that
defaulted to both and that it cannot judge: one whose source its fixture set
does not cover whole (every check, in a package with no fixture set), and
`recency`, in a set with no frozen clock. Write `on=` to
choose; a written `on="fixtures"` check runs on fixtures and says why when it
cannot.

### Generated: join integrity

Every `join_one` is a promise that each row of its source meets at most one
row of the joined source. When the joined key repeats, the join fans out: a
row is read twice, and every measure read through the join counts it twice,
with nothing in the answer to say so. The runner writes one test per
`join_one` a model declares, named `<source>.<join>.join_one` and tagged
`generated`, and runs it on fixtures and on data like a written test:

```
models/orders.malloy:31:13: error: test orders.customer.join_one failed: join_one customer repeats
rows of orders: 2 rows more through it than without it, so a measure read through customer counts
them twice: the key it joins customers on is not unique (test-failed) [shop/tested-shop]
    reproduce: run: `orders` -> { select: `customer`.`customer_id` }  -- 6 orders rows; more here is a fan-out
```

A source that extends another carries its joins, and each join is tested once.
`publisher.json` `tests.joins: false` turns them off; an override changes one
by name (`"orders.customer.join_one": { "severity": "warn" }`).

## Fixtures

```
tests/
  fixtures/
    small_shop/                 # a fixture set
      shop.orders.csv           # <connection>.<handle>.csv, .parquet or .json
      shop.analytics.rates.csv  # a schema-qualified table: shop.table('analytics.rates')
      fixture-set.json          # optional
  expected/
    revenue_by_region.csv       # golden files
orders.test.malloy              # unit and access tests
```

A fixture is named for what it stands in for, `<connection>.<handle>`. The
connection is the part before the first dot, and the rest is the handle as
written, dots included. Until declared shapes (T3), a `conn.table('x')`
source's handle is its table path `x`.

**A set covers a tested source whole, or not at all.** Before anything
compiles, the run reads each source's `conn.table()` handles, and those of
the sources it extends or joins. A source its set lacks a fixture for is left
out of that set's load, so the other sources in the same file still compile
and run, and its tests are one `test-fixture-set-incomplete` setup error that lists
every missing `<connection>.<handle>`:

```
error: fixture set "small_shop" has no fixture for shop.refunds, which refunds reads, so its tests did
not run: a set covers a tested source whole. Add tests/fixtures/small_shop/shop.refunds.csv (test-fixture-set-incomplete)
```

**Interim: the connection swap.** The design binds a fixture to one handle,
resolved before compile through the contract-backed connection ([inputs
§3](inputs.md), [testing design §3.2](testing-design.md#32-fixtures-the-hermetic-mechanism)).
That connection does not re-path a handle yet, so a fixture run swaps whole
connections, and reads each source's handles from its text. The observable
rule, above, is the decided one. A fixture run captures no input contract
([inputs §2](inputs.md#2-contracts)): its tables stand in for the warehouse,
so a contract read from them would describe the fixtures, and its sources
compile live, as before contracts. The text read has three limits:

- A `conn.sql("…")` read on a swapped connection is not counted, so its
  source counts as covered. When the set lacks a table its SQL reads, the
  file does not compile on fixtures, and its tests are `test-not-run`,
  naming the missing table.
- Any mention of an uncovered name counts as a read, so a field, view or
  join alias that shares a source's name leaves its statement out too, and
  `test-fixture-set-incomplete` can name a source that reads nothing missing.
- A statement starts only at column 0. An indented top-level statement is
  read as part of the one above it.

`fixture-set.json` holds the set's frozen clock and per-table column defaults:

```json
{
  "now": "2026-03-01T09:00:00Z",
  "timezone": "Europe/Berlin",
  "defaults": {
    "shop.orders": { "status": "complete", "region": "EMEA" }
  }
}
```

A column a fixture file or a test's `fixture_rows` leaves out takes the
default, and null when there is none. So
`fixture_rows=[{ table="shop.orders" rows=[{ order_id=99 order_total=-5 }] }]`
is one complete order with a negative total.

A test runs in its own `fixtures=` set, else `publisher.json`'s
`tests.fixtures`, else a set named `default`, else the package's only set.
Every set is loaded read-only, once per distinct data and clock, so a test
sees its set as written and never another test's rows.

**The clock.** A test whose query reads Malloy's `now` with no `now=` on it,
its case or its set is `test-not-run`, naming the fix: an answer that changes
from day to day is not a test. `now()` or `current_timestamp` written inside a
`.sql()` source cannot be pinned, and is reported the same way.

**The dialect.** A fixture run writes DuckDB SQL, so a `.sql()` source or a
warehouse-only function may fail or answer differently there. Run those tests
with `on="data"`.

**The skip rule.** A load skips every `*.test.malloy` file and the `tests/`
directory: a broken test never takes a package down, and a fixture never
shows up in discovery or `search_database_schema`. Only a test run loads test
files. A serving model cannot import a test file: outside a test run the load
refuses that import by name, so code a model shares with a test lives in a
serving model, which a test file imports.

A fixture file is named for a connection the package's environment declares.
`duckdb.*` names the package's own DuckDB sandbox, which fixtures do not
replace, and is refused (`test-fixture-name-invalid`), as is a catalog named
`fixtures_<connection>`, the name that connection's own fixture database is
attached as.

## Running

| Flag | Meaning |
|---|---|
| `--check --check-tests` | run the tests on the check's load |
| `--check-tests-on data` | run the `on="data"` tests on the config's real connections |
| `--check-tests-select <s>` | a name glob (`orders.*`), `tag:<t>`, `path:<file>`, `source:<s>`, `changed` or `last-failed`; repeatable. A selection that picks no test fails the run (`test-selection-empty`), except `changed` and `last-failed`, which may rightly pick none |
| `--check-tests-shard <i/n>` | run the i-th of n slices of the selected tests |
| `--check-tests-state <path>` | where each test's last content address and outcome are kept (below) |
| `--check-tests-mutate <n>` | after a passing run, plant up to n bugs and report the ones no test caught ([Tests of the tests](#tests-of-the-tests)) |
| `--check-tests-seed <n>` | replay a shuffled order; a positive integer |
| `--check-tests-update` | write each differing or missing golden as `<file>.new`; refused under `CI` |
| `--check-tests-junit <path>` | also write JUnit XML |
| `--check-tests-json <path>` | also write the CLI's own result document ([Result records](#result-records)) |

**Plain `--check` reads test files too.** Without `--check-tests`, check mode
still parses the `#(test)` notes in each local package's test files, and runs
nothing: a misspelled route (`test-near-miss`), a note that does not parse
(`test-unparseable`) or a key no placement reads (`test-unknown-key`) fails the
check with its code, at its file and line. What needs the compiled model, a key
at the wrong placement or a value of the wrong type, is the test run's to
report. The load still skips test files, so a test file that does not compile
fails only the test run.

Tests run in a shuffled order, and every run prints its seed: a test that
passes only after another one is an order dependence, and it is a bug.

Exit codes are check mode's: `0` when the check and every `error` test pass,
`1` when any does not, `2` when the run could not start. An `error` test fails
the run when it fails or is not run; any test fails it when it is invalid, or
passes while marked `xfail`. A `warn` test that fails is printed and counted,
and never fails the run.

**Output.** stdout carries one line per test that did not pass, in check
mode's format, so editors and CI link it to the note that declares the test:

```
models/orders.malloy:35:3: error: test orders.region_code.not_null failed: 1 row where region_code is null (test-failed) [shop/tested-shop]
    row: order_id=7 region=null region_code=null …
    reproduce: run: `orders` -> { where: `region_code` = null; select: *; limit: 10 }
    affects: orders.by_region (view)
```

`affects` lists the fields, views and named queries that read what failed,
from Malloy's own field references, among those the package publishes: a
`private:` or `internal:` field or an unexported query is followed, never
named. stderr carries the tree of every test,
then `PUBLISHER_TESTS ok|failed key=value …` and check mode's own summary line.
Under GitHub Actions each failure is also an annotation on the note.

**On data, no row values.** A data run prints counts and the Malloy that
reproduces the failure, never a row: CI logs are not where customer data goes.
Result records never carry rows on either mode.

**Overrides.** A deployment changes a shared package's levels without editing
the model, by test name, in `publisher.json`:

```json
{
  "tests": {
    "fixtures": "small_shop",
    "givens": { "SNAPSHOT": "2026-02-28" },
    "overrides": {
      "orders.recency": { "severity": "warn" },
      "orders.order_id.unique": { "max_failures": 10 }
    }
  }
}
```

`givens` are the default givens of a data run; `joins: false` turns off the
generated join tests. An override that names no test
is reported, with the nearest name. An override's severity also moves a
defaulted `audience=`: a test lowered to `warn` is for maintainers.

## Tests of the tests

**Coverage.** Every fixture run ends with a line naming the sources and named
queries the package's model files export that no test is written on. It
counts each file's exports, not the narrower set an `index.malloy` or
`explores` publishes, so a source a model exports for another to import is
counted too:

```
  coverage  shop/tested-shop: sources 2/3, named queries 1/2; no test on regions, by_region
```

A source is covered by a test on it, on one of its fields, or on a named
query over it. Coverage says where a test is missing, not how good one is;
mutation testing says that.

**Mutation testing.** `--check-tests-mutate 25` runs after a passing fixture
run. It plants up to 25 small bugs in the models, one at a time, each in a
copy of the package, and runs the tests against each:

| Mutant | For example |
|---|---|
| a comparison flipped | `>` to `>=`, `=` to `!=` |
| `and` for `or` | `where: a and b` to `where: a or b` |
| a dropped filter | a `where:` line commented out |
| an aggregate swapped | `.sum()` to `.max()` |
| case swapped | `lower(` to `upper(` |
| an access line deleted | `#(authorize)` or `#(access_filter)` removed |

A bug some test fails is caught. One every test passes survived, and the
report names it, with the change:

```
  mutation  shop/tested-shop: 6 of 7 planted bugs caught (86%)  (7 of 7 possible, seed 7)
    survived  models/orders.malloy:55:24  `<` → `<=`  (no test failed)
    caught    models/orders.malloy:62  deleted `#(authorize) 'analyst' = $ROLE`  by regions_by_role[no_role]
    caught    models/orders.malloy:63  deleted `#(access_filter) region_code in $REGIONS`  by regions_by_role[emea_analyst], regions_by_role[two_regions]
PUBLISHER_MUTATION caught=6 survived=1 not_compiled=0 errors=0 score=0.86
```

The survivor above is real: no fixture order has a total of exactly 0, so
nothing tells `< 0` from `<= 0` in `negative_totals`. The access lines are
always among the mutants: whether the tests would notice a gate removed is
the question a governed package most needs answered. A mutant that does not
compile is not counted (the compiler caught it, not a test). A mutant the run
could not judge is an error, not a catch, and a run that judged none prints
`score=none`. Mutants are
chosen by the run's seed. The run reports only; its exit code is the tests'.

## In CI

```yaml
- name: Malloy tests
  run: >
    npx @malloy-publisher/server@latest --check --check-tests
    --config ci/publisher.config.json
    --check-tests-junit reports/malloy.xml
```

No secrets are needed for the fixture run, even when the config's connections
read them: no connection is opened.

**Only what a change reaches.** Every test has a content address: a hash of
its declaration, every model file it reaches through `import`, its golden
file, its fixture set's files and the runner's version, and on a data run
the `publisher.json` givens and the environment's connection settings.
`changed` runs the tests whose address differs from their last green result,
and the tests that have none; `last-failed` reruns the tests whose last
result did not pass. On data, `changed` follows the code and the
connection, not the rows: new rows in the same database do not change an
address, so a data run that must see them runs without `changed`.
Both read the state file a run writes: keep the main branch's in your CI
cache and a pull request runs only what it touched.

```yaml
- uses: actions/cache@v4
  with:
    path: .malloy-test-state.json
    key: malloy-tests-${{ github.sha }}
    restore-keys: malloy-tests-
- name: Malloy tests (what this change reaches)
  run: >
    npx @malloy-publisher/server@latest --check --check-tests
    --config ci/publisher.config.json
    --check-tests-state .malloy-test-state.json --check-tests-select changed
```

Locally, with no `--check-tests-state`, the state lives under the system's
temporary directory, one file per config, so `--check-tests-select
last-failed` works with no setup.

**Shards.** `--check-tests-shard 2/4` runs the second of four slices. A test's
slice is chosen by its address, so it lands in the same slice on every
machine while it is unchanged.

## On a server

A serving server runs a package version's data tests (`on="data"` and
`on="both"`) against its real connections, through the query path every
caller takes:

```bash
# A trusted operator's run, with the bypass header: its results become the
# version's latest, which test-results serves.
curl -X POST localhost:4000/api/v0/environments/shop/packages/tested-shop/test-runs \
  -H "x-publisher-bypass-authorize: $PUBLISHER_AUTHORIZE_BYPASS_SECRET" \
  -H "content-type: application/json" -d '{"versionId": "1.0.0", "select": ["source:orders"]}'
# 201 {"id": "8f0c…", "status": "running", "versionId": "1.0.0", …}

curl -H "x-publisher-bypass-authorize: $PUBLISHER_AUTHORIZE_BYPASS_SECRET" \
  localhost:4000/api/v0/environments/shop/packages/tested-shop/test-runs/8f0c…
# {"status": "completed", "passed": false, "recorded": true, "counts": {…}, "results": [{"name": "orders.unique", "status": "failed", …}]}

curl localhost:4000/api/v0/environments/shop/packages/tested-shop/test-results
# the latest result of every test of the version
```

A run without the header reports to its caller in the run's own record and
leaves `test-results` as it was (`recorded: false`).

| Route | What it does |
|---|---|
| `POST …/packages/{pkg}/test-runs` | starts a run, 201, like a materialization. Body: `versionId` (omitted, `latest`; `?versionId=` is read too and must agree), `select` (as `--check-tests-select`), `givens` (`GivenValues`, over `publisher.json`'s, for caller tests only), `seed`. Any other key is a 400. 404 for an unknown version, 410 for an archived one, 409 `TEST_RUN_ACTIVE` while a run of the version is in progress |
| `GET …/packages/{pkg}/test-runs` | the runs this server holds, newest first, without their results: a versioned package's runs of one version, `versionId`'s or `latest`. `limit`, `offset`, `versionId` and `status` (`running`, `completed`, `failed`) |
| `GET …/packages/{pkg}/test-runs/{runId}` | the run: its `status` (`running`, then `completed`, or `failed` when the run itself could not finish), `passed` on a completed run, counts, each result, its `problems`, and `detail` where the runner said more. The server keeps its last 100 runs |
| `GET …/packages/{pkg}/test-results` | the latest result of each test of the version. A test on an object outside the published set is not listed |

Runs live in the server's memory, and the latest results in one file per
version under its root, so one replica serves them for now; the location a
hosted deployment with several replicas reads is not built.

A server loads no test file ([the skip rule](#fixtures)), so the
tests in a `*.test.malloy` file run in CI and from the CLI, never in a server
run. A server run names each such file in its `problems` as
`test-file-not-run` (`warn`), rather than leaving its tests out without a
word. A selection that picks no test is a `test-selection-empty` problem, and
the run does not pass.

**Where the results go.** A run with the bypass and the package's own givens
records its results as the version's latest (`recorded: true` on the run). A
run with less (no bypass, MCP's, or givens of its own) reports to its caller
only, so it can never replace what every reader sees with what a narrower run
saw. The latest results carry counts and codes only, never a row value or the
executor's own words (which can quote the data), and they are read in three
places:

- **The package's `warnings`**: every `test-failed` and `test-not-run`
  result, whatever its audience, with the test's `description`. The Console
  shows the latest results in a Tests section on the package's page, one row
  per test with what was expected and what the run found.
- **`get_context`**: the failures whose `audience` is `readers`, as a warning
  that names the fields, views and queries a failure affects, so an agent
  caveats the answers that read them.
- **`GET …/test-results`.**

**A gated source's counts stay with its gate.** A bypassed run counts rows a
reader may not be allowed to see. So a result on a source gated by
`#(authorize)` or `#(access_filter)` keeps its status everywhere, and its
counts (`failures`, `actual`, the counts in its message) only for a reader who
passes the gate: in `test-results` and another reader's view of a run, a
request with the bypass header; in `get_context`, a caller whose `#(secure)`
givens pass the source's lock (never a row filter, since the counts are every
row's). The package's warnings have no reader to judge, so they never carry a
gated source's counts. A result read without them says `withheld: true`.

A version starts with no results, and results are kept against the content
they ran on: a watched package saved since a run reads none until the next.
A standalone server keeps them under its root (`test-results/`), so a
restart keeps them.

**Who a test runs as.** A system test (the default for a field, source or
`use=` test) skips `#(authorize)` only through the [data-management
bypass](authorize.md#authorize-bypass-for-trusted-data-management-callers), as
any query does: a `test-runs` request that presents the bypass header runs it
bypassed. Without the header, a system test on an ungated source runs as
usual, and one on a gated source is refused by the gate and reported
`not_run` with `reason` `no_bypass`. A test that sets a `#(secure)` given
itself also needs the bypass, since its note would replace the secure givens
the gateway set; without it the test is `not_run` (`no_bypass`). Without
the header a `#(secure)` given comes from the request alone: a
`publisher.json` `tests.givens` default for it is dropped. The request's
`givens` reach the tests that run as the caller, never a system test. MCP accepts no bypass, so `run_tests` runs the same way as a request
without the header, with the givens it is passed, and waits up to a minute
for the run: it runs a system test on an ungated source and a caller test
that sets no `#(secure)` given, and never one that sets a secure given.
`--check-tests`, which the operator runs, always bypasses.

**Restrict these at your gateway.** A request's givens reach caller tests,
and the bypass header reaches system tests, so `test-runs`, its `givens` and
MCP `run_tests` are requests a gateway restricts, as it restricts the bypass
header and a query's givens ([operating
model](security-posture.md#operating-model-a-microservice-behind-your-gateway)):
the gateway sets the secure givens from the verified identity, and lets only
a trusted caller present the bypass.

**The access record.** Every query a data run issues through the query path
writes an [access record](access-record.md) with `testRunId` set to the run's
id, and a bypassed read with `decision: "bypassed"`. The build gate's queries
run inside a materialization build and write none, as a build's own queries
write none.

**A run's own record.** `detail` (the executor's words), a gated source's
counts and a failed run's `error` go only to a reader holding what the run
held: the bypass header, for a run that used it, and the same caller header.
Anyone else reads the shared fields, with `errorWithheld: true` in place of
the error. A 409 for a run in progress names the run only to the caller who
started it.

Fixture tests are CI's: a server serves real data, so it runs data tests
only.

## The build gate

When an extract or a stored table (`#(materialize)`) builds, the
source's `error`-severity data tests run on the new table before it serves. A
failure refuses the build as a failed build is refused: the previous table or
generation keeps serving, and the run records the source as failed with code
`tests_failed`, naming each test and its count. It is not `retryable`: the
same rows fail again until the data or the test changes. A `warn` test never
holds a build.

```
The build of orders failed its test (orders.order_id.unique: 2 failing rows, 0 allowed), so the
new table does not serve: the previous table, if any, keeps serving. Fix the data or the test,
then build again.
```

The gate reads the new table, which no model names yet, so it checks what the
table can answer alone, as SQL over its columns: `unique` (composite keys
included), `not_null`, `accepted_values`, `range`, `rows` and `recency`. A
check that reads another source (`relationships`, `use=`), has a Malloy
`where=`, sits on a measure or a joined field, or names a column the table
does not have is not gated; a data run still runs it. On a stored table the
gate runs on the staging table, before the swap; on an extract, inside the
generation's transaction, before it commits, so a refused generation writes
nothing; a full generation an incremental extract reseeds is gated too. An
incremental extract's delta is gated on the table it leaves, inside its
transaction. An incremental stored table's delta is written once to a staging
table, and the gate and the merge or range replace both read that copy, so
the rows the gate checked are the rows the table gets; the staging table is
dropped on success, refusal and cancel. The gate checks what one row answers
there (`not_null`, `accepted_values`, `range`); a key, a row count and recency
are a data run's questions. A delta's failing rows all land in
the table, so a delta with more than `max_failures` is refused; whether the
table's total stays within a nonzero allowance across deltas is a data run's
question too.

A run that rebuilds a source anyway (`forceRefresh`, or a table stored as of
its build) keeps the source's previous entry when the gate refuses it, so the
gate itself never sends the source live: the previous table serves. The
kept entry keeps its own `dataAsOf`, and freshness and the other serving
checks still apply to it, so a table past its freshness window with
`freshness.fallback="live"` answers live as it would without the refused
build. A host's orchestrated run does the same: the manifest it hands the
host carries the previous entry: from the manifest the host bound at its
`manifestLocation`, else the entry the package serves now (however the host
bound it, a posted manifest included), else this worker's most recent run at
that address. So a worker that never built the source still keeps the
host's table. A standalone run looks in its own run history first, then at
what the package serves. An extract the gate refuses keeps its previous
generation the same way. A run in which every source
fails builds nothing and fails whole, so whatever was bound before stays
bound. A source with no previous entry at its address, on its first build or
after a definition change moved its address, has nothing to carry: it is
refused, and answers by its tier's rule for a table not built (live for a
stored table, `EXTRACT_AWAITING_BUILD` for an extract). A refused source's
failure carries `failedTests`, each test's name and counts.

**Building past the gate.** A materialization request with
`"skipTestGate": true` builds that run with no gate, the way past a blocking
test without a new package version. It is an operator's switch, as the
materialization route is. The run records it (`metadata.testGateSkipped`)
and the server logs a warning naming the package and version. Each table it
built for a source with gated tests is marked `testGateSkipped` on its
manifest entry, and the package warns `test-gate-skipped` on that source
while the entry is bound, so a reader can tell it serves untested. An
unchanged entry a later run carries keeps the mark, until a build with the
gate replaces the table. An extract's entry is marked and warned about the
same way, its warning naming the extract's query.

A stored table built from a query holds the query's output columns, which no
field declares. Test them on the source: `#(test) not_null=["id", "amt"]`
and `#(test) unique=["id"]` name its columns. A test is gated on the
build of the source it is written on, by model file, never on a source of the
same name in another model.

## Result records

`GET …/test-results` serves one record per test, the version's latest
result. A field with nothing to say is absent, never null:

```json
{
  "name": "orders.region_code.not_null",
  "subject": "orders.region_code",
  "kind": "not_null",
  "status": "failed",
  "code": "test-failed",
  "severity": "error",
  "failures": 1,
  "maxFailures": 0,
  "audience": "readers",
  "runAs": "system",
  "model": "models/orders.malloy",
  "line": 35,
  "message": "failed: 1 failing row, 0 allowed",
  "settings": [],
  "expected": "0",
  "actual": "1",
  "measure": "failures",
  "affects": ["orders.by_region (view)"],
  "runId": "…",
  "ranAt": "…",
  "durationMs": 41
}
```

- `kind` is the check, or `query`, and an open set: a generated join test is
  `join_fanout`.
- `measure` says what `expected` and `actual` hold. `failures`: the failing
  rows or values, which `max_failures=` bounds. `value`: the row count or the
  newest row's age itself, for a `rows` or `recency` test with no
  `max_failures=` (with it set, they hold the failure, 0 or 1). `outcome`: a
  refusal an access test expects.
- `reason`, on a test that did not run, says why in lower_snake: `no_bypass`,
  `clock`, `row_cap` (the answer reached the server's default row cap, so
  rows past it were not compared), `error`, `fixture_set_incomplete`,
  `fixture_set_missing` (it names a fixture set the package does not have),
  `fixture_rows_unloadable` (its `fixture_rows=` do not load),
  `golden_unreadable` (its `expect.file=` is not a CSV),
  `golden_outside_package` (a link inside the package leads its
  `expect.file=` out of it), or a
  refused query's access outcome (`denied_lock`, `refused_surface`, …), with Publisher's own reason
  in `reasonCode` (`EXTRACT_NOT_BUILT`).
- `caseName` names the case of a `cases=` test.
- `withheld: true` marks a gated source's result read without its counts.

A run's `problems` are objects with the check format's severities (`error`,
`warn`), a `code`, a `message` and the `model` file when there is one.

`--check-tests-json` writes the CLI's own document, not the check format's
JSON document and not what `test-results` serves: a `run` (its id, `on`,
seed, duration, `passed` and the count per status), the run's `problems`, and
`results`, one record per test. A CLI record carries the record above except
`ranAt`, and `settings` only when there are some, and adds `on`, `tags`,
`environmentName`, `packageName`, `fixtureSet` and the run's own `message`.
The check format's `--check-format json|junit` would replace
`--check-tests-json` and `--check-tests-junit`; that rename is not built.

## Codes

| Code | When |
|---|---|
| `test-invalid` | a note placed where it cannot test, a key at the wrong placement, two expectations, a bare `skip`, a duplicate name (in one model file or two), a `#(secure)` given set by a test written `run_as="system"`, an `expect.file=` written outside the package, a note above `primary_key:` (which Malloy drops). Fails the load on a model file, and the run on a test file |
| `test-unknown-key` | a key the route does not read, with the nearest one |
| `test-unparseable` | a note that does not parse; for `cases=`, a reminder that list elements need commas |
| `test-near-miss` | a misspelling of the route (`#(tests)`, `#(Test)`), which would check nothing. Fails the load |
| `test-failed` | more failing rows than `max_failures`, or rows that differ from the expectation |
| `test-not-run` | refused, timed out, did not compile, read an unpinned clock, needs a bypass the run did not carry, or its fixtures or golden file could not be read; `reason` says which |
| `test-skipped`, `test-xfailed` | not run; failed as expected |
| `test-xpassed` | passed while marked `xfail`: remove the marker. Fails the run |
| `test-not-applicable` | the object is outside the package's published set |
| `test-file-not-run` | a server run's `warn` problem: a test file holds `#(test)` notes, which run in CI and from the CLI, never on a server |
| `test-selection-empty` | a selection that picks no test: the run does not pass |
| `test-import-invalid` | a serving model that imports a test file, which a serving load refuses; a test run reports it, since it loads test files |
| `test-fixture-set-incomplete` | a fixture set that lacks a handle a tested source reads, naming every missing one |
| `test-golden-orphan`, `test-golden-pending` | a golden no test names; an unreviewed `.new` under CI |
| `test-override-unmatched` | a `publisher.json` override that names no test |
| `test-fixture-name-invalid` | a fixture file not named `<connection>.<table>`, two files for one table, or a name `fixture_rows=` cannot replace |
| `test-fixture-set-invalid` | a `fixture-set.json` that does not parse or sets a key it does not read |
| `test-fixture-default-invalid` | a `fixture-set.json` default for a table not named `<connection>.<table>` |
| `test-fixture-unknown-column` | `fixture_rows=` that sets a column its fixture file lacks |
| `test-fixture-unreadable` | a fixture file DuckDB cannot read |
| `test-gate-skipped` | a package warning: a source serves a table a run built with `skipTestGate` |
| `tests_failed` | a build the gate refused: the source's `SourceFailure.code` on the materialization run, with `failedTests`. snake_case, like every `SourceFailure.code` before it |

A misspelled route (`#(tests)`) fails the load: a test that silently checks
nothing reads as a pass. Every code a run reports is a run result or a run
problem, never a load finding: the `test-fixture-*` codes fail the run, and
`test-failed` and `test-not-run` fail it at `severity="error"`.

## Decisions made while building

The design left these open, or building showed they needed changing:

- **Field and source tests run on both by default**, not on data alone: every
  check would otherwise have needed `on="both"` to run in CI.
- **An expectation checks the columns it names.** `expect.rows` compares the
  columns written in it and ignores the rest, so an added column does not
  break a test; `expect.file` compares every column.
- **A shared result is built from counts and codes.** The executor's own
  message, which may quote a value from a refused query, goes only to the
  run's caller (`detail`), never to a warning, `get_context` or the results
  read.
- **A defaulted audience follows an override's severity.**
- **`source:` selects a source's named queries too**, by the source each
  query runs over.
- **An override that names no test is reported**, with the nearest name.
- **Results live on the server's own disk** when it runs standalone (open
  question 6, option b). The location a host provides for several replicas is
  not built.
- **The gate tests the table, not the source.** The new table is not yet
  bound to any model, so the gate writes SQL over its columns.
- **A test run marks its queries' access records** with `testRunId`, rather than
  overloading `caller` or the trace id.
- **CI selection is local state, not a production manifest.** The design's
  "last green run on the base branch" is the state file a run writes; CI keeps
  the main branch's in its cache. Selectors join the existing
  `--check-tests-select` (`changed`, `last-failed`) rather than new flags.
- **Join integrity is generated, not written**, on fixtures and on data:
  a model that declares a `join_one` has already said what to test.
- **`not_null=[…]` on a source**, beside `unique=[…]`, so a stored table's
  output columns can be tested at all.
- **Only a privileged run sets the shared results.** A run without the bypass,
  or with givens of its own, reports to its caller and leaves the version's
  latest results alone.
- **A server run bypasses only with the bypass header, and `test-runs` is
  still restricted at the gateway.** The design had a system run always
  bypass. The build first made the bypass header the only privilege and
  dropped the gateway rule, but a request's givens reached system tests and a
  bypassed run's counts reached every reader. So request givens now reach
  caller tests only, a gated source's counts stay with its gate, and
  `test-runs`, its `givens` and `run_tests` are again requests a gateway
  restricts.
- **Runs answer like materializations**: 201 with the version in the body, a
  lifecycle `status` beside `passed`, a list route, and a 409 with its own
  reason.
- **`affects` is filled, not reserved.** The design held it until Malloy
  reports lineage. Walking the compiled model's field usage already gives
  the views, named queries and fields that read a tested field, so a warning
  names what a failure puts in doubt.
- **A result shows only the settings its name leaves out.** `orders.unique`
  carries `Columns order_id`; `orders.region_code.not_null` carries nothing
  beyond its expected and actual values.

## What is built, and what is not

Built:

- **T1 and T1b.** The route and its load checks, the skip rule, and fixture
  sets with defaults, inline rows and a frozen clock. Every unit, field,
  source, custom and access test, with `cases=`, tolerance and strict
  `xfail`. Golden files with review and orphan checks, the shuffled order and
  seed, key-aligned diffs, JUnit and the result records.
- **T2, standalone.** Data runs from the CLI, `POST …/test-runs`, MCP
  `run_tests`, the latest results per version, test warnings on the package
  and in `get_context`, `testRunId` on the access record, and `publisher.json`
  overrides and givens.
- **T2b.** The build gate on stored tables and extracts, their incremental
  builds included, and the per-run `skipTestGate`.
- **T4, without contracts.** Test coverage and mutation testing.
- **T5.** Generated join-integrity tests.
- **T6, without pull-request schemas.** `changed` and `last-failed`
  selection from content addresses, and shards.

Not built yet:

- The results location a hosted deployment with several replicas needs (runs
  and results are single-replica for now), and `testRunId` as a column of the
  logs store's `publisher.query` event.
- Fixtures bound per `conn.table()` handle through the contract-backed
  connection; the connection swap stands in for it.
- The v1 routes for test runs and results, which wait on v1's name for runs.
- The table checks (`unique`, `rows`, `recency`) on an incremental stored
  table's delta.
- Declared shapes (T3), and the contracts that build on them (T4).
- Logic coverage and doc tests (T4), which need only T1.
- Pull-request-schema data runs with deferral and `--warehouse` (T6), which
  wait on the dbt roadmap's S10.
- Reconciliation (T7) and generated fixtures and property tests (T8).
- Inline rewrite of `expect.rows` by `--check-tests-update`.
- The managed offering's pieces: scheduled runs, history, alerts and UI (T9),
  and anomaly tests on that history (T10).

A source any other build failure refuses in a forced full rebuild
(`forceRefresh`) still answers live until it builds again; only the gate's
refusal carries the previous entry forward. [Inputs
§5](inputs.md#5-serving-and-refusal) replaces this for every build failure:
nothing falls back to live while the upstream is broken, and the stored table
serves within its freshness bound.
