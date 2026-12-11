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
fixture files, so CI needs no credentials and no warehouse. The same tests can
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
for a case. Two tests with one name are `test-invalid`.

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
- Strings, integers, dates and timestamps compare exactly. Other numbers
  compare within `tolerance.abs=` or `tolerance.rel=`, and within a relative
  `1e-9` by default. Null equals null.
- Rows are a multiset unless the query writes its own `order_by:`.
- A difference is key-aligned on the query's dimensions: each missing and
  extra row, and for a matched row only the cells that differ.

A refusal is named as the [access record](access-record.md) names it:
`denied_lock` (an `#(authorize)` lock), `denied_filter` or `refused_surface`.
A test that writes `#(secure)` givens must run as a caller.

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
defaulted to both and that it cannot judge: every check, in a package with no
fixture set, and `recency`, in a set with no frozen clock. Write `on=` to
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
files.

## Running

| Flag | Meaning |
|---|---|
| `--check --check-tests` | run the tests on the check's load |
| `--check-tests-on data` | run the `on="data"` tests on the config's real connections |
| `--check-tests-select <s>` | a name glob (`orders.*`), `tag:<t>`, `path:<file>`, `source:<s>`, `changed` or `last-failed`; repeatable |
| `--check-tests-shard <i/n>` | run the i-th of n slices of the selected tests |
| `--check-tests-state <path>` | where each test's last content address and outcome are kept (below) |
| `--check-tests-mutate <n>` | after a passing run, plant up to n bugs and report the ones no test caught ([Tests of the tests](#tests-of-the-tests)) |
| `--check-tests-seed <n>` | replay a shuffled order |
| `--check-tests-update` | write each differing or missing golden as `<file>.new`; refused under `CI` |
| `--check-tests-junit <path>` | also write JUnit XML |
| `--check-tests-json <path>` | also write the result records |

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
from Malloy's own field references. stderr carries the tree of every test,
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

**Coverage.** Every fixture run ends with a line naming the published sources
and named queries no test is written on:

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
file, its fixture set's files and the runner's version. `changed` runs the
tests whose address differs from their last green result, and the tests that
have none; `last-failed` reruns the tests whose last result did not pass.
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
curl -X POST localhost:4000/api/v0/environments/shop/packages/tested-shop/test-runs \
  -H "content-type: application/json" -d '{"select": ["source:orders"]}'
# 202 {"id": "8f0c…", "status": "running", "versionId": "1.0.0", …}

curl localhost:4000/api/v0/environments/shop/packages/tested-shop/test-runs/8f0c…
# {"status": "failed", "counts": {…}, "results": [{"name": "orders.unique", "status": "failed", …}]}

curl localhost:4000/api/v0/environments/shop/packages/tested-shop/test-results
# the latest result of every test of the version
```

| Route | What it does |
|---|---|
| `POST …/packages/{pkg}/test-runs` | starts a run, 202. Body: `select` (as `--check-tests-select`), `givens` (over `publisher.json`'s), `seed`; `?versionId=` as every package route. 409 while a run of the version is in progress |
| `GET …/packages/{pkg}/test-runs/{runId}` | the run as its caller reads it: status, counts, each result, and `detail` where the runner said more. The server keeps its last 100 runs |
| `GET …/packages/{pkg}/test-results` | the latest result of each test of the version, `test-not-applicable` included |

A server loads no test file ([the skip rule](#fixtures)), so the
tests in a `*.test.malloy` file run in CI and from the CLI, never in a server
run. A server run names each such file in its `problems` as
`test-file-not-run`, rather than leaving its tests out without a word.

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
`not_run` with reason `no-bypass`, saying so. A test run never grants
more than the request that started it carries. MCP accepts no bypass, so
`run_tests` runs the same way as a request without the header, with the
givens it is passed, and waits up to a minute for the run. `--check-tests`,
which the operator runs, always bypasses. Every query a run issues writes an
[access record](access-record.md) with `testRun` set to the run's id, and a
bypassed read with `decision: "bypassed"`.

**A run's own record.** `detail` (the executor's words) and a failed run's
`error` go only to a reader holding what the run held: the bypass header, for
a run that used it, and the same caller header. Anyone else reads the shared
fields. A 409 for a run in progress does not name it.

Fixture tests are CI's: a server serves real data, so it runs data tests
only.

## The build gate

When an extract or a stored table (`#(materialize)`, `#@ persist`) builds, the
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
transaction. An incremental stored table's delta writes onto the table that
serves in one script, so its rows are gated before it runs, on the checks one
row answers (`not_null`, `accepted_values`, `range`); a key, a row count and
recency are a data run's questions there. A delta's failing rows all land in
the table, so a delta with more than `max_failures` is refused; whether the
table's total stays within a nonzero allowance across deltas is a data run's
question too.

A stored table built from a query holds the query's output columns, which no
field declares. Test them on the source: `#(test) not_null=["id", "amt"]`
and `#(test) unique=["id"]` name its columns. A test is gated on the
build of the source it is written on, by model file, never on a source of the
same name in another model.

## Result records

`GET …/test-results` serves one record per test, the version's latest
result:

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
  "description": null,
  "audience": "readers",
  "runAs": "system",
  "settings": [],
  "expected": "0",
  "actual": "1",
  "affects": ["orders.by_region (view)"],
  "runId": "…",
  "ranAt": "…",
  "durationMs": 41
}
```

`--check-tests-json` writes a document of its own: a `run` (its id, `on`,
seed, duration, whether it passed and the count per status), the run's
`problems`, and `results`, one record per test. A CLI record carries the
fields above except `settings`, `expected`, `actual` and `ranAt`, and adds
`on`, `tags`, `environment`, `package` and `fixtureSet`.

## Codes

| Code | When |
|---|---|
| `test-invalid` | a note placed where it cannot test, a key at the wrong placement, two expectations, a bare `skip`, a duplicate name. Fails the load on a model file, and the run on a test file |
| `test-unknown-key` | a key the route does not read, with the nearest one |
| `test-unparseable` | a note that does not parse; for `cases=`, a reminder that list elements need commas |
| `test-failed` | more failing rows than `max_failures`, or rows that differ from the expectation |
| `test-not-run` | refused, timed out, did not compile, or read an unpinned clock |
| `test-skipped`, `test-xfailed` | not run; failed as expected |
| `test-xpassed` | passed while marked `xfail`: remove the marker. Fails the run |
| `test-not-applicable` | the object is outside the package's published set |
| `test-file-not-run` | a server run's warning: a test file holds `#(test)` notes, which run in CI and from the CLI, never on a server |
| `test-golden-orphan`, `test-golden-pending` | a golden no test names; an unreviewed `.new` under CI |
| `test-override-unmatched` | a `publisher.json` override that names no test |
| `fixture-*` | a fixture file or `fixture-set.json` that cannot be read |
| `tests_failed` | a build the gate refused: the source's `SourceFailure.code` on the materialization run |

A misspelled route (`#(tests)`) fails the load: a test that silently checks
nothing reads as a pass.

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
- **A test run marks its queries' access records** with `testRun`, rather than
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
- **A server run bypasses only with the bypass header.** The design had a
  system run always bypass, and `test-runs` restricted at the gateway; a run
  that grants nothing its request does not carry needs no new rule, and lets
  MCP run every test on an ungated source.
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
  and in `get_context`, `testRun` on the access record, and `publisher.json`
  overrides and givens.
- **T2b.** The build gate on stored tables and extracts, their incremental
  builds included.
- **T4, without contracts.** Test coverage and mutation testing.
- **T5.** Generated join-integrity tests.
- **T6, without pull-request schemas.** `changed` and `last-failed`
  selection from content addresses, and shards.

Not built yet:

- The results location a hosted deployment with several replicas needs, and
  `testRun` as a column of the logs store's `publisher.query` event.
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

A forced full rebuild (`forceRefresh`) carries no earlier entry forward, so a
source the gate refuses in one answers live until it builds again, as a source
any build failure refuses there does. An ordinary run keeps the refused
source's previous table serving. [Inputs §5](inputs.md#5-serving-and-refusal)
replaces this for every build failure: nothing falls back to live while the
upstream is broken, and the stored table serves within its freshness bound.

A `#(test)` note above `primary_key:`, which Malloy drops, is caught by a
fixture run as `test-invalid`, not yet by the load.
